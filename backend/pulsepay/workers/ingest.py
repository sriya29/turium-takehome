"""BatchIngestor: batch_rows -> payouts in state CREATED.

One transaction per chunk:
  1. lock the next N pending rows (error IS NULL) with FOR UPDATE SKIP LOCKED
  2. parse + validate each line, dedupe within the chunk, upsert payouts
     (newest updated_at wins; payouts that already moved money are immutable)
  3. delete the applied rows, set `error` on the rejected ones, write CREATED
     webhook events (outbox), bump the batch counters
Commit, or roll back everything. If the worker dies mid-chunk, Postgres
releases the row locks with the connection and the rows are pending again,
so the retried activity simply redoes the chunk: a row is either pending or
its effects exist, never both. No lease is needed, and two attempts take
different chunks (SKIP LOCKED) instead of the same one.

The loop over chunks lives in the Temporal activity (workflows/activities.py).
"""

import logging
import time

import asyncpg

from pulsepay.config import settings
from pulsepay.domain import RowError, dedupe_latest, validate_line
from pulsepay.metrics import BATCH_ROWS, CHUNK_SECONDS
from pulsepay.services.outbox import WebhookOutbox
from pulsepay.telemetry import current_traceparent, tracer

logger = logging.getLogger("worker.ingest")
_tracer = tracer("pulsepay.ingest")


class BatchIngestor:
    def __init__(self, pool: asyncpg.Pool, outbox: WebhookOutbox, chunk_rows: int = settings.ingest_chunk_rows) -> None:
        self._pool = pool
        self._outbox = outbox
        self._chunk_rows = chunk_rows

    async def process_chunk(self, batch_id, tenant_id: str) -> bool:
        """Process one chunk. Returns False when there is nothing (left) to take."""
        started = time.perf_counter()
        with _tracer.start_as_current_span("ingest.chunk", attributes={"batch_id": str(batch_id)}) as span:
            took = await self._process_chunk(batch_id, tenant_id, span)
        CHUNK_SECONDS.labels("ingest").observe(time.perf_counter() - started)
        return took

    async def _process_chunk(self, batch_id, tenant_id: str, span) -> bool:
        async with self._pool.acquire() as conn, conn.transaction():
            rows = await conn.fetch(
                "SELECT line_no, raw FROM batch_rows WHERE batch_id = $1 AND error IS NULL "
                "ORDER BY line_no LIMIT $2 FOR UPDATE SKIP LOCKED",
                batch_id, self._chunk_rows,
            )
            if not rows:
                await self._finish_if_done(conn, batch_id)
                return False

            errors: dict[int, str] = {}
            valid = []
            for r in rows:
                try:
                    valid.append(validate_line(r["line_no"], r["raw"]))
                except RowError as e:
                    errors[r["line_no"]] = str(e)

            winners, losers = dedupe_latest(valid)
            for row in losers:
                errors[row.line_no] = "duplicate: a newer row for this external_ref is in the same file"
            winners.sort(key=lambda r: r.line_no)

            applied = await self._upsert(conn, tenant_id, batch_id, winners)
            applied_refs = {r["external_ref"] for r in applied}
            errors.update(await self._explain_skipped(
                conn, tenant_id, [w for w in winners if w.external_ref not in applied_refs]))

            await self._outbox.insert(
                conn, [WebhookOutbox.payout_event(tenant_id, dict(r)) for r in applied if r["inserted"]],
                trace_context=current_traceparent())
            await self._record_outcome(conn, batch_id, rows, errors)
        span.set_attribute("rows", len(rows))
        span.set_attribute("rows_failed", len(errors))
        BATCH_ROWS.labels(tenant_id, "applied").inc(len(rows) - len(errors))
        BATCH_ROWS.labels(tenant_id, "rejected").inc(len(errors))
        return True

    @staticmethod
    async def _finish_if_done(conn: asyncpg.Connection, batch_id) -> None:
        """Done only if no pending row exists at all. This check also sees rows
        another worker has locked, so a batch is never marked done while
        someone is still processing a chunk of it."""
        await conn.execute(
            "UPDATE batches SET status = 'SETTLING', finished_at = now() "
            "WHERE id = $1 AND status = 'PROCESSING' "
            "AND NOT EXISTS (SELECT 1 FROM batch_rows WHERE batch_id = $1 AND error IS NULL)",
            batch_id,
        )

    @staticmethod
    async def _upsert(conn: asyncpg.Connection, tenant_id: str, batch_id, winners: list) -> list[asyncpg.Record]:
        """Newest updated_at wins, and only while the payout is still CREATED:
        money that has moved is never rewritten."""
        if not winners:
            return []
        return await conn.fetch(
            """
            INSERT INTO payouts (tenant_id, batch_id, external_ref, recipient_account_id,
                                 amount_cents, source_updated_at)
            SELECT $1, $2, u.ref, u.rcp, u.amt, u.ts
              FROM unnest($3::text[], $4::text[], $5::bigint[], $6::timestamptz[]) AS u(ref, rcp, amt, ts)
            ON CONFLICT (tenant_id, external_ref) DO UPDATE
               SET recipient_account_id = EXCLUDED.recipient_account_id,
                   amount_cents = EXCLUDED.amount_cents,
                   source_updated_at = EXCLUDED.source_updated_at,
                   batch_id = EXCLUDED.batch_id,
                   updated_at = now()
             WHERE payouts.status = 'CREATED'
               AND payouts.source_updated_at < EXCLUDED.source_updated_at
            RETURNING id, external_ref, recipient_account_id, amount_cents, status, version,
                      (xmax = 0) AS inserted
            """,
            tenant_id, batch_id,
            [w.external_ref for w in winners], [w.recipient_account_id for w in winners],
            [w.amount_cents for w in winners], [w.updated_at for w in winners],
        )

    @staticmethod
    async def _explain_skipped(conn: asyncpg.Connection, tenant_id: str, skipped: list) -> dict[int, str]:
        if not skipped:
            return {}
        existing = {
            r["external_ref"]: r for r in await conn.fetch(
                "SELECT external_ref, status, source_updated_at FROM payouts "
                "WHERE tenant_id = $1 AND external_ref = ANY($2::text[])",
                tenant_id, [w.external_ref for w in skipped],
            )
        }
        out = {}
        for w in skipped:
            ex = existing.get(w.external_ref)
            if ex is not None and w.updated_at <= ex["source_updated_at"]:
                out[w.line_no] = f"stale: existing payout has updated_at {ex['source_updated_at'].isoformat()}"
            else:
                out[w.line_no] = f"payout already {ex['status'] if ex else 'final'}; finalized payouts are immutable"
        return out

    @staticmethod
    async def _record_outcome(conn: asyncpg.Connection, batch_id, rows: list, errors: dict[int, str]) -> None:
        """Rejected rows keep their reason (the error CSV); applied rows are deleted."""
        if errors:
            await conn.execute(
                "UPDATE batch_rows b SET error = u.err FROM unnest($2::int[], $3::text[]) AS u(line_no, err) "
                "WHERE b.batch_id = $1 AND b.line_no = u.line_no",
                batch_id, list(errors), list(errors.values()),
            )
        done = [r["line_no"] for r in rows if r["line_no"] not in errors]
        if done:
            await conn.execute("DELETE FROM batch_rows WHERE batch_id = $1 AND line_no = ANY($2::int[])",
                               batch_id, done)
        await conn.execute(
            "UPDATE batches SET rows_processed = rows_processed + $2, rows_failed = rows_failed + $3 WHERE id = $1",
            batch_id, len(rows), len(errors),
        )
