"""BatchIngestor: the uploaded file -> payouts in state CREATED.

One transaction per chunk:
  1. lock the batch row and read its checkpoint (file_offset, file_line)
  2. read the next N lines of the file from there; parse + validate, dedupe
     within the chunk, upsert payouts (newest updated_at wins; payouts that
     already moved money are immutable)
  3. record rejected lines in failed_batch_rows, write CREATED webhook events
     (outbox), advance the checkpoint and the counters
Commit, or roll back everything. If the worker dies mid-chunk, the
checkpoint rolls back with the chunk's effects and the retried activity
reads the same lines again: a line is either ahead of the checkpoint or its
effects exist, never both. The row lock also serializes a retried attempt
behind an older one that has not died yet.

The loop over chunks lives in the Temporal activity (workflows/activities.py).
"""

import logging
import time

import asyncpg

from pulsepay.config import settings
from pulsepay.domain import RowError, dedupe_latest, validate_line
from pulsepay.metrics import BATCH_ROWS, CHUNK_SECONDS
from pulsepay.models import RowFailure
from pulsepay.services.outbox import WebhookOutbox
from pulsepay.telemetry import current_traceparent, tracer
from pulsepay.uploads import UploadStore

logger = logging.getLogger("worker.ingest")

Failure = tuple[RowFailure, str, str | None]  # reason, detail, external_ref
_tracer = tracer("pulsepay.ingest")


class BatchIngestor:
    def __init__(self, pool: asyncpg.Pool, outbox: WebhookOutbox, uploads: UploadStore,
                 chunk_rows: int = settings.ingest_chunk_rows) -> None:
        self._pool = pool
        self._outbox = outbox
        self._uploads = uploads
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
            pos = await conn.fetchrow(
                "SELECT file_offset, file_line FROM batches WHERE id = $1 AND status = 'PROCESSING' FOR UPDATE",
                batch_id)
            if pos is None:
                return False
            rows, offset, line = self._uploads.read(batch_id, pos["file_offset"], pos["file_line"], self._chunk_rows)
            if not rows:
                await conn.execute("UPDATE batches SET status = 'SETTLING', finished_at = now() WHERE id = $1",
                                   batch_id)
                return False

            errors: dict[int, Failure] = {}
            valid = []
            for line_no, raw in rows:
                try:
                    valid.append(validate_line(line_no, raw))
                except RowError as e:
                    errors[line_no] = (RowFailure.INVALID, str(e), None)

            winners, losers = dedupe_latest(valid)
            for row in losers:
                errors[row.line_no] = (RowFailure.DUPLICATE, "a newer row for this external_ref is in the same file",
                                       row.external_ref)
            winners.sort(key=lambda r: r.line_no)

            applied = await self._upsert(conn, tenant_id, batch_id, winners)
            applied_refs = {r["external_ref"] for r in applied}
            errors.update(await self._explain_skipped(
                conn, tenant_id, [w for w in winners if w.external_ref not in applied_refs]))

            await self._outbox.insert(
                conn, [WebhookOutbox.payout_event(tenant_id, dict(r)) for r in applied if r["inserted"]],
                trace_context=current_traceparent())
            await self._record_outcome(conn, batch_id, rows, errors, offset, line)
        span.set_attribute("rows", len(rows))
        span.set_attribute("rows_failed", len(errors))
        BATCH_ROWS.labels(tenant_id, "applied").inc(len(rows) - len(errors))
        for reason in RowFailure:
            if n := sum(1 for e in errors.values() if e[0] is reason):
                BATCH_ROWS.labels(tenant_id, reason.value.lower()).inc(n)
        return True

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
              FROM unnest($3::text[], $4::uuid[], $5::bigint[], $6::timestamptz[]) AS u(ref, rcp, amt, ts)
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
    async def _explain_skipped(conn: asyncpg.Connection, tenant_id: str, skipped: list) -> dict[int, Failure]:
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
                out[w.line_no] = (RowFailure.STALE,
                                  f"existing payout has updated_at {ex['source_updated_at'].isoformat()}",
                                  w.external_ref)
            else:
                out[w.line_no] = (RowFailure.FINALIZED, f"payout already {ex['status'] if ex else 'final'}",
                                  w.external_ref)
        return out

    @staticmethod
    async def _record_outcome(conn: asyncpg.Connection, batch_id, rows: list, errors: dict[int, Failure],
                              offset: int, line: int) -> None:
        """Rejected lines go to failed_batch_rows (the error CSV); the
        checkpoint moves past the chunk."""
        if errors:
            raw = dict(rows)
            lines = sorted(errors)
            await conn.execute(
                "INSERT INTO failed_batch_rows (batch_id, line_no, reason, error, external_ref, raw) "
                "SELECT $1, * FROM unnest($2::int[], $3::row_failure[], $4::text[], $5::text[], $6::text[])",
                batch_id, lines, [errors[n][0].value for n in lines], [errors[n][1] for n in lines],
                [errors[n][2] for n in lines], [raw[n] for n in lines],
            )
        await conn.execute(
            "UPDATE batches SET rows_processed = rows_processed + $2, rows_failed = rows_failed + $3, "
            "file_offset = $4, file_line = $5 WHERE id = $1",
            batch_id, len(rows), len(errors), offset, line,
        )
