"""Background worker: CSV ingestion and payout settlement.

Two independent loops, each built from small transactions that are atomic
and idempotent, so a kill -9 at any instant is safe.

INGEST (staging rows -> payouts in state CREATED)
    One transaction per chunk:
      1. re-assert our lease on the batch (fencing; a worker whose lease was
         taken over cannot commit)
      2. DELETE ... RETURNING the next N staged rows
      3. validate, dedupe, upsert payouts (last-writer-wins on updated_at)
      4. write row errors, CREATED webhook events (outbox), progress counters
    Commit, or roll back everything, so a crash means the staged rows are
    still there and the chunk is simply redone. Nothing is applied twice:
    a row exists either in staging or in its effects, never both.

SETTLE (CREATED -> SETTLED / FAILED, moving money)
    Starts on a batch only once it has finished ingesting, so within one file
    the newest row for an external_ref always wins, whatever the timing.
    One transaction per chunk of that batch's CREATED payouts:
      1. SELECT ... FOR UPDATE SKIP LOCKED the payouts
      2. lock treasury, escrow and recipient accounts in id order (the same
         global order transfers use, so no deadlocks)
      3. apply debits/credits/fees, write ledger entries, flip status, bump
         version, write SETTLED/FAILED events, update batch counters
    The status flip and the money movement commit together; a payout that
    is no longer CREATED is never selected again, so it can't be paid twice.
"""

import asyncio
import os
import signal
import time
from collections import defaultdict

import asyncpg

from pulsepay.config import settings
from pulsepay.domain import PLATFORM_FEE_ESCROW, RowError, dedupe_latest, platform_fee, validate_row
from pulsepay.events import insert_events, payout_event
from pulsepay.infra import create_pool, log, setup_logging, with_pg_retry

logger = setup_logging("worker")

# Stable across container restarts (Docker keeps the hostname), so a restarted
# worker can immediately resume the batch it was holding instead of waiting
# for its own old lease to expire.
WORKER_ID = os.environ.get("HOSTNAME", "worker") + ":" + os.environ.get("WORKER_SLOT", "0")

ERROR_COLUMNS = ["batch_id", "line_no", "error_type", "error",
                 "external_ref", "recipient_account_id", "amount_cents", "updated_at"]


class LeaseLost(Exception):
    pass


# =================================================================== ingest

async def claim_batch(pool: asyncpg.Pool) -> asyncpg.Record | None:
    return await pool.fetchrow(
        """
        UPDATE payout_batches
           SET status = 'INGESTING',
               lease_owner = $1,
               lease_expires_at = now() + make_interval(secs => $2),
               ingest_started_at = COALESCE(ingest_started_at, now())
         WHERE id = (
               SELECT id FROM payout_batches
                WHERE status IN ('QUEUED', 'INGESTING')
                  AND (lease_expires_at IS NULL OR lease_expires_at < now() OR lease_owner = $1)
                ORDER BY created_at
                LIMIT 1
                FOR UPDATE SKIP LOCKED)
        RETURNING id, tenant_id
        """,
        WORKER_ID, float(settings.batch_lease_seconds),
    )


async def ingest_chunk(pool: asyncpg.Pool, batch_id, tenant_id: str) -> bool:
    """Process one chunk. Returns False when the batch has no staged rows left."""
    async with pool.acquire() as conn, conn.transaction():
        still_ours = await conn.fetchval(
            "UPDATE payout_batches SET lease_expires_at = now() + make_interval(secs => $3) "
            "WHERE id = $1 AND lease_owner = $2 AND status = 'INGESTING' RETURNING true",
            batch_id, WORKER_ID, float(settings.batch_lease_seconds),
        )
        if not still_ours:
            raise LeaseLost(str(batch_id))

        staged = await conn.fetch(
            """
            DELETE FROM batch_staging
             WHERE batch_id = $1 AND line_no IN (
                   SELECT line_no FROM batch_staging WHERE batch_id = $1 ORDER BY line_no LIMIT $2)
            RETURNING line_no, external_ref, recipient_account_id, amount_cents, updated_at, col_count
            """,
            batch_id, settings.ingest_chunk_rows,
        )
        if not staged:
            await conn.execute(
                "UPDATE payout_batches SET status = 'SETTLING', ingest_finished_at = now(), "
                "lease_owner = NULL, lease_expires_at = NULL WHERE id = $1",
                batch_id,
            )
            return False

        staged = sorted(staged, key=lambda r: r["line_no"])
        raw_by_line = {r["line_no"]: r for r in staged}
        errors: list[tuple] = []

        def add_error(line_no: int, kind: str, message: str) -> None:
            r = raw_by_line[line_no]
            errors.append((batch_id, line_no, kind, message, r["external_ref"],
                           r["recipient_account_id"], r["amount_cents"], r["updated_at"]))

        valid = []
        for r in staged:
            try:
                valid.append(validate_row(r["line_no"], r["col_count"], r["external_ref"],
                                          r["recipient_account_id"], r["amount_cents"], r["updated_at"]))
            except RowError as e:
                add_error(r["line_no"], "invalid", str(e))
        invalid_count = len(errors)

        winners, losers = dedupe_latest(valid)
        for row in losers:
            add_error(row.line_no, "skipped", "superseded by a newer row for the same external_ref in this file")
        winners.sort(key=lambda r: r.line_no)

        applied = []
        if winners:
            # Last-writer-wins on the CSV's updated_at, and only while the
            # payout is still CREATED: money that has moved is never rewritten.
            # prev_batch: which batch owned an updated payout before (CTEs
            # share one snapshot, so `prev` sees the pre-upsert rows).
            applied = await conn.fetch(
                """
                WITH prev AS (
                    SELECT external_ref, batch_id FROM payouts
                     WHERE tenant_id = $1 AND external_ref = ANY($3::text[])
                ), up AS (
                    INSERT INTO payouts (tenant_id, external_ref, recipient_account_id, amount_cents,
                                         status, source_updated_at, batch_id)
                    SELECT $1, u.ref, u.rcp, u.amt, 'CREATED', u.ts, $2
                      FROM unnest($3::text[], $4::text[], $5::bigint[], $6::timestamptz[]) AS u(ref, rcp, amt, ts)
                    ON CONFLICT (tenant_id, external_ref) DO UPDATE
                       SET recipient_account_id = EXCLUDED.recipient_account_id,
                           amount_cents = EXCLUDED.amount_cents,
                           source_updated_at = EXCLUDED.source_updated_at,
                           batch_id = EXCLUDED.batch_id,
                           modified_at = now()
                     WHERE payouts.status = 'CREATED'
                       AND payouts.source_updated_at < EXCLUDED.source_updated_at
                    RETURNING id, external_ref, recipient_account_id, amount_cents, status, version,
                              (xmax = 0) AS inserted
                )
                SELECT up.*, prev.batch_id AS prev_batch
                  FROM up LEFT JOIN prev ON prev.external_ref = up.external_ref
                """,
                tenant_id, batch_id,
                [w.external_ref for w in winners], [w.recipient_account_id for w in winners],
                [w.amount_cents for w in winners], [w.updated_at for w in winners],
            )

        applied_refs = {r["external_ref"] for r in applied}
        not_applied = [w for w in winners if w.external_ref not in applied_refs]
        if not_applied:
            existing = {
                r["external_ref"]: r for r in await conn.fetch(
                    "SELECT external_ref, status, source_updated_at FROM payouts "
                    "WHERE tenant_id = $1 AND external_ref = ANY($2::text[])",
                    tenant_id, [w.external_ref for w in not_applied],
                )
            }
            for w in not_applied:
                ex = existing.get(w.external_ref)
                if ex is not None and w.updated_at <= ex["source_updated_at"]:
                    msg = f"stale: existing payout has updated_at {ex['source_updated_at'].isoformat()}"
                elif ex is not None:
                    msg = f"payout already {ex['status']}; finalized payouts are immutable"
                else:
                    msg = "not applied"
                add_error(w.line_no, "skipped", msg)

        inserted = [dict(r) for r in applied if r["inserted"]]
        await insert_events(conn, [payout_event(tenant_id, p) for p in inserted])

        # Payouts taken over from an earlier batch: credit the move to both
        # sides so each batch's settled + failed still reconciles.
        moved: dict = defaultdict(int)
        for r in applied:
            if not r["inserted"] and r["prev_batch"] is not None and r["prev_batch"] != batch_id:
                moved[r["prev_batch"]] += 1
        for prev_batch in sorted(moved, key=str):
            await conn.execute(
                "UPDATE payout_batches SET payouts_moved_out = payouts_moved_out + $2 WHERE id = $1",
                prev_batch, moved[prev_batch])

        if errors:
            await conn.copy_records_to_table("batch_row_errors", records=errors, columns=ERROR_COLUMNS)

        await conn.execute(
            """
            UPDATE payout_batches
               SET rows_processed = rows_processed + $2,
                   rows_invalid = rows_invalid + $3,
                   rows_skipped = rows_skipped + $4,
                   payouts_created = payouts_created + $5,
                   payouts_updated = payouts_updated + $6,
                   payouts_adopted = payouts_adopted + $7
             WHERE id = $1
            """,
            batch_id, len(staged), invalid_count, len(errors) - invalid_count,
            len(inserted), len(applied) - len(inserted), sum(moved.values()),
        )
    return True


async def ingest_loop(pool: asyncpg.Pool, stop: asyncio.Event) -> None:
    while not stop.is_set():
        try:
            batch = await claim_batch(pool)
            if batch is None:
                await asyncio.sleep(settings.worker_poll_seconds)
                continue
            log(logger, "batch claimed", batch_id=str(batch["id"]), worker=WORKER_ID)
            started, chunks = time.monotonic(), 0
            while not stop.is_set():
                more = await with_pg_retry(lambda: ingest_chunk(pool, batch["id"], batch["tenant_id"]))
                if not more:
                    log(logger, "batch ingested", batch_id=str(batch["id"]), chunks=chunks,
                        seconds=round(time.monotonic() - started, 2))
                    break
                chunks += 1
                if settings.ingest_chunk_delay_seconds:
                    await asyncio.sleep(settings.ingest_chunk_delay_seconds)
        except LeaseLost as e:
            log(logger, "lease lost; another worker owns the batch", batch_id=str(e))
        except Exception:
            logger.exception("ingest loop error")
            await asyncio.sleep(1)


# =================================================================== settle

async def settle_chunk(pool: asyncpg.Pool, tenant_id: str, treasury_id: str) -> int:
    async with pool.acquire() as conn, conn.transaction():
        # Only batches that have finished ingesting are settled (oldest
        # first). Settling while a file is still being ingested would let an
        # older row for an external_ref pay out before a newer row further
        # down the same file is reached; this way the newest row always wins
        # within a file, whatever the timing.
        payouts = await conn.fetch(
            """
            SELECT id, external_ref, recipient_account_id, amount_cents, batch_id, version
              FROM payouts
             WHERE status = 'CREATED' AND batch_id = (
                   SELECT b.id FROM payout_batches b
                    WHERE b.tenant_id = $1 AND b.status = 'SETTLING'
                      AND EXISTS (SELECT 1 FROM payouts x WHERE x.batch_id = b.id AND x.status = 'CREATED')
                    ORDER BY b.created_at
                    LIMIT 1)
             ORDER BY id
             LIMIT $2
               FOR UPDATE SKIP LOCKED
            """,
            tenant_id, settings.settle_chunk_rows,
        )
        if not payouts:
            return 0

        lock_ids = sorted({p["recipient_account_id"] for p in payouts} | {treasury_id, PLATFORM_FEE_ESCROW})
        accounts = {
            r["id"]: r for r in await conn.fetch(
                "SELECT id, kind, balance_cents FROM accounts WHERE id = ANY($1::text[]) ORDER BY id FOR UPDATE",
                lock_ids,
            )
        }
        treasury_balance = accounts[treasury_id]["balance_cents"]

        deltas: dict[str, int] = defaultdict(int)
        fees_total = 0
        results = []  # (id, status, fee, reason)
        batch_stats: dict = defaultdict(lambda: [0, 0, 0])  # batch_id -> [settled, failed, volume]
        for p in payouts:
            amount, rcp = p["amount_cents"], p["recipient_account_id"]
            reason = None
            acct = accounts.get(rcp)
            if acct is None:
                reason = "recipient_not_found"
            elif acct["kind"] != "wallet":
                reason = "recipient_not_a_wallet"
            elif treasury_balance < amount:
                reason = "insufficient_funds"

            if reason:
                results.append((p["id"], "FAILED", None, reason))
                batch_stats[p["batch_id"]][1] += 1
                continue
            fee = platform_fee(amount)
            treasury_balance -= amount
            deltas[treasury_id] -= amount
            deltas[rcp] += amount - fee
            fees_total += fee
            results.append((p["id"], "SETTLED", fee, None))
            stats = batch_stats[p["batch_id"]]
            stats[0] += 1
            stats[2] += amount

        if fees_total:
            deltas[PLATFORM_FEE_ESCROW] += fees_total
        if deltas:
            ids, amounts = list(deltas), list(deltas.values())
            await conn.execute(
                "UPDATE accounts SET balance_cents = balance_cents + d.delta "
                "FROM unnest($1::text[], $2::bigint[]) AS d(id, delta) WHERE accounts.id = d.id",
                ids, amounts,
            )
            txn_ref = f"settle:{tenant_id}:{payouts[0]['id']}-{payouts[-1]['id']}"
            await conn.executemany(
                "INSERT INTO ledger_entries (txn_ref, account_id, delta_cents, kind) VALUES ($1, $2, $3, $4)",
                [(txn_ref, a, d, "payout_fee" if a == PLATFORM_FEE_ESCROW else "payout") for a, d in deltas.items()],
            )

        updated = await conn.fetch(
            """
            UPDATE payouts p
               SET status = u.status, fee_cents = u.fee, failure_reason = u.reason,
                   finalized_at = now(), modified_at = now(), version = p.version + 1
              FROM unnest($1::bigint[], $2::text[], $3::bigint[], $4::text[]) AS u(id, status, fee, reason)
             WHERE p.id = u.id AND p.status = 'CREATED'
            RETURNING p.id, p.external_ref, p.recipient_account_id, p.amount_cents, p.fee_cents,
                      p.status, p.failure_reason, p.version
            """,
            [r[0] for r in results], [r[1] for r in results], [r[2] for r in results], [r[3] for r in results],
        )
        if len(updated) != len(results):  # rows are locked, so this cannot happen; refuse to commit if it does
            raise RuntimeError("settlement invariant violated: payout changed under lock")
        await insert_events(conn, [payout_event(tenant_id, dict(p)) for p in updated])

        # Hourly analytics rollup, sorted so concurrent writers lock rows in the same order.
        rollup: dict[str, list[int]] = defaultdict(lambda: [0, 0, 0])  # recipient -> [settled, volume, failed]
        for p, (_, status, _, _) in zip(payouts, results):
            agg = rollup[p["recipient_account_id"]]
            if status == "SETTLED":
                agg[0] += 1
                agg[1] += p["amount_cents"]
            else:
                agg[2] += 1
        rcps = sorted(rollup)
        await conn.execute(
            """
            INSERT INTO payout_stats_hourly AS s
                   (tenant_id, hour, recipient_account_id, settled_count, settled_volume_cents, failed_count)
            SELECT $1, date_trunc('hour', now()), u.rcp, u.sc, u.sv, u.fc
              FROM unnest($2::text[], $3::bigint[], $4::bigint[], $5::bigint[]) AS u(rcp, sc, sv, fc)
            ON CONFLICT (tenant_id, hour, recipient_account_id) DO UPDATE
               SET settled_count = s.settled_count + EXCLUDED.settled_count,
                   settled_volume_cents = s.settled_volume_cents + EXCLUDED.settled_volume_cents,
                   failed_count = s.failed_count + EXCLUDED.failed_count
            """,
            tenant_id, rcps, [rollup[r][0] for r in rcps], [rollup[r][1] for r in rcps], [rollup[r][2] for r in rcps],
        )

        for b_id, (settled, failed, volume) in batch_stats.items():
            await conn.execute(
                "UPDATE payout_batches SET settled_count = settled_count + $2, failed_count = failed_count + $3, "
                "settled_volume_cents = settled_volume_cents + $4 WHERE id = $1",
                b_id, settled, failed, volume,
            )
        return len(payouts)


async def complete_batches(pool: asyncpg.Pool) -> None:
    await pool.execute(
        """
        UPDATE payout_batches b SET status = 'COMPLETED', completed_at = now()
         WHERE b.status = 'SETTLING'
           AND NOT EXISTS (SELECT 1 FROM payouts p WHERE p.batch_id = b.id AND p.status = 'CREATED')
        """
    )


async def settle_loop(pool: asyncpg.Pool, stop: asyncio.Event) -> None:
    while not stop.is_set():
        try:
            tenants = await pool.fetch("SELECT id, treasury_account_id FROM tenants ORDER BY id")
            did_work = False
            # Round-robin one chunk per tenant so a huge batch for one tenant
            # cannot starve settlement for the others.
            for t in tenants:
                n = await with_pg_retry(lambda: settle_chunk(pool, t["id"], t["treasury_account_id"]))
                did_work = did_work or n > 0
            await complete_batches(pool)
            if not did_work:
                await asyncio.sleep(settings.worker_poll_seconds)
        except Exception:
            logger.exception("settle loop error")
            await asyncio.sleep(1)


# ===================================================================== main

async def main() -> None:
    pool = await create_pool()
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, stop.set)
    log(logger, "worker started", worker=WORKER_ID)
    await asyncio.gather(ingest_loop(pool, stop), settle_loop(pool, stop))
    await pool.close()


if __name__ == "__main__":
    asyncio.run(main())
