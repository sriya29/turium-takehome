"""Settler: CREATED -> SETTLED / FAILED, moving the money.

Only batches whose rows are all processed are settled, so within one file the
newest row for an external_ref always wins, whatever the timing.

One transaction per chunk: lock the payouts, lock the accounts through the
Ledger (id order, the same as P2P transfers, so no deadlocks), check the
treasury, record a PAYOUT and a FEE transfer per settled payout, flip status,
bump version, write SETTLED/FAILED events. The status flip and the money
commit together, and a payout that is no longer CREATED is never selected
again, so it can't be paid twice.

The loop over chunks lives in the Temporal activity (workflows/activities.py).
"""

import logging
import time

import asyncpg

from pulsepay.config import settings
from pulsepay.domain import platform_fee
from pulsepay.metrics import CHUNK_SECONDS, PAYOUT_VOLUME, PAYOUTS_FINALIZED
from pulsepay.models import AccountType, PayoutStatus, TransferType
from pulsepay.services.ledger import Ledger, Movement
from pulsepay.services.outbox import WebhookOutbox
from pulsepay.telemetry import current_traceparent, tracer

logger = logging.getLogger("worker.settlement")
_tracer = tracer("pulsepay.settlement")


class Settler:
    def __init__(self, pool: asyncpg.Pool, ledger: Ledger, outbox: WebhookOutbox,
                 chunk_rows: int = settings.settle_chunk_rows) -> None:
        self._pool = pool
        self._ledger = ledger
        self._outbox = outbox
        self._chunk_rows = chunk_rows

    async def settle_chunk(self, batch_id, tenant_id: str) -> int:
        """Settle up to one chunk of the batch's CREATED payouts. Returns how many."""
        started = time.perf_counter()
        with _tracer.start_as_current_span("settle.chunk", attributes={"batch_id": str(batch_id)}) as span:
            n = await self._settle_chunk(batch_id, tenant_id)
            span.set_attribute("payouts", n)
        if n:
            CHUNK_SECONDS.labels("settle").observe(time.perf_counter() - started)
        return n

    async def _settle_chunk(self, batch_id, tenant_id: str) -> int:
        async with self._pool.acquire() as conn, conn.transaction():
            payouts = await conn.fetch(
                """
                SELECT id, external_ref, recipient_account_id, amount_cents, version
                  FROM payouts
                 WHERE batch_id = $1 AND status = 'CREATED'
                 ORDER BY id
                 LIMIT $2
                   FOR UPDATE SKIP LOCKED
                """,
                batch_id, self._chunk_rows,
            )
            if not payouts:
                return 0

            treasury_id, escrow_id = await self._funding_accounts(conn, tenant_id)
            accounts = await self._ledger.lock_accounts(
                conn, [p["recipient_account_id"] for p in payouts] + [treasury_id, escrow_id])
            movements, results = self._decide(payouts, accounts, treasury_id, escrow_id)

            await self._ledger.apply(conn, movements)
            updated = await conn.fetch(
                """
                UPDATE payouts p
                   SET status = u.status::payout_status, fee_cents = u.fee, failure_reason = u.reason,
                       version = p.version + 1, updated_at = now()
                  FROM unnest($1::uuid[], $2::text[], $3::bigint[], $4::text[]) AS u(id, status, fee, reason)
                 WHERE p.id = u.id AND p.status = 'CREATED'
                RETURNING p.id, p.external_ref, p.recipient_account_id, p.amount_cents, p.fee_cents,
                          p.status, p.failure_reason, p.version
                """,
                [r[0] for r in results], [r[1] for r in results], [r[2] for r in results], [r[3] for r in results],
            )
            if len(updated) != len(results):  # the rows are locked, so this can't happen; refuse to commit if it does
                raise RuntimeError("settlement invariant violated: payout changed under lock")
            await self._outbox.insert(conn, [WebhookOutbox.payout_event(tenant_id, dict(p)) for p in updated],
                                      trace_context=current_traceparent())

        settled = [r for r in results if r[1] == PayoutStatus.SETTLED]
        PAYOUTS_FINALIZED.labels(tenant_id, "SETTLED").inc(len(settled))
        PAYOUTS_FINALIZED.labels(tenant_id, "FAILED").inc(len(results) - len(settled))
        PAYOUT_VOLUME.labels(tenant_id).inc(sum(p["amount_cents"] for p, r in zip(payouts, results)
                                                if r[1] == PayoutStatus.SETTLED))
        return len(payouts)

    @staticmethod
    async def _funding_accounts(conn: asyncpg.Connection, tenant_id: str) -> tuple[str, str]:
        row = await conn.fetchrow(
            "SELECT (SELECT id FROM accounts WHERE tenant_id = $1 AND type = 'TREASURY') AS treasury, "
            "       (SELECT id FROM accounts WHERE type = 'ESCROW') AS escrow", tenant_id)
        return row["treasury"], row["escrow"]

    async def has_unsettled(self, batch_id) -> bool:
        return await self._pool.fetchval(
            "SELECT EXISTS (SELECT 1 FROM payouts WHERE batch_id = $1 AND status = 'CREATED')", batch_id)

    @staticmethod
    def _decide(payouts: list, accounts: dict, treasury_id: str, escrow_id: str) -> tuple[list[Movement], list[tuple]]:
        """Pure decision for one chunk: which payouts settle (and the money
        movements that pays them), which fail and why."""
        available = accounts[treasury_id]["balance_cents"]
        movements: list[Movement] = []
        results = []  # (payout_id, status, fee, failure_reason)
        for p in payouts:
            amount, rcp = p["amount_cents"], p["recipient_account_id"]
            acct = accounts.get(rcp)
            reason = None
            if acct is None:
                reason = "recipient_not_found"
            elif acct["type"] != AccountType.WALLET:
                reason = "recipient_not_a_wallet"
            elif available < amount:
                reason = "insufficient_funds"
            if reason:
                results.append((p["id"], PayoutStatus.FAILED.value, None, reason))
                continue
            fee = platform_fee(amount)
            available -= amount
            movements.append(Movement(TransferType.PAYOUT, treasury_id, rcp, amount - fee, p["id"]))
            if fee:
                movements.append(Movement(TransferType.FEE, treasury_id, escrow_id, fee, p["id"]))
            results.append((p["id"], PayoutStatus.SETTLED.value, fee, None))
        return movements, results

    async def complete(self, batch_id) -> bool:
        """SETTLING -> COMPLETED once no payout of the batch is CREATED. True if the batch is COMPLETED."""
        status = await self._pool.fetchval(
            """
            WITH done AS (
                UPDATE batches b SET status = 'COMPLETED'
                 WHERE b.id = $1 AND b.status = 'SETTLING'
                   AND NOT EXISTS (SELECT 1 FROM payouts p WHERE p.batch_id = b.id AND p.status = 'CREATED')
                RETURNING status)
            SELECT COALESCE((SELECT status::text FROM done), (SELECT status::text FROM batches WHERE id = $1))
            """,
            batch_id,
        )
        return status == "COMPLETED"
