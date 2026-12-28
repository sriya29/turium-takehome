"""The single money-movement path. Every balance change goes through Ledger:
P2P transfers (TransferService) and payout settlement (Settler).

Concurrency: accounts are locked with SELECT ... FOR UPDATE in one global,
deterministic order (id ascending). Two opposing transfers A->B and B->A both
lock A first, then B, so they serialize instead of deadlocking. Callers check
balances after taking the locks, so the check can't be stale, and the CHECK
constraint on accounts.balance_cents is an independent second guard.
"""

from collections import defaultdict
from typing import Iterable, NamedTuple

import asyncpg

from pulsepay.models import TransferType


class Movement(NamedTuple):
    type: TransferType
    from_account_id: str
    to_account_id: str
    amount_cents: int
    payout_id: int | None = None


class Ledger:
    async def lock_accounts(self, conn: asyncpg.Connection, ids: Iterable[str]) -> dict[str, asyncpg.Record]:
        rows = await conn.fetch(
            "SELECT id, type, tenant_id, balance_cents FROM accounts "
            "WHERE id = ANY($1::text[]) ORDER BY id FOR UPDATE",
            sorted(set(ids)),
        )
        return {r["id"]: r for r in rows}

    async def apply(self, conn: asyncpg.Connection, movements: list[Movement]) -> list[int]:
        """Record movements in `transfers` and apply them to balances. The
        caller must hold the account locks and have checked funds. Each
        account is updated once, with its summed delta."""
        if not movements:
            return []
        deltas: dict[str, int] = defaultdict(int)
        for m in movements:
            deltas[m.from_account_id] -= m.amount_cents
            deltas[m.to_account_id] += m.amount_cents
        await conn.execute(
            "UPDATE accounts SET balance_cents = balance_cents + d.delta "
            "FROM unnest($1::text[], $2::bigint[]) AS d(id, delta) WHERE accounts.id = d.id",
            list(deltas), list(deltas.values()),
        )
        rows = await conn.fetch(
            """
            INSERT INTO transfers (type, from_account_id, to_account_id, amount_cents, payout_id)
            SELECT t::transfer_type, f, d, a, p
              FROM unnest($1::text[], $2::text[], $3::text[], $4::bigint[], $5::bigint[]) AS u(t, f, d, a, p)
            RETURNING id
            """,
            [m.type.value for m in movements], [m.from_account_id for m in movements],
            [m.to_account_id for m in movements], [m.amount_cents for m in movements],
            [m.payout_id for m in movements],
        )
        return [r["id"] for r in rows]
