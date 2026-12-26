"""Wallet-to-wallet transfers.

Concurrency strategy: pessimistic row locks taken in a global, deterministic
order (account id ascending). Two opposing transfers A->B and B->A both lock
A first, then B, so they serialize instead of deadlocking. The balance check
happens after the lock, so it can never be stale; the CHECK constraint on
accounts.balance_cents is a second, independent guard.
"""

import uuid

import asyncpg

from pulsepay.domain import PLATFORM_FEE_ESCROW, request_hash
from pulsepay.idempotency import run_idempotent
from pulsepay.infra import with_pg_retry


def _error(status: int, code: str, message: str) -> tuple[int, dict]:
    return status, {"error": code, "message": message}


async def _do_transfer(conn: asyncpg.Connection, from_id: str, to_id: str, amount: int) -> tuple[int, dict]:
    if from_id == to_id:
        return _error(422, "same_account", "from and to accounts must differ")
    if PLATFORM_FEE_ESCROW in (from_id, to_id):
        return _error(422, "escrow_locked", "the platform fee escrow cannot be used for transfers")

    rows = await conn.fetch(
        "SELECT id, balance_cents FROM accounts WHERE id = ANY($1::text[]) ORDER BY id FOR UPDATE",
        [from_id, to_id],
    )
    balances = {r["id"]: r["balance_cents"] for r in rows}
    missing = [a for a in (from_id, to_id) if a not in balances]
    if missing:
        return _error(404, "account_not_found", f"unknown account(s): {', '.join(missing)}")
    if balances[from_id] < amount:
        return _error(422, "insufficient_funds",
                      f"balance {balances[from_id]} is less than amount {amount}")

    transfer_id = uuid.uuid4()
    await conn.execute(
        "UPDATE accounts SET balance_cents = balance_cents + d.delta "
        "FROM unnest($1::text[], $2::bigint[]) AS d(id, delta) WHERE accounts.id = d.id",
        [from_id, to_id], [-amount, amount],
    )
    await conn.execute(
        "INSERT INTO transfers (id, from_account_id, to_account_id, amount_cents) VALUES ($1, $2, $3, $4)",
        transfer_id, from_id, to_id, amount,
    )
    await conn.executemany(
        "INSERT INTO ledger_entries (txn_ref, account_id, delta_cents, kind) VALUES ($1, $2, $3, 'transfer')",
        [(f"transfer:{transfer_id}", from_id, -amount), (f"transfer:{transfer_id}", to_id, amount)],
    )
    return 201, {
        "id": str(transfer_id),
        "from_account_id": from_id,
        "to_account_id": to_id,
        "amount_cents": amount,
        "from_balance_cents": balances[from_id] - amount,
        "to_balance_cents": balances[to_id] + amount,
        "status": "SETTLED",
    }


async def create_transfer(
    pool: asyncpg.Pool, idempotency_key: str, from_id: str, to_id: str, amount: int
) -> tuple[int, dict, bool]:
    req_hash = request_hash("transfer", from_id, to_id, amount)

    async def attempt() -> tuple[int, dict, bool]:
        async with pool.acquire() as conn, conn.transaction():
            return await run_idempotent(
                conn, "transfers", idempotency_key, req_hash,
                lambda c: _do_transfer(c, from_id, to_id, amount),
            )

    return await with_pg_retry(attempt)
