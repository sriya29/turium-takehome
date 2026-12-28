"""P2P wallet transfers (POST /transfers)."""

import asyncpg

from pulsepay.domain import request_hash
from pulsepay.infra import with_pg_retry
from pulsepay.metrics import TRANSFERS
from pulsepay.models import AccountType, TransferType
from pulsepay.services.idempotency import IdempotencyStore, IdempotentResult
from pulsepay.services.ledger import Ledger, Movement


class TransferService:
    def __init__(self, pool: asyncpg.Pool, ledger: Ledger, idempotency: IdempotencyStore) -> None:
        self._pool = pool
        self._ledger = ledger
        self._idempotency = idempotency

    async def create(self, idempotency_key: str, from_id: str, to_id: str, amount: int) -> IdempotentResult:
        req_hash = request_hash("POST /transfers", from_id, to_id, amount)

        async def attempt() -> IdempotentResult:
            async with self._pool.acquire() as conn, conn.transaction():
                return await self._idempotency.run(
                    conn, idempotency_key, req_hash, lambda c: self._transfer(c, from_id, to_id, amount))

        result = await with_pg_retry(attempt)
        TRANSFERS.labels("replayed" if result.replayed else
                         str(result.status_code) if result.status_code == 201 else result.body.get("error", "error")).inc()
        return result

    async def _transfer(self, conn: asyncpg.Connection, from_id: str, to_id: str, amount: int) -> tuple[int, dict]:
        """Business rejections are returned (not raised) so they are stored
        with the Idempotency-Key and replayed identically on retry."""
        if from_id == to_id:
            return self._error(422, "same_account", "from and to accounts must differ")
        accounts = await self._ledger.lock_accounts(conn, [from_id, to_id])  # canonical UUID strings
        missing = [a for a in (from_id, to_id) if a not in accounts]
        if missing:
            return self._error(404, "account_not_found", f"unknown account(s): {', '.join(missing)}")
        not_wallets = [a for a in (from_id, to_id) if accounts[a]["type"] != AccountType.WALLET]
        if not_wallets:
            return self._error(422, "not_a_wallet", f"only wallet accounts can transfer: {', '.join(not_wallets)}")
        balance = accounts[from_id]["balance_cents"]
        if balance < amount:
            return self._error(422, "insufficient_funds", f"balance {balance} is less than amount {amount}")

        (transfer_id,) = await self._ledger.apply(conn, [Movement(TransferType.P2P, from_id, to_id, amount)])
        return 201, {
            "id": transfer_id,
            "type": TransferType.P2P.value,
            "from_account_id": from_id,
            "to_account_id": to_id,
            "amount_cents": amount,
            "from_balance_cents": balance - amount,
            "to_balance_cents": accounts[to_id]["balance_cents"] + amount,
        }

    @staticmethod
    def _error(status: int, code: str, message: str) -> tuple[int, dict]:
        return status, {"error": code, "message": message}
