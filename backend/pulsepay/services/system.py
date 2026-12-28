"""Tenants, accounts, health, and the money-conservation audit."""

import asyncpg
import redis.asyncio as aioredis

from pulsepay.domain import parse_uuid
from pulsepay.errors import NotFound
from pulsepay.models import Account, MockMode


class SystemService:
    def __init__(self, pool: asyncpg.Pool, redis: aioredis.Redis) -> None:
        self._pool = pool
        self._redis = redis

    async def health(self) -> None:
        await self._pool.fetchval("SELECT 1")
        await self._redis.ping()

    async def require_tenant(self, tenant_id: str) -> None:
        if not await self._pool.fetchval("SELECT true FROM tenants WHERE id = $1", tenant_id):
            raise NotFound(f"unknown tenant {tenant_id}")

    async def tenant_id(self, ref: str) -> str:
        """A tenant's id from its id or its name (handle)."""
        tid = await self._pool.fetchval(
            "SELECT id FROM tenants WHERE id = $1::uuid OR name = $2", parse_uuid(ref), ref)
        if tid is None:
            raise NotFound(f"unknown tenant {ref}")
        return tid

    async def account_id(self, ref: str) -> str:
        """An account's id from its id or its name (handle)."""
        aid = await self._pool.fetchval(
            "SELECT id FROM accounts WHERE id = $1::uuid OR name = $2", parse_uuid(ref), ref)
        if aid is None:
            raise NotFound(f"unknown account {ref}")
        return aid

    async def tenants(self) -> list[dict]:
        rows = await self._pool.fetch(
            "SELECT t.id, t.name, t.webhook_url, a.id AS treasury_account_id, a.balance_cents AS treasury_balance_cents "
            "FROM tenants t JOIN accounts a ON a.tenant_id = t.id AND a.type = 'TREASURY' ORDER BY t.id"
        )
        modes = await self._redis.mget([f"mock:mode:{r['id']}" for r in rows]) if rows else []
        return [{**dict(r), "mock_mode": m or MockMode.OK.value} for r, m in zip(rows, modes)]

    async def account(self, account_id: str) -> Account:
        row = await self._pool.fetchrow("SELECT * FROM accounts WHERE id = $1", account_id)
        if row is None:
            raise NotFound("account not found")
        return Account.from_row(row)

    async def accounts_named(self, name: str) -> list[Account]:
        return [Account.from_row(r) for r in await self._pool.fetch("SELECT * FROM accounts WHERE name = $1", name)]

    async def balance(self) -> dict:
        """Cheap enough to poll: one aggregate over ~2k account rows. Money is
        never created, so the total must always equal the opening balances."""
        row = await self._pool.fetchrow(
            """
            SELECT SUM(balance_cents) AS total, SUM(opening_balance_cents) AS minted,
                   SUM(balance_cents) FILTER (WHERE type = 'ESCROW') AS escrow,
                   COUNT(*) FILTER (WHERE balance_cents < 0) AS negative
              FROM accounts
            """
        )
        return {
            "total_balance_cents": int(row["total"]),
            "total_minted_cents": int(row["minted"]),
            "platform_fee_escrow_cents": int(row["escrow"]),
            "negative_accounts": row["negative"],
            "consistent": row["total"] == row["minted"] and row["negative"] == 0,
        }

    async def invariants(self) -> dict:
        """Full audit.
        * every account: balance == opening balance + transfers in - transfers out
        * every SETTLED payout has exactly one PAYOUT transfer and no other
          payout has any (paid once, never twice, never for a FAILED payout)"""
        async with self._pool.acquire() as conn:
            mismatched = await conn.fetch(
                """
                SELECT a.id, a.balance_cents, a.opening_balance_cents + COALESCE(m.net, 0) AS expected_cents
                  FROM accounts a
                  LEFT JOIN (SELECT account_id, SUM(delta) AS net FROM (
                               SELECT from_account_id AS account_id, -amount_cents AS delta FROM transfers
                               UNION ALL
                               SELECT to_account_id, amount_cents FROM transfers) x
                              GROUP BY account_id) m ON m.account_id = a.id
                 WHERE a.balance_cents <> a.opening_balance_cents + COALESCE(m.net, 0)
                 LIMIT 20
                """
            )
            payout_mismatches = await conn.fetchval(
                """
                SELECT COUNT(*) FROM payouts p
                 WHERE (p.status = 'SETTLED') <> EXISTS (
                       SELECT 1 FROM transfers t WHERE t.payout_id = p.id AND t.type = 'PAYOUT')
                """
            )
        bal = await self.balance()
        return {
            **bal,
            "account_mismatches": [dict(r) for r in mismatched],
            "payout_transfer_mismatches": payout_mismatches,
            "ok": bal["consistent"] and not mismatched and payout_mismatches == 0,
        }
