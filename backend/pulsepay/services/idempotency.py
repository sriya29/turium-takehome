"""Idempotency-Key handling.

The record is inserted in the SAME transaction as the side effect:

* The first caller inserts the key, performs the effect, stores the response
  and commits. Effect and record become visible atomically.
* A concurrent duplicate blocks on the primary-key insert until the first
  transaction finishes. If it committed, ON CONFLICT DO NOTHING fires and the
  stored response is replayed; if it rolled back (crash, error), the insert
  succeeds and this caller performs the effect itself. Either way: exactly once.
* Same key, different payload -> 409 Conflict. The hash covers method +
  path + payload, so the same key reused on another endpoint is a conflict too.
"""

from dataclasses import dataclass
from typing import Awaitable, Callable

import asyncpg

from pulsepay.errors import Conflict

Handler = Callable[[asyncpg.Connection], Awaitable[tuple[int, dict]]]


class IdempotencyConflict(Conflict):
    def __init__(self) -> None:
        super().__init__("Idempotency-Key was already used with a different request")


@dataclass(frozen=True)
class IdempotentResult:
    status_code: int
    body: dict
    replayed: bool = False


class IdempotencyStore:
    _SELECT = "SELECT request_hash, response_code, response_body FROM idempotency_keys WHERE key = $1"

    async def lookup(self, conn: asyncpg.Connection, key: str, req_hash: str) -> IdempotentResult | None:
        """Cheap pre-check outside the main transaction (used before expensive work)."""
        row = await conn.fetchrow(self._SELECT, key)
        if row is None or row["response_code"] is None:
            return None
        if row["request_hash"] != req_hash:
            raise IdempotencyConflict()
        return IdempotentResult(row["response_code"], row["response_body"], replayed=True)

    async def run(self, conn: asyncpg.Connection, key: str, req_hash: str, handler: Handler) -> IdempotentResult:
        """Must be called inside a transaction."""
        inserted = await conn.fetchval(
            "INSERT INTO idempotency_keys (key, request_hash) VALUES ($1, $2) ON CONFLICT DO NOTHING RETURNING true",
            key, req_hash,
        )
        if not inserted:
            row = await conn.fetchrow(self._SELECT, key)
            if row["request_hash"] != req_hash:
                raise IdempotencyConflict()
            return IdempotentResult(row["response_code"], row["response_body"], replayed=True)

        status, body = await handler(conn)
        await conn.execute(
            "UPDATE idempotency_keys SET response_code = $2, response_body = $3 WHERE key = $1", key, status, body)
        return IdempotentResult(status, body)
