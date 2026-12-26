"""Idempotency-Key handling.

The record is inserted in the SAME transaction as the side effect:

* First caller inserts the key, performs the effect, stores the response,
  commits. Effect and record become visible atomically.
* A concurrent duplicate blocks on the primary-key insert until the first
  transaction finishes. If it committed, ON CONFLICT DO NOTHING fires and we
  read the stored response; if it rolled back (crash, error), our insert
  succeeds and we perform the effect ourselves. Either way: exactly once.
* Same key, different payload -> 409 Conflict.
"""

from typing import Awaitable, Callable

import asyncpg


class IdempotencyConflict(Exception):
    pass


Handler = Callable[[asyncpg.Connection], Awaitable[tuple[int, dict]]]


async def lookup(conn: asyncpg.Connection, scope: str, key: str, req_hash: str) -> tuple[int, dict] | None:
    """Cheap pre-check outside the main transaction (used before expensive work)."""
    row = await conn.fetchrow(
        "SELECT request_hash, response_code, response_body FROM idempotency_keys WHERE scope = $1 AND key = $2",
        scope, key,
    )
    if row is None or row["response_code"] is None:
        return None
    if row["request_hash"] != req_hash:
        raise IdempotencyConflict()
    return row["response_code"], row["response_body"]


async def run_idempotent(
    conn: asyncpg.Connection, scope: str, key: str, req_hash: str, handler: Handler
) -> tuple[int, dict, bool]:
    """Must be called inside a transaction. Returns (status, body, replayed)."""
    inserted = await conn.fetchval(
        "INSERT INTO idempotency_keys (scope, key, request_hash) VALUES ($1, $2, $3) "
        "ON CONFLICT DO NOTHING RETURNING true",
        scope, key, req_hash,
    )
    if not inserted:
        row = await conn.fetchrow(
            "SELECT request_hash, response_code, response_body FROM idempotency_keys WHERE scope = $1 AND key = $2",
            scope, key,
        )
        if row["request_hash"] != req_hash:
            raise IdempotencyConflict()
        return row["response_code"], row["response_body"], True

    status, body = await handler(conn)
    await conn.execute(
        "UPDATE idempotency_keys SET response_code = $3, response_body = $4 WHERE scope = $1 AND key = $2",
        scope, key, status, body,
    )
    return status, body, False
