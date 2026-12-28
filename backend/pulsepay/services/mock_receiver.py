"""The built-in mock webhook receiver (POST /mock-webhook/:tenantId).

Plays the part of a tenant's endpoint: can be told to fail (500) or be slow
(10s), verifies the signature, and applies events by payout version with a
compare-and-set, ignoring stale ones (what real tenants should do).
"""

import asyncio
import json
import time

import asyncpg
import redis.asyncio as aioredis

from pulsepay.domain import verify_webhook
from pulsepay.models import MockMode

DELAY_SECONDS = 10

# Compare-and-set on the payout version: only apply strictly newer versions.
# Hashes are bucketed 1000 fields per key so Redis stores them as compact
# listpacks (~15 B/entry) and 500k+ payouts fit easily in 128 MB.
_APPLY = """
local cur = redis.call('HGET', KEYS[1], ARGV[1])
if cur and tonumber(cur) >= tonumber(ARGV[2]) then return 0 end
redis.call('HSET', KEYS[1], ARGV[1], ARGV[2])
redis.call('EXPIRE', KEYS[1], 86400)
return 1
"""


class MockReceiver:
    def __init__(self, pool: asyncpg.Pool, redis: aioredis.Redis) -> None:
        self._pool = pool
        self._redis = redis
        self._secrets: dict[str, str | None] = {}

    async def set_mode(self, tenant_id: str, mode: MockMode) -> None:
        await self._redis.set(f"mock:mode:{tenant_id}", mode.value)

    async def receive(self, tenant_id: str, signature: str, body: bytes) -> tuple[int, dict]:
        stats_key = f"mock:stats:{tenant_id}"
        mode = await self._redis.get(f"mock:mode:{tenant_id}") or MockMode.OK.value
        if mode == MockMode.ERROR:
            await self._redis.hincrby(stats_key, "returned_500", 1)
            return 500, {"error": "mock endpoint configured to fail"}
        if mode == MockMode.DELAY:
            await asyncio.sleep(DELAY_SECONDS)

        secret = await self._secret(tenant_id)
        if not secret or not verify_webhook(secret, signature, body, int(time.time())):
            await self._redis.hincrby(stats_key, "bad_signature", 1)
            return 401, {"error": "invalid signature"}

        data = json.loads(body).get("data", {})
        outcome = "received"
        if "payout_id" in data and "version" in data:
            pid = int(data["payout_id"])
            applied = await self._redis.eval(_APPLY, 1, f"mock:ver:{tenant_id}:{pid // 1000}", pid % 1000,
                                             data["version"])
            outcome = "applied" if applied else "ignored_stale"
        await self._redis.hincrby(stats_key, outcome, 1)
        return 200, {"ok": True, "outcome": outcome}

    async def _secret(self, tenant_id: str) -> str | None:
        if tenant_id not in self._secrets:
            self._secrets[tenant_id] = await self._pool.fetchval(
                "SELECT webhook_secret FROM tenants WHERE id = $1", tenant_id)
        return self._secrets[tenant_id]
