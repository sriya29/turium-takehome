"""Tenant analytics with a thundering-herd-proof cache.

100 users refreshing at once must not mean 100 aggregate queries. Layers:

1. Redis holds the last computed result (shared by every API replica).
   Fresh (< ANALYTICS_FRESH_SECONDS): served directly.
   Stale: served immediately while ONE background refresh runs
   (stale-while-revalidate), so latency stays flat.
2. Cluster-wide single flight: the refresher must win a Redis SET NX lock;
   other replicas keep serving stale data or wait for the winner's result.
3. Process-local single flight: concurrent requests inside one replica share
   one in-flight future, so they don't even race for the Redis lock.
4. The query reads finalized payouts of the last 24h through a covering
   index (payouts_analytics_idx), so it never touches the table heap.

Net effect: at most one aggregate query per tenant per freshness window,
however many people are refreshing.
"""

import asyncio
import json
import time
import uuid

import asyncpg
import redis.asyncio as aioredis

from pulsepay.config import settings
from pulsepay.infra import setup_logging
from pulsepay.metrics import ANALYTICS_DB_QUERIES

logger = setup_logging("analytics")

_RELEASE_LOCK = """
if redis.call('GET', KEYS[1]) == ARGV[1] then return redis.call('DEL', KEYS[1]) end
return 0
"""

DB_QUERY_COUNTER = "analytics:db_queries"


class AnalyticsService:
    def __init__(self, pool: asyncpg.Pool, redis: aioredis.Redis) -> None:
        self._pool = pool
        self._redis = redis
        self._inflight: dict[str, asyncio.Future] = {}
        self._background: set[asyncio.Task] = set()

    @staticmethod
    def cache_key(tenant_id: str) -> str:
        return f"analytics:v1:{tenant_id}"

    async def get(self, tenant_id: str) -> dict:
        raw = await self._redis.get(self.cache_key(tenant_id))
        if raw:
            data = json.loads(raw)
            age = time.time() - data["computed_at_epoch"]
            if age < settings.analytics_fresh_seconds:
                return {**data, "cache": "hit", "age_seconds": round(age, 2)}
            self._refresh_in_background(tenant_id)
            return {**data, "cache": "stale", "age_seconds": round(age, 2)}
        data = await self._single_flight(tenant_id)
        return {**data, "cache": "miss", "age_seconds": 0.0}

    def _refresh_in_background(self, tenant_id: str) -> None:
        if tenant_id in self._inflight:
            return

        async def run() -> None:
            try:
                await self._single_flight(tenant_id)
            except Exception:
                logger.exception("background analytics refresh failed")

        task = asyncio.create_task(run())
        self._background.add(task)
        task.add_done_callback(self._background.discard)

    async def _single_flight(self, tenant_id: str) -> dict:
        existing = self._inflight.get(tenant_id)
        if existing is not None:
            return await asyncio.shield(existing)
        fut: asyncio.Future = asyncio.get_running_loop().create_future()
        fut.add_done_callback(lambda f: f.cancelled() or f.exception())  # mark exception as retrieved
        self._inflight[tenant_id] = fut
        try:
            result = await self._refresh_cluster_wide(tenant_id)
            fut.set_result(result)
            return result
        except BaseException as e:
            fut.set_exception(e)
            raise
        finally:
            del self._inflight[tenant_id]

    async def _refresh_cluster_wide(self, tenant_id: str) -> dict:
        lock_key, token = f"lock:{self.cache_key(tenant_id)}", uuid.uuid4().hex
        if await self._redis.set(lock_key, token, nx=True, ex=10):
            try:
                data = await self._compute(tenant_id)
                await self._redis.set(self.cache_key(tenant_id), json.dumps(data),
                                      ex=settings.analytics_max_stale_seconds)
                return data
            finally:
                await self._redis.eval(_RELEASE_LOCK, 1, lock_key, token)
        # Another replica is computing: wait briefly for its result.
        started = time.time()
        for _ in range(100):
            await asyncio.sleep(0.05)
            raw = await self._redis.get(self.cache_key(tenant_id))
            if raw:
                data = json.loads(raw)
                if data["computed_at_epoch"] >= started - settings.analytics_fresh_seconds:
                    return data
        return await self._compute(tenant_id)  # lock holder died; compute ourselves

    async def _compute(self, tenant_id: str) -> dict:
        await self._redis.incr(DB_QUERY_COUNTER)
        ANALYTICS_DB_QUERIES.inc()
        started = time.perf_counter()
        async with self._pool.acquire() as conn:
            # Exact 24h window over finalized payouts (updated_at is when a
            # payout became SETTLED or FAILED; final payouts never change).
            totals = await conn.fetchrow(
                """
                SELECT COALESCE(SUM(amount_cents) FILTER (WHERE status = 'SETTLED'), 0)::bigint AS volume,
                       COUNT(*) FILTER (WHERE status = 'SETTLED') AS settled,
                       COUNT(*) FILTER (WHERE status = 'FAILED') AS failed
                  FROM payouts
                 WHERE tenant_id = $1 AND status <> 'CREATED' AND updated_at >= now() - interval '24 hours'
                """,
                tenant_id,
            )
            top = await conn.fetch(
                """
                SELECT t.recipient_account_id, a.name AS recipient_name, t.volume, t.payouts
                  FROM (SELECT recipient_account_id, SUM(amount_cents)::bigint AS volume, COUNT(*) AS payouts
                          FROM payouts
                         WHERE tenant_id = $1 AND status = 'SETTLED' AND status <> 'CREATED'
                           AND updated_at >= now() - interval '24 hours'
                         GROUP BY recipient_account_id
                         ORDER BY volume DESC
                         LIMIT 10) t
                  LEFT JOIN accounts a ON a.id = t.recipient_account_id
                 ORDER BY t.volume DESC
                """,
                tenant_id,
            )
        finalized = totals["settled"] + totals["failed"]
        return {
            "tenant_id": tenant_id,
            "window": "24h",
            "total_volume_cents": int(totals["volume"]),
            "settled_count": int(totals["settled"]),
            "failed_count": int(totals["failed"]),
            "failure_rate": round(totals["failed"] / finalized, 4) if finalized else 0.0,
            "top_recipients": [
                {"recipient_account_id": r["recipient_account_id"], "recipient_name": r["recipient_name"],
                 "volume_cents": int(r["volume"]),
                 "payouts": int(r["payouts"])}
                for r in top
            ],
            "computed_at_epoch": time.time(),
            "query_ms": round((time.perf_counter() - started) * 1000, 1),
        }
