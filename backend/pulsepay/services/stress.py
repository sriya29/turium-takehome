"""Stress scenarios behind the dashboard buttons.

Each scenario fires the real service calls concurrently (the same code the
HTTP endpoints run: transfers with locking + idempotency, analytics with its
cache and single flight, webhook delivery through the dispatcher), then
reports whether the invariants held.
"""

import asyncio
import json
import random
import time
import uuid

import asyncpg
import redis.asyncio as aioredis

from pulsepay.bus import EventBus, outbox_subject
from pulsepay.errors import NotFound
from pulsepay.models import MockMode
from pulsepay.services.analytics import DB_QUERY_COUNTER, AnalyticsService
from pulsepay.services.idempotency import IdempotencyConflict
from pulsepay.services.system import SystemService
from pulsepay.services.transfers import TransferService

MAX_BURST_EVENTS = 5_000


def _percentiles(samples: list[float]) -> dict:
    s = sorted(samples)
    if not s:
        return {"p50": None, "p95": None, "max": None}
    return {"p50": round(s[len(s) // 2], 1), "p95": round(s[min(len(s) - 1, int(len(s) * 0.95))], 1),
            "max": round(s[-1], 1)}


class StressService:
    def __init__(self, pool: asyncpg.Pool, redis: aioredis.Redis,
                 transfers: TransferService, analytics: AnalyticsService, bus: EventBus,
                 system: SystemService) -> None:
        self._pool = pool
        self._system = system  # resolves names (wallet_alice, acme) to ids
        self._redis = redis
        self._bus = bus
        self._transfers = transfers
        self._analytics = analytics

    async def opposing_transfers(self, n: int, a: str, b: str) -> dict:
        """n concurrent transfers, half A->B and half B->A, with amounts large
        enough that some must be rejected for insufficient funds. Then replays a
        few with the same Idempotency-Key, and reuses one key with a different
        payload (must be 409). a and b are account names or ids."""
        a, b = await self._system.account_id(a), await self._system.account_id(b)
        before = await self._balances(a, b)
        if len(before) != 2:
            raise NotFound("accounts not found")
        run_id = uuid.uuid4().hex[:8]
        cap = max(2, max(before.values()) // 2)
        plan = [(f"stress-{run_id}-{i}", a if i % 2 == 0 else b, b if i % 2 == 0 else a, random.randint(1, cap))
                for i in range(n)]

        async def send(key: str, src: str, dst: str, amount: int):
            t0 = time.perf_counter()
            try:
                r = await self._transfers.create(key, src, dst, amount)
                return r.status_code, r.body, (time.perf_counter() - t0) * 1000, r.replayed
            except IdempotencyConflict:
                return 409, {}, (time.perf_counter() - t0) * 1000, False

        started = time.perf_counter()
        results = await asyncio.gather(*(send(*p) for p in plan))
        wall_ms = (time.perf_counter() - started) * 1000
        replays = await asyncio.gather(*(send(*p) for p in plan[:5]))
        conflict = await send(plan[0][0], plan[0][1], plan[0][2], plan[0][3] + 1)

        after = await self._balances(a, b)
        expected = dict(before)
        for (_, src, dst, amount), r in zip(plan, results):
            if r[0] == 201:
                expected[src] -= amount
                expected[dst] += amount
        by_status: dict[str, int] = {}
        for r in results:
            k = str(r[0]) if r[0] != 422 else f"422 {r[1].get('error')}"
            by_status[k] = by_status.get(k, 0) + 1
        return {
            "requests": n,
            "by_status": by_status,
            "succeeded": sum(1 for r in results if r[0] == 201),
            "wall_ms": round(wall_ms, 1),
            "latency_ms": _percentiles([r[2] for r in results]),
            "before": before,
            "after": after,
            "pair_sum_preserved": sum(before.values()) == sum(after.values()),
            "matches_successful_transfers": after == expected,
            "accounts": await self._names(a, b),
            "no_negative_balance": all(v >= 0 for v in after.values()),
            "idempotent_replays_returned_original": all(
                rep[0] == orig[0] and rep[1] == orig[1] and rep[3] for rep, orig in zip(replays, results[:5])),
            "key_reuse_with_different_payload_status": conflict[0],
        }

    async def analytics_refreshes(self, n: int, tenant_id: str, cold: bool) -> dict:
        """n simultaneous dashboard refreshes. cold=True drops the cache first:
        the worst case (thundering herd on an empty cache)."""
        tenant_id = await self._system.tenant_id(tenant_id)
        if cold:
            await self._redis.delete(self._analytics.cache_key(tenant_id))
        q_before = int(await self._redis.get(DB_QUERY_COUNTER) or 0)

        async def hit():
            t0 = time.perf_counter()
            try:
                data = await self._analytics.get(tenant_id)
                return True, data["cache"], (time.perf_counter() - t0) * 1000
            except Exception:
                return False, "error", (time.perf_counter() - t0) * 1000

        started = time.perf_counter()
        results = await asyncio.gather(*(hit() for _ in range(n)))
        wall_ms = (time.perf_counter() - started) * 1000
        q_after = int(await self._redis.get(DB_QUERY_COUNTER) or 0)
        cache: dict[str, int] = {}
        for r in results:
            cache[r[1]] = cache.get(r[1], 0) + 1
        return {
            "requests": n,
            "ok": sum(1 for r in results if r[0]),
            "db_queries_executed": q_after - q_before,
            "cache_outcomes": cache,
            "wall_ms": round(wall_ms, 1),
            "latency_ms": _percentiles([r[2] for r in results]),
        }

    async def webhook_burst(self, slow_tenant: str, healthy_tenant: str, events_per_tenant: int,
                            set_slow_mode: bool) -> dict:
        """Enqueue test events for a slow tenant and a healthy one; follow them
        with burst_status(): the healthy tenant drains in about a second while
        the slow one crawls at 10s per request."""
        n = max(1, min(events_per_tenant, MAX_BURST_EVENTS))
        slow_tenant, healthy_tenant = await self._system.tenant_id(slow_tenant), await self._system.tenant_id(healthy_tenant)
        if set_slow_mode:
            await self._redis.set(f"mock:mode:{slow_tenant}", MockMode.DELAY.value)
            await self._redis.set(f"mock:mode:{healthy_tenant}", MockMode.OK.value)
        burst_id = uuid.uuid4().hex[:12]
        ranges = {}
        for tenant in (slow_tenant, healthy_tenant):
            payload = {"type": "test.burst", "burst_id": burst_id, "data": {"tenant_id": tenant}}
            ids = await self._pool.fetch(
                "INSERT INTO webhook_events (tenant_id, payload) "
                "SELECT $1, $2::jsonb FROM generate_series(1, $3) RETURNING id",
                tenant, payload, n)
            ranges[tenant] = [min(r["id"] for r in ids), max(r["id"] for r in ids)]
            await self._bus.publish_event(outbox_subject(tenant))
        await self._redis.set(f"burst:{burst_id}", json.dumps(ranges), ex=3600)
        return {"burst_id": burst_id, "events_per_tenant": n, "tenants": ranges}

    async def burst_status(self, burst_id: str) -> dict:
        raw = await self._redis.get(f"burst:{burst_id}")
        if not raw:
            raise NotFound("unknown burst")
        out = {}
        for tenant, (lo, hi) in json.loads(raw).items():
            row = await self._pool.fetchrow(
                """
                SELECT COUNT(*) AS total,
                       COUNT(*) FILTER (WHERE status = 'DELIVERED') AS delivered,
                       COUNT(*) FILTER (WHERE status = 'DEAD') AS dead,
                       percentile_disc(0.5) WITHIN GROUP (ORDER BY last_latency_ms) AS p50_ms,
                       percentile_disc(0.95) WITHIN GROUP (ORDER BY last_latency_ms) AS p95_ms
                  FROM webhook_events
                 WHERE id BETWEEN $1::uuid AND $2::uuid AND tenant_id = $3
                   AND payload->>'type' = 'test.burst' AND payload->>'burst_id' = $4
                """,
                lo, hi, tenant, burst_id)
            out[tenant] = dict(row)
        return {"burst_id": burst_id, "tenants": out}

    async def _names(self, a: str, b: str) -> dict[str, str]:
        rows = await self._pool.fetch("SELECT id, name FROM accounts WHERE id = ANY($1::uuid[])", [a, b])
        return {r["id"]: r["name"] for r in rows}

    async def _balances(self, a: str, b: str) -> dict[str, int]:
        rows = await self._pool.fetch("SELECT id, balance_cents FROM accounts WHERE id = ANY($1::uuid[])", [a, b])
        return {r["id"]: r["balance_cents"] for r in rows}
