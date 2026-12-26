"""Stress scenarios behind the dashboard buttons.

Each one drives the *real* HTTP API concurrently (the API calls itself over
HTTP with httpx), so requests go through the full stack exactly like
external clients, and then reports whether the invariants held.
"""

import asyncio
import json
import random
import time
import uuid

import httpx
from fastapi import APIRouter, HTTPException, Query, Request
from pydantic import BaseModel

from pulsepay.analytics import DB_QUERY_COUNTER
from pulsepay.config import settings

router = APIRouter(prefix="/stress", tags=["stress"])


def _pcts(samples: list[float]) -> dict:
    s = sorted(samples)
    if not s:
        return {"p50": None, "p95": None, "max": None}
    return {"p50": round(s[len(s) // 2], 1), "p95": round(s[min(len(s) - 1, int(len(s) * 0.95))], 1),
            "max": round(s[-1], 1)}


def _client() -> httpx.AsyncClient:
    return httpx.AsyncClient(base_url=settings.self_base_url, timeout=30,
                             limits=httpx.Limits(max_connections=200, max_keepalive_connections=200))


@router.post("/transfers")
async def stress_transfers(request: Request, n: int = Query(50, ge=2, le=500),
                           a: str = "wallet_alice", b: str = "wallet_bob"):
    """n concurrent transfers, half A->B and half B->A, with amounts large
    enough that some must be rejected for insufficient funds. Then replays a
    few with the same Idempotency-Key to show they are not applied twice."""
    pool = request.app.state.pool

    async def balances() -> dict:
        rows = await pool.fetch("SELECT id, balance_cents FROM accounts WHERE id = ANY($1::text[])", [a, b])
        return {r["id"]: r["balance_cents"] for r in rows}

    before = await balances()
    if len(before) != 2:
        raise HTTPException(404, "accounts not found")
    run_id = uuid.uuid4().hex[:8]
    cap = max(2, max(before.values()) // 2)
    plan = [(f"stress-{run_id}-{i}", a if i % 2 == 0 else b, b if i % 2 == 0 else a, random.randint(1, cap))
            for i in range(n)]

    async with _client() as http:
        async def send(key, src, dst, amt):
            t0 = time.perf_counter()
            r = await http.post("/transfers", headers={"Idempotency-Key": key},
                                json={"from_account_id": src, "to_account_id": dst, "amount_cents": amt})
            return r.status_code, r.json(), (time.perf_counter() - t0) * 1000, r.headers.get("Idempotent-Replayed")

        started = time.perf_counter()
        results = await asyncio.gather(*(send(*p) for p in plan))
        wall_ms = (time.perf_counter() - started) * 1000

        # Retry storm: resend the first 5 requests with the same keys.
        replays = await asyncio.gather(*(send(*p) for p in plan[:5]))
        # And one key reuse with a different payload: must be 409.
        conflict = await send(plan[0][0], plan[0][1], plan[0][2], plan[0][3] + 1)

    after = await balances()
    succeeded = [r for r in results if r[0] == 201]
    expected = dict(before)
    for (key, src, dst, amt), r in zip(plan, results):
        if r[0] == 201:
            expected[src] -= amt
            expected[dst] += amt
    by_status: dict[str, int] = {}
    for r in results:
        k = str(r[0]) if r[0] != 422 else f"422 {r[1].get('error')}"
        by_status[k] = by_status.get(k, 0) + 1
    replays_ok = all(rep[0] == orig[0] and rep[1] == orig[1] and rep[3] == "true"
                     for rep, orig in zip(replays, results[:5]))
    return {
        "requests": n,
        "by_status": by_status,
        "succeeded": len(succeeded),
        "wall_ms": round(wall_ms, 1),
        "latency_ms": _pcts([r[2] for r in results]),
        "before": before,
        "after": after,
        "pair_sum_preserved": sum(before.values()) == sum(after.values()),
        "matches_successful_transfers": after == expected,
        "no_negative_balance": all(v >= 0 for v in after.values()),
        "idempotent_replays_returned_original": replays_ok,
        "key_reuse_with_different_payload_status": conflict[0],
    }


@router.post("/analytics")
async def stress_analytics(request: Request, n: int = Query(100, ge=1, le=1000), tenant: str = "acme",
                           cold: bool = True):
    """n simultaneous dashboard refreshes. cold=true drops the cache first,
    the worst case (thundering herd on an empty cache)."""
    redis = request.app.state.redis
    if cold:
        await redis.delete(f"analytics:v1:{tenant}")
    q_before = int(await redis.get(DB_QUERY_COUNTER) or 0)
    async with _client() as http:
        async def hit():
            t0 = time.perf_counter()
            r = await http.get(f"/tenants/{tenant}/analytics")
            return r.status_code, r.json().get("cache"), (time.perf_counter() - t0) * 1000

        started = time.perf_counter()
        results = await asyncio.gather(*(hit() for _ in range(n)))
        wall_ms = (time.perf_counter() - started) * 1000
    q_after = int(await redis.get(DB_QUERY_COUNTER) or 0)
    cache: dict[str, int] = {}
    for r in results:
        cache[r[1]] = cache.get(r[1], 0) + 1
    return {
        "requests": n,
        "ok": sum(1 for r in results if r[0] == 200),
        "db_queries_executed": q_after - q_before,
        "cache_outcomes": cache,
        "wall_ms": round(wall_ms, 1),
        "latency_ms": _pcts([r[2] for r in results]),
    }


class BurstIn(BaseModel):
    slow_tenant: str = "globex"
    healthy_tenant: str = "acme"
    events_per_tenant: int = 200
    set_slow_mode: bool = True


@router.post("/webhook-burst")
async def stress_webhook_burst(request: Request, body: BurstIn):
    """Enqueue a burst of test events for a slow tenant and a healthy one,
    then watch /stress/webhook-burst/{id}: the healthy tenant should drain in
    about a second even while the slow tenant crawls at 10s per request."""
    pool, redis = request.app.state.pool, request.app.state.redis
    n = max(1, min(body.events_per_tenant, 5000))
    if body.set_slow_mode:
        await redis.set(f"mock:mode:{body.slow_tenant}", "delay")
        await redis.set(f"mock:mode:{body.healthy_tenant}", "ok")
    burst_id = uuid.uuid4().hex[:12]
    ranges = {}
    for tenant in (body.slow_tenant, body.healthy_tenant):
        payload = {"type": "test.burst", "burst_id": burst_id, "data": {"tenant_id": tenant}}
        ids = await pool.fetch(
            "INSERT INTO webhook_events (tenant_id, event_type, payload) "
            "SELECT $1, 'test.burst', $2::jsonb FROM generate_series(1, $3) RETURNING id",
            tenant, payload, n)
        ranges[tenant] = [min(r["id"] for r in ids), max(r["id"] for r in ids)]
    await redis.set(f"burst:{burst_id}", json.dumps(ranges), ex=3600)
    return {"burst_id": burst_id, "events_per_tenant": n, "tenants": ranges}


@router.get("/webhook-burst/{burst_id}")
async def burst_status(request: Request, burst_id: str):
    raw = await request.app.state.redis.get(f"burst:{burst_id}")
    if not raw:
        raise HTTPException(404, "unknown burst")
    out = {}
    for tenant, (lo, hi) in json.loads(raw).items():
        row = await request.app.state.pool.fetchrow(
            """
            SELECT COUNT(*) AS total,
                   COUNT(*) FILTER (WHERE status = 'DELIVERED') AS delivered,
                   COUNT(*) FILTER (WHERE status = 'DEAD') AS dead,
                   percentile_disc(0.5) WITHIN GROUP (ORDER BY last_latency_ms) AS p50_ms,
                   percentile_disc(0.95) WITHIN GROUP (ORDER BY last_latency_ms) AS p95_ms,
                   EXTRACT(EPOCH FROM MAX(delivered_at) - MIN(created_at)) AS drain_seconds
              FROM webhook_events WHERE id BETWEEN $1 AND $2 AND tenant_id = $3 AND event_type = 'test.burst'
            """,
            lo, hi, tenant)
        d = dict(row)
        d["drain_seconds"] = round(float(d["drain_seconds"]), 2) if d["drain_seconds"] is not None else None
        out[tenant] = d
    return {"burst_id": burst_id, "tenants": out}
