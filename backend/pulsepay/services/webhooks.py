"""Webhook delivery monitoring and the dead-letter queue (inspect + replay)."""

import asyncpg
import redis.asyncio as aioredis

from pulsepay.bus import EventBus, outbox_subject
from pulsepay.errors import Conflict
from pulsepay.models import MockMode

STATS_COUNT_CAP = 100_000
LATENCY_SAMPLES = 500


class WebhookService:
    def __init__(self, pool: asyncpg.Pool, redis: aioredis.Redis, bus: EventBus) -> None:
        self._pool = pool
        self._redis = redis
        self._bus = bus

    async def stats(self, tenant_id: str) -> dict:
        # Polled every ~1.5s by the dashboard, so the cost must stay bounded even
        # with millions of events queued: each count walks at most STATS_COUNT_CAP
        # entries of a partial index, shown as "100,000+" in the UI. "pending" is
        # ordered like webhook_events_due_idx so Postgres walks that index
        # instead of scanning the table.
        counts = await self._pool.fetchrow(
            """
            SELECT (SELECT COUNT(*) FROM (SELECT 1 FROM webhook_events WHERE tenant_id = $1 AND status = 'PENDING'
                                           ORDER BY next_attempt_at, id LIMIT $2) p) AS pending,
                   (SELECT COUNT(*) FROM (SELECT 1 FROM webhook_events WHERE tenant_id = $1 AND status = 'PENDING'
                                           AND attempts > 0 LIMIT $2) r) AS retrying,
                   (SELECT COUNT(*) FROM (SELECT 1 FROM webhook_events WHERE tenant_id = $1 AND status = 'DEAD'
                                           LIMIT $2) d) AS dead
            """,
            tenant_id, STATS_COUNT_CAP,
        )
        pending = counts["pending"]
        queued = pending if pending >= STATS_COUNT_CAP else pending - counts["retrying"]
        lat = sorted(r["last_latency_ms"] for r in await self._pool.fetch(
            "SELECT last_latency_ms FROM webhook_events WHERE tenant_id = $1 AND status = 'DELIVERED' "
            "ORDER BY id DESC LIMIT $2", tenant_id, LATENCY_SAMPLES) if r["last_latency_ms"] is not None)

        def pct(p: float) -> int | None:
            return lat[min(len(lat) - 1, int(p * len(lat)))] if lat else None

        receiver = await self._redis.hgetall(f"mock:stats:{tenant_id}")
        return {
            "tenant_id": tenant_id,
            "queued": queued,
            "retrying": counts["retrying"],
            "dead": counts["dead"],
            "count_cap": STATS_COUNT_CAP,  # a count equal to this means "at least"
            "latency_ms": {"p50": pct(0.5), "p95": pct(0.95), "max": lat[-1] if lat else None, "samples": len(lat)},
            "receiver": {k: int(v) for k, v in receiver.items()},
            "mock_mode": await self._redis.get(f"mock:mode:{tenant_id}") or MockMode.OK.value,
        }

    async def dead_events(self, tenant_id: str, limit: int) -> list[dict]:
        rows = await self._pool.fetch(
            "SELECT id, payout_id, payout_version, payload->>'type' AS event_type, "
            "payload->'data'->>'external_ref' AS external_ref, attempts, last_error, "
            "last_latency_ms, created_at FROM webhook_events WHERE tenant_id = $1 AND status = 'DEAD' "
            "ORDER BY id DESC LIMIT $2", tenant_id, limit)
        return [dict(r) for r in rows]

    async def replay(self, event_id: str) -> None:
        row = await self._pool.fetchrow(
            "UPDATE webhook_events SET status = 'PENDING', attempts = 0, next_attempt_at = now(), last_error = NULL "
            "WHERE id = $1 AND status IN ('DEAD', 'SUPERSEDED') RETURNING tenant_id", event_id)
        if row is None:
            raise Conflict("event is not in a replayable state (must be DEAD or SUPERSEDED)")
        await self._bus.publish_event(outbox_subject(row["tenant_id"]))

    async def replay_dead(self, tenant_id: str) -> int:
        n = await self._pool.fetchval(
            "WITH r AS (UPDATE webhook_events SET status = 'PENDING', attempts = 0, next_attempt_at = now(), "
            "last_error = NULL WHERE tenant_id = $1 AND status = 'DEAD' RETURNING 1) SELECT COUNT(*) FROM r",
            tenant_id)
        if n:
            await self._bus.publish_event(outbox_subject(tenant_id))
        return n
