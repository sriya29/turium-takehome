"""Webhook dispatcher.

Tenant isolation: every tenant gets its own delivery lane (an asyncio task
with its own concurrency budget). A tenant whose endpoint is slow or down
only ever occupies its own lane's slots; healthy tenants' lanes keep
claiming and delivering at full speed. DB connections are never held
across an HTTP call, so a slow endpoint can't exhaust the pool either.

Reliability:
  * Claiming is `FOR UPDATE SKIP LOCKED` + pushing next_attempt_at forward by
    a lease. If the dispatcher dies mid-delivery, the event becomes due again
    when the lease expires: at-least-once delivery. Receivers dedupe on the
    X-PulsePay-Event-Id header.
  * Retryable failures (5xx, 429, timeouts, connection errors) back off
    exponentially with jitter. After max attempts, or on a non-retryable
    4xx, the event is parked as DEAD for inspection and manual replay.
  * Ordering, per payout: an event is claimable only while no older version
    of the same payout is still PENDING, so CREATED is delivered (or given
    up on as DEAD) before SETTLED/FAILED is ever sent, even across
    dispatcher replicas, because the rule is enforced in the claim query.
    A replayed old event whose payout already had a newer version delivered
    is marked SUPERSEDED instead of being sent. A delayed retry can therefore
    never roll a receiver back to an older state. Payloads also carry the
    version, and the mock receiver ignores lower ones (belt and braces).

Wake-ups: after committing new events, the worker (and the API, for replays)
publishes `events.<tenant>.outbox` on NATS; every dispatcher replica wakes
that tenant's lane at once. Without NATS, lanes fall back to a 1s poll.

Observability: Prometheus counters/histograms per tenant and outcome; events
that carry a trace context get a `webhook.deliver` span and send
`traceparent` to the receiver, so the trace continues into it.
"""

import asyncio
import json
import signal
import time

import asyncpg
import aiohttp

from nats.aio.msg import Msg
from opentelemetry import trace
from opentelemetry.trace import SpanKind, Status, StatusCode

from pulsepay import metrics
from pulsepay.bus import EventBus, ui_subject
from pulsepay.config import settings
from pulsepay.domain import backoff_seconds, is_retryable_status, sign_webhook
from pulsepay.infra import create_pool, log, setup_logging
from pulsepay.telemetry import context_from_traceparent, inject, setup_tracing, tracer

logger = setup_logging("dispatcher")
_tracer = tracer("pulsepay.dispatcher")
UI_SUMMARY_SECONDS = 0.5


class TenantLane:
    def __init__(self, tenant_id: str, pool: asyncpg.Pool, http: aiohttp.ClientSession, bus: EventBus) -> None:
        self.tenant_id = tenant_id
        self.pool = pool
        self.http = http
        self.bus = bus
        self.wake = asyncio.Event()
        self.inflight: set[asyncio.Task] = set()
        self.results: list[tuple] = []  # (event_id, attempts, status, error, latency_ms)
        self._summary = {"delivered": 0, "retrying": 0, "dead": 0}
        self._summary_at = 0.0

    async def _tenant_config(self) -> tuple[str, str]:
        row = await self.pool.fetchrow("SELECT webhook_url, webhook_secret FROM tenants WHERE id = $1", self.tenant_id)
        return row["webhook_url"], row["webhook_secret"]

    async def _claim(self, limit: int) -> list[asyncpg.Record]:
        lease = settings.webhook_timeout_seconds + 30
        return await self.pool.fetch(
            """
            UPDATE webhook_events e
               SET next_attempt_at = now() + make_interval(secs => $3), attempts = e.attempts + 1
             WHERE e.id IN (
                   SELECT c.id FROM webhook_events c
                    WHERE c.tenant_id = $1 AND c.status = 'PENDING' AND c.next_attempt_at <= now()
                    ORDER BY c.next_attempt_at, c.id
                    LIMIT $2
                    FOR UPDATE SKIP LOCKED)
            RETURNING e.id, e.payout_id, e.payout_version, e.payload, e.attempts, e.trace_context
            """,
            self.tenant_id, limit, lease,
        )

    async def _superseded(self, events: list[asyncpg.Record]) -> set[int]:
        candidates = [e for e in events if e["payout_id"] is not None]
        if not candidates:
            return set()
        rows = await self.pool.fetch(
            """
            SELECT c.id FROM unnest($1::bigint[], $2::bigint[], $3::int[]) AS c(id, payout_id, version)
             WHERE EXISTS (SELECT 1 FROM webhook_events d
                            WHERE d.payout_id = c.payout_id AND d.status = 'DELIVERED'
                              AND d.payout_version > c.version)
            """,
            [e["id"] for e in candidates], [e["payout_id"] for e in candidates],
            [e["payout_version"] for e in candidates],
        )
        ids = {r["id"] for r in rows}
        if ids:
            await self.pool.execute(
                "UPDATE webhook_events SET status = 'SUPERSEDED', last_error = 'newer payout version already delivered' "
                "WHERE id = ANY($1::bigint[]) AND status = 'PENDING'",
                list(ids),
            )
        return ids

    async def _defer_blocked(self, events: list[asyncpg.Record]) -> set[int]:
        """Per-payout ordering. A claimed event with an older version of the
        same payout still PENDING (in flight, or waiting to retry) is not
        sent: it is pushed back to when that older event is next due, and
        the claim's attempt is handed back. When the older event is
        delivered or dead-lettered, _flush releases it immediately."""
        candidates = [e for e in events if e["payout_id"] is not None and e["payout_version"] > 1]
        if not candidates:
            return set()
        rows = await self.pool.fetch(
            """
            UPDATE webhook_events w
               SET next_attempt_at = GREATEST(b.older_due, now()), attempts = w.attempts - 1
              FROM (SELECT c.id, MAX(o.next_attempt_at) AS older_due
                      FROM unnest($1::bigint[], $2::bigint[], $3::int[]) AS c(id, payout_id, version)
                      JOIN webhook_events o
                        ON o.payout_id = c.payout_id AND o.status = 'PENDING' AND o.payout_version < c.version
                     GROUP BY c.id) b
             WHERE w.id = b.id AND w.status = 'PENDING'
            RETURNING w.id
            """,
            [e["id"] for e in candidates], [e["payout_id"] for e in candidates],
            [e["payout_version"] for e in candidates],
        )
        return {r["id"] for r in rows}

    async def _deliver(self, event: asyncpg.Record, url: str, secret: str) -> None:
        payload = event["payload"]
        if isinstance(payload, str):  # tolerate payloads stored as a JSON string
            payload = json.loads(payload)
        body = json.dumps({"id": event["id"], **payload}, separators=(",", ":")).encode()
        ts = int(time.time())
        headers = {
            "Content-Type": "application/json",
            "X-PulsePay-Event-Id": str(event["id"]),
            "X-PulsePay-Signature": sign_webhook(secret, ts, body),
        }
        parent = context_from_traceparent(event["trace_context"])
        span = None
        if parent is not None:  # a sampled event: trace this delivery and pass the trace on to the receiver
            span = _tracer.start_span("webhook.deliver", context=parent, kind=SpanKind.CLIENT, attributes={
                "tenant": self.tenant_id, "event_id": event["id"], "attempt": event["attempts"], "url": url})
            with trace.use_span(span, end_on_exit=False):
                inject(headers)
        started = time.monotonic()
        status, error = None, None
        try:
            async with self.http.post(url, data=body, headers=headers) as resp:
                status = resp.status
                await resp.read()
            if status >= 300:
                error = f"HTTP {status}"
        except asyncio.TimeoutError:
            error = "timeout"
        except aiohttp.ClientError as e:
            error = f"{type(e).__name__}: {e}"[:300]
        elapsed = time.monotonic() - started
        metrics.WEBHOOK_LATENCY.labels(self.tenant_id).observe(elapsed)
        metrics.WEBHOOK_DELIVERIES.labels(self.tenant_id, "ok" if error is None else
                                          ("timeout" if error == "timeout" else
                                           f"http_{status}" if status else "connection_error")).inc()
        if span is not None:
            span.set_attribute("http.status_code", status or 0)
            if error:
                span.set_status(Status(StatusCode.ERROR, error))
            span.end()
        self.results.append((event["id"], event["attempts"], status, error, int(elapsed * 1000)))

    async def _deliver_safe(self, event: asyncpg.Record, url: str, secret: str) -> None:
        try:
            await self._deliver(event, url, secret)
        except Exception as e:
            # e.g. an unserializable payload: retrying won't help, park it.
            self.results.append((event["id"], settings.webhook_max_attempts, None, f"internal: {e}"[:300], 0))

    async def _flush(self) -> None:
        """Record delivery outcomes in bulk: one UPDATE per outcome kind per
        flush instead of one round trip per event. If this fails, the claimed
        events' leases expire and they are redelivered (at-least-once)."""
        if not self.results:
            return
        results, self.results = self.results, []
        delivered, retry, dead = [], [], []
        for event_id, attempts, status, error, latency in results:
            if error is None:
                delivered.append((event_id, status, latency))
            elif (status is None or is_retryable_status(status)) and attempts < settings.webhook_max_attempts:
                delay = backoff_seconds(attempts, settings.webhook_backoff_base_seconds,
                                        settings.webhook_backoff_max_seconds)
                retry.append((event_id, delay, status, error, latency))
            else:
                dead.append((event_id, status, error, latency))

        cols = lambda rows, i: [r[i] for r in rows]  # noqa: E731
        # Every UPDATE is guarded on status = 'PENDING' so a manual action
        # taken meanwhile (e.g. a replay) is never clobbered.
        async with self.pool.acquire() as conn:
            if delivered:
                await conn.execute(
                    "UPDATE webhook_events w SET status = 'DELIVERED', last_latency_ms = u.lat, last_error = NULL "
                    "FROM unnest($1::bigint[], $2::int[]) AS u(id, lat) "
                    "WHERE w.id = u.id AND w.status = 'PENDING'",
                    cols(delivered, 0), cols(delivered, 2))
            if retry:
                await conn.execute(
                    "UPDATE webhook_events w SET next_attempt_at = now() + make_interval(secs => u.delay), "
                    "last_error = u.err, last_latency_ms = u.lat "
                    "FROM unnest($1::bigint[], $2::float8[], $3::text[], $4::int[]) AS u(id, delay, err, lat) "
                    "WHERE w.id = u.id AND w.status = 'PENDING'",
                    cols(retry, 0), cols(retry, 1), cols(retry, 3), cols(retry, 4))
            if dead:
                await conn.execute(
                    "UPDATE webhook_events w SET status = 'DEAD', last_error = u.err, last_latency_ms = u.lat "
                    "FROM unnest($1::bigint[], $2::text[], $3::int[]) AS u(id, err, lat) "
                    "WHERE w.id = u.id AND w.status = 'PENDING'",
                    cols(dead, 0), cols(dead, 2), cols(dead, 3))
                log(logger, "webhooks dead-lettered", tenant=self.tenant_id, count=len(dead), last_error=dead[-1][2])
                metrics.WEBHOOK_DEAD.labels(self.tenant_id).inc(len(dead))
            finished = cols(delivered, 0) + cols(dead, 0)
            if finished:
                # Ordering: newer versions of these payouts were held back
                # while these were pending; make them due now.
                await conn.execute(
                    "UPDATE webhook_events n SET next_attempt_at = now() "
                    "FROM webhook_events f "
                    "WHERE f.id = ANY($1::bigint[]) AND f.payout_id IS NOT NULL "
                    "AND n.payout_id = f.payout_id AND n.status = 'PENDING' "
                    "AND n.payout_version > f.payout_version AND n.next_attempt_at > now()",
                    finished)
        await self._publish_summary(len(delivered), len(retry), len(dead))

    async def _publish_summary(self, delivered: int, retrying: int, dead: int) -> None:
        """At most every 0.5s per lane: tells dashboards to refresh webhook stats."""
        for k, v in (("delivered", delivered), ("retrying", retrying), ("dead", dead)):
            self._summary[k] += v
        now = time.monotonic()
        if now - self._summary_at >= UI_SUMMARY_SECONDS:
            self._summary_at = now
            summary, self._summary = self._summary, {"delivered": 0, "retrying": 0, "dead": 0}
            await self.bus.publish_event(ui_subject(self.tenant_id, "webhooks"), summary)

    async def _flush_loop(self, stop: asyncio.Event) -> None:
        while not stop.is_set() or self.inflight or self.results:
            try:
                await self._flush()
            except Exception:
                logger.exception("flush failed; affected events will be retried after lease expiry",
                                 extra={"fields": {"tenant": self.tenant_id}})
            await asyncio.sleep(0.1)
            if stop.is_set() and not self.inflight:
                await self._flush()
                return

    async def run(self, stop: asyncio.Event) -> None:
        log(logger, "lane started", tenant=self.tenant_id)
        flusher = asyncio.create_task(self._flush_loop(stop))
        concurrency = settings.webhook_tenant_concurrency
        while not stop.is_set():
            try:
                free = concurrency - len(self.inflight)
                if free < max(1, concurrency // 4):
                    # Wait for slots to free up so claims stay reasonably large.
                    await asyncio.wait(self.inflight, timeout=settings.webhook_poll_seconds,
                                       return_when=asyncio.FIRST_COMPLETED)
                    continue
                events = await self._claim(free)
                metrics.WEBHOOK_INFLIGHT.labels(self.tenant_id).set(len(self.inflight))
                if not events:
                    # Idle: sleep until NATS says there is work (or the fallback poll).
                    self.wake.clear()
                    try:
                        await asyncio.wait_for(self.wake.wait(), timeout=settings.webhook_idle_poll_seconds)
                    except asyncio.TimeoutError:
                        pass
                    continue
                skip = await self._superseded(events)
                skip |= await self._defer_blocked([e for e in events if e["id"] not in skip])
                url, secret = await self._tenant_config()
                for e in events:
                    if e["id"] in skip:
                        continue
                    task = asyncio.create_task(self._deliver_safe(e, url, secret))
                    self.inflight.add(task)
                    task.add_done_callback(self.inflight.discard)
            except Exception:
                logger.exception("lane error", extra={"fields": {"tenant": self.tenant_id}})
                await asyncio.sleep(1)
        if self.inflight:
            await asyncio.wait(self.inflight, timeout=settings.webhook_timeout_seconds)
        await flusher


class Dispatcher:
    """Owns the shared HTTP session and starts one TenantLane per tenant,
    picking up new tenants as they appear."""

    DISCOVERY_SECONDS = 10

    def __init__(self, pool: asyncpg.Pool, bus: EventBus) -> None:
        self._pool = pool
        self._bus = bus
        self._lanes: dict[str, TenantLane] = {}
        self._tasks: list[asyncio.Task] = []

    async def _on_outbox(self, msg: Msg) -> None:
        tenant = msg.subject.split(".")[1]  # events.<tenant>.outbox
        lane = self._lanes.get(tenant)
        if lane is not None:
            lane.wake.set()

    async def run(self, stop: asyncio.Event) -> None:
        connector = aiohttp.TCPConnector(limit=500, limit_per_host=0, ttl_dns_cache=60)
        timeout = aiohttp.ClientTimeout(total=settings.webhook_timeout_seconds)
        wakeups = asyncio.create_task(self._bus.subscribe("events.*.outbox", self._on_outbox))
        async with aiohttp.ClientSession(connector=connector, timeout=timeout) as http:
            log(logger, "dispatcher started")
            while not stop.is_set():
                try:
                    for row in await self._pool.fetch("SELECT id FROM tenants"):
                        if row["id"] not in self._lanes:
                            lane = TenantLane(row["id"], self._pool, http, self._bus)
                            self._lanes[row["id"]] = lane
                            self._tasks.append(asyncio.create_task(lane.run(stop)))
                except Exception:
                    logger.exception("tenant discovery failed")
                try:
                    await asyncio.wait_for(stop.wait(), timeout=self.DISCOVERY_SECONDS)
                except asyncio.TimeoutError:
                    pass
            await asyncio.gather(*self._tasks, return_exceptions=True)
        wakeups.cancel()


async def main() -> None:
    setup_tracing("pulsepay-dispatcher", instrument_asyncpg=False)
    metrics.serve(settings.metrics_port)
    pool = await create_pool()
    bus = EventBus()
    bus.start()
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, stop.set)
    await Dispatcher(pool, bus).run(stop)
    await bus.close()
    await pool.close()


if __name__ == "__main__":
    asyncio.run(main())
