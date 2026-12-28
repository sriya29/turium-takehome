"""Event bus on NATS JetStream.

Two streams:

  JOBS    jobs.>     work-queue retention: each message goes to exactly one
                     consumer and is removed when acked.
          jobs.batch.uploaded        a batch was stored -> start its workflow
  EVENTS  events.>   limits retention (10 min): fan-out, every subscriber
                     sees every message, late joiners can resume by sequence.
          events.<tenant>.ui.batch     batch progress snapshot (dashboard)
          events.<tenant>.ui.webhooks  delivery summary (dashboard)
          events.<tenant>.outbox       "webhook events are due" (wakes the
                                       dispatcher's lane for that tenant)

Postgres stays the source of truth. A lost job is re-derived from Postgres by
the worker's reconciler; a lost event only costs latency (the consumers also
poll, slowly). So publishing is best effort and never fails a request, and
every process starts and keeps working while NATS is down.
"""

import asyncio
import json
import logging
from typing import Awaitable, Callable

import nats
from nats.aio.msg import Msg
from nats.js.api import ConsumerConfig, DeliverPolicy, DiscardPolicy, RetentionPolicy, StorageType, StreamConfig
from nats.js.errors import BadRequestError

from pulsepay.config import settings
from pulsepay.infra import log

logger = logging.getLogger("bus")

STREAMS = (
    StreamConfig(name="JOBS", subjects=["jobs.>"], retention=RetentionPolicy.WORK_QUEUE,
                 storage=StorageType.FILE, max_age=24 * 3600),
    StreamConfig(name="EVENTS", subjects=["events.>"], retention=RetentionPolicy.LIMITS,
                 storage=StorageType.FILE, max_age=600, max_msgs=200_000, max_bytes=64 * 1024 * 1024,
                 discard=DiscardPolicy.OLD),
)

BATCH_UPLOADED = "jobs.batch.uploaded"


def ui_subject(tenant_id: str, kind: str) -> str:
    return f"events.{tenant_id}.ui.{kind}"


def outbox_subject(tenant_id: str) -> str:
    return f"events.{tenant_id}.outbox"


class EventBus:
    def __init__(self, url: str = settings.nats_url) -> None:
        self._url = url
        self._nc: nats.NATS | None = None
        self._js = None
        self._ready = asyncio.Event()
        self._task: asyncio.Task | None = None

    @property
    def connected(self) -> bool:
        return self._nc is not None and self._nc.is_connected

    @property
    def js(self):
        return self._js

    def start(self) -> None:
        """Connect in the background, retrying until NATS is reachable."""
        self._task = asyncio.create_task(self._connect_forever())

    async def wait_ready(self, timeout: float | None = None) -> bool:
        try:
            await asyncio.wait_for(self._ready.wait(), timeout)
            return True
        except asyncio.TimeoutError:
            return False

    async def _connect_forever(self) -> None:
        while True:
            try:
                self._nc = await nats.connect(self._url, connect_timeout=2, max_reconnect_attempts=-1,
                                              reconnect_time_wait=1, name="pulsepay")
                self._js = self._nc.jetstream()
                for cfg in STREAMS:
                    try:
                        await self._js.add_stream(cfg)
                    except BadRequestError:  # exists with a different config: bring it up to date
                        await self._js.update_stream(cfg)
                self._ready.set()
                log(logger, "connected to NATS", url=self._url)
                return
            except Exception as e:  # noqa: BLE001 - keep retrying whatever the failure
                log(logger, "NATS not reachable, retrying", logging.WARNING, error=str(e)[:200])
                if self._nc is not None:
                    await self._nc.close()
                    self._nc = None
                await asyncio.sleep(2)

    async def close(self) -> None:
        if self._task:
            self._task.cancel()
        if self._nc is not None:
            await self._nc.drain()

    # ------------------------------------------------------------ publish

    async def publish_job(self, subject: str, payload: dict, headers: dict | None = None) -> bool:
        """Durable publish: waits for the JetStream ack. False if it could not be stored."""
        if not self.connected:
            return False
        try:
            await self._js.publish(subject, json.dumps(payload).encode(), headers=headers, timeout=2)
            return True
        except Exception as e:  # noqa: BLE001
            log(logger, "job publish failed", logging.WARNING, subject=subject, error=str(e)[:200])
            return False

    async def publish_event(self, subject: str, payload: dict | None = None) -> None:
        """Fire and forget (still stored by the EVENTS stream)."""
        if not self.connected:
            return
        try:
            await self._nc.publish(subject, json.dumps(payload or {}, default=str).encode())
        except Exception:  # noqa: BLE001
            pass

    # ---------------------------------------------------------- consume

    async def subscribe(self, subject: str, handler: Callable[[Msg], Awaitable[None]]) -> None:
        """Plain fan-out subscription: every subscriber (replica) gets every message."""
        await self.wait_ready()
        await self._nc.subscribe(subject, cb=handler)

    async def consume_jobs(self, subject: str, durable: str, handler: Callable[[Msg], Awaitable[None]],
                           stop: asyncio.Event) -> None:
        """Durable pull consumer shared by all replicas: each job is handled
        once. The handler acks; an exception naks it for redelivery."""
        await self.wait_ready()
        sub = await self._js.pull_subscribe(subject, durable=durable,
                                            config=ConsumerConfig(ack_wait=60, max_deliver=-1))
        while not stop.is_set():
            try:
                msgs = await sub.fetch(10, timeout=2)
            except (asyncio.TimeoutError, nats.errors.TimeoutError):
                continue
            except Exception as e:  # noqa: BLE001 - e.g. reconnecting
                log(logger, "job fetch failed", logging.WARNING, error=str(e)[:200])
                await asyncio.sleep(1)
                continue
            for msg in msgs:
                try:
                    await handler(msg)
                    await msg.ack()
                except Exception:  # noqa: BLE001
                    logger.exception("job handler failed; will be redelivered")
                    await msg.nak(delay=5)

    async def replay_events(self, subject: str, after_seq: int | None):
        """An ordered, ephemeral consumer over EVENTS for one browser:
        new messages only, or everything after `after_seq` (SSE Last-Event-ID)."""
        if after_seq:
            cfg = ConsumerConfig(deliver_policy=DeliverPolicy.BY_START_SEQUENCE, opt_start_seq=after_seq + 1)
        else:
            cfg = ConsumerConfig(deliver_policy=DeliverPolicy.NEW)
        return await self._js.subscribe(subject, ordered_consumer=True, config=cfg)
