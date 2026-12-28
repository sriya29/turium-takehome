"""Composition root: builds every service once, with its dependencies, for
the lifetime of the API process. Routers receive services through FastAPI's
dependency injection (see deps.py) instead of reaching for globals."""

from dataclasses import dataclass

import asyncpg
import redis.asyncio as aioredis

from pulsepay.bus import EventBus
from pulsepay.infra import create_pool, create_redis
from pulsepay.services.analytics import AnalyticsService
from pulsepay.config import settings
from pulsepay.services.batches import BatchService
from pulsepay.uploads import UploadStore
from pulsepay.services.idempotency import IdempotencyStore
from pulsepay.services.ledger import Ledger
from pulsepay.services.mock_receiver import MockReceiver
from pulsepay.services.payouts import PayoutService
from pulsepay.services.stress import StressService
from pulsepay.services.system import SystemService
from pulsepay.services.transfers import TransferService
from pulsepay.services.webhooks import WebhookService


@dataclass
class Container:
    pool: asyncpg.Pool
    redis: aioredis.Redis
    bus: EventBus
    system: SystemService
    transfers: TransferService
    batches: BatchService
    payouts: PayoutService
    analytics: AnalyticsService
    webhooks: WebhookService
    mock_receiver: MockReceiver
    stress: StressService

    @classmethod
    async def create(cls) -> "Container":
        pool = await create_pool()
        redis = create_redis()
        bus = EventBus()
        bus.start()  # connects in the background; the API works without NATS
        idempotency = IdempotencyStore()
        transfers = TransferService(pool, Ledger(), idempotency)
        analytics = AnalyticsService(pool, redis)
        system = SystemService(pool, redis)
        return cls(
            pool=pool,
            redis=redis,
            bus=bus,
            system=system,
            transfers=transfers,
            batches=BatchService(pool, idempotency, bus, UploadStore(settings.upload_dir)),
            payouts=PayoutService(pool),
            analytics=analytics,
            webhooks=WebhookService(pool, redis, bus),
            mock_receiver=MockReceiver(pool, redis),
            stress=StressService(pool, redis, transfers, analytics, bus, system),
        )

    async def close(self) -> None:
        await self.bus.close()
        await self.pool.close()
        await self.redis.aclose()
