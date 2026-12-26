"""Settings, read once from the environment."""

import os
from dataclasses import dataclass


def _int(name: str, default: int) -> int:
    return int(os.environ.get(name, default))


def _float(name: str, default: float) -> float:
    return float(os.environ.get(name, default))


@dataclass(frozen=True)
class Settings:
    database_url: str = os.environ.get("DATABASE_URL", "postgresql://pulsepay:pulsepay@localhost:5432/pulsepay")
    redis_url: str = os.environ.get("REDIS_URL", "redis://localhost:6379/0")

    # Postgres allows only 25 connections in total, shared by every process:
    # api 8 + worker 4 + dispatcher 4 + migrate 1 = 17, leaving headroom
    # for psql / superuser_reserved_connections.
    db_pool_min: int = _int("DB_POOL_MIN", 1)
    db_pool_max: int = _int("DB_POOL_MAX", 4)

    # Worker
    ingest_chunk_rows: int = _int("INGEST_CHUNK_ROWS", 5000)
    settle_chunk_rows: int = _int("SETTLE_CHUNK_ROWS", 1000)
    batch_lease_seconds: int = _int("BATCH_LEASE_SECONDS", 30)
    worker_poll_seconds: float = _float("WORKER_POLL_SECONDS", 0.5)
    # Test hook for the crash-recovery demo: artificially slow each chunk.
    ingest_chunk_delay_seconds: float = _float("INGEST_CHUNK_DELAY_SECONDS", 0.0)

    # Webhooks
    webhook_timeout_seconds: float = _float("WEBHOOK_TIMEOUT_SECONDS", 15.0)
    webhook_max_attempts: int = _int("WEBHOOK_MAX_ATTEMPTS", 6)
    webhook_backoff_base_seconds: float = _float("WEBHOOK_BACKOFF_BASE_SECONDS", 2.0)
    webhook_backoff_max_seconds: float = _float("WEBHOOK_BACKOFF_MAX_SECONDS", 120.0)
    webhook_tenant_concurrency: int = _int("WEBHOOK_TENANT_CONCURRENCY", 50)
    webhook_poll_seconds: float = _float("WEBHOOK_POLL_SECONDS", 0.25)

    # Analytics cache
    analytics_fresh_seconds: float = _float("ANALYTICS_FRESH_SECONDS", 3.0)
    analytics_max_stale_seconds: int = _int("ANALYTICS_MAX_STALE_SECONDS", 300)

    # Base URL the API uses to reach itself for the stress endpoints.
    self_base_url: str = os.environ.get("SELF_BASE_URL", "http://localhost:8000")


settings = Settings()
