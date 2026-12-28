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
    nats_url: str = os.environ.get("NATS_URL", "nats://localhost:4222")
    temporal_address: str = os.environ.get("TEMPORAL_ADDRESS", "localhost:7233")
    temporal_task_queue: str = os.environ.get("TEMPORAL_TASK_QUEUE", "pulsepay-batches")
    # OTLP/HTTP endpoint (Jaeger). Empty = tracing off.
    otel_endpoint: str = os.environ.get("OTEL_EXPORTER_OTLP_ENDPOINT", "")
    # Port for the worker's / dispatcher's own /metrics (the API serves it on 8000).
    metrics_port: int = _int("METRICS_PORT", 9100)

    # Postgres allows only 25 connections in total, shared by every process:
    # api 8 + worker 4 + dispatcher 4 + migrate 1 = 17, leaving headroom
    # for psql / superuser_reserved_connections.
    db_pool_min: int = _int("DB_POOL_MIN", 1)
    db_pool_max: int = _int("DB_POOL_MAX", 4)

    # Uploaded CSV files; a volume shared by the api and the worker.
    upload_dir: str = os.environ.get("UPLOAD_DIR", "/data/uploads")

    # Worker
    ingest_chunk_rows: int = _int("INGEST_CHUNK_ROWS", 5000)
    settle_chunk_rows: int = _int("SETTLE_CHUNK_ROWS", 1000)
    worker_poll_seconds: float = _float("WORKER_POLL_SECONDS", 0.5)
    # Batch workflows that run activities at the same time (each holds at most one DB connection).
    worker_max_activities: int = _int("WORKER_MAX_ACTIVITIES", 3)
    # Safety net: how often the worker makes sure every unfinished batch has a running workflow.
    reconcile_seconds: float = _float("RECONCILE_SECONDS", 15.0)

    # Webhooks
    webhook_timeout_seconds: float = _float("WEBHOOK_TIMEOUT_SECONDS", 15.0)
    webhook_max_attempts: int = _int("WEBHOOK_MAX_ATTEMPTS", 6)
    webhook_backoff_base_seconds: float = _float("WEBHOOK_BACKOFF_BASE_SECONDS", 2.0)
    webhook_backoff_max_seconds: float = _float("WEBHOOK_BACKOFF_MAX_SECONDS", 120.0)
    webhook_tenant_concurrency: int = _int("WEBHOOK_TENANT_CONCURRENCY", 50)
    webhook_poll_seconds: float = _float("WEBHOOK_POLL_SECONDS", 0.25)
    # An idle lane is woken by a NATS message; this poll only catches due retries and missed wake-ups.
    webhook_idle_poll_seconds: float = _float("WEBHOOK_IDLE_POLL_SECONDS", 1.0)

    # Analytics cache
    analytics_fresh_seconds: float = _float("ANALYTICS_FRESH_SECONDS", 3.0)
    analytics_max_stale_seconds: int = _int("ANALYTICS_MAX_STALE_SECONDS", 300)



settings = Settings()
