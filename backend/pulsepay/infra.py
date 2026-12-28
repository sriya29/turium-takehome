"""Shared infrastructure: Postgres pool, Redis client, JSON logging, retries."""

import asyncio
import json
import logging
import random
import sys
import time
import uuid
from typing import Awaitable, Callable, TypeVar

import asyncpg
import redis.asyncio as aioredis

from pulsepay.config import settings
from pulsepay.telemetry import current_ids

T = TypeVar("T")


# ------------------------------------------------------------------ logging

class JsonFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        out = {
            "ts": time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime(record.created)) + f".{int(record.msecs):03d}Z",
            "level": record.levelname.lower(),
            "logger": record.name,
            "msg": record.getMessage(),
        }
        ids = current_ids()
        if ids:  # correlate log lines with the trace in Jaeger
            out["trace_id"], out["span_id"] = ids
        extra = getattr(record, "fields", None)
        if extra:
            out.update(extra)
        if record.exc_info:
            out["exc"] = self.formatException(record.exc_info)
        return json.dumps(out, default=str)


def setup_logging(service: str) -> logging.Logger:
    handler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(JsonFormatter())
    root = logging.getLogger()
    root.handlers = [handler]
    root.setLevel(logging.INFO)
    logging.getLogger("uvicorn.access").setLevel(logging.WARNING)
    return logging.getLogger(service)


def log(logger: logging.Logger, msg: str, level: int = logging.INFO, **fields) -> None:
    logger.log(level, msg, extra={"fields": fields})


# ----------------------------------------------------------------- postgres

async def _init_conn(conn: asyncpg.Connection) -> None:
    for typ in ("json", "jsonb"):
        await conn.set_type_codec(typ, encoder=lambda v: json.dumps(v, default=str), decoder=json.loads,
                                  schema="pg_catalog")
    # Every id is a UUID; handle them as canonical strings in Python (dict keys, JSON, comparisons).
    # Binary format, so it also works for COPY (which has no text-codec path).
    await conn.set_type_codec("uuid", encoder=_uuid_bytes, decoder=_uuid_str, schema="pg_catalog", format="binary")


def _uuid_bytes(value) -> bytes:
    return (value if isinstance(value, uuid.UUID) else uuid.UUID(value)).bytes


def _uuid_str(data: bytes) -> str:
    return str(uuid.UUID(bytes=bytes(data)))


async def create_pool(min_size: int | None = None, max_size: int | None = None) -> asyncpg.Pool:
    # Retry so containers survive Postgres still starting up.
    for attempt in range(30):
        try:
            return await asyncpg.create_pool(
                settings.database_url,
                min_size=min_size or settings.db_pool_min,
                max_size=max_size or settings.db_pool_max,
                init=_init_conn,
                command_timeout=60,
            )
        except (OSError, asyncpg.CannotConnectNowError, asyncpg.TooManyConnectionsError):
            if attempt == 29:
                raise
            await asyncio.sleep(1)
    raise RuntimeError("unreachable")


# Postgres errors that mean "the transaction lost a race; run it again".
RETRYABLE_PG_ERRORS = (
    asyncpg.DeadlockDetectedError,
    asyncpg.SerializationError,
)


async def with_pg_retry(fn: Callable[[], Awaitable[T]], attempts: int = 5) -> T:
    for attempt in range(attempts):
        try:
            return await fn()
        except RETRYABLE_PG_ERRORS:
            if attempt == attempts - 1:
                raise
            await asyncio.sleep(random.uniform(0.005, 0.05) * (2 ** attempt))
    raise RuntimeError("unreachable")


# -------------------------------------------------------------------- redis

def create_redis() -> aioredis.Redis:
    return aioredis.from_url(settings.redis_url, decode_responses=True, socket_timeout=5)
