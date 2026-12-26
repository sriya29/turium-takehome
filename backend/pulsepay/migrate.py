"""Applies backend/migrations/*.sql in order, exactly once each.

Run as a one-shot container before api/worker/dispatcher start. A Postgres
advisory lock makes concurrent runs safe.
"""

import asyncio
import pathlib

from pulsepay.infra import create_pool, log, setup_logging

MIGRATIONS_DIR = pathlib.Path(__file__).resolve().parent.parent / "migrations"
LOCK_ID = 727_001

logger = setup_logging("migrate")


async def main() -> None:
    pool = await create_pool(min_size=1, max_size=1)
    async with pool.acquire() as conn:
        await conn.execute("SELECT pg_advisory_lock($1)", LOCK_ID)
        try:
            await conn.execute(
                "CREATE TABLE IF NOT EXISTS schema_migrations ("
                " name TEXT PRIMARY KEY, applied_at TIMESTAMPTZ NOT NULL DEFAULT now())"
            )
            applied = {r["name"] for r in await conn.fetch("SELECT name FROM schema_migrations")}
            for path in sorted(MIGRATIONS_DIR.glob("*.sql")):
                if path.name in applied:
                    continue
                async with conn.transaction():
                    await conn.execute(path.read_text())
                    await conn.execute("INSERT INTO schema_migrations (name) VALUES ($1)", path.name)
                log(logger, "migration applied", name=path.name)
        finally:
            await conn.execute("SELECT pg_advisory_unlock($1)", LOCK_ID)
    await pool.close()
    log(logger, "migrations up to date")


if __name__ == "__main__":
    asyncio.run(main())
