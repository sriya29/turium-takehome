"""CSV payout batches: upload, progress, error report.

The upload validates the header, counts the rows and saves the file
(UploadStore), then records the batch with its read checkpoint at the first
data line, in one transaction with the idempotency record, then 202. The
worker (BatchIngestor) reads, parses and validates from the checkpoint.
"""

import asyncio
import csv
import hashlib
import io
from typing import AsyncIterator, BinaryIO

import asyncpg

from pulsepay.bus import BATCH_UPLOADED, EventBus
from pulsepay.errors import NotFound
from pulsepay.models import Batch, BatchStatus
from pulsepay.services.idempotency import IdempotencyStore, IdempotentResult
from pulsepay.telemetry import inject
from pulsepay.uploads import UploadStore


class BatchService:
    def __init__(self, pool: asyncpg.Pool, idempotency: IdempotencyStore, bus: EventBus,
                 uploads: UploadStore) -> None:
        self._pool = pool
        self._idempotency = idempotency
        self._bus = bus
        self._uploads = uploads

    async def upload(self, tenant_id: str, filename: str | None, f: BinaryIO,
                     idempotency_key: str | None) -> IdempotentResult:
        file_hash = await asyncio.to_thread(self._sha256, f)
        req_hash = f"POST /tenants/{tenant_id}/payout-batches:{file_hash}"
        if idempotency_key:
            async with self._pool.acquire() as conn:
                prior = await self._idempotency.lookup(conn, idempotency_key, req_hash)
            if prior:
                return prior

        saved = await asyncio.to_thread(self._uploads.save, f)

        async def store(conn: asyncpg.Connection) -> tuple[int, dict]:
            # The batch only becomes visible to workers when this transaction commits.
            batch_id = await conn.fetchval(
                "INSERT INTO batches (tenant_id, filename, rows_total, file_offset, file_line) "
                "VALUES ($1, $2, $3, $4, $5) RETURNING id",
                tenant_id, filename, saved.rows_total, saved.data_offset, saved.header_line,
            )
            self._uploads.publish(saved, batch_id)  # if the commit fails, an orphan file is harmless
            return 202, {"id": batch_id, "tenant_id": tenant_id,
                         "status": BatchStatus.QUEUED.value, "rows_total": saved.rows_total}

        try:
            async with self._pool.acquire() as conn, conn.transaction():
                if idempotency_key:
                    result = await self._idempotency.run(conn, idempotency_key, req_hash, store)
                else:
                    result = IdempotentResult(*await store(conn))
        finally:
            saved.tmp_path.unlink(missing_ok=True)  # still there if store() did not run (replay)
        if not result.replayed:
            # After commit: hand the batch to the workers. If this publish is
            # lost, the worker's reconciler finds the batch in Postgres anyway.
            await self._bus.publish_job(BATCH_UPLOADED, {"batch_id": result.body["id"], "tenant_id": tenant_id},
                                        headers=inject({}))
        return result

    async def get(self, batch_id: str) -> Batch:
        row = await self._pool.fetchrow("SELECT * FROM batches WHERE id = $1", batch_id)
        if row is None:
            raise NotFound("batch not found")
        return Batch.from_row(row)

    async def list(self, tenant_id: str, limit: int) -> list[Batch]:
        rows = await self._pool.fetch(
            "SELECT * FROM batches WHERE tenant_id = $1 ORDER BY created_at DESC LIMIT $2", tenant_id, limit)
        return [Batch.from_row(r) for r in rows]

    async def error_report(self, batch_id: str) -> AsyncIterator[str]:
        """Checks the batch exists (raises NotFound before any byte is sent),
        then returns a generator streaming the error CSV in ~64 KB pieces."""
        await self.get(batch_id)
        return self._stream_errors(batch_id)

    async def _stream_errors(self, batch_id: str) -> AsyncIterator[str]:
        buf = io.StringIO()
        writer = csv.writer(buf)
        writer.writerow(["line_no", "reason", "external_ref", "error", "raw_line"])
        async with self._pool.acquire() as conn, conn.transaction():
            async for r in conn.cursor(
                "SELECT line_no, reason, external_ref, error, raw FROM failed_batch_rows WHERE batch_id = $1 "
                "ORDER BY line_no", batch_id, prefetch=2000):
                writer.writerow(list(r.values()))
                if buf.tell() > 64_000:
                    yield buf.getvalue()
                    buf.seek(0)
                    buf.truncate()
        yield buf.getvalue()

    @staticmethod
    def _sha256(f: BinaryIO) -> str:
        h = hashlib.sha256()
        f.seek(0)
        while chunk := f.read(1 << 20):
            h.update(chunk)
        f.seek(0)
        return h.hexdigest()
