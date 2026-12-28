"""CSV payout batches: upload, progress, error report.

The upload only stores lines: one batch_rows row per physical CSV line, raw,
in one transaction with the batch and the idempotency record, then 202. The
worker (BatchIngestor) parses and validates. Keeping raw lines in Postgres
(not on a local disk) means any worker can pick a batch up and a crash loses
nothing.
"""

import asyncio
import csv
import hashlib
import io
import uuid
from typing import AsyncIterator, BinaryIO

import asyncpg

from pulsepay.bus import BATCH_UPLOADED, EventBus
from pulsepay.domain import CSV_COLUMNS, clean_raw_line, is_header
from pulsepay.errors import BadRequest, NotFound
from pulsepay.models import Batch, BatchStatus
from pulsepay.services.idempotency import IdempotencyStore, IdempotentResult
from pulsepay.telemetry import inject

MAX_ROWS = 500_000
COPY_CHUNK = 10_000


class BadUpload(BadRequest):
    pass


class LineReader:
    """Blocking, chunked reader over the uploaded file (run in a thread so the
    event loop stays responsive while 500k lines are read)."""

    def __init__(self, text) -> None:
        self._text = text
        self.line_no = 0

    def header(self) -> None:
        for line in self._text:
            self.line_no += 1
            if line.strip():
                if not is_header(line):
                    raise BadUpload(f"first line must be the header: {','.join(CSV_COLUMNS)}")
                return
        raise BadUpload("empty file")

    def chunk(self, batch_id: uuid.UUID, n: int) -> list[tuple]:
        out = []
        for line in self._text:
            self.line_no += 1
            if line.strip():  # blank lines are ignored
                out.append((batch_id, self.line_no, clean_raw_line(line)))
                if len(out) >= n:
                    break
        return out


class BatchService:
    def __init__(self, pool: asyncpg.Pool, idempotency: IdempotencyStore, bus: EventBus) -> None:
        self._pool = pool
        self._idempotency = idempotency
        self._bus = bus

    async def upload(self, tenant_id: str, filename: str | None, f: BinaryIO,
                     idempotency_key: str | None) -> IdempotentResult:
        file_hash = await asyncio.to_thread(self._sha256, f)
        req_hash = f"POST /tenants/{tenant_id}/payout-batches:{file_hash}"
        if idempotency_key:
            async with self._pool.acquire() as conn:
                prior = await self._idempotency.lookup(conn, idempotency_key, req_hash)
            if prior:
                return prior

        # newline=None: universal newlines, so a bare \r also ends a line.
        reader = LineReader(io.TextIOWrapper(f, encoding="utf-8", errors="replace", newline=None))
        await asyncio.to_thread(reader.header)

        async def store(conn: asyncpg.Connection) -> tuple[int, dict]:
            batch_id = uuid.uuid4()
            # The batch only becomes visible to workers when this transaction commits.
            await conn.execute(
                "INSERT INTO batches (id, tenant_id, filename, rows_total) VALUES ($1, $2, $3, 0)",
                batch_id, tenant_id, filename,
            )
            total = 0
            while records := await asyncio.to_thread(reader.chunk, batch_id, COPY_CHUNK):
                total += len(records)
                if total > MAX_ROWS:
                    raise BadUpload(f"CSV exceeds {MAX_ROWS} rows")
                await conn.copy_records_to_table("batch_rows", records=records,
                                                 columns=["batch_id", "line_no", "raw"])
            await conn.execute("UPDATE batches SET rows_total = $2 WHERE id = $1", batch_id, total)
            return 202, {"id": str(batch_id), "tenant_id": tenant_id,
                         "status": BatchStatus.QUEUED.value, "rows_total": total}

        async with self._pool.acquire() as conn, conn.transaction():
            if idempotency_key:
                result = await self._idempotency.run(conn, idempotency_key, req_hash, store)
            else:
                result = IdempotentResult(*await store(conn))
        if not result.replayed:
            # After commit: hand the batch to the workers. If this publish is
            # lost, the worker's reconciler finds the batch in Postgres anyway.
            await self._bus.publish_job(BATCH_UPLOADED, {"batch_id": result.body["id"], "tenant_id": tenant_id},
                                        headers=inject({}))
        return result

    async def get(self, batch_id: uuid.UUID) -> Batch:
        row = await self._pool.fetchrow("SELECT * FROM batches WHERE id = $1", batch_id)
        if row is None:
            raise NotFound("batch not found")
        return Batch.from_row(row)

    async def list(self, tenant_id: str, limit: int) -> list[Batch]:
        rows = await self._pool.fetch(
            "SELECT * FROM batches WHERE tenant_id = $1 ORDER BY created_at DESC LIMIT $2", tenant_id, limit)
        return [Batch.from_row(r) for r in rows]

    async def error_report(self, batch_id: uuid.UUID) -> AsyncIterator[str]:
        """Checks the batch exists (raises NotFound before any byte is sent),
        then returns a generator streaming the error CSV in ~64 KB pieces."""
        await self.get(batch_id)
        return self._stream_errors(batch_id)

    async def _stream_errors(self, batch_id: uuid.UUID) -> AsyncIterator[str]:
        buf = io.StringIO()
        writer = csv.writer(buf)
        writer.writerow(["line_no", "error", "raw_line"])
        async with self._pool.acquire() as conn, conn.transaction():
            async for r in conn.cursor(
                "SELECT line_no, error, raw FROM batch_rows WHERE batch_id = $1 AND error IS NOT NULL "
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
