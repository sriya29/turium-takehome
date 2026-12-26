"""CSV upload -> staging table (API side).

The API does no business validation here. It streams the CSV into
batch_staging with COPY, in one transaction with the batch row and the
idempotency record, then returns 202. The worker does the rest. Keeping the
raw rows in Postgres (rather than on a local disk) means any worker replica
can pick the batch up and a crash loses nothing.
"""

import asyncio
import csv
import hashlib
import io
import uuid
from typing import BinaryIO

import asyncpg

from pulsepay.domain import CSV_COLUMNS
from pulsepay.idempotency import lookup, run_idempotent

MAX_ROWS = 500_000
COPY_CHUNK = 10_000
STAGING_COLUMNS = ["batch_id", "line_no", "external_ref", "recipient_account_id",
                   "amount_cents", "updated_at", "col_count"]


class BadUpload(ValueError):
    pass


def _file_sha256(f: BinaryIO) -> str:
    h = hashlib.sha256()
    f.seek(0)
    while chunk := f.read(1 << 20):
        h.update(chunk)
    f.seek(0)
    return h.hexdigest()


MAX_FIELD_CHARS = 256  # longer values are invalid anyway (refs <= 128); keeps error reports bounded


def parse_line(line: str) -> list[str]:
    """Parse ONE physical CSV line, never more.

    Payout files never need multi-line quoted fields, so each line is parsed
    on its own. A malformed line (unclosed quote, NUL byte, a megabyte-long
    field) therefore becomes exactly one invalid row in the error report
    instead of swallowing the rest of the file or failing the upload."""
    # NUL cannot be stored in Postgres TEXT; U+FFFD keeps the row visibly corrupt
    # (validation rejects it) instead of silently "repairing" it.
    line = line.rstrip("\r\n").replace("\x00", "\ufffd")
    if '"' not in line:
        fields = line.split(",")
    else:
        try:
            fields = next(csv.reader([line], strict=False), [])
        except csv.Error:
            fields = [line]
    return [f[:MAX_FIELD_CHARS] for f in fields]


def _header_index(header: list[str]) -> list[int]:
    names = [h.strip().lower().lstrip("\ufeff") for h in header]
    try:
        return [names.index(c) for c in CSV_COLUMNS]
    except ValueError:
        raise BadUpload(f"CSV header must contain columns: {', '.join(CSV_COLUMNS)}") from None


class _LineReader:
    """Blocking, chunked reader over the uploaded file. Runs in a thread so
    the event loop stays responsive while 500k rows are parsed."""

    def __init__(self, text) -> None:
        self._text = text
        self.line_no = 0

    def header(self) -> list[str]:
        for line in self._text:
            self.line_no += 1
            if line.strip():
                return parse_line(line)
        raise BadUpload("empty file")

    def chunk(self, idx: list[int], batch_id: uuid.UUID, n: int) -> list[tuple]:
        out = []
        for line in self._text:
            self.line_no += 1
            if not line.strip():
                continue  # blank line
            row = parse_line(line)
            fields = [row[i] if i < len(row) else None for i in idx]
            out.append((batch_id, self.line_no, *fields, len(row)))
            if len(out) >= n:
                break
        return out


async def stage_upload(
    pool: asyncpg.Pool, tenant_id: str, filename: str | None, f: BinaryIO, idempotency_key: str | None
) -> tuple[int, dict, bool]:
    file_hash = await asyncio.to_thread(_file_sha256, f)
    req_hash = f"{tenant_id}:{file_hash}"
    scope = f"payout-batches:{tenant_id}"

    if idempotency_key:
        async with pool.acquire() as conn:
            prior = await lookup(conn, scope, idempotency_key, req_hash)
        if prior:
            return prior[0], prior[1], True

    # newline=None: universal newlines, so a bare \r also ends a line.
    reader = _LineReader(io.TextIOWrapper(f, encoding="utf-8", errors="replace", newline=None))
    idx = _header_index(await asyncio.to_thread(reader.header))

    async def handler(conn: asyncpg.Connection) -> tuple[int, dict]:
        batch_id = uuid.uuid4()
        await conn.execute(
            "INSERT INTO payout_batches (id, tenant_id, filename, status) VALUES ($1, $2, $3, 'RECEIVING')",
            batch_id, tenant_id, filename,
        )
        total = 0
        while True:
            records = await asyncio.to_thread(reader.chunk, idx, batch_id, COPY_CHUNK)
            if not records:
                break
            total += len(records)
            if total > MAX_ROWS:
                raise BadUpload(f"CSV exceeds {MAX_ROWS} rows")
            await conn.copy_records_to_table("batch_staging", records=records, columns=STAGING_COLUMNS)
        # Only now does the batch become visible to workers (on commit).
        await conn.execute(
            "UPDATE payout_batches SET status = 'QUEUED', rows_total = $2 WHERE id = $1", batch_id, total,
        )
        return 202, {"id": str(batch_id), "tenant_id": tenant_id, "status": "QUEUED", "rows_total": total}

    async with pool.acquire() as conn, conn.transaction():
        if idempotency_key:
            return await run_idempotent(conn, scope, idempotency_key, req_hash, handler)
        status, body = await handler(conn)
        return status, body, False
