"""UploadStore: uploaded CSV files, on a volume shared by the api and the worker.

The api saves each upload normalized: one physical line per "\\n"-terminated
line, cleaned by clean_raw_line (no NUL, no "\\r", at most MAX_LINE_CHARS + 1
characters). So the worker can resume reading at a byte offset, and
`batches.file_offset` / `file_line` are a complete checkpoint: no per-line
queue table is needed.

On more than one host this would be an object store (S3 and the like); the
interface stays the same: save once, read ranges.
"""

import io
import os
import uuid
from dataclasses import dataclass
from pathlib import Path
from typing import BinaryIO

from pulsepay.domain import CSV_COLUMNS, clean_raw_line, is_header
from pulsepay.errors import BadRequest

MAX_ROWS = 500_000


class BadUpload(BadRequest):
    pass


@dataclass(frozen=True)
class SavedUpload:
    tmp_path: Path
    rows_total: int    # non-blank lines after the header
    data_offset: int   # byte offset just after the header line
    header_line: int   # physical line number of the header


class UploadStore:
    def __init__(self, directory: str) -> None:
        self._dir = Path(directory)

    def path(self, batch_id: str) -> Path:
        return self._dir / f"{batch_id}.csv"

    def save(self, f: BinaryIO) -> SavedUpload:
        """Blocking (run it in a thread). Validates the header, counts rows and
        writes the normalized file to a temporary name; publish() names it
        after the batch."""
        f.seek(0)
        tmp = self._dir / f".upload-{uuid.uuid4().hex}"
        # newline=None: universal newlines, so a bare \r also ends a line.
        text = io.TextIOWrapper(f, encoding="utf-8", errors="replace", newline=None)
        rows, start = 0, None
        try:
            with open(tmp, "wb") as out:
                for line_no, line in enumerate(text, 1):
                    raw = clean_raw_line(line)
                    out.write(raw.encode() + b"\n")
                    if not raw.strip():
                        continue  # blank lines are ignored
                    if start is None:
                        if not is_header(raw):
                            raise BadUpload(f"first line must be the header: {','.join(CSV_COLUMNS)}")
                        start = (out.tell(), line_no)
                    else:
                        rows += 1
                        if rows > MAX_ROWS:
                            raise BadUpload(f"CSV exceeds {MAX_ROWS} rows")
                out.flush()
                os.fsync(out.fileno())
            if start is None:
                raise BadUpload("empty file")
        except BaseException:
            tmp.unlink(missing_ok=True)
            raise
        finally:
            text.detach()  # leave the caller's file open
        return SavedUpload(tmp, rows, start[0], start[1])

    def publish(self, saved: SavedUpload, batch_id: str) -> None:
        os.replace(saved.tmp_path, self.path(batch_id))

    def read(self, batch_id: str, offset: int, line_no: int, n: int) -> tuple[list[tuple[int, str]], int, int]:
        """Up to n non-blank lines starting at byte `offset`, where `line_no`
        is the last physical line already read. Returns
        ([(line_no, raw), ...], next_offset, next_line_no)."""
        out: list[tuple[int, str]] = []
        with open(self.path(batch_id), "rb") as f:
            f.seek(offset)
            while len(out) < n:
                b = f.readline()
                if not b:
                    break
                line_no += 1
                raw = b.rstrip(b"\n").decode()
                if raw.strip():
                    out.append((line_no, raw))
            return out, f.tell(), line_no
