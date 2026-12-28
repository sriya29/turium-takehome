"""Pure business rules, kept free of I/O so they are trivially unit-testable."""

import base64
import csv
import hashlib
import hmac
import json
import random
import re
import uuid
from dataclasses import dataclass
from datetime import datetime, timezone

PLATFORM_FEE_ESCROW = "platform_fee_escrow"  # account name
FEE_BASIS_POINTS = 100  # 1%

MAX_AMOUNT_CENTS = 10_000_000_000  # $100M per payout: sanity bound
_REF_RE = re.compile(r"^[A-Za-z0-9_\-:.]{1,128}$")

# Seed rows (tenants, accounts) have UUIDv5(SEED_NAMESPACE, name): see 002_seed.sql.
SEED_NAMESPACE = uuid.uuid5(uuid.NAMESPACE_DNS, "pulsepay")


def seed_id(name: str) -> str:
    return str(uuid.uuid5(SEED_NAMESPACE, name))


def parse_uuid(value: str | None) -> str | None:
    """Canonical lowercase form of a UUID string, or None if it isn't one."""
    try:
        return str(uuid.UUID((value or "").strip()))
    except ValueError:
        return None


# --------------------------------------------------------------------- fees

def platform_fee(amount_cents: int) -> int:
    """1% fee, rounded half-up to the cent. The recipient gets amount - fee,
    so debit == credit + fee exactly and no money is created or lost."""
    return (amount_cents * FEE_BASIS_POINTS + 5_000) // 10_000


# ---------------------------------------------------------------- CSV rows

CSV_COLUMNS = ("external_ref", "recipient_account_id", "amount_cents", "updated_at")
# A valid line is ~250 characters at most; anything far longer is rejected
# (and stored truncated, so one bad line can't bloat the database).
MAX_LINE_CHARS = 1000


def clean_raw_line(line: str) -> str:
    """What the upload stores for one physical line. NUL cannot be stored in
    Postgres TEXT; U+FFFD keeps the line visibly corrupt (validation rejects
    it) instead of silently "repairing" it."""
    return line.rstrip("\r\n").replace("\x00", "\ufffd")[: MAX_LINE_CHARS + 1]


def parse_line(line: str) -> list[str]:
    """Split ONE physical CSV line into fields, never more. Payout files don't
    need multi-line quoted fields, so a malformed line (unclosed quote, stray
    NUL, huge field) stays one invalid row instead of swallowing the rest of
    the file."""
    if '"' not in line:
        return line.split(",")
    try:
        return next(csv.reader([line], strict=False), [])
    except csv.Error:
        return [line]


def is_header(line: str) -> bool:
    return [f.strip().lower().lstrip("\ufeff") for f in parse_line(line)] == list(CSV_COLUMNS)


@dataclass(frozen=True)
class PayoutRow:
    line_no: int
    external_ref: str
    recipient_account_id: str
    amount_cents: int
    updated_at: datetime


class RowError(ValueError):
    pass


def parse_timestamp(value: str) -> datetime:
    value = value.strip()
    if not value:
        raise RowError("updated_at is empty")
    if value.isdigit():  # unix epoch seconds
        return datetime.fromtimestamp(int(value), tz=timezone.utc)
    try:
        ts = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        raise RowError(f"updated_at is not ISO-8601: {value[:40]!r}") from None
    if ts.tzinfo is None:
        ts = ts.replace(tzinfo=timezone.utc)
    return ts


def validate_row(line_no: int, col_count: int, external_ref: str | None, recipient: str | None,
                 amount: str | None, updated_at: str | None) -> PayoutRow:
    """Turn one raw staged CSV row into a PayoutRow or raise RowError."""
    if col_count != len(CSV_COLUMNS):
        raise RowError(f"expected {len(CSV_COLUMNS)} columns, got {col_count}")
    external_ref = (external_ref or "").strip()
    recipient = (recipient or "").strip()
    amount = (amount or "").strip()
    if not _REF_RE.match(external_ref):
        raise RowError("external_ref missing or invalid")
    recipient_id = parse_uuid(recipient)
    if recipient_id is None:
        raise RowError("recipient_account_id is not a UUID")
    if not re.fullmatch(r"\d{1,12}", amount):
        raise RowError(f"amount_cents is not a positive integer: {amount[:20]!r}")
    amount_cents = int(amount)
    if amount_cents <= 0 or amount_cents > MAX_AMOUNT_CENTS:
        raise RowError(f"amount_cents out of range: {amount_cents}")
    return PayoutRow(line_no, external_ref, recipient_id, amount_cents, parse_timestamp(updated_at or ""))


def validate_line(line_no: int, raw: str) -> PayoutRow:
    """Parse and validate one stored CSV line, or raise RowError."""
    if len(raw) > MAX_LINE_CHARS:
        raise RowError(f"line is longer than {MAX_LINE_CHARS} characters")
    f = parse_line(raw)
    padded = (f + [None] * len(CSV_COLUMNS))[: len(CSV_COLUMNS)]
    return validate_row(line_no, len(f), *padded)


def dedupe_latest(rows: list[PayoutRow]) -> tuple[list[PayoutRow], list[PayoutRow]]:
    """Within one chunk keep only the newest row per external_ref (ties: the
    later line wins). Returns (winners, losers). Postgres' ON CONFLICT cannot
    touch the same row twice in one statement, so this is also required."""
    best: dict[str, PayoutRow] = {}
    losers: list[PayoutRow] = []
    for row in rows:
        cur = best.get(row.external_ref)
        if cur is None:
            best[row.external_ref] = row
        elif (row.updated_at, row.line_no) > (cur.updated_at, cur.line_no):
            losers.append(cur)
            best[row.external_ref] = row
        else:
            losers.append(row)
    return list(best.values()), losers


# --------------------------------------------------------------- idempotency

def request_hash(*parts: object) -> str:
    h = hashlib.sha256()
    for p in parts:
        h.update(json.dumps(p, sort_keys=True, default=str).encode())
        h.update(b"\x00")
    return h.hexdigest()


# ------------------------------------------------------------------ webhooks

def sign_webhook(secret: str, timestamp: int, body: bytes) -> str:
    mac = hmac.new(secret.encode(), f"{timestamp}.".encode() + body, hashlib.sha256).hexdigest()
    return f"t={timestamp},v1={mac}"


def verify_webhook(secret: str, header: str, body: bytes, now: int, tolerance_s: int = 300) -> bool:
    try:
        parts = dict(p.split("=", 1) for p in header.split(","))
        ts = int(parts["t"])
        expected = sign_webhook(secret, ts, body)
    except (KeyError, ValueError):
        return False
    return abs(now - ts) <= tolerance_s and hmac.compare_digest(expected, header)


def backoff_seconds(attempt: int, base: float, cap: float) -> float:
    """Exponential backoff with full jitter. attempt is 1-based."""
    return random.uniform(0.5, 1.0) * min(cap, base * (2 ** (attempt - 1)))


def is_retryable_status(status: int) -> bool:
    return status >= 500 or status in (408, 409, 425, 429)


# ---------------------------------------------------------------- pagination

def encode_cursor(data: dict) -> str:
    return base64.urlsafe_b64encode(json.dumps(data, separators=(",", ":")).encode()).decode().rstrip("=")


def decode_cursor(cursor: str) -> dict:
    padded = cursor + "=" * (-len(cursor) % 4)
    try:
        data = json.loads(base64.urlsafe_b64decode(padded))
    except Exception:
        raise ValueError("invalid cursor") from None
    if not isinstance(data, dict):
        raise ValueError("invalid cursor")
    return data
