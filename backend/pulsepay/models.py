"""Data model: one enum per Postgres enum type, one dataclass per table.

The values match the database exactly (CAPS), and StrEnum members are plain
strings, so they can be passed straight to asyncpg and compared with values
read back from Postgres.
"""

from __future__ import annotations

from dataclasses import dataclass, fields
from datetime import datetime, timezone
from enum import StrEnum
from typing import Any, Mapping


class AccountType(StrEnum):
    TREASURY = "TREASURY"  # a tenant's funding account; payouts are paid from it
    WALLET = "WALLET"      # holds money; the only type allowed in P2P transfers
    ESCROW = "ESCROW"      # the single global platform_fee_escrow


class TransferType(StrEnum):
    P2P = "P2P"        # POST /transfers, wallet -> wallet
    PAYOUT = "PAYOUT"  # settled payout: treasury -> recipient (amount - fee)
    FEE = "FEE"        # settled payout: treasury -> platform_fee_escrow (1%)


class BatchStatus(StrEnum):
    QUEUED = "QUEUED"          # uploaded, rows stored, waiting for a worker
    PROCESSING = "PROCESSING"  # rows being validated and turned into payouts
    SETTLING = "SETTLING"      # all rows processed; payouts being settled
    COMPLETED = "COMPLETED"    # no payout of this batch is still CREATED


class PayoutStatus(StrEnum):
    CREATED = "CREATED"
    SETTLED = "SETTLED"
    FAILED = "FAILED"


class RowFailure(StrEnum):
    INVALID = "INVALID"        # failed validation
    DUPLICATE = "DUPLICATE"    # a newer row for the same external_ref is in the file
    STALE = "STALE"            # the existing payout has a newer updated_at
    FINALIZED = "FINALIZED"    # the payout is already SETTLED/FAILED


class WebhookStatus(StrEnum):
    PENDING = "PENDING"        # waiting for (re)delivery
    DELIVERED = "DELIVERED"
    DEAD = "DEAD"              # gave up after max attempts; can be replayed
    SUPERSEDED = "SUPERSEDED"  # a newer version of the payout was already delivered


class MockMode(StrEnum):
    """Behaviour of the built-in mock webhook receiver (kept in Redis)."""
    OK = "ok"        # 200
    ERROR = "error"  # 500
    DELAY = "delay"  # 200 after 10s


class _Row:
    """Builds a dataclass from an asyncpg Record (or any mapping), ignoring extra columns."""

    @classmethod
    def from_row(cls, row: Mapping[str, Any]):
        names = {f.name for f in fields(cls)}  # type: ignore[arg-type]
        return cls(**{k: row[k] for k in row.keys() if k in names})


@dataclass(frozen=True)
class Tenant(_Row):
    id: str
    name: str
    webhook_url: str
    webhook_secret: str


@dataclass(frozen=True)
class Account(_Row):
    id: str
    name: str                # unique handle, e.g. wallet_alice
    tenant_id: str | None
    type: AccountType
    balance_cents: int
    opening_balance_cents: int


@dataclass(frozen=True)
class Transfer(_Row):
    id: str
    type: TransferType
    from_account_id: str
    to_account_id: str
    amount_cents: int
    payout_id: str | None
    created_at: datetime


@dataclass(frozen=True)
class IdempotencyKey(_Row):
    key: str
    request_hash: str
    response_code: int | None
    response_body: dict | None
    created_at: datetime


@dataclass(frozen=True)
class Batch(_Row):
    id: str
    tenant_id: str
    filename: str | None
    status: BatchStatus
    rows_total: int
    rows_processed: int
    rows_failed: int
    created_at: datetime
    started_at: datetime | None
    finished_at: datetime | None

    def rows_per_second(self) -> float:
        end = self.finished_at or datetime.now(timezone.utc)
        elapsed = (end - self.started_at).total_seconds() if self.started_at else 0
        return round(self.rows_processed / elapsed, 1) if elapsed > 0 else 0.0

    def progress(self) -> float:
        return round(self.rows_processed / self.rows_total, 4) if self.rows_total else 1.0

    def progress_view(self) -> dict:
        """JSON-ready: the API's batch response, and the live progress event."""
        out = {k: v.isoformat() if isinstance(v, datetime) else v for k, v in self.__dict__.items()}
        return {**out, "rows_per_second": self.rows_per_second(), "progress": self.progress()}


@dataclass(frozen=True)
class FailedBatchRow(_Row):
    batch_id: str
    line_no: int
    reason: RowFailure
    error: str
    external_ref: str | None
    raw: str


@dataclass(frozen=True)
class Payout(_Row):
    id: str
    tenant_id: str
    batch_id: str
    external_ref: str
    recipient_account_id: str
    amount_cents: int
    fee_cents: int | None
    status: PayoutStatus
    failure_reason: str | None
    source_updated_at: datetime
    version: int
    created_at: datetime
    updated_at: datetime
    recipient_name: str | None = None  # joined from accounts when listing


@dataclass(frozen=True)
class WebhookEvent(_Row):
    id: str
    tenant_id: str
    payout_id: str | None
    payout_version: int | None
    payload: dict
    status: WebhookStatus
    attempts: int
    next_attempt_at: datetime
    last_error: str | None
    last_latency_ms: int | None
    created_at: datetime
