"""Request and response models: the HTTP contract, and the OpenAPI docs at /docs."""

from datetime import datetime
from typing import Any
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field

from pulsepay.models import AccountType, Batch, BatchStatus, MockMode, PayoutStatus, TransferType


class _Out(BaseModel):
    model_config = ConfigDict(from_attributes=True)  # build from the dataclasses in pulsepay.models


# ------------------------------------------------------------------ system

class HealthOut(BaseModel):
    status: str


class TenantOut(BaseModel):
    id: str
    name: str
    webhook_url: str
    treasury_account_id: str
    treasury_balance_cents: int
    mock_mode: MockMode


class AccountOut(_Out):
    id: str
    tenant_id: str | None
    type: AccountType
    balance_cents: int
    opening_balance_cents: int


class SystemBalanceOut(BaseModel):
    total_balance_cents: int
    total_minted_cents: int = Field(description="Sum of opening balances: the only money that exists")
    platform_fee_escrow_cents: int
    negative_accounts: int
    consistent: bool


class AccountMismatch(BaseModel):
    id: str
    balance_cents: int
    expected_cents: int


class InvariantsOut(SystemBalanceOut):
    account_mismatches: list[AccountMismatch]
    payout_transfer_mismatches: int
    ok: bool


# --------------------------------------------------------------- transfers

class TransferIn(BaseModel):
    from_account_id: str = Field(min_length=1, max_length=64)
    to_account_id: str = Field(min_length=1, max_length=64)
    amount_cents: int = Field(gt=0, le=1_000_000_000_000)


class TransferOut(BaseModel):
    id: int
    type: TransferType
    from_account_id: str
    to_account_id: str
    amount_cents: int
    from_balance_cents: int
    to_balance_cents: int


class BusinessError(BaseModel):
    error: str
    message: str


# ----------------------------------------------------------------- batches

class BatchCreatedOut(BaseModel):
    id: UUID
    tenant_id: str
    status: BatchStatus
    rows_total: int


class BatchOut(_Out):
    id: UUID
    tenant_id: str
    filename: str | None
    status: BatchStatus
    rows_total: int
    rows_processed: int
    rows_failed: int
    created_at: datetime
    started_at: datetime | None
    finished_at: datetime | None
    rows_per_second: float
    progress: float

    @classmethod
    def from_batch(cls, b: Batch) -> "BatchOut":
        return cls(**b.__dict__, rows_per_second=b.rows_per_second(), progress=b.progress())


# ----------------------------------------------------------------- payouts

class PayoutOut(_Out):
    id: int
    tenant_id: str
    batch_id: UUID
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


class PayoutPage(BaseModel):
    items: list[PayoutOut]
    next_cursor: str | None = Field(description="Pass as ?cursor= for the next (older) page; null on the last page")


# --------------------------------------------------------------- analytics

class TopRecipient(BaseModel):
    recipient_account_id: str
    volume_cents: int
    payouts: int


class AnalyticsOut(BaseModel):
    tenant_id: str
    window: str
    total_volume_cents: int
    settled_count: int
    failed_count: int
    failure_rate: float
    top_recipients: list[TopRecipient]
    computed_at_epoch: float
    query_ms: float
    cache: str = Field(description="hit | stale | miss")
    age_seconds: float


# ---------------------------------------------------------------- webhooks

class Latency(BaseModel):
    p50: int | None
    p95: int | None
    max: int | None
    samples: int


class WebhookStatsOut(BaseModel):
    tenant_id: str
    queued: int
    retrying: int
    dead: int
    count_cap: int = Field(description="A count equal to this means 'at least this many'")
    latency_ms: Latency
    receiver: dict[str, int] = Field(description="What the mock receiver saw: applied, ignored_stale, returned_500, …")
    mock_mode: MockMode


class DeadEventOut(BaseModel):
    id: int
    payout_id: int | None
    payout_version: int | None
    event_type: str | None
    attempts: int
    last_error: str | None
    last_latency_ms: int | None
    created_at: datetime


class ReplayOut(BaseModel):
    id: int
    status: str


class ReplayAllOut(BaseModel):
    replayed: int


class ModeIn(BaseModel):
    mode: MockMode


class ModeOut(BaseModel):
    tenant_id: str
    mode: MockMode


# ------------------------------------------------------------------ stress

class BurstIn(BaseModel):
    slow_tenant: str = "globex"
    healthy_tenant: str = "acme"
    events_per_tenant: int = Field(200, ge=1, le=5000)
    set_slow_mode: bool = True


StressReport = dict[str, Any]  # diagnostic output; shape documented in services/stress.py
