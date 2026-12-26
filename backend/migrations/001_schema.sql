-- PulsePay schema. Money is always integer cents (BIGINT); never floats.

CREATE TABLE tenants (
    id              TEXT PRIMARY KEY,
    name            TEXT NOT NULL,
    webhook_url     TEXT NOT NULL,
    webhook_secret  TEXT NOT NULL,
    treasury_account_id TEXT NOT NULL,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Every unit of money lives in exactly one account. The CHECK constraint is
-- the last line of defence: even a buggy code path cannot commit a negative
-- balance.
CREATE TABLE accounts (
    id            TEXT PRIMARY KEY,
    tenant_id     TEXT REFERENCES tenants(id),
    kind          TEXT NOT NULL CHECK (kind IN ('treasury', 'wallet', 'escrow')),
    balance_cents BIGINT NOT NULL DEFAULT 0 CHECK (balance_cents >= 0),
    created_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Append-only audit trail. For every account: SUM(delta_cents) == balance_cents.
CREATE TABLE ledger_entries (
    id          BIGSERIAL PRIMARY KEY,
    txn_ref     TEXT NOT NULL,
    account_id  TEXT NOT NULL REFERENCES accounts(id),
    delta_cents BIGINT NOT NULL,
    kind        TEXT NOT NULL,   -- mint | transfer | payout | payout_fee
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX ledger_entries_account_idx ON ledger_entries (account_id);

-- Money is only ever created by seeding ("mint"). SUM(accounts.balance_cents)
-- must always equal total_minted_cents.
CREATE TABLE system_meta (
    key   TEXT PRIMARY KEY,
    value BIGINT NOT NULL
);

-- Idempotency records are written in the SAME transaction as the side effect
-- they protect, so "effect happened" and "response recorded" commit together.
CREATE TABLE idempotency_keys (
    scope         TEXT NOT NULL,
    key           TEXT NOT NULL,
    request_hash  TEXT NOT NULL,
    response_code INT,
    response_body JSONB,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (scope, key)
);

CREATE TABLE transfers (
    id              UUID PRIMARY KEY,
    from_account_id TEXT NOT NULL REFERENCES accounts(id),
    to_account_id   TEXT NOT NULL REFERENCES accounts(id),
    amount_cents    BIGINT NOT NULL CHECK (amount_cents > 0),
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE payout_batches (
    id                   UUID PRIMARY KEY,
    tenant_id            TEXT NOT NULL REFERENCES tenants(id),
    filename             TEXT,
    -- QUEUED -> INGESTING -> SETTLING -> COMPLETED
    status               TEXT NOT NULL,
    rows_total           INT NOT NULL DEFAULT 0,
    rows_processed       INT NOT NULL DEFAULT 0,
    rows_invalid         INT NOT NULL DEFAULT 0,
    rows_skipped         INT NOT NULL DEFAULT 0,  -- stale / superseded / already-final
    payouts_created      INT NOT NULL DEFAULT 0,
    payouts_updated      INT NOT NULL DEFAULT 0,
    settled_count        INT NOT NULL DEFAULT 0,
    failed_count         INT NOT NULL DEFAULT 0,
    settled_volume_cents BIGINT NOT NULL DEFAULT 0,
    lease_owner          TEXT,
    lease_expires_at     TIMESTAMPTZ,
    created_at           TIMESTAMPTZ NOT NULL DEFAULT now(),
    ingest_started_at    TIMESTAMPTZ,
    ingest_finished_at   TIMESTAMPTZ,
    completed_at         TIMESTAMPTZ
);
CREATE INDEX payout_batches_tenant_idx ON payout_batches (tenant_id, created_at DESC);
CREATE INDEX payout_batches_active_idx ON payout_batches (created_at)
    WHERE status IN ('QUEUED', 'INGESTING');

-- Raw CSV rows, written by the API with COPY and consumed (deleted) by the
-- worker chunk by chunk inside the same transaction that applies them.
-- Whatever is left here is, by definition, not yet applied.
CREATE TABLE batch_staging (
    batch_id             UUID NOT NULL REFERENCES payout_batches(id),
    line_no              INT NOT NULL,
    external_ref         TEXT,
    recipient_account_id TEXT,
    amount_cents         TEXT,
    updated_at           TEXT,
    col_count            INT NOT NULL,
    PRIMARY KEY (batch_id, line_no)
);

CREATE TABLE batch_row_errors (
    batch_id             UUID NOT NULL REFERENCES payout_batches(id),
    line_no              INT NOT NULL,
    error_type           TEXT NOT NULL,  -- invalid | skipped
    error                TEXT NOT NULL,
    external_ref         TEXT,
    recipient_account_id TEXT,
    amount_cents         TEXT,
    updated_at           TEXT,
    PRIMARY KEY (batch_id, line_no)
);

CREATE TABLE payouts (
    id                   BIGSERIAL PRIMARY KEY,
    tenant_id            TEXT NOT NULL REFERENCES tenants(id),
    external_ref         TEXT NOT NULL,
    recipient_account_id TEXT NOT NULL,
    amount_cents         BIGINT NOT NULL CHECK (amount_cents > 0),
    fee_cents            BIGINT,
    status               TEXT NOT NULL CHECK (status IN ('CREATED', 'SETTLED', 'FAILED')),
    failure_reason       TEXT,
    source_updated_at    TIMESTAMPTZ NOT NULL,  -- the CSV's updated_at (last-writer-wins key)
    batch_id             UUID NOT NULL REFERENCES payout_batches(id),
    version              INT NOT NULL DEFAULT 1,  -- bumped on every state change; sent in webhooks
    created_at           TIMESTAMPTZ NOT NULL DEFAULT now(),
    modified_at          TIMESTAMPTZ NOT NULL DEFAULT now(),
    finalized_at         TIMESTAMPTZ,  -- when it became SETTLED or FAILED
    UNIQUE (tenant_id, external_ref)
);
-- Keyset pagination for the explorer.
CREATE INDEX payouts_tenant_id_idx ON payouts (tenant_id, id DESC);
-- Settlement queue: small, only contains not-yet-settled payouts.
CREATE INDEX payouts_pending_idx ON payouts (tenant_id, id) WHERE status = 'CREATED';
-- Analytics over the last 24h without touching the heap.
CREATE INDEX payouts_analytics_idx ON payouts (tenant_id, finalized_at)
    INCLUDE (status, amount_cents, recipient_account_id)
    WHERE finalized_at IS NOT NULL;

-- Transactional outbox for webhooks. Rows are inserted in the same
-- transaction as the payout state change they describe.
--
-- Claiming an event pushes next_attempt_at forward by a lease; if the
-- dispatcher dies mid-delivery the event simply becomes due again.
CREATE TABLE webhook_events (
    id               BIGSERIAL PRIMARY KEY,
    tenant_id        TEXT NOT NULL REFERENCES tenants(id),
    payout_id        BIGINT,
    payout_version   INT,
    event_type       TEXT NOT NULL,
    payload          JSONB NOT NULL,
    status           TEXT NOT NULL DEFAULT 'PENDING'
                     CHECK (status IN ('PENDING', 'DELIVERED', 'DEAD', 'SUPERSEDED')),
    attempts         INT NOT NULL DEFAULT 0,
    next_attempt_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    last_error       TEXT,
    last_status_code INT,
    last_latency_ms  INT,
    created_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    delivered_at     TIMESTAMPTZ
);
CREATE INDEX webhook_events_due_idx ON webhook_events (tenant_id, next_attempt_at, id)
    WHERE status = 'PENDING';
CREATE INDEX webhook_events_delivered_idx ON webhook_events (payout_id, payout_version)
    WHERE status = 'DELIVERED' AND payout_id IS NOT NULL;
CREATE INDEX webhook_events_dead_idx ON webhook_events (tenant_id, id DESC)
    WHERE status = 'DEAD';
