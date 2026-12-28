-- PulsePay schema. Money is always integer cents (BIGINT), never floats.
-- Every id is a UUID. Rows created at runtime get UUIDv7 (time-ordered: new
-- rows sort after old ones, so keyset pagination and B-tree locality work as
-- with a sequence). Seed rows get UUIDv5 derived from their unique name.

CREATE EXTENSION IF NOT EXISTS "uuid-ossp";  -- uuid_generate_v5 for the seed

-- RFC 9562 UUIDv7: 48-bit Unix ms timestamp, then random bits (Postgres 16 has no built-in).
CREATE FUNCTION uuid_generate_v7() RETURNS uuid LANGUAGE sql VOLATILE AS $$
    SELECT encode(
        set_bit(set_bit(
            overlay(uuid_send(gen_random_uuid())
                    PLACING substring(int8send(floor(extract(epoch FROM clock_timestamp()) * 1000)::bigint) FROM 3)
                    FROM 1 FOR 6),
            52, 1), 53, 1),
        'hex')::uuid
$$;

CREATE TYPE account_type   AS ENUM ('TREASURY', 'WALLET', 'ESCROW');
CREATE TYPE transfer_type  AS ENUM ('P2P', 'PAYOUT', 'FEE');
CREATE TYPE batch_status   AS ENUM ('QUEUED', 'PROCESSING', 'SETTLING', 'COMPLETED');
CREATE TYPE payout_status  AS ENUM ('CREATED', 'SETTLED', 'FAILED');
CREATE TYPE row_failure    AS ENUM ('INVALID', 'DUPLICATE', 'STALE', 'FINALIZED');
CREATE TYPE webhook_status AS ENUM ('PENDING', 'DELIVERED', 'DEAD', 'SUPERSEDED');

CREATE TABLE tenants (
    id             UUID PRIMARY KEY DEFAULT uuid_generate_v7(),
    name           TEXT NOT NULL UNIQUE,     -- handle, e.g. acme
    webhook_url    TEXT NOT NULL,
    webhook_secret TEXT NOT NULL            -- HMAC key for signing this tenant's webhooks
);

-- Every cent lives in exactly one account. Total funds are consistent while
-- SUM(balance_cents) == SUM(opening_balance_cents); money is never created.
CREATE TABLE accounts (
    id                    UUID PRIMARY KEY DEFAULT uuid_generate_v7(),
    name                  TEXT NOT NULL UNIQUE,  -- handle, e.g. wallet_alice, rcp_00001
    tenant_id             UUID REFERENCES tenants (id),
    type                  account_type NOT NULL,
    balance_cents         BIGINT NOT NULL CHECK (balance_cents >= 0),
    opening_balance_cents BIGINT NOT NULL CHECK (opening_balance_cents >= 0)
);
-- A tenant funds its payouts from exactly one treasury.
CREATE UNIQUE INDEX accounts_one_treasury_per_tenant ON accounts (tenant_id) WHERE type = 'TREASURY';
-- Exactly one global platform_fee_escrow.
CREATE UNIQUE INDEX accounts_one_escrow ON accounts ((true)) WHERE type = 'ESCROW';

-- Uploaded CSV files. QUEUED -> PROCESSING -> SETTLING -> COMPLETED
CREATE TABLE batches (
    id             UUID PRIMARY KEY DEFAULT uuid_generate_v7(),
    tenant_id      UUID NOT NULL REFERENCES tenants (id),
    filename       TEXT,
    status         batch_status NOT NULL DEFAULT 'QUEUED',
    rows_total     INT NOT NULL,
    rows_processed INT NOT NULL DEFAULT 0,
    rows_failed    INT NOT NULL DEFAULT 0,  -- = rows in failed_batch_rows
    -- Read checkpoint into the uploaded file (UploadStore): the worker advances
    -- it in the same transaction that applies the lines it read.
    file_offset    BIGINT NOT NULL,         -- next byte to read
    file_line      INT NOT NULL,            -- last physical line read
    created_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    started_at     TIMESTAMPTZ,
    finished_at    TIMESTAMPTZ               -- last row processed
);
CREATE INDEX batches_tenant_idx ON batches (tenant_id, created_at DESC);

-- Lines the worker rejected: the error CSV. Applied lines need no record of
-- their own: their payout carries batch_id and external_ref.
CREATE TABLE failed_batch_rows (
    batch_id     UUID NOT NULL REFERENCES batches (id),
    line_no      INT  NOT NULL,
    reason       row_failure NOT NULL,
    error        TEXT NOT NULL,   -- detail, e.g. which field is invalid
    external_ref TEXT,            -- NULL when the line could not be parsed
    raw          TEXT NOT NULL,
    PRIMARY KEY (batch_id, line_no)
);

-- One payout per (tenant, external_ref). CREATED -> SETTLED | FAILED.
CREATE TABLE payouts (
    id                   UUID PRIMARY KEY DEFAULT uuid_generate_v7(),
    tenant_id            UUID NOT NULL REFERENCES tenants (id),
    batch_id             UUID NOT NULL REFERENCES batches (id),  -- the batch that last wrote it
    external_ref         TEXT NOT NULL,
    recipient_account_id UUID NOT NULL,          -- not a FK: an unknown recipient is a FAILED payout
    amount_cents         BIGINT NOT NULL CHECK (amount_cents > 0),
    fee_cents            BIGINT,
    status               payout_status NOT NULL DEFAULT 'CREATED',
    failure_reason       TEXT,
    source_updated_at    TIMESTAMPTZ NOT NULL,   -- the CSV's updated_at: newest wins
    version              INT NOT NULL DEFAULT 1, -- +1 on every state change; sent in webhooks
    created_at           TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at           TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (tenant_id, external_ref)
);
-- Keyset pagination for the explorer (newest first).
CREATE INDEX payouts_tenant_id_idx ON payouts (tenant_id, id DESC);
-- Settlement queue: only payouts still waiting to settle.
CREATE INDEX payouts_pending_idx ON payouts (batch_id, id) WHERE status = 'CREATED';
-- 24h analytics as an index-only scan over finalized payouts.
CREATE INDEX payouts_analytics_idx ON payouts (tenant_id, updated_at)
    INCLUDE (status, amount_cents, recipient_account_id) WHERE status <> 'CREATED';

-- Every money movement. P2P: wallet -> wallet. A settled payout writes a
-- PAYOUT row (treasury -> recipient, amount - fee) and a FEE row
-- (treasury -> escrow). Per account: balance == opening + in - out.
CREATE TABLE transfers (
    id              UUID PRIMARY KEY DEFAULT uuid_generate_v7(),
    type            transfer_type NOT NULL,
    from_account_id UUID NOT NULL REFERENCES accounts (id),
    to_account_id   UUID NOT NULL REFERENCES accounts (id),
    amount_cents    BIGINT NOT NULL CHECK (amount_cents > 0),
    payout_id       UUID REFERENCES payouts (id),
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    CHECK ((type = 'P2P') = (payout_id IS NULL))
);
-- A payout can be paid (and charged) at most once.
CREATE UNIQUE INDEX transfers_once_per_payout ON transfers (payout_id, type) WHERE payout_id IS NOT NULL;

-- Written in the SAME transaction as the effect it protects. request_hash
-- covers method + path + payload, so a key reused elsewhere gets 409.
CREATE TABLE idempotency_keys (
    key           TEXT PRIMARY KEY,
    request_hash  TEXT NOT NULL,
    response_code INT,
    response_body JSONB,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Transactional outbox: inserted in the same transaction as the payout state
-- change it describes. The event type lives in payload->>'type'.
CREATE TABLE webhook_events (
    id              UUID PRIMARY KEY DEFAULT uuid_generate_v7(),
    tenant_id       UUID NOT NULL REFERENCES tenants (id),
    payout_id       UUID,
    payout_version  INT,
    payload         JSONB NOT NULL,
    status          webhook_status NOT NULL DEFAULT 'PENDING',
    attempts        INT NOT NULL DEFAULT 0,
    next_attempt_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    last_error      TEXT,
    last_latency_ms INT,
    -- W3C traceparent of the transaction that created the event, so delivery
    -- continues the upload's trace. Set on one event per worker chunk (a sample).
    trace_context   TEXT,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX webhook_events_due_idx ON webhook_events (tenant_id, next_attempt_at, id) WHERE status = 'PENDING';
-- Small: only events that have been attempted and are pending again (dashboard "retrying" count).
CREATE INDEX webhook_events_retrying_idx ON webhook_events (tenant_id) WHERE status = 'PENDING' AND attempts > 0;
CREATE INDEX webhook_events_pending_payout_idx ON webhook_events (payout_id, payout_version)
    WHERE status = 'PENDING' AND payout_id IS NOT NULL;
CREATE INDEX webhook_events_delivered_payout_idx ON webhook_events (payout_id, payout_version)
    WHERE status = 'DELIVERED' AND payout_id IS NOT NULL;
CREATE INDEX webhook_events_delivered_idx ON webhook_events (tenant_id, id DESC) WHERE status = 'DELIVERED';
CREATE INDEX webhook_events_dead_idx ON webhook_events (tenant_id, id DESC) WHERE status = 'DEAD';
