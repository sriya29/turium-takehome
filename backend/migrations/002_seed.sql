-- Demo data. Opening balances are the only money that ever exists.
-- Seed ids are UUIDv5(namespace, name) with namespace = UUIDv5(DNS, 'pulsepay'),
-- so tools can compute them offline (pulsepay.domain.seed_id, generate_csv.py).

CREATE FUNCTION pg_temp.seed_id(name TEXT) RETURNS uuid LANGUAGE sql IMMUTABLE AS
    $$ SELECT uuid_generate_v5(uuid_generate_v5(uuid_ns_dns(), 'pulsepay'), name) $$;

INSERT INTO tenants (id, name, webhook_url, webhook_secret)
SELECT pg_temp.seed_id(n), n, 'http://api:8000/mock-webhook/' || pg_temp.seed_id(n), 'whsec_' || n || '_dev_secret'
  FROM unnest(ARRAY['acme', 'globex']) AS n;

INSERT INTO accounts (id, name, tenant_id, type, balance_cents, opening_balance_cents)
SELECT pg_temp.seed_id(a.name), a.name, t.id, a.type::account_type, a.cents, a.cents
  FROM (VALUES
        ('platform_fee_escrow', NULL,     'ESCROW',   0),
        ('treasury_acme',       'acme',   'TREASURY', 100000000000),  -- $1B
        ('treasury_globex',     'globex', 'TREASURY', 100000000000),
        ('wallet_alice',        NULL,     'WALLET',   100000),        -- $1,000
        ('wallet_bob',          NULL,     'WALLET',   100000)
       ) AS a(name, tenant, type, cents)
  LEFT JOIN tenants t ON t.name = a.tenant;

-- 2,000 recipient wallets used by the CSV generator: rcp_00001 .. rcp_02000
INSERT INTO accounts (id, name, type, balance_cents, opening_balance_cents)
SELECT pg_temp.seed_id(n), n, 'WALLET', 0, 0
  FROM (SELECT 'rcp_' || lpad(g::text, 5, '0') AS n FROM generate_series(1, 2000) AS g) r;
