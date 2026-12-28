-- Demo data. Opening balances are the only money that ever exists.

INSERT INTO tenants (id, name, webhook_url, webhook_secret) VALUES
    ('acme',   'Acme Corp',  'http://api:8000/mock-webhook/acme',   'whsec_acme_dev_secret'),
    ('globex', 'Globex Inc', 'http://api:8000/mock-webhook/globex', 'whsec_globex_dev_secret');

INSERT INTO accounts (id, tenant_id, type, balance_cents, opening_balance_cents) VALUES
    ('platform_fee_escrow', NULL,     'ESCROW',   0,            0),
    ('treasury_acme',       'acme',   'TREASURY', 100000000000, 100000000000),  -- $1B
    ('treasury_globex',     'globex', 'TREASURY', 100000000000, 100000000000),
    ('wallet_alice',        NULL,     'WALLET',   100000,       100000),        -- $1,000
    ('wallet_bob',          NULL,     'WALLET',   100000,       100000);

-- 2,000 recipient wallets used by the CSV generator: rcp_00001 .. rcp_02000
INSERT INTO accounts (id, type, balance_cents, opening_balance_cents)
SELECT 'rcp_' || lpad(g::text, 5, '0'), 'WALLET', 0, 0
FROM generate_series(1, 2000) AS g;
