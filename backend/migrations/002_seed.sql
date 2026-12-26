-- Demo data. Every balance is created via a "mint" ledger entry so the
-- ledger always reconciles with account balances.

INSERT INTO tenants (id, name, webhook_url, webhook_secret, treasury_account_id) VALUES
    ('acme',   'Acme Corp',   'http://api:8000/mock-webhook/acme',   'whsec_acme_dev_secret',   'treasury_acme'),
    ('globex', 'Globex Inc',  'http://api:8000/mock-webhook/globex', 'whsec_globex_dev_secret', 'treasury_globex');

INSERT INTO accounts (id, tenant_id, kind, balance_cents) VALUES
    ('platform_fee_escrow', NULL,     'escrow',   0),
    ('treasury_acme',       'acme',   'treasury', 100000000000),  -- $1B
    ('treasury_globex',     'globex', 'treasury', 100000000000),
    ('wallet_alice',        NULL,     'wallet',   100000),        -- $1,000
    ('wallet_bob',          NULL,     'wallet',   100000);

-- 2,000 recipient wallets used by the CSV generator: rcp_00001 .. rcp_02000
INSERT INTO accounts (id, kind, balance_cents)
SELECT 'rcp_' || lpad(g::text, 5, '0'), 'wallet', 0
FROM generate_series(1, 2000) AS g;

INSERT INTO ledger_entries (txn_ref, account_id, delta_cents, kind)
SELECT 'seed', id, balance_cents, 'mint' FROM accounts WHERE balance_cents > 0;

INSERT INTO system_meta (key, value)
SELECT 'total_minted_cents', SUM(balance_cents) FROM accounts;
