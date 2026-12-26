# PulsePay

A multi-tenant bulk payout and webhook platform: wallets and transfers, CSV payout batches of 500k rows, signed webhooks, a payout explorer, live analytics, and an ops dashboard.

The design and its trade-offs are in **[ARCHITECTURE.md](ARCHITECTURE.md)**.

## Run

```bash
docker compose up --build
# dashboard + API: http://localhost:8000      API docs: http://localhost:8000/docs
```

Services: `postgres` (512 MB, `max_connections=25`), `redis` (128 MB), `migrate` (one-shot schema + seed), `api`, `worker`, `dispatcher` (256 MB / 0.5 CPU each).

Seed data: tenants `acme` and `globex` (each with a $1B treasury), demo wallets `wallet_alice` / `wallet_bob` ($1,000 each), 2,000 recipient wallets `rcp_00001…rcp_02000`, and the global `platform_fee_escrow`.

## Try it

```bash
python3 scripts/generate_csv.py                                # data/payouts_500k.csv (27 MB)
python3 scripts/generate_csv.py --time-shift-hours -24 --out data/stale.csv   # same refs, older timestamps
```

1. Upload `data/payouts_500k.csv` in the dashboard and watch rows processed, throughput, errors and settlement live. Then download the error CSV.
2. Upload `data/stale.csv` after it finishes: every row is reported as stale, and no payouts or balances change.
3. Page through payouts while a batch is ingesting.
4. Toggle a tenant's mock endpoint to 500 or 10s delay, watch retries and dead-lettered events, and use Replay.
5. Use the stress buttons: 50 opposing transfers, 100 analytics refreshes, and a webhook burst (slow vs healthy tenant).

## Verify

```bash
python3 scripts/verify.py            # invariants, idempotency, analytics, webhooks + ordering, malformed CSV,
                                     # batch, stale re-upload, newest-row-wins, paging during ingestion
python3 scripts/verify.py --chaos    # + SIGKILL the worker mid-batch and check recovery
cd backend && pip install -r requirements-dev.txt && pytest -q   # unit tests for the pure rules
```

`verify.py` is stdlib-only and expects a quiet stack (no other batch running for the same tenant). If a large batch is still delivering webhooks, it waits for that tenant's queue to drain first.

## API

| Method | Path | Notes |
|---|---|---|
| POST | `/transfers` | `Idempotency-Key` required. Body: `{from_account_id, to_account_id, amount_cents}`. 201 / 404 / 422 `insufficient_funds` / 409 key reused with different payload |
| POST | `/tenants/:id/payout-batches` | multipart `file`, optional `Idempotency-Key`. Returns 202 with the batch id |
| GET | `/payout-batches/:id` | progress: rows processed / invalid / skipped, throughput, settled / failed |
| GET | `/payout-batches/:id/errors.csv` | streamed error report (`invalid` and `skipped` rows with reasons) |
| GET | `/tenants/:id/payouts?limit=&cursor=&status=&external_ref=` | keyset pagination, newest first; `external_ref` is a point lookup |
| GET | `/tenants/:id/analytics` | 24h volume, failure rate, top 10 recipients (cached, single-flight) |
| GET | `/system/balance`, `/system/invariants` | total balance vs minted; full ledger reconciliation |
| GET | `/tenants/:id/webhooks/stats`, `/tenants/:id/webhooks/dead` | queue depth, latency p50/p95, DLQ |
| POST | `/webhook-events/:id/replay`, `/tenants/:id/webhooks/replay-dead` | manual replay |
| POST / PUT | `/mock-webhook/:tenantId`, `/mock-webhook/:tenantId/mode` | mock receiver; modes `ok` / `error` / `delay` |
| POST | `/stress/transfers`, `/stress/analytics`, `/stress/webhook-burst` | dashboard stress scenarios |
| GET | `/metrics` | Prometheus |

Webhooks are signed `X-PulsePay-Signature: t=<unix>,v1=<hex HMAC-SHA256(secret, "<t>.<body>")>` and carry an `X-PulsePay-Event-Id` header. Payloads include `data.version`. Events for one payout are sent in version order (a newer version is held back while an older one is still pending). Receivers should still ignore an event whose version is not newer than the last one applied, since delivery is at-least-once.

## Layout

```
backend/pulsepay/   api.py  transfers.py  idempotency.py  batches.py  worker.py
                    dispatcher.py  analytics.py  stress.py  events.py  domain.py  infra.py
backend/migrations/ 001_schema.sql  002_seed.sql  003_analytics_rollup.sql  004_settle_after_ingest.sql
backend/tests/      unit tests (pure rules, CSV line parser)
frontend/src/       React dashboard (Vite)
scripts/            generate_csv.py  verify.py
```
