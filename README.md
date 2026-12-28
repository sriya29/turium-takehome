# PulsePay

A multi-tenant bulk payout and webhook platform: wallets and transfers, CSV payout batches of 500k rows, signed webhooks, a payout explorer, live analytics, and an ops dashboard.

The design and its trade-offs are in **[ARCHITECTURE.md](ARCHITECTURE.md)**.

## Run

```bash
docker compose up --build
# dashboard + API: http://localhost:8000      API docs: http://localhost:8000/docs
```

| UI | URL |
|---|---|
| Dashboard / API docs | http://localhost:8000 · http://localhost:8000/docs |
| Temporal (batch workflows) | http://localhost:8233 |
| Jaeger (traces) | http://localhost:16686 |
| Prometheus (metrics) | http://localhost:9090 |

Services: `postgres` (512 MB, `max_connections=25`), `redis` (128 MB), `migrate` (one-shot schema + seed), `api`, `worker`, `dispatcher` (256 MB / 0.5 CPU each), plus `nats` (JetStream), `temporal` (dev server, SQLite), `jaeger` and `prometheus`.

Seed data: tenants `acme` and `globex` (each with a $1B treasury), demo wallets `wallet_alice` / `wallet_bob` ($1,000 each), 2,000 recipient wallets `rcp_00001…rcp_02000`, and the global `platform_fee_escrow`.

**Ids are UUIDs.** Every primary key is a UUID: tenants, accounts, transfers, batches, payouts and webhook events. Rows created at runtime get UUIDv7, which is time-ordered, so keyset pagination and index locality behave like a sequence. Seed rows get UUIDv5 of their unique `name`, so the CSV generator computes recipient ids offline. Tenants and accounts also have a unique `name` (`acme`, `wallet_alice`, `rcp_00001`): look them up with `GET /tenants` and `GET /accounts?name=`. In a CSV, `recipient_account_id` is the account's UUID. The stress endpoints accept names or ids.

## Try it

```bash
python3 scripts/generate_csv.py                                # data/payouts_500k.csv (41 MB)
python3 scripts/generate_csv.py --time-shift-hours -24 --out data/stale.csv   # same refs, older timestamps
```

1. Upload `data/payouts_500k.csv` in the dashboard and watch rows processed, throughput, errors and settlement live. Then download the error CSV.
2. Upload `data/stale.csv` after it finishes: every row is reported as stale, and no payouts or balances change.
3. Page through payouts while a batch is ingesting.
4. Toggle a tenant's mock endpoint to 500 or 10s delay, watch retries and dead-lettered events, and use Replay.
5. Use the stress buttons: 50 opposing transfers, 100 analytics refreshes, and a webhook burst (slow vs healthy tenant).

## Sample CSV

`samples/payouts_sample.csv` is a 19-row file with one row for each case, for manual testing. Download it from the dashboard (**Batch upload → Download sample CSV**), then upload it. Recipients are the seeded wallets `rcp_00001`…`rcp_00005`.

| Line | external_ref | Expected |
|---|---|---|
| 2–5 | sample-001 … 004 | SETTLED. Fees: 1500 → 15, 250000 → 2500, 99 → 1, 150 → 2 (1%, half up) |
| 6, 7 | sample-005 | Line 7 (newer) wins; line 6 is DUPLICATE |
| 8, 9 | sample-006 | Line 8 (newer) wins; line 9 (older) is DUPLICATE |
| 10 | sample-007 | Valid UUID but no such account: payout FAILED `recipient_not_found` |
| 11–19 | sample-bad-* | INVALID: negative, decimal, non-numeric amount; bad timestamp; missing ref; a name instead of a UUID; 3 columns; 5 columns; unclosed quote |
| 20 | (blank) | Ignored |
| 21 | sample-010 | SETTLED |

Uploading it again to the same tenant rejects every row as STALE or FINALIZED (older data never overwrites newer).

## Verify

```bash
python3 scripts/verify.py            # invariants, idempotency, analytics, webhooks + ordering, malformed CSV,
                                     # batch, stale re-upload, newest-row-wins, paging during ingestion
python3 scripts/verify.py --chaos    # + SIGKILL the worker mid-batch, stop NATS and Temporal; check recovery
docker compose --profile load run --rm k6                        # k6 load test (see below)
cd backend && pip install -r requirements-dev.txt && pytest -q   # unit tests for the pure rules
```

`verify.py` also checks the orchestration and observability layer. Every batch must:
- run as a `COMPLETED` Temporal workflow;
- push its progress to the browser over SSE (NATS);
- appear in Prometheus from all three processes;
- produce one Jaeger trace spanning api, worker and dispatcher.

The k6 load test (`scripts/load/load.js`) runs three scenarios for 30 s each:
- 20 VUs sending opposing transfers, with idempotent retries;
- 100 VUs refreshing analytics;
- 5 VUs paging payouts.

It then runs the full invariant audit. It fails on errors, on replay mismatches, on broken invariants, or if the analytics storm reaches Postgres more than about once per cache window.

`verify.py` is stdlib-only and expects a quiet stack (no other batch running for the same tenant). If a large batch is still delivering webhooks, it waits for that tenant's queue to drain first.

## Bonus features

All four optional items from the brief are implemented. Postgres stays the source of truth for money and state, so the extra infrastructure adds durability and visibility without becoming a second place where money can go wrong.

| Bonus | How |
|---|---|
| **Temporal** | Each CSV batch is a `BatchPipeline` workflow: `ingest_batch` → `settle_batch` → `complete_batch`. Activities heartbeat every chunk and retry forever. A killed worker's activity resumes on any worker, and payout state transitions happen inside the settle activity. Per-event webhook retries stay in the Postgres outbox; see ARCHITECTURE.md. |
| **NATS JetStream** | `JOBS` work queue: an upload hands its batch to the workers. `EVENTS` stream: wakes the dispatcher lanes, and feeds live dashboard updates through every API replica (SSE, resumable). A reconciler recovers from a lost message by reading Postgres. |
| **Automated verification** | `verify.py --chaos` covers invariants, crash recovery, tenant isolation, and NATS and Temporal outages. A k6 load test sets latency and invariant thresholds. Unit tests cover the pure rules. |
| **Observability** | JSON logs with `trace_id`. Prometheus metrics for HTTP, ingestion, settlement and webhooks, from all three processes. OpenTelemetry traces cross api → NATS → Temporal → Postgres outbox → dispatcher → receiver. |

## API

| Method | Path | Notes |
|---|---|---|
| POST | `/transfers` | `Idempotency-Key` required. Body: `{from_account_id, to_account_id, amount_cents}`. 201 / 404 / 422 `insufficient_funds` / 409 key reused with different payload |
| POST | `/tenants/:id/payout-batches` | multipart `file`, optional `Idempotency-Key`. Returns 202 with the batch id |
| GET | `/payout-batches/:id` | status and progress: rows processed / failed, rows per second |
| GET | `/payout-batches/:id/errors.csv` | streamed error report: `line_no, reason, external_ref, error, raw_line`; reason is `INVALID`, `DUPLICATE`, `STALE` or `FINALIZED` |
| GET | `/accounts?name=`, `/accounts/:id` | look an account up by name; balance and opening balance |
| GET | `/tenants/:id/payouts?limit=&cursor=&status=&external_ref=` | keyset pagination, newest first; `external_ref` is a point lookup |
| GET | `/tenants/:id/analytics` | 24h volume, failure rate, top 10 recipients (cached, single-flight) |
| GET | `/system/balance`, `/system/invariants` | total balance vs opening balances; full audit against `transfers` |
| GET | `/tenants/:id/webhooks/stats`, `/tenants/:id/webhooks/dead` | queue depth, latency p50/p95, DLQ |
| POST | `/webhook-events/:id/replay`, `/tenants/:id/webhooks/replay-dead` | manual replay |
| POST / PUT | `/mock-webhook/:tenantId`, `/mock-webhook/:tenantId/mode` | mock receiver; modes `ok` / `error` / `delay` |
| POST | `/stress/transfers`, `/stress/analytics`, `/stress/webhook-burst` | dashboard stress scenarios |
| GET | `/docs` | interactive OpenAPI docs (generated from the Pydantic request/response models) |
| GET | `/tenants/:id/events` | Server-Sent Events (`batch`, `webhooks`) from NATS JetStream; resumes with `Last-Event-ID` |
| GET | `/metrics` | Prometheus (worker and dispatcher serve theirs on `:9100`) |

Webhooks are signed `X-PulsePay-Signature: t=<unix>,v1=<hex HMAC-SHA256(secret, "<t>.<body>")>` and carry an `X-PulsePay-Event-Id` header. Payloads include `data.version`. Events for one payout are sent in version order (a newer version is held back while an older one is still pending). Receivers should still ignore an event whose version is not newer than the last one applied, since delivery is at-least-once.

## Data model

7 tables (`backend/migrations/001_schema.sql`), mirrored by enums and dataclasses in `backend/pulsepay/models.py`. Every `id` is a UUID:

| Table | Purpose |
|---|---|
| `tenants` | Merchant: unique `name`, webhook URL and signing secret |
| `accounts` | Unique `name`; `TREASURY` (per tenant) / `WALLET` / `ESCROW` (exactly one); `balance_cents ≥ 0`, `opening_balance_cents` |
| `transfers` | Every money movement: `P2P`, or a settled payout's `PAYOUT` + `FEE` |
| `idempotency_keys` | Idempotency-Key → request hash + stored response |
| `batches` | One per uploaded CSV: `QUEUED → PROCESSING → SETTLING → COMPLETED`, row counters, and the worker's read checkpoint into the saved file (`file_offset`, `file_line`) |
| `failed_batch_rows` | Rejected lines (= the error CSV): `reason`, `error` detail, `external_ref` when parsed, `raw`. Applied lines need no row: their payout has `batch_id` and `external_ref` |
| `payouts` | One per `(tenant, external_ref)`: `CREATED → SETTLED / FAILED`, `version` for webhooks |
| `webhook_events` | Outbox: `PENDING → DELIVERED / DEAD / SUPERSEDED`, attempts, latency |

The CSV must start with the header `external_ref,recipient_account_id,amount_cents,updated_at`.

## Layout

```
backend/pulsepay/
  models.py, domain.py      enums + one dataclass per table; pure business rules (fees, CSV line rules, signing)
  uploads.py                UploadStore: saves uploaded CSVs; the worker reads them from a checkpoint
  errors.py                 domain errors (NotFound, Conflict, BadRequest), mapped to HTTP in one handler
  bus.py                    EventBus on NATS JetStream: JOBS work queue + EVENTS fan-out stream
  telemetry.py, metrics.py  OpenTelemetry tracing (sampler, context propagation); Prometheus metrics
  workflows/                Temporal: BatchPipeline workflow (ingest -> settle -> complete) + its activities
  api/                      HTTP layer only
    app.py                  app factory: lifespan, error handler, routers, static dashboard
    container.py            composition root: builds every service once, with its dependencies
    deps.py                 typed FastAPI dependencies (Transfers, Batches, TenantId, ...)
    schemas.py              Pydantic request/response models (the API contract, /docs)
    routers/                one router per area: system, transfers, batches, payouts, analytics, webhooks, events (SSE), mock_webhook, stress
  services/                 business logic, one class per area, no HTTP
    ledger.py               Ledger: the single money-movement path (lock accounts in id order, apply transfers)
    transfers.py            TransferService (P2P)          idempotency.py   IdempotencyStore
    batches.py              BatchService (upload, progress, error CSV)
    payouts.py              PayoutService (keyset pages)   analytics.py     AnalyticsService (cache + single flight)
    webhooks.py             WebhookService (stats, DLQ)    mock_receiver.py MockReceiver
    outbox.py               WebhookOutbox                  system.py        SystemService (balance, audit)
    stress.py               StressService: dashboard scenarios, calling the services above in-process
  workers/                  background processes
    worker.py               entry point: Temporal worker + BatchStarter (NATS job -> workflow) + Reconciler
    ingest.py, settlement.py  BatchIngestor (CSV file -> payouts), Settler (payouts -> money): one chunk = one transaction
    dispatcher.py           Dispatcher + one TenantLane per tenant (webhook delivery)
backend/migrations/ 001_schema.sql  002_seed.sql
backend/tests/      unit tests (pure rules, CSV line parser, enums vs schema)
frontend/src/       React dashboard (Vite)
scripts/            generate_csv.py  verify.py  load/load.js (k6)
observability/      prometheus.yml
```
