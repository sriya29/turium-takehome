# PulsePay — Progress

Working log for the take-home. Newest first within each section.

## Status

| Area | State |
|---|---|
| Batch rows: file checkpoint + failed rows | **done**, verified |
| All ids are UUIDs | **done**, verified |
| Public repo github.com/sriya29/turium-takehome; ARCHITECTURE.md trimmed to one page (589 words) | **done** |
| Bonus points (Temporal, NATS JetStream, verification suite, observability) | done, pushed (`8027383`) |
| OOP restructure (routers / service classes / response models) | done, pushed (`8027383`) |
| Data model redesign | done, pushed (`8027383`) |
| Initial implementation (all PDF requirements) | done, pushed (`0d65787`) |

## Batch rows: file checkpoint + failed rows

`batch_rows` was both the worker's queue and the error report, and it kept only a free-text error for failed lines. The user asked for more detail, a "failed" name and a simpler design. A first version split it into `pending_batch_rows` + `failed_batch_rows`; the user found the pending table odd, so the queue was replaced by a checkpoint.

### Decisions
| # | Decision | Why |
|---|---|---|
| 1 | The upload saves the CSV to a volume shared by the api and the worker (`UploadStore`), normalized to one `\n`-terminated cleaned line per physical line | The worker can resume at a byte offset. On more than one host this becomes an object store with the same save/read interface |
| 2 | **No queue table.** `batches.file_offset` / `file_line` are the read checkpoint, advanced in the same transaction as the chunk's effects | Crash-safe: the checkpoint rolls back with the chunk, so a retry re-reads the same lines. Locking the batch row serializes a retried attempt behind a zombie one |
| 3 | **`failed_batch_rows(batch_id, line_no, reason, error, external_ref, raw)`** holds only rejected lines | The only per-line data worth keeping; applied lines are already in `payouts` (`batch_id`, `external_ref`) |
| 4 | `reason` enum: `INVALID`, `DUPLICATE`, `STALE`, `FINALIZED`; `error` keeps the detail; `external_ref` when the line parsed | Filter and count by cause; match a rejected row to the merchant's record |
| 5 | No new endpoint or counters: the error CSV gains `reason` and `external_ref`; `pulsepay_batch_rows_total` is labelled per reason | Reuses what exists |
| 6 | Trade-off: one batch is ingested by one worker at a time (chunks are sequential) | Batches still run in parallel. Throughput went up anyway: no 500k-row COPY and no per-line deletes |

### Measured (500k rows, fresh DB)
| | `batch_rows` queue (UUID run) | Checkpoint |
|---|---|---|
| Upload | 6s | **2s** |
| Ingest + settle | 58s | **47s** |
| Postgres peak memory | 455 MB | **334 MB** |

Failed rows: 15,740 = `rows_failed` (4,976 INVALID, 837 DUPLICATE, 9,927 STALE). The final checkpoint was `file_line` 500,001 and `file_offset` = file size.

### Issue found while verifying
- The Docker VM's 30 GB disk filled up with old test databases, and Postgres crashed with "No space left on device". At the user's request, the stopped stacks `pulsepay-v2` … `v7` and `turium-takehome` (containers and volumes) were deleted, freeing ~26 GB. `pulsepay-v8` is kept, stopped.

### Tasks
- [x] Schema: checkpoint columns on `batches`, `failed_batch_rows` + `row_failure` enum, no queue table
- [x] `UploadStore`, upload service, ingestor, activities, `uploads` volume, Dockerfile
- [x] Error CSV `line_no, reason, external_ref, error, raw_line`; verify.py checks reasons; unit tests for save/resume
- [x] 500k benchmark
- [x] Sample CSVs in `samples/` (one line per outcome, expected results in the README), served at `/samples/…`, with upload and download buttons in the dashboard
- [x] Dashboard shows names, never ids: payouts by reference and recipient name, batches by file name and time, dead webhooks by payout reference, stress results as plain-language summaries with ✓/✗ checks. API adds `recipient_name` (payouts), `external_ref` (dead events), account names (opposing-transfers stress)
- [x] Dashboard trimmed to exactly PDF section 3 (batch upload + progress + error CSV, paginated payouts + live Total System Balance, per-tenant mock modes + latencies + failed events with Replay, the three stress buttons) plus one "Download sample CSV" link. Removed: analytics card, tool links, fees/treasury tiles, payout filters/search, extra webhook counters, Replay all, the re-upload sample
- [x] Manual test in Chrome of every PDF section 3 item: sample download, upload + live progress + error CSV (results match the README table), stale re-upload (19/19 rejected), payouts table, live balance, 50 opposing transfers (funds consistent), 100 analytics refreshes (1 DB query), webhook burst (acme 200/200 in ~1s while globex at 10s/event), 500 mode → failed events after 6 attempts → Replay. Fixed: the payouts table never refreshed (first page now polls every 3s); the upload message stayed after switching tenant
- [x] `verify.py --chaos` on `pulsepay-v9`: all checks pass (worker `kill -9`ed at row 35,000 resumes from the checkpoint; NATS/Temporal outages survived)
- [x] Commit and push (`8b7b8a1`, public repo)

## All ids are UUIDs

Goal: every primary key is a UUID. Values the client chooses, `external_ref` and `Idempotency-Key`, stay text.

### Decisions
| # | Decision | Why |
|---|---|---|
| 1 | Rows created at runtime get **UUIDv7**, from a `uuid_generate_v7()` SQL function (Postgres 16 has none built in) | Time-ordered: new rows sort after old ones, so keyset pagination keeps its guarantees and B-tree inserts stay local. UUIDv4 would break both |
| 2 | Seed rows get **UUIDv5(UUIDv5(DNS, "pulsepay"), name)** | Deterministic: the CSV generator computes recipient ids offline, with no database round trip |
| 3 | `tenants.name` becomes unique; `accounts` gains a unique `name` (chosen by the user) | People and scripts refer to `acme`, `wallet_alice` and `rcp_00001` by name; `GET /accounts?name=` and `GET /tenants` resolve them |
| 4 | asyncpg decodes `uuid` as canonical strings, using a binary codec | Ids stay plain strings in Python (dict keys, JSON, comparisons). A binary codec also works for `COPY` |
| 5 | API path ids are typed `UUID`: malformed → 422, unknown → 404. Hot read paths validate only the format | Strict contract without an extra query on paths the dashboard polls |
| 6 | CSV `recipient_account_id` must be a UUID; a name or other junk is an error row; a valid but unknown UUID → FAILED `recipient_not_found` | The column holds an account id, and ids are UUIDs |
| 7 | Escrow is found by `type = 'ESCROW'`, now unique by index, not by a hard-coded id | No magic ids in code |
| 8 | Stress endpoints accept a name or an id | They are demo controls behind dashboard buttons |
| 9 | The dashboard shows the *last* 8 characters of an id | UUIDv7s created close together share their first characters |
| 10 | Mock receiver version hashes are bucketed by the UUID's last 3 hex digits | Replaces `payout_id // 1000`, keeping the Redis hashes compact |

### Tasks
- [x] Schema: UUID keys, `uuid_generate_v7()`, `accounts.name`, unique tenant name, one-escrow index; trace_context folded into 001 (`003_trace_context.sql` removed)
- [x] Seed: UUIDv5 ids from names; webhook URLs built from tenant ids
- [x] Code: `uuid[]` array casts, UUID cursor, name lookups, escrow by type, receiver buckets, analytics recipient names
- [x] API: UUID path/body types, `GET /accounts?name=`, UUID response models
- [x] CSV generator, `verify.py`, k6 and dashboard resolve names to ids
- [x] Unit tests: 48 pass (seed ids match SQL, UUID parsing, recipient must be a UUID)
- [x] `verify.py --chaos`: all checks pass (`pulsepay-v5`); k6 passes (0 errors, 0 replay mismatches, 8 analytics DB queries)
- [x] Commit and push (`8b7b8a1`, public repo)

### Issues found while verifying
- `GET /accounts?name=` returned 500: the `Account` dataclass lacked the new `name` column, so the response model failed validation. Added it.
- Every CSV upload returned 500 ("no binary format encoder for type uuid"). `COPY` uses binary format, and the first UUID codec was text-only. It is now a binary codec that converts the 16 bytes to and from canonical strings.
- The "worker metrics reach Prometheus" check failed once: right after a worker restart, the counter only existed after the next 5s scrape. The check now polls for up to 20s.

### Measured (500k rows, fresh DB, dashboard polling simulated)
| | Integer ids | UUIDs |
|---|---|---|
| Processing | 51s, 12.3k rows/s | 58s, 10.1k rows/s |
| Total | 120s | 142s |
| CSV size | 27 MB | 41 MB |

UUIDs cost ~18% here: larger keys and indexes, a bigger file, and per-id conversion in Python on a 0.5-CPU worker. Still within the 144s original baseline. Peak memory unchanged (api 78 MB, worker 78 MB). Databases: `pulsepay-v5` (verify run) and `pulsepay-v6` (benchmark) are new volumes, nothing deleted.

## Bonus points (done)

Goal: all four optional items from section 6 of the brief, without moving money correctness out of Postgres.

### Decisions
| # | Decision | Why |
|---|---|---|
| 1 | **Temporal** orchestrates each CSV batch as a `BatchPipeline` workflow: `ingest_batch` → `settle_batch` → `complete_batch` | Durable progress, retries and failover for the long-running pipeline |
| 2 | Activities loop over the existing one-transaction chunks, heartbeat every chunk (15s timeout), retry forever | Temporal owns progress, Postgres owns state: a retried or duplicated activity can't double-apply anything |
| 3 | Workflow id = `batch-<id>`, reuse policy `ALLOW_DUPLICATE_FAILED_ONLY` | A batch can never run two pipelines |
| 4 | Payout state transitions happen inside `settle_batch`; per-event webhook retries stay in the Postgres outbox | A workflow per payout/event would be 1M+ workflows per batch, beyond the container limits |
| 5 | Temporal dev server (single binary, SQLite) | Uses none of Postgres' 25 connections; fits in a 384 MB container |
| 6 | **NATS JetStream**: `JOBS` work-queue stream (`jobs.batch.uploaded`), `EVENTS` limits stream (`events.<tenant>.ui.*`, `events.<tenant>.outbox`) | Decouples upload → workers, wakes dispatcher lanes, fans live UI updates out to every API replica |
| 7 | The bus is best effort; a **reconciler** starts workflows for unfinished batches from Postgres every 15s | A lost publish or NATS outage costs latency, never correctness |
| 8 | Live UI: SSE `/tenants/:id/events`, one ordered JetStream consumer per browser, SSE id = stream sequence | Works across replicas; `Last-Event-ID` resumes without gaps; polling stays as fallback |
| 9 | **Prometheus** metrics in all three processes (API `/metrics`, worker and dispatcher on `:9100`), Prometheus container scrapes them | Reverses the earlier "drop `/metrics`": now required by the bonus |
| 10 | **OpenTelemetry**: one trace per upload across api → NATS header → Temporal (TracingInterceptor) → SQL → `webhook_events.trace_context` → dispatcher → receiver; Jaeger | Tracing across the API and worker boundaries |
| 11 | Sampling: only write requests start traces; one event per chunk carries trace context; the receiver traces itself only for sampled deliveries | 1M deliveries per batch must not cost 1M spans |
| 12 | JSON logs carry `trace_id` / `span_id` | Jump from a log line to its trace |
| 13 | **Verification**: `verify.py` checks the workflow, SSE events, Prometheus targets and one cross-service trace; `--chaos` adds NATS and Temporal outages; **k6** load test with latency, idempotency, invariant and analytics-DB-query thresholds | "Repeatable load or chaos script" from the brief |

### Tasks
- [x] `telemetry.py`, `metrics.py`, `bus.py`; migration `003_trace_context.sql`
- [x] `workflows/batch_pipeline.py` + `workflows/activities.py`; `BatchIngestor` / `Settler` reduced to chunk-level building blocks (no polling loops)
- [x] Worker: Temporal worker + `BatchStarter` (NATS consumer) + `Reconciler` + metrics server
- [x] Dispatcher: NATS wake-ups, per-tenant metrics, sampled delivery spans, `traceparent` to the receiver, UI summaries
- [x] API: publish after commit, SSE router, `/metrics`, FastAPI + asyncpg instrumentation
- [x] Compose: `nats`, `temporal`, `jaeger`, `prometheus`, `k6` (profile `load`); `observability/prometheus.yml`
- [x] Dashboard: live batch progress and webhook refresh over SSE, links to Temporal / Jaeger / Prometheus / API docs
- [x] Tests: 4 new unit tests (45 total); `verify.py` observability + outage checks; k6 passes
- [x] Commit and push (`8027383`)

### Issues found while verifying
- **Temporal container exited at start**: "unable to open database file" (SQLite reports it as "out of memory (14)"). The named volume is root-owned and the image runs as `temporal`. Fixed with `user: root` for that container.
- **Cross-service trace check failed**: the batch's sampled webhook events were queued behind an earlier 100k-event backlog. The check now waits for the tenant's queue to drain first, like the other webhook checks.
- **Webhook drain fell to ~440/s per tenant, with the API pinned at 0.5 CPU.** The mock receiver runs inside the API. Two causes:
  - the metrics middleware used Starlette's slow `BaseHTTPMiddleware`;
  - FastAPI tracing middleware ran on every receipt.
  Fixed with a plain ASGI middleware, and a receiver that opens a span only when a sampled `traceparent` arrives. Drain went back up to ~1.2k/s per tenant.
- **k6 idempotent-replay check failed**: it compared raw bytes, but the stored response is `jsonb`, which reorders keys. It now compares parsed JSON (`verify.py` already did). The analytics p95 limit was raised to match a saturated 0.5-CPU API, and a check was added that the database is queried about once per cache window (8 queries for ~5k refreshes).
- **The 500k batch took 311s on the long-lived dev database.** It had grown to 3.8M webhook events (2.3 GB) and 1.9M payouts on a 512 MB Postgres, and a 100k-event backlog was draining at the same time. The trace showed no gaps between chunks; the Postgres statements themselves were slow. On a fresh database it took 120s, faster than the 144s baseline. This is the "time-partition `webhook_events`" item in ARCHITECTURE.md's 100× section.

### Measured (fresh DB, 500k rows, dashboard polling simulated)
| | Before bonus | With Temporal + NATS + tracing |
|---|---|---|
| Processing (upload → SETTLING) | 39s at ~13k rows/s | ~46s at 12.3k rows/s |
| Total (→ COMPLETED) | 144s | **120s** |
| Peak memory | api 68 MB, worker 36 MB | api 78, worker 78, dispatcher 43, temporal 71, nats 6, jaeger 37, prometheus 20 MB |

### How the dev database was switched (again)
`pulsepay-v3` was stopped (not deleted) and a fresh `pulsepay-v4` started for a fair benchmark. Volumes now: `turium-takehome_*`, `pulsepay-v2_*`, `pulsepay-v3_*`, `pulsepay-v4_*`.

## OOP restructure (done)

Goal: separate HTTP, business logic and background processes; one class per area; dependencies injected, not global. Every API path and response shape is unchanged (the dashboard and `verify.py` were not modified for it).

### Decisions
| # | Decision | Why |
|---|---|---|
| 1 | Three layers: `api/` (HTTP only), `services/` (business logic, no HTTP), `workers/` (background processes) | Each layer can be read and tested on its own |
| 2 | One service class per area, constructed with its dependencies (`pool`, `redis`, other services) | Explicit dependencies instead of module globals and `request.app.state` |
| 3 | `api/container.py` builds every service once at startup; routers get them through typed `Depends` aliases in `api/deps.py` | One composition root; FastAPI-native injection |
| 4 | Services raise domain errors (`errors.py`: `NotFound`, `Conflict`, `BadRequest`); one exception handler maps them to HTTP | Services never import FastAPI |
| 5 | Pydantic response models in `api/schemas.py` | Typed contract, validated output, real `/docs` |
| 6 | `Ledger` class is the single money-movement path, shared by `TransferService` and `Settler` | Same locking order everywhere, so no deadlocks |
| 7 | `worker.py` split into `BatchIngestor` and `Settler`; dispatcher gets a `Dispatcher` class around its `TenantLane`s | One class per job |
| 8 | Business rejections (404/422 on a transfer) stay as returned values, not exceptions | They must be stored with the Idempotency-Key and replayed identically |
| 9 | Dropped Prometheus `/metrics` (+ `prometheus-client`) | Not a functional requirement |
| 10 | Stress endpoints call the services in-process instead of over HTTP (+ dropped `httpx`, `SELF_BASE_URL`) | Same code paths, no self-calls through the API's own connection limits |

### Tasks
- [x] Move modules into `api/`, `services/`, `workers/` (with `git mv`, so history follows)
- [x] Service classes: System, Transfer, Batch, Payout, Analytics, Webhook, MockReceiver, Stress; `Ledger`, `IdempotencyStore`, `WebhookOutbox`
- [x] Routers per area, Pydantic schemas, container + dependencies, domain-error handler
- [x] Worker classes: `BatchIngestor`, `Settler`, `Dispatcher`
- [x] Update Dockerfile / compose entry points (`pulsepay.api.app:app`, `pulsepay.workers.worker`, `pulsepay.workers.dispatcher`), requirements, README
- [x] Verify: 41 unit tests; `verify.py --chaos` ALL CHECKS PASSED on the rebuilt stack; manual smoke test of every endpoint, error codes, idempotent replay, `/docs`
- [x] Commit and push (`8027383`)

## Data model redesign (done)

Goal: the simplest schema that still covers every functional requirement in the PDF.

### Decisions
| # | Decision | Why |
|---|---|---|
| 1 | Postgres enums, values in CAPS: `account_type`, `transfer_type`, `batch_status`, `payout_status`, `webhook_status`. Python: `AccountType`, … (`StrEnum`) | Type-safe statuses; PEP 8 class names |
| 2 | `accounts.kind` → `accounts.type` | Naming |
| 3 | `tenants` keeps `webhook_secret` | Required for signed webhooks; a per-tenant secret stops tenants from forging each other's webhooks |
| 4 | Keep the `TREASURY` account type; drop `tenants.treasury_account_id` | A payout needs a funding account; the type identifies it |
| 5 | `transfers` is the record of every money movement: `type` = `P2P` \| `PAYOUT` \| `FEE`. A settled payout writes a `PAYOUT` row and a `FEE` row | One money-movement path; replaces `ledger_entries` as the audit trail |
| 6 | `accounts.opening_balance_cents` replaces `system_meta` | Total funds are consistent iff `SUM(balance) == SUM(opening_balance)`; per account, `balance == opening + in − out` |
| 7 | `payouts` stays separate from `transfers` | The PDF treats them differently (CSV, lifecycle, fee, webhooks, newest-wins) |
| 8 | Payout lifecycle stays `CREATED → SETTLED / FAILED` (no in-progress state) | Settlement is one transaction; no in-between state is ever visible |
| 9 | `idempotency_keys(key PK, request_hash, response_code, response_body, created_at)`; no `scope` column | The method and path go into `request_hash`, so a key reused on another endpoint gets 409 |
| 10 | `payout_batches` → **`batches`**, status `QUEUED → PROCESSING → SETTLING → COMPLETED`, counters reduced to `rows_total / rows_processed / rows_failed` | Covers the PDF's progress, errors and throughput |
| 11 | ~~`batch_staging` + `batch_row_errors` → `batch_rows(batch_id, line_no, raw, error)`~~ superseded: see "Batch rows" below | Pending rows have `error IS NULL`; applied rows are deleted in the same transaction; failed rows keep `error` and form the error CSV |
| 12 | No batch lease: chunks are claimed with `FOR UPDATE SKIP LOCKED` | Locks vanish with a killed worker's connection, so recovery is immediate and parallel workers are safe |
| 13 | Drop the `payout_stats_hourly` rollup; analytics reads `payouts` through a covering index, behind the Redis cache | Simpler, and the 24h window is now exact. Cost: a cold query takes ~1s at 500k payouts |
| 14 | `webhook_events`: drop `event_type` (it's in the payload), `last_status_code` and `delivered_at`; keep `last_latency_ms` as the only latency store (no Redis list) | One source of truth for latencies |
| 15 | P2P transfers are restricted to `WALLET` accounts | The PDF says "peer-to-peer **wallet** transfers" |
| 16 | The CSV header must be exactly `external_ref,recipient_account_id,amount_cents,updated_at` | Lines are stored raw, so the worker relies on that column order |

### Tasks
- [x] Agree on the model table by table (tenants, accounts, transfers, idempotency_keys, batches, batch_rows)
- [x] New `001_schema.sql` / `002_seed.sql`; migrations 003 and 004 removed (8 tables, 5 enum types)
- [x] `models.py`: enums (`StrEnum`) and one dataclass per table; the API returns `Batch` / `Payout` through them
- [x] `transfers.py`: `lock_accounts` + `apply_transfers` (now the `Ledger` class in `services/ledger.py`), the single money-movement path used by P2P and settlement
- [x] Upload stores raw lines; parsing and validation moved into the worker (`domain.validate_line`)
- [x] Worker: no lease, chunks claimed with `SKIP LOCKED`; settlement writes `PAYOUT` / `FEE` transfers
- [x] Dispatcher and API: new webhook columns; latency from the DB (Redis latency list removed)
- [x] Analytics: exact 24h window on `payouts` through a covering index
- [x] `/system/invariants`: per-account audit against `transfers`, plus "every SETTLED payout paid exactly once"
- [x] Dashboard: batch panel (rows processed / failed / rows per second), webhook panel
- [x] Unit tests: CSV tests rewritten; new `test_models.py` checks the Python enums against the SQL enums (41 passing)
- [x] `verify.py` updated to the new fields; the paging test now uses 150k rows so it really overlaps ingestion
- [x] Full suite including chaos: ALL CHECKS PASSED on a fresh database (re-run after the stats fix: passed)
- [x] Webhook stats made cheap at any backlog (see Issues)
- [x] README (data model section) and ARCHITECTURE updated
- [x] Commit and push (`8027383`)

### Issues found while verifying
- `payout_status = text`: Postgres enum columns can't be compared with a `::text` parameter. Fixed by typing the payouts filter parameter as `::payout_status`.
- The paging test finished after ingestion had ended (ingestion got faster). Raised its batch to 150k rows.
- **500k batch took 36 min instead of ~2–3 min.** Cause: the dashboard's webhook stats call (polled every 1.5s per tenant) counted with `status IN ('PENDING','DEAD')`, which matches neither partial index, so every call was a full parallel scan of the multi-million-row `webhook_events` table (4–7s each). That saturated Postgres. The long scans also held old snapshots, so the settlement index couldn't drop entries for payouts already settled, and each settlement chunk had to skip over all of them. This bug predates the data model change; it only showed with the dashboard open during a big batch. Fix: capped counts (100,000 → "100,000+" in the UI): `pending` walks `webhook_events_due_idx` in index order (~90ms with 1.8M pending), `retrying` uses a new small partial index, `queued = pending − retrying`. Re-run with the dashboard's polling simulated: **500k batch completed in 144s** (39s processing at ~13k rows/s, ~100s settling); the stats call takes 0.1–0.2s during the backlog.

### Measured (500k-row file, dashboard polling simulated)
| | |
|---|---|
| Upload | 10s |
| Processing (rows → payouts) | 39s, ~13,000 rows/s |
| Settlement | ~100s, ~5,000 payouts/s |
| Total | 144s; invariants OK |
| Peak memory | API 68 MB, worker 36 MB (limit 256 MB) |
| Cold analytics at ~1M settled payouts | ~1.1s query; 100 concurrent cold requests → 1 query |

### How the dev database was switched
The new schema can't be applied on top of the old one. Old stacks were **stopped, not deleted**: `turium-takehome` (old schema) and `pulsepay-v2` (new schema, about 2.5M webhook events queued from profiling). The current stack is Compose project **`pulsepay-v3`**; run commands with `COMPOSE_PROJECT_NAME=pulsepay-v3`. A fresh clone just uses `docker compose up --build`.

## Done earlier
- Full implementation of every PDF requirement, plus the verify suite and the chaos test
- Review fixes: per-line CSV parsing, settlement after ingest, per-payout webhook ordering, a one-page ARCHITECTURE.md
- `backend/pyproject.toml` so a plain `pytest` works
