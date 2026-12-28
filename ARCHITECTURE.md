# PulsePay: Architecture

One Python image runs `api` (FastAPI, dashboard, mock receiver), `worker` (CSV pipeline) and `dispatcher` (webhooks). **Postgres is the single source of truth**; Temporal (pipeline steps), NATS (wake-ups, live UI) and Redis (cache) can each be lost without losing or duplicating money. Pools (8 + 4 + 4) fit `max_connections=25`.

## Key design decisions
- **Ledger.** Money is `BIGINT` cents with `CHECK (balance >= 0)`. Every movement is a `transfers` row (P2P, or a settled payout's PAYOUT plus 1% FEE to `platform_fee_escrow`). One function locks accounts `FOR UPDATE` in id order, so opposing transfers serialize without deadlocks. `/system/invariants` audits total funds and every balance.
- **Idempotency.** The key is written in the effect's transaction; a concurrent retry waits on it, then replays the stored response, or gets 409 if the payload differs.
- **CSV ingestion.** The upload validates the header, saves the file and returns 202. The worker reads 5k lines per transaction from a checkpoint on the batch row, advanced in the same commit as the payouts written. Bad lines go to `failed_batch_rows` with a reason (INVALID / DUPLICATE / STALE / FINALIZED): the error CSV. Upserts apply only if `source_updated_at` is newer and the payout is still `CREATED`, so stale re-uploads never overwrite newer data. Settlement starts after the whole file is read, so a file's newest row wins.
- **Webhooks.** Transactional outbox: events commit with the state change. Each tenant has its own lane and concurrency budget, and no DB connection is held during HTTP, so a slow or failing tenant only exhausts its own slots. Retries back off with jitter; after 6 attempts an event is `DEAD` and replayable. Payloads carry a per-payout `version`, and a newer event waits while an older one is pending, so a delayed retry never overwrites a newer state.
- **Reads.** Keyset pagination on time-ordered UUIDv7 ids: no skipped or repeated rows during ingestion, same cost at any depth. Analytics is an exact 24h query on a covering index behind a Redis stale-while-revalidate cache with single flight: 100 concurrent refreshes hit the database once.

## Worker force-killed mid-job
The in-flight chunk's transaction rolls back together with the checkpoint, and its locks die with the connection. Temporal misses the heartbeat (15 s) and re-runs the activity, which resumes from the last committed checkpoint: exactly the rolled-back lines are re-read. A payout leaves `CREATED` in the same commit that moves its money, so nothing is paid twice. A reconciler restarts unfinished batches from Postgres if NATS or Temporal were down. `verify.py --chaos` `kill -9`s the worker mid-batch, stops NATS and Temporal, and re-audits the invariants.

## What breaks first at 100×
1. **Hot rows.** Every settlement locks the tenant treasury and the one escrow account: shard escrow, accrue fees asynchronously.
2. **One Postgres on 25 connections**; `transfers` and `webhook_events` grow ~2 rows per payout: PgBouncer, time partitioning, outbox fan-out to JetStream via CDC.
3. **Webhook throughput:** ~1.2k events/s per tenant on 0.5 CPU, so a 500k batch's 1M events take minutes: dispatcher replicas, coalesced CREATED+SETTLED.
4. **Single-host pieces:** uploads on a shared volume (object storage) and a SQLite Temporal dev server (a cluster).

## Trade-offs and next steps
No authentication (tenant from the path); idempotency keys never expire. A batch is ingested sequentially; batches run in parallel. Webhook retries stay in the outbox, not a Temporal workflow per event (a million per batch). A failing CREATED event holds back its SETTLED event until delivered or dead. Cold analytics takes ~1 s at 500k payouts; an hourly rollup would fix it.
