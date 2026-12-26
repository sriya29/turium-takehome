# PulsePay — Architecture

**Shape.** One Python image runs `api` (FastAPI + dashboard + mock receiver), `worker` (ingest, settlement) and `dispatcher` (webhooks). Postgres is the only source of truth; Redis holds rebuildable state. Pools fit the 25-connection cap (8 + 4 + 4).

**Key decisions**
- **Money correctness lives in Postgres.** `BIGINT` cents with `CHECK (balance >= 0)`. Every movement locks its accounts `FOR UPDATE` in ascending id order (opposing transfers serialize, never deadlock) and writes double-entry ledger rows; `/system/invariants` audits `SUM(balances) == minted` and `balance == SUM(ledger)`. The 1% fee goes to escrow and the recipient gets `amount − fee`, so no cent is created or lost.
- **Idempotency** keys are inserted in the same transaction as the effect. A concurrent duplicate blocks on the primary key, then replays the stored response, or gets 409 if the payload hash differs.
- **CSV: staging → payouts → settlement, all small atomic transactions.** The API `COPY`s raw lines into `batch_staging` (202). Each physical line is parsed alone, so a NUL byte, unclosed quote or huge field becomes one error row, never a failed upload. Each 5k-row ingest chunk re-asserts the batch lease (fencing), `DELETE … RETURNING`s its rows, validates them, and upserts `ON CONFLICT … WHERE status='CREATED' AND source_updated_at < EXCLUDED`: older data never wins and moved money is never rewritten. A batch settles only after it is fully ingested, so the newest row in a file always wins whatever the timing. Settlement moves money, flips status and bumps `version` in one commit.
- **Webhooks: transactional outbox, one lane per tenant.** Events commit with the state change. Each tenant has its own concurrency budget and no DB connection is held across HTTP, so a slow or 500ing endpoint only uses up its own slots. Claims are leases (at-least-once after a crash). Failures back off exponentially with jitter, and after 6 attempts go `DEAD` for inspection and replay. **Ordering:** a payout's newer event is held back while an older one is pending; a replayed event older than a delivered one becomes `SUPERSEDED`. Payloads carry `version` for receivers to compare-and-set (the mock does).
- **Pagination:** keyset on immutable `id DESC`. New rows get higher ids, so a scan never skips or repeats, at O(page) cost at any depth.
- **Analytics** reads an hourly rollup maintained inside the settlement transaction (~10 ms vs 1.3 s raw; hour-granular window), behind a Redis stale-while-revalidate cache with cluster-wide and in-process single flight. 100 cold refreshes → 1 query.

**Worker force-killed mid-batch.** The in-flight chunk rolls back: its rows are still staged and none of their effects exist. The restarted worker keeps its hostname, so it reclaims its lease at once (another replica would after 30s) and resumes from the first staged row. A row lives in staging or in its effects, never both, and a payout leaves `CREATED` in the same commit that moves its money, so nothing is applied twice. `verify.py --chaos` SIGKILLs the worker mid-batch and checks treasury delta == settled volume and the ledger reconciles.

**What breaks first at 100×**
1. **The escrow and treasury rows:** every settlement chunk locks them. Shard escrow into sub-accounts or accrue fees asynchronously.
2. **One Postgres as queue, ledger and outbox on 25 connections;** `webhook_events` gains 2 rows per payout. Add PgBouncer, time-partitioning, a broker (NATS/Redpanda) fed by outbox CDC, and read replicas.
3. **Webhook fan-out:** ~1.4k/s on 0.5 CPU, so a 500k batch's 1M events lag by minutes. Add dispatcher replicas (claims are `SKIP LOCKED`) and coalesce events.
4. **Serial ingest:** one batch at a time, so a big upload delays other tenants. Use per-tenant lanes and direct-to-object-storage uploads.

**Trade-offs / next steps.** No auth (tenant from path); idempotency keys never expire; updating a `CREATED` payout emits no webhook; a failing CREATED event delays that payout's SETTLED event until it succeeds or goes DEAD; Temporal could replace the hand-rolled leases and retries.
