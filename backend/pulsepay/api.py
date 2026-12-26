"""HTTP API (FastAPI). Also serves the built frontend and the mock webhook receiver."""

import asyncio
import csv
import io
import json
import pathlib
import time
import uuid
from contextlib import asynccontextmanager
from datetime import datetime, timezone

from fastapi import FastAPI, File, Header, HTTPException, Query, Request, Response, UploadFile
from fastapi.responses import FileResponse, JSONResponse, StreamingResponse
from fastapi.staticfiles import StaticFiles
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Histogram, generate_latest
from pydantic import BaseModel, Field

from pulsepay import stress
from pulsepay.analytics import AnalyticsService
from pulsepay.batches import BadUpload, stage_upload
from pulsepay.domain import decode_cursor, encode_cursor, verify_webhook
from pulsepay.idempotency import IdempotencyConflict
from pulsepay.infra import create_pool, create_redis, setup_logging
from pulsepay.transfers import create_transfer

logger = setup_logging("api")
STATIC_DIR = pathlib.Path(__file__).resolve().parent.parent / "static"

HTTP_REQUESTS = Counter("http_requests_total", "HTTP requests", ["method", "route", "status"])
HTTP_LATENCY = Histogram("http_request_duration_seconds", "HTTP latency", ["method", "route"],
                         buckets=(0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 15))

MOCK_MODES = {"ok", "error", "delay"}
# Compare-and-set on the payout version: only apply strictly newer versions.
# Hashes are bucketed 1000 fields per key so Redis stores them as compact
# listpacks (~15 B/entry) and 500k+ payouts fit easily in 128 MB.
_MOCK_APPLY = """
local cur = redis.call('HGET', KEYS[1], ARGV[1])
if cur and tonumber(cur) >= tonumber(ARGV[2]) then return 0 end
redis.call('HSET', KEYS[1], ARGV[1], ARGV[2])
redis.call('EXPIRE', KEYS[1], 86400)
return 1
"""


@asynccontextmanager
async def lifespan(app: FastAPI):
    app.state.pool = await create_pool()
    app.state.redis = create_redis()
    app.state.analytics = AnalyticsService(app.state.pool, app.state.redis)
    app.state.tenant_secrets = {}
    yield
    await app.state.pool.close()
    await app.state.redis.aclose()


app = FastAPI(title="PulsePay", lifespan=lifespan)


@app.middleware("http")
async def metrics_middleware(request: Request, call_next):
    started = time.perf_counter()
    response = await call_next(request)
    route = request.scope.get("route")
    path = getattr(route, "path", "unmatched")
    if not path.startswith("/assets"):
        HTTP_REQUESTS.labels(request.method, path, response.status_code).inc()
        HTTP_LATENCY.labels(request.method, path).observe(time.perf_counter() - started)
    return response


def _pool(request: Request):
    return request.app.state.pool


def _json(status: int, body: dict, replayed: bool = False) -> JSONResponse:
    headers = {"Idempotent-Replayed": "true"} if replayed else None
    return JSONResponse(status_code=status, content=body, headers=headers)


async def _require_tenant(request: Request, tenant_id: str) -> None:
    if not await _pool(request).fetchval("SELECT true FROM tenants WHERE id = $1", tenant_id):
        raise HTTPException(404, f"unknown tenant {tenant_id}")


# ============================================================ system / meta

@app.get("/health")
async def health(request: Request):
    await _pool(request).fetchval("SELECT 1")
    await request.app.state.redis.ping()
    return {"status": "ok"}


@app.get("/metrics")
async def metrics():
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)


@app.get("/tenants")
async def list_tenants(request: Request):
    rows = await _pool(request).fetch(
        "SELECT t.id, t.name, t.webhook_url, a.id AS treasury_account_id, a.balance_cents AS treasury_balance_cents "
        "FROM tenants t JOIN accounts a ON a.id = t.treasury_account_id ORDER BY t.id"
    )
    modes = await request.app.state.redis.mget([f"mock:mode:{r['id']}" for r in rows]) if rows else []
    return [{**dict(r), "mock_mode": m or "ok"} for r, m in zip(rows, modes)]


@app.get("/system/balance")
async def system_balance(request: Request):
    """Cheap enough to poll: one aggregate over ~2k account rows."""
    row = await _pool(request).fetchrow(
        """
        SELECT (SELECT SUM(balance_cents) FROM accounts) AS total,
               (SELECT value FROM system_meta WHERE key = 'total_minted_cents') AS minted,
               (SELECT balance_cents FROM accounts WHERE id = 'platform_fee_escrow') AS escrow,
               (SELECT COUNT(*) FROM accounts WHERE balance_cents < 0) AS negative
        """
    )
    return {
        "total_balance_cents": int(row["total"]),
        "total_minted_cents": int(row["minted"]),
        "platform_fee_escrow_cents": int(row["escrow"]),
        "negative_accounts": row["negative"],
        "consistent": row["total"] == row["minted"] and row["negative"] == 0,
    }


@app.get("/system/invariants")
async def system_invariants(request: Request):
    """Full audit: every account balance must equal the sum of its ledger entries."""
    async with _pool(request).acquire() as conn:
        mismatched = await conn.fetch(
            """
            SELECT a.id, a.balance_cents, COALESCE(l.total, 0) AS ledger_total
              FROM accounts a
              LEFT JOIN (SELECT account_id, SUM(delta_cents) AS total FROM ledger_entries GROUP BY account_id) l
                ON l.account_id = a.id
             WHERE a.balance_cents <> COALESCE(l.total, 0)
             LIMIT 20
            """
        )
        double_paid = await conn.fetchval(
            "SELECT COUNT(*) FROM (SELECT tenant_id, external_ref FROM payouts "
            "GROUP BY 1, 2 HAVING COUNT(*) > 1) d"
        )
    bal = await system_balance(request)
    return {
        **bal,
        "ledger_mismatches": [dict(r) for r in mismatched],
        "duplicate_payouts": double_paid,
        "ok": bal["consistent"] and not mismatched and double_paid == 0,
    }


@app.get("/accounts/{account_id}")
async def get_account(request: Request, account_id: str):
    row = await _pool(request).fetchrow(
        "SELECT id, tenant_id, kind, balance_cents FROM accounts WHERE id = $1", account_id)
    if row is None:
        raise HTTPException(404, "account not found")
    return dict(row)


# ================================================================ transfers

class TransferIn(BaseModel):
    from_account_id: str = Field(min_length=1, max_length=64)
    to_account_id: str = Field(min_length=1, max_length=64)
    amount_cents: int = Field(gt=0, le=1_000_000_000_000)


@app.post("/transfers")
async def post_transfer(request: Request, body: TransferIn,
                        idempotency_key: str = Header(..., alias="Idempotency-Key", min_length=1, max_length=200)):
    try:
        status, resp, replayed = await create_transfer(
            _pool(request), idempotency_key, body.from_account_id, body.to_account_id, body.amount_cents)
    except IdempotencyConflict:
        raise HTTPException(409, "Idempotency-Key was already used with a different request payload")
    return _json(status, resp, replayed)


# ============================================================ payout batches

@app.post("/tenants/{tenant_id}/payout-batches")
async def upload_batch(request: Request, tenant_id: str, file: UploadFile = File(...),
                       idempotency_key: str | None = Header(None, alias="Idempotency-Key", max_length=200)):
    await _require_tenant(request, tenant_id)
    try:
        status, body, replayed = await stage_upload(_pool(request), tenant_id, file.filename, file.file, idempotency_key)
    except IdempotencyConflict:
        raise HTTPException(409, "Idempotency-Key was already used with a different file")
    except BadUpload as e:
        raise HTTPException(400, str(e))
    return _json(status, body, replayed)


def _batch_view(r) -> dict:
    d = dict(r)
    d["id"] = str(d["id"])
    started, finished = d.get("ingest_started_at"), d.get("ingest_finished_at")
    elapsed = ((finished or datetime.now(timezone.utc)) - started).total_seconds() if started else 0
    d["ingest_rows_per_second"] = round(d["rows_processed"] / elapsed, 1) if elapsed > 0 else 0.0
    d["progress"] = round(d["rows_processed"] / d["rows_total"], 4) if d["rows_total"] else 1.0
    d.pop("lease_owner", None)
    return d


BATCH_COLUMNS = ("id, tenant_id, filename, status, rows_total, rows_processed, rows_invalid, rows_skipped, "
                 "payouts_created, payouts_updated, payouts_adopted, payouts_moved_out, settled_count, failed_count, settled_volume_cents, "
                 "lease_owner, created_at, ingest_started_at, ingest_finished_at, completed_at")


@app.get("/tenants/{tenant_id}/payout-batches")
async def list_batches(request: Request, tenant_id: str, limit: int = Query(20, ge=1, le=100)):
    rows = await _pool(request).fetch(
        f"SELECT {BATCH_COLUMNS} FROM payout_batches WHERE tenant_id = $1 AND status <> 'RECEIVING' "
        "ORDER BY created_at DESC LIMIT $2", tenant_id, limit)
    return [_batch_view(r) for r in rows]


@app.get("/payout-batches/{batch_id}")
async def get_batch(request: Request, batch_id: uuid.UUID):
    row = await _pool(request).fetchrow(f"SELECT {BATCH_COLUMNS} FROM payout_batches WHERE id = $1", batch_id)
    if row is None:
        raise HTTPException(404, "batch not found")
    return _batch_view(row)


@app.get("/payout-batches/{batch_id}/errors.csv")
async def batch_errors(request: Request, batch_id: uuid.UUID):
    pool = _pool(request)
    if not await pool.fetchval("SELECT true FROM payout_batches WHERE id = $1", batch_id):
        raise HTTPException(404, "batch not found")

    async def stream():
        buf = io.StringIO()
        writer = csv.writer(buf)
        writer.writerow(["line_no", "error_type", "error", "external_ref", "recipient_account_id",
                         "amount_cents", "updated_at"])
        async with pool.acquire() as conn, conn.transaction():
            async for r in conn.cursor(
                "SELECT line_no, error_type, error, external_ref, recipient_account_id, amount_cents, updated_at "
                "FROM batch_row_errors WHERE batch_id = $1 ORDER BY line_no", batch_id, prefetch=2000):
                writer.writerow(list(r.values()))
                if buf.tell() > 64_000:
                    yield buf.getvalue()
                    buf.seek(0)
                    buf.truncate()
        yield buf.getvalue()

    return StreamingResponse(stream(), media_type="text/csv",
                             headers={"Content-Disposition": f'attachment; filename="batch-{batch_id}-errors.csv"'})


# ================================================================== payouts

@app.get("/tenants/{tenant_id}/payouts")
async def list_payouts(request: Request, tenant_id: str, limit: int = Query(50, ge=1, le=500),
                       cursor: str | None = None, status: str | None = Query(None, pattern="^(CREATED|SETTLED|FAILED)$"),
                       external_ref: str | None = Query(None, max_length=128)):
    """Keyset pagination, newest first, on the immutable primary key.

    The cursor is "id of the last row you saw"; the next page is id < cursor.
    New rows always get larger ids, so they land *before* page 1 and never
    shift later pages: every row that existed when you started paging is
    returned exactly once, no matter how fast a batch is inserting. Cost is
    O(limit) per page at any depth (no OFFSET, no COUNT)."""
    if external_ref is not None:  # point lookup on the (tenant_id, external_ref) unique index
        row = await _pool(request).fetchrow(
            "SELECT id, external_ref, recipient_account_id, amount_cents, fee_cents, status, failure_reason, "
            "source_updated_at, batch_id, version, created_at, finalized_at "
            "FROM payouts WHERE tenant_id = $1 AND external_ref = $2", tenant_id, external_ref)
        return {"items": [{**dict(row), "batch_id": str(row["batch_id"])}] if row else [], "next_cursor": None}
    try:
        c = decode_cursor(cursor) if cursor else {}
        before = int(c["before"]) if "before" in c else None
    except (ValueError, KeyError, TypeError):
        raise HTTPException(400, "invalid cursor")

    rows = await _pool(request).fetch(
        """
        SELECT id, external_ref, recipient_account_id, amount_cents, fee_cents, status, failure_reason,
               source_updated_at, batch_id, version, created_at, finalized_at
          FROM payouts
         WHERE tenant_id = $1 AND ($2::bigint IS NULL OR id < $2) AND ($3::text IS NULL OR status = $3)
         ORDER BY id DESC
         LIMIT $4
        """,
        tenant_id, before, status, limit + 1,
    )
    has_more = len(rows) > limit
    rows = rows[:limit]
    items = [{**dict(r), "batch_id": str(r["batch_id"])} for r in rows]
    next_cursor = encode_cursor({"before": rows[-1]["id"]}) if has_more and rows else None
    return {"items": items, "next_cursor": next_cursor}


# ================================================================ analytics

@app.get("/tenants/{tenant_id}/analytics")
async def analytics(request: Request, tenant_id: str):
    await _require_tenant(request, tenant_id)
    return await request.app.state.analytics.get(tenant_id)


# ================================================================= webhooks

@app.get("/tenants/{tenant_id}/webhooks/stats")
async def webhook_stats(request: Request, tenant_id: str):
    redis = request.app.state.redis
    counts = await _pool(request).fetchrow(
        """
        SELECT COUNT(*) FILTER (WHERE status = 'PENDING' AND attempts = 0) AS queued,
               COUNT(*) FILTER (WHERE status = 'PENDING' AND attempts > 0) AS retrying,
               COUNT(*) FILTER (WHERE status = 'DEAD') AS dead
          FROM webhook_events WHERE tenant_id = $1 AND status IN ('PENDING', 'DEAD')
        """,
        tenant_id,
    )
    lat = sorted(int(x) for x in await redis.lrange(f"wh:lat:{tenant_id}", 0, -1))

    def pct(p: float) -> int | None:
        return lat[min(len(lat) - 1, int(p * len(lat)))] if lat else None

    outcomes = await redis.hgetall(f"wh:stats:{tenant_id}")
    receiver = await redis.hgetall(f"mock:stats:{tenant_id}")
    return {
        "tenant_id": tenant_id,
        **{k: counts[k] for k in ("queued", "retrying", "dead")},
        "latency_ms": {"p50": pct(0.5), "p95": pct(0.95), "max": lat[-1] if lat else None, "samples": len(lat)},
        "outcomes": {k: int(v) for k, v in outcomes.items()},
        "receiver": {k: int(v) for k, v in receiver.items()},
        "mock_mode": await redis.get(f"mock:mode:{tenant_id}") or "ok",
    }


@app.get("/tenants/{tenant_id}/webhooks/dead")
async def dead_events(request: Request, tenant_id: str, limit: int = Query(50, ge=1, le=200)):
    rows = await _pool(request).fetch(
        "SELECT id, payout_id, payout_version, event_type, attempts, last_error, last_status_code, "
        "last_latency_ms, created_at FROM webhook_events WHERE tenant_id = $1 AND status = 'DEAD' "
        "ORDER BY id DESC LIMIT $2", tenant_id, limit)
    return [dict(r) for r in rows]


@app.post("/webhook-events/{event_id}/replay")
async def replay_event(request: Request, event_id: int):
    row = await _pool(request).fetchrow(
        "UPDATE webhook_events SET status = 'PENDING', attempts = 0, next_attempt_at = now(), last_error = NULL "
        "WHERE id = $1 AND status IN ('DEAD', 'SUPERSEDED') RETURNING id", event_id)
    if row is None:
        raise HTTPException(409, "event is not in a replayable state (must be DEAD or SUPERSEDED)")
    return {"id": event_id, "status": "PENDING"}


@app.post("/tenants/{tenant_id}/webhooks/replay-dead")
async def replay_all_dead(request: Request, tenant_id: str):
    n = await _pool(request).fetchval(
        "WITH r AS (UPDATE webhook_events SET status = 'PENDING', attempts = 0, next_attempt_at = now(), "
        "last_error = NULL WHERE tenant_id = $1 AND status = 'DEAD' RETURNING 1) SELECT COUNT(*) FROM r", tenant_id)
    return {"replayed": n}


# ==================================================== mock webhook receiver

class ModeIn(BaseModel):
    mode: str = Field(pattern="^(ok|error|delay)$")


@app.put("/mock-webhook/{tenant_id}/mode")
async def set_mock_mode(request: Request, tenant_id: str, body: ModeIn):
    await _require_tenant(request, tenant_id)
    await request.app.state.redis.set(f"mock:mode:{tenant_id}", body.mode)
    return {"tenant_id": tenant_id, "mode": body.mode}


async def _tenant_secret(request: Request, tenant_id: str) -> str | None:
    cache = request.app.state.tenant_secrets
    if tenant_id not in cache:
        cache[tenant_id] = await _pool(request).fetchval("SELECT webhook_secret FROM tenants WHERE id = $1", tenant_id)
    return cache[tenant_id]


@app.post("/mock-webhook/{tenant_id}")
async def mock_webhook(request: Request, tenant_id: str):
    """Plays the part of a tenant's webhook endpoint: verifies the signature,
    applies events by version (ignoring stale ones), and can be told to fail."""
    redis = request.app.state.redis
    stats_key = f"mock:stats:{tenant_id}"
    mode = await redis.get(f"mock:mode:{tenant_id}") or "ok"
    if mode == "error":
        await redis.hincrby(stats_key, "returned_500", 1)
        return JSONResponse({"error": "mock endpoint configured to fail"}, status_code=500)
    if mode == "delay":
        await asyncio.sleep(10)

    body = await request.body()
    secret = await _tenant_secret(request, tenant_id)
    if not secret or not verify_webhook(secret, request.headers.get("X-PulsePay-Signature", ""), body, int(time.time())):
        await redis.hincrby(stats_key, "bad_signature", 1)
        return JSONResponse({"error": "invalid signature"}, status_code=401)

    event = json.loads(body)
    data = event.get("data", {})
    outcome = "received"
    if "payout_id" in data and "version" in data:
        pid = int(data["payout_id"])
        applied = await redis.eval(_MOCK_APPLY, 1, f"mock:ver:{tenant_id}:{pid // 1000}", pid % 1000, data["version"])
        outcome = "applied" if applied else "ignored_stale"
    await redis.hincrby(stats_key, outcome, 1)
    return {"ok": True, "outcome": outcome}


# =================================================================== stress

app.include_router(stress.router)


# ================================================================= frontend

if (STATIC_DIR / "index.html").exists():
    app.mount("/assets", StaticFiles(directory=STATIC_DIR / "assets"), name="assets")

    @app.get("/", include_in_schema=False)
    async def index():
        return FileResponse(STATIC_DIR / "index.html")
