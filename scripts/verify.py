#!/usr/bin/env python3
"""End-to-end verification suite for a running PulsePay stack.

Stdlib only:  python3 scripts/verify.py [--base http://localhost:8000] [--chaos]

Checks:
  1. concurrent opposing transfers: no negative balance, money conserved
  2. idempotency: replay returns the original, payload mismatch -> 409,
     20 concurrent requests with one key apply exactly once
  3. CSV batch: invalid rows reported, error CSV downloadable, ledger reconciles
  4. stale re-upload (older updated_at) changes nothing
  5. pagination while a batch is ingesting: no duplicates, no skipped rows
  6. analytics thundering herd: 100 cold requests -> ~1 DB query
  7. webhooks: retries recover after a 500 outage; slow tenant does not
     delay a healthy tenant
  8. webhook ordering: through an endpoint outage, no payout's events arrive
     out of version order
  9. malformed lines (NUL byte, unclosed quote, 500 KB field) become error
     rows; the batch still succeeds
 10. within one file the newest row for an external_ref wins, even across
     ingest chunks
 11. (--chaos) kill -9 the worker mid-batch, restart it, verify no double
     payouts / double debits
"""

import argparse
import concurrent.futures as cf
import csv
import io
import json
import os
import subprocess
import sys
import time
import urllib.error
import urllib.request
import uuid

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
BASE = "http://localhost:8000"
FAILURES: list[str] = []


# ------------------------------------------------------------------ helpers

def http(method: str, path: str, body=None, headers=None, raw: bytes | None = None, timeout=120):
    data = raw if raw is not None else (json.dumps(body).encode() if body is not None else None)
    h = {"Content-Type": "application/json"} if body is not None else {}
    h.update(headers or {})
    req = urllib.request.Request(BASE + path, data=data, method=method, headers=h)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            payload = r.read()
            status, hdrs = r.status, dict(r.headers)
    except urllib.error.HTTPError as e:
        payload, status, hdrs = e.read(), e.code, dict(e.headers)
    ctype = hdrs.get("content-type", hdrs.get("Content-Type", ""))
    return status, (json.loads(payload) if "json" in ctype and payload else payload), hdrs


def get(path):
    return http("GET", path)[1]


def check(cond: bool, msg: str) -> None:
    print(f"  {'PASS' if cond else 'FAIL'}  {msg}")
    if not cond:
        FAILURES.append(msg)


def section(title: str) -> None:
    print(f"\n== {title}")


def upload_csv(tenant: str, path: str, key: str | None = None):
    boundary = uuid.uuid4().hex
    with open(path, "rb") as f:
        content = f.read()
    body = (f"--{boundary}\r\nContent-Disposition: form-data; name=\"file\"; filename=\"{os.path.basename(path)}\"\r\n"
            f"Content-Type: text/csv\r\n\r\n").encode() + content + f"\r\n--{boundary}--\r\n".encode()
    headers = {"Content-Type": f"multipart/form-data; boundary={boundary}"}
    if key:
        headers["Idempotency-Key"] = key
    return http("POST", f"/tenants/{tenant}/payout-batches", raw=body, headers=headers, timeout=300)


def gen_csv(path: str, rows: int, prefix: str, shift_hours: float = 0, seed: int = 7) -> None:
    subprocess.run([sys.executable, os.path.join(ROOT, "scripts", "generate_csv.py"), "--rows", str(rows),
                    "--out", path, "--ref-prefix", prefix, "--seed", str(seed),
                    "--time-shift-hours", str(shift_hours)], check=True, stdout=subprocess.DEVNULL)


def wait_batch(batch_id: str, timeout: float = 900, until=("COMPLETED",)) -> dict:
    deadline = time.time() + timeout
    while time.time() < deadline:
        b = get(f"/payout-batches/{batch_id}")
        if b["status"] in until:
            return b
        time.sleep(1)
    raise TimeoutError(f"batch {batch_id} did not reach {until}")


def treasury(tenant: str) -> int:
    return next(t["treasury_balance_cents"] for t in get("/tenants") if t["id"] == tenant)


def invariants(label: str) -> None:
    inv = get("/system/invariants")
    check(inv["ok"], f"{label}: system invariants hold (total {inv['total_balance_cents']} == minted "
                     f"{inv['total_minted_cents']}, ledger mismatches {len(inv['ledger_mismatches'])}, "
                     f"duplicate payouts {inv['duplicate_payouts']})")


def compose(*args: str) -> None:
    subprocess.run(["docker", "compose", *args], cwd=ROOT, check=True)


# -------------------------------------------------------------------- tests

def test_transfers() -> None:
    section("Concurrent opposing transfers")
    r = http("POST", "/stress/transfers?n=100")[1]
    check(r["no_negative_balance"], f"no negative balances (after: {r['after']})")
    check(r["pair_sum_preserved"], "A+B sum preserved")
    check(r["matches_successful_transfers"], f"final balances == before ± successful transfers ({r['by_status']})")
    check(r["idempotent_replays_returned_original"], "retries with the same key returned the original response")
    check(r["key_reuse_with_different_payload_status"] == 409, "key reuse with different payload -> 409")
    check(not any(k.startswith("5") for k in r["by_status"]), "no 5xx (no deadlocks surfaced)")
    invariants("after transfers")


def test_idempotency_race() -> None:
    section("Idempotency under a concurrent retry storm")
    before = get("/accounts/wallet_bob")["balance_cents"]
    key = f"verify-{uuid.uuid4()}"
    body = {"from_account_id": "wallet_alice", "to_account_id": "wallet_bob", "amount_cents": 1}
    with cf.ThreadPoolExecutor(20) as ex:
        results = list(ex.map(lambda _: http("POST", "/transfers", body, {"Idempotency-Key": key}), range(20)))
    statuses = {r[0] for r in results}
    ids = {r[1].get("id") for r in results if isinstance(r[1], dict)}
    after = get("/accounts/wallet_bob")["balance_cents"]
    check(statuses == {201} and len(ids) == 1, f"20 concurrent identical requests -> one transfer id ({statuses}, {len(ids)} ids)")
    check(after - before == 1, f"balance moved exactly once (delta {after - before})")
    replayed = sum(1 for r in results if r[2].get("idempotent-replayed") or r[2].get("Idempotent-Replayed"))
    check(replayed == 19, f"19 responses flagged Idempotent-Replayed ({replayed})")


def test_batch_and_stale(tmp: str) -> str:
    section("CSV batch ingestion + stale re-upload")
    prefix = f"v{uuid.uuid4().hex[:6]}"
    path = os.path.join(tmp, f"{prefix}.csv")
    gen_csv(path, 20_000, prefix)
    t0 = treasury("acme")
    key = str(uuid.uuid4())
    status, b, _ = upload_csv("acme", path, key)
    check(status == 202, f"upload accepted ({status})")
    status2, b2, h2 = upload_csv("acme", path, key)
    check(status2 == 202 and b2["id"] == b["id"], "re-sent upload with same Idempotency-Key returns the same batch")
    done = wait_batch(b["id"])
    accounted = done["rows_invalid"] + done["rows_skipped"] + done["payouts_created"] + done["payouts_updated"]
    check(done["rows_processed"] == done["rows_total"] == 20_000, "all rows processed")
    check(accounted == done["rows_total"], f"every row accounted for (invalid+skipped+created+updated = {accounted})")
    check(done["rows_invalid"] > 0 and done["rows_skipped"] > 0, f"invalid ({done['rows_invalid']}) and skipped ({done['rows_skipped']}) rows reported")
    check(done["failed_count"] > 0, f"unknown recipients -> FAILED payouts ({done['failed_count']})")
    _, report, _ = http("GET", f"/payout-batches/{b['id']}/errors.csv")
    lines = list(csv.reader(io.StringIO(report.decode())))
    check(len(lines) - 1 == done["rows_invalid"] + done["rows_skipped"], f"error CSV has {len(lines) - 1} rows")
    check(t0 - treasury("acme") == done["settled_volume_cents"], "treasury debited exactly the settled volume")
    invariants("after batch")
    check(reconciles(done), "batch counters reconcile (settled + failed == created + adopted - moved out)")

    stale = os.path.join(tmp, f"{prefix}-stale.csv")
    gen_csv(stale, 20_000, prefix, shift_hours=-24)
    t1 = treasury("acme")
    _, sb, _ = upload_csv("acme", stale)
    sdone = wait_batch(sb["id"])
    check(sdone["payouts_created"] == 0 and sdone["payouts_updated"] == 0,
          f"stale re-upload created/updated nothing (created {sdone['payouts_created']}, updated {sdone['payouts_updated']})")
    check(treasury("acme") == t1, "stale re-upload moved no money")
    return prefix


def test_pagination_during_ingest(tmp: str) -> None:
    section("Keyset pagination while a batch is ingesting")
    prefix = f"p{uuid.uuid4().hex[:6]}"
    path = os.path.join(tmp, f"{prefix}.csv")
    gen_csv(path, 60_000, prefix, seed=11)
    first = get("/tenants/acme/payouts?limit=1")["items"]
    start_before = (first[0]["id"] + 1) if first else None
    _, b, _ = upload_csv("acme", path)
    while get(f"/payout-batches/{b['id']}")["rows_processed"] < 5_000:
        time.sleep(0.1)  # make sure ingestion is actually inserting while we page

    def page_all(max_pages: int):
        import base64
        cur = base64.urlsafe_b64encode(json.dumps({"before": start_before}).encode()).decode().rstrip("=") if start_before else None
        seen = []
        for _ in range(max_pages):
            q = "/tenants/acme/payouts?limit=500" + (f"&cursor={cur}" if cur else "")
            page = get(q)
            seen.extend(p["id"] for p in page["items"])
            cur = page["next_cursor"]
            if not cur:
                break
        return seen

    during = page_all(40)
    b_state = get(f"/payout-batches/{b['id']}")
    wait_batch(b["id"])
    after = page_all(40)
    check(len(during) == len(set(during)), f"no duplicates while paging during ingestion ({len(during)} rows, batch at {b_state['status']} {b_state['rows_processed']}/{b_state['rows_total']})")
    check(during == sorted(during, reverse=True), "strictly ordered")
    check(during == after[: len(during)], "same rows as a re-scan after ingestion finished (nothing skipped)")


def test_analytics() -> None:
    section("Analytics under 100 simultaneous cold refreshes")
    r = http("POST", "/stress/analytics?n=100&tenant=acme&cold=true")[1]
    check(r["ok"] == 100, f"all 100 succeeded (p95 {r['latency_ms']['p95']} ms)")
    check(r["db_queries_executed"] <= 2, f"DB aggregate queries executed: {r['db_queries_executed']}")


def wait_webhook_queue_drained(tenant: str, timeout: float = 900) -> None:
    """Per-tenant delivery is FIFO, so a burst queued behind a big backlog
    (e.g. from an earlier 500k batch) waits its turn. Wait for a quiet queue
    so we measure isolation, not backlog."""
    deadline, last = time.time() + timeout, None
    while time.time() < deadline:
        s = get(f"/tenants/{tenant}/webhooks/stats")
        if s["queued"] == 0:
            return
        if last is None or time.time() - last > 15:
            print(f"  … waiting for {tenant} webhook backlog to drain ({s['queued']} queued)")
            last = time.time()
        time.sleep(2)
    raise TimeoutError(f"{tenant} webhook backlog did not drain")


def test_webhooks() -> None:
    section("Webhook retries + tenant isolation")
    wait_webhook_queue_drained("acme")
    http("PUT", "/mock-webhook/acme/mode", {"mode": "error"})
    burst = http("POST", "/stress/webhook-burst", {"slow_tenant": "globex", "healthy_tenant": "acme",
                                                    "events_per_tenant": 20, "set_slow_mode": False})[1]
    time.sleep(3)
    s = get("/tenants/acme/webhooks/stats")
    check(s["retrying"] > 0, f"failing endpoint -> events scheduled for retry ({s['retrying']} retrying)")
    http("PUT", "/mock-webhook/acme/mode", {"mode": "ok"})
    deadline = time.time() + 60
    st = {}
    while time.time() < deadline:
        st = get(f"/stress/webhook-burst/{burst['burst_id']}")["tenants"]["acme"]
        if st["delivered"] == st["total"]:
            break
        time.sleep(1)
    check(st.get("delivered") == st.get("total"), f"all events delivered after endpoint recovered ({st.get('delivered')}/{st.get('total')})")

    # Isolation: globex sleeps 10s per request, acme is healthy.
    burst = http("POST", "/stress/webhook-burst", {"slow_tenant": "globex", "healthy_tenant": "acme",
                                                    "events_per_tenant": 200})[1]
    started = time.time()
    acme = globex = {}
    while time.time() - started < 60:
        t = get(f"/stress/webhook-burst/{burst['burst_id']}")["tenants"]
        acme, globex = t["acme"], t["globex"]
        if acme["delivered"] == acme["total"]:
            break
        time.sleep(0.5)
    elapsed = time.time() - started
    check(acme["delivered"] == acme["total"], f"healthy tenant drained 200 events in ~{elapsed:.1f}s (p95 {acme['p95_ms']} ms)")
    check(globex["delivered"] < globex["total"], f"slow tenant still in progress meanwhile ({globex['delivered']}/{globex['total']})")
    http("PUT", "/mock-webhook/globex/mode", {"mode": "ok"})


def reconciles(b: dict) -> bool:
    return b["settled_count"] + b["failed_count"] == b["payouts_created"] + b["payouts_adopted"] - b["payouts_moved_out"]


def test_malformed_lines(tmp: str) -> None:
    section("Malformed CSV lines never fail the batch")
    prefix = f"m{uuid.uuid4().hex[:6]}"
    path = os.path.join(tmp, f"{prefix}.csv")
    ts = "2026-12-01T00:00:00Z"
    lines = [
        "external_ref,recipient_account_id,amount_cents,updated_at",
        f"{prefix}-ok-1,rcp_00001,100,{ts}",
        f"{prefix}-nul,rcp_00\x0002,100,{ts}",                 # NUL byte
        f'{prefix}-quote,"rcp_00003,100,{ts}',                   # unclosed quote
        f"{prefix}-huge,rcp_00004," + "9" * 500_000 + f",{ts}",  # 500 KB field
        f"{prefix}-ok-2,rcp_00005,100,{ts}",
    ]
    with open(path, "w", encoding="utf-8", newline="") as f:
        f.write("\n".join(lines) + "\n")
    status, b, _ = upload_csv("acme", path)
    check(status == 202, f"upload with NUL byte, unclosed quote and 500 KB field accepted ({status})")
    if status != 202:
        return
    done = wait_batch(b["id"])
    check(done["rows_total"] == 5, f"each physical line is one row, nothing swallowed (rows_total {done['rows_total']})")
    check(done["payouts_created"] == 2 and done["rows_invalid"] == 3,
          f"good rows applied, bad rows reported (created {done['payouts_created']}, invalid {done['rows_invalid']})")
    _, report, _ = http("GET", f"/payout-batches/{b['id']}/errors.csv")
    bad_lines = {int(r[0]) for r in list(csv.reader(io.StringIO(report.decode())))[1:]}
    check(bad_lines == {3, 4, 5}, f"error CSV lists lines 3, 4 and 5 ({sorted(bad_lines)})")


def test_newest_row_wins_in_file(tmp: str) -> None:
    section("Within one file, the newest row for an external_ref wins")
    prefix = f"n{uuid.uuid4().hex[:6]}"
    path = os.path.join(tmp, f"{prefix}.csv")
    target = f"{prefix}-target"
    with open(path, "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["external_ref", "recipient_account_id", "amount_cents", "updated_at"])
        w.writerow([target, "rcp_00001", 111, "2026-12-01T00:00:00Z"])      # line 2, chunk 1: older
        for i in range(12_000):                                             # pushes the newer row 2 chunks later
            w.writerow([f"{prefix}-{i}", f"rcp_{i % 2000 + 1:05d}", 100 + i % 50, "2026-12-01T00:00:00Z"])
        w.writerow([target, "rcp_00002", 222, "2026-12-02T00:00:00Z"])      # chunk 3: newer
    _, b, _ = upload_csv("acme", path)
    done = wait_batch(b["id"])
    p = get(f"/tenants/acme/payouts?external_ref={target}")["items"]
    check(bool(p) and p[0]["amount_cents"] == 222 and p[0]["recipient_account_id"] == "rcp_00002",
          f"payout settled with the newer row's values ({p[0]['amount_cents'] if p else None} to "
          f"{p[0]['recipient_account_id'] if p else None})")
    _, report, _ = http("GET", f"/payout-batches/{b['id']}/errors.csv")
    finalized_skips = [r for r in csv.reader(io.StringIO(report.decode())) if "finalized payouts are immutable" in "".join(r)]
    check(not finalized_skips, f"no row in the file lost to an already-settled older row ({len(finalized_skips)})")
    check(reconciles(done), "batch counters reconcile (settled + failed == created + adopted - moved out)")


def test_webhook_ordering(tmp: str) -> None:
    section("Webhook ordering per payout through an outage")
    wait_webhook_queue_drained("acme")
    r0 = get("/tenants/acme/webhooks/stats")
    http("PUT", "/mock-webhook/acme/mode", {"mode": "error"})
    prefix = f"o{uuid.uuid4().hex[:6]}"
    path = os.path.join(tmp, f"{prefix}.csv")
    gen_csv(path, 3_000, prefix, seed=5)
    try:
        _, b, _ = upload_csv("acme", path)
        done = wait_batch(b["id"])  # SETTLED/FAILED events are created while CREATED events are failing
    finally:
        http("PUT", "/mock-webhook/acme/mode", {"mode": "ok"})
    deadline = time.time() + 180
    while time.time() < deadline:
        s = get("/tenants/acme/webhooks/stats")
        if s["queued"] == 0 and s["retrying"] == 0:
            break
        time.sleep(1)
    r1 = get("/tenants/acme/webhooks/stats")
    delta = lambda k: r1["receiver"].get(k, 0) - r0["receiver"].get(k, 0)  # noqa: E731
    expected = 2 * done["payouts_created"]  # CREATED + SETTLED/FAILED per payout
    check(r1["dead"] == r0["dead"], f"nothing dead-lettered ({r1['dead'] - r0['dead']})")
    check(delta("applied") == expected, f"receiver applied every event once ({delta('applied')}/{expected})")
    check(delta("ignored_stale") == 0, f"no event arrived after a newer version of its payout ({delta('ignored_stale')})")


def test_chaos(tmp: str) -> None:
    section("CHAOS: kill -9 the worker mid-batch")
    prefix = f"c{uuid.uuid4().hex[:6]}"
    path = os.path.join(tmp, f"{prefix}.csv")
    gen_csv(path, 150_000, prefix, seed=99)
    t0 = treasury("globex")
    _, b, _ = upload_csv("globex", path)
    while True:
        st = get(f"/payout-batches/{b['id']}")
        if st["rows_processed"] >= 30_000 or st["status"] not in ("QUEUED", "INGESTING"):
            break
        time.sleep(0.2)
    compose("kill", "-s", "SIGKILL", "worker")
    killed_at = get(f"/payout-batches/{b['id']}")
    print(f"  worker killed at rows_processed={killed_at['rows_processed']} settled={killed_at['settled_count']}")
    time.sleep(3)
    frozen = get(f"/payout-batches/{b['id']}")
    check(frozen["rows_processed"] == killed_at["rows_processed"], "progress froze while worker was dead")
    compose("start", "worker")
    done = wait_batch(b["id"])
    accounted = done["rows_invalid"] + done["rows_skipped"] + done["payouts_created"] + done["payouts_updated"]
    check(done["rows_processed"] == done["rows_total"], f"batch resumed and finished ({done['rows_processed']}/{done['rows_total']})")
    check(accounted == done["rows_total"], "every row applied exactly once (counters add up)")
    check(t0 - treasury("globex") == done["settled_volume_cents"], "no double debit: treasury delta == settled volume")
    check(reconciles(done), "batch counters reconcile after the crash")
    invariants("after crash recovery")


def main() -> None:
    global BASE
    ap = argparse.ArgumentParser()
    ap.add_argument("--base", default=BASE)
    ap.add_argument("--chaos", action="store_true", help="also kill the worker container mid-batch (needs docker)")
    ap.add_argument("--only", help="comma-separated subset: transfers,idem,analytics,webhooks,ordering,malformed,batch,newest,paging,chaos")
    args = ap.parse_args()
    BASE = args.base.rstrip("/")
    tmp = os.path.join(ROOT, "data", "verify")
    os.makedirs(tmp, exist_ok=True)

    tests = {
        "transfers": test_transfers,
        "idem": test_idempotency_race,
        "analytics": test_analytics,
        "webhooks": test_webhooks,
        "ordering": lambda: test_webhook_ordering(tmp),
        "malformed": lambda: test_malformed_lines(tmp),
        "batch": lambda: test_batch_and_stale(tmp),
        "newest": lambda: test_newest_row_wins_in_file(tmp),
        "paging": lambda: test_pagination_during_ingest(tmp),
        "chaos": lambda: test_chaos(tmp),
    }
    selected = args.only.split(",") if args.only else [k for k in tests if k != "chaos" or args.chaos]
    get("/health")
    for name in selected:
        try:
            tests[name]()
        except Exception as e:  # keep going; report at the end
            check(False, f"{name} raised {type(e).__name__}: {e}")
    print(f"\n{'ALL CHECKS PASSED' if not FAILURES else f'{len(FAILURES)} CHECK(S) FAILED'}")
    sys.exit(1 if FAILURES else 0)


if __name__ == "__main__":
    main()
