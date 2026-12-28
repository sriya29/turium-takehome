// k6 load test:  docker compose --profile load run --rm k6
//
// Three concurrent scenarios for 30s each, then a full audit:
//   transfers  : 20 VUs hammer opposing transfers between two wallets; every
//                10th request is retried with the same Idempotency-Key and
//                must replay the original response.
//   analytics  : 100 VUs refresh the analytics dashboard non-stop.
//   explorer   : 5 VUs page through payouts with the keyset cursor.
// The run FAILS (non-zero exit) if a threshold is missed, the money
// invariants do not hold afterwards, or the analytics storm reached the
// database more than about once per cache freshness window.
import http from "k6/http";
import { check, fail } from "k6";
import { Counter } from "k6/metrics";

const BASE = __ENV.BASE_URL || "http://localhost:8000";
const replayMismatches = new Counter("idempotent_replay_mismatches");
const invariantViolations = new Counter("invariant_violations");
const analyticsDbQueries = new Counter("analytics_db_queries");
const DURATION_S = 30;
const FRESH_S = 3; // ANALYTICS_FRESH_SECONDS

function analyticsQueriesSoFar() {
  const m = http.get(`${BASE}/metrics`).body.match(/^pulsepay_analytics_db_queries_total (\S+)$/m);
  return m ? Number(m[1]) : 0;
}

// 422 insufficient_funds is a correct answer under contention, not an error.
http.setResponseCallback(http.expectedStatuses(200, 201, 422));

export const options = {
  scenarios: {
    transfers: { executor: "constant-vus", vus: 20, duration: `${DURATION_S}s`, exec: "transfers" },
    analytics: { executor: "constant-vus", vus: 100, duration: `${DURATION_S}s`, exec: "analytics" },
    explorer: { executor: "constant-vus", vus: 5, duration: `${DURATION_S}s`, exec: "explorer" },
  },
  // Latency limits are for the API's 0.5-CPU container saturated by 125 VUs.
  thresholds: {
    http_req_failed: ["rate<0.01"],
    "http_req_duration{scenario:analytics}": ["p(95)<1500"],
    "http_req_duration{scenario:transfers}": ["p(95)<2000"],
    "http_req_duration{scenario:explorer}": ["p(95)<2000"],
    idempotent_replay_mismatches: ["count==0"],
    // thousands of refreshes, but ~one aggregate per freshness window
    analytics_db_queries: [`count<=${Math.ceil(DURATION_S / FRESH_S) + 5}`],
    invariant_violations: ["count==0"],
    checks: ["rate>0.99"],
  },
};

// Ids are UUIDs: look the demo accounts and tenant up by name once.
const accountId = (name) => http.get(`${BASE}/accounts?name=${name}`).json()[0].id;

export function setup() {
  const bal = http.get(`${BASE}/system/balance`).json();
  if (!bal.consistent) fail("system inconsistent before the test");
  const acme = http.get(`${BASE}/tenants`).json().find((t) => t.name === "acme").id;
  return {
    minted: bal.total_minted_cents,
    analyticsQueries: analyticsQueriesSoFar(),
    a: accountId("wallet_alice"),
    b: accountId("wallet_bob"),
    acme,
  };
}

export function transfers(data) {
  const A = data.a;
  const B = data.b;
  const forward = Math.random() < 0.5;
  const body = JSON.stringify({
    from_account_id: forward ? A : B,
    to_account_id: forward ? B : A,
    amount_cents: 1 + Math.floor(Math.random() * 5000),
  });
  const params = { headers: { "Content-Type": "application/json", "Idempotency-Key": `k6-${__VU}-${__ITER}-${Date.now()}` } };
  const res = http.post(`${BASE}/transfers`, body, params);
  check(res, { "transfer 201 or 422": (r) => r.status === 201 || r.status === 422 });
  if (__ITER % 10 === 0) {
    const again = http.post(`${BASE}/transfers`, body, params);
    // Same status and same JSON (key order may differ: the stored copy is jsonb).
    const same = again.status === res.status && JSON.stringify(sortKeys(again.json())) === JSON.stringify(sortKeys(res.json()))
      && again.headers["Idempotent-Replayed"] === "true";
    if (!same) replayMismatches.add(1);
  }
}

function sortKeys(o) {
  return Object.keys(o).sort().reduce((acc, k) => ({ ...acc, [k]: o[k] }), {});
}

export function analytics(data) {
  const res = http.get(`${BASE}/tenants/${data.acme}/analytics`);
  check(res, { "analytics 200": (r) => r.status === 200 });
}

export function explorer(data) {
  let cursor = null;
  for (let page = 0; page < 5; page++) {
    const res = http.get(`${BASE}/tenants/${data.acme}/payouts?limit=100${cursor ? `&cursor=${cursor}` : ""}`);
    if (!check(res, { "payouts 200": (r) => r.status === 200 })) return;
    cursor = res.json().next_cursor;
    if (!cursor) return;
  }
}

export function teardown(data) {
  const inv = http.get(`${BASE}/system/invariants`).json();
  const ok = check(inv, {
    "invariants ok": (i) => i.ok === true,
    "no money created or destroyed": (i) => i.total_balance_cents === data.minted,
    "no negative balance": (i) => i.negative_accounts === 0,
  });
  if (!ok) invariantViolations.add(1);
  analyticsDbQueries.add(analyticsQueriesSoFar() - data.analyticsQueries);
}
