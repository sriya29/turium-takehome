import { useCallback, useEffect, useRef, useState, type ReactNode } from "react";
import { api, money, num, post, put } from "./api";
import { useLiveEvents } from "./live";

type Tenant = { id: string; name: string; treasury_balance_cents: number; mock_mode: string };

function usePoll<T>(fn: () => Promise<T>, ms: number, deps: unknown[] = []) {
  const [data, setData] = useState<T | null>(null);
  const [error, setError] = useState<string | null>(null);
  const tick = useCallback(async () => {
    try {
      setData(await fn());
      setError(null);
    } catch (e) {
      setError(String(e));
    }
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, deps);
  useEffect(() => {
    tick();
    const id = setInterval(tick, ms);
    return () => clearInterval(id);
  }, [tick, ms]);
  return { data, error, refresh: tick };
}

export default function App() {
  const tenants = usePoll<Tenant[]>(() => api("/tenants"), 5000);
  const [tenant, setTenant] = useState("acme");

  return (
    <div className="app">
      <header>
        <h1>PulsePay <span className="muted">ops dashboard</span></h1>
        <SystemBalance />
        <label>
          Tenant&nbsp;
          <select value={tenant} onChange={(e) => setTenant(e.target.value)}>
            {(tenants.data ?? [{ id: "acme" } as Tenant]).map((t) => (
              <option key={t.id} value={t.id}>{t.id}</option>
            ))}
          </select>
        </label>
        <span className="muted">
          Treasury: {money(tenants.data?.find((t) => t.id === tenant)?.treasury_balance_cents)}
        </span>
        <nav className="links muted small">
          <a href={`${location.protocol}//${location.hostname}:8233`} target="_blank">Temporal</a>
          <a href={`${location.protocol}//${location.hostname}:16686`} target="_blank">Jaeger</a>
          <a href={`${location.protocol}//${location.hostname}:9090`} target="_blank">Prometheus</a>
          <a href="/docs" target="_blank">API docs</a>
        </nav>
      </header>
      <main>
        <section className="col">
          <BatchUpload tenant={tenant} />
          <Analytics tenant={tenant} />
        </section>
        <section className="col">
          <Webhooks tenants={tenants.data ?? []} />
          <StressControls />
        </section>
        <section className="wide">
          <Payouts tenant={tenant} />
        </section>
      </main>
    </div>
  );
}

// --------------------------------------------------------------- balance

function SystemBalance() {
  const { data } = usePoll<any>(() => api("/system/balance"), 1500);
  if (!data) return <div className="pill">Total System Balance …</div>;
  return (
    <div className={`pill ${data.consistent ? "ok" : "bad"}`} title={`Minted: ${money(data.total_minted_cents)} · Fee escrow: ${money(data.platform_fee_escrow_cents)}`}>
      Total System Balance <b>{money(data.total_balance_cents)}</b>
      {data.consistent ? " ✓ conserved" : " ✗ INVARIANT BROKEN"}
      <span className="muted"> · fees {money(data.platform_fee_escrow_cents)}</span>
    </div>
  );
}

// ---------------------------------------------------------------- batches

function BatchUpload({ tenant }: { tenant: string }) {
  const fileRef = useRef<HTMLInputElement>(null);
  const [busy, setBusy] = useState(false);
  const [msg, setMsg] = useState<string | null>(null);
  // Live progress snapshots from the worker (via NATS); polling is the fallback.
  const [liveBatches, setLiveBatches] = useState<Record<string, any>>({});
  const live = useLiveEvents(tenant, "batch", (b) => setLiveBatches((m) => ({ ...m, [b.id]: b })));
  const batches = usePoll<any[]>(() => api(`/tenants/${tenant}/payout-batches?limit=5`), live ? 5000 : 1000, [tenant, live]);
  const rows = (batches.data ?? []).map((b) => newest(b, liveBatches[b.id]));

  async function upload() {
    const f = fileRef.current?.files?.[0];
    if (!f) return;
    setBusy(true);
    setMsg(`Uploading ${(f.size / 1e6).toFixed(1)} MB…`);
    try {
      const form = new FormData();
      form.append("file", f);
      const res = await api(`/tenants/${tenant}/payout-batches`, {
        method: "POST",
        body: form,
        headers: { "Idempotency-Key": crypto.randomUUID() },
      });
      setMsg(`Batch ${res.id.slice(0, 8)} queued (${num(res.rows_total)} rows)`);
      batches.refresh();
    } catch (e) {
      setMsg(String(e));
    } finally {
      setBusy(false);
    }
  }

  return (
    <div className="card">
      <h2>Batch upload <LiveBadge live={live} /></h2>
      <div className="row">
        <input type="file" accept=".csv,text/csv" ref={fileRef} />
        <button disabled={busy} onClick={upload}>Upload CSV</button>
      </div>
      {msg && <p className="muted">{msg}</p>}
      {rows.map((b) => (
        <div key={b.id} className="batch">
          <div className="row between">
            <code>{b.id.slice(0, 8)}</code>
            <span className={`status ${b.status}`}>{b.status}</span>
            <span className="muted">{b.filename}</span>
          </div>
          <div className="bar"><div style={{ width: `${b.progress * 100}%` }} /></div>
          <div className="grid4">
            <Stat label="processed" value={`${num(b.rows_processed)} / ${num(b.rows_total)}`} />
            <Stat label="throughput" value={`${num(Math.round(b.rows_per_second))} rows/s`} />
            <Stat label="errors (invalid / stale / duplicate)" value={num(b.rows_failed)} />
          </div>
          {b.rows_failed > 0 && (
            <a href={`/payout-batches/${b.id}/errors.csv`}>Download error report CSV</a>
          )}
        </div>
      ))}
    </div>
  );
}

const STAGE = ["QUEUED", "PROCESSING", "SETTLING", "COMPLETED"];
// A polled row and a live snapshot can arrive in either order: keep the more advanced one.
function newest(polled: any, live?: any) {
  if (!live) return polled;
  const rank = (b: any) => STAGE.indexOf(b.status) * 1e9 + b.rows_processed;
  return rank(live) >= rank(polled) ? live : polled;
}

function LiveBadge({ live }: { live: boolean }) {
  return (
    <span className={`pill small ${live ? "ok" : ""}`} title={live ? "updates pushed via NATS JetStream (SSE)" : "polling"}>
      {live ? "● live" : "polling"}
    </span>
  );
}

function Stat({ label, value }: { label: string; value: ReactNode }) {
  return (
    <div className="stat">
      <div className="muted small">{label}</div>
      <div>{value}</div>
    </div>
  );
}

// -------------------------------------------------------------- analytics

function Analytics({ tenant }: { tenant: string }) {
  const { data, error } = usePoll<any>(() => api(`/tenants/${tenant}/analytics`), 3000, [tenant]);
  return (
    <div className="card">
      <h2>Analytics <span className="muted small">last 24h · cache {data?.cache} · age {data?.age_seconds}s · query {data?.query_ms}ms</span></h2>
      {error && <p className="err">{error}</p>}
      {data && (
        <>
          <div className="grid4">
            <Stat label="total volume" value={money(data.total_volume_cents)} />
            <Stat label="settled" value={num(data.settled_count)} />
            <Stat label="failed" value={num(data.failed_count)} />
            <Stat label="failure rate" value={`${(data.failure_rate * 100).toFixed(2)}%`} />
          </div>
          <table>
            <thead><tr><th>#</th><th>Top recipient</th><th>Volume</th><th>Payouts</th></tr></thead>
            <tbody>
              {data.top_recipients.map((r: any, i: number) => (
                <tr key={r.recipient_account_id}><td>{i + 1}</td><td>{r.recipient_account_id}</td><td>{money(r.volume_cents)}</td><td>{num(r.payouts)}</td></tr>
              ))}
            </tbody>
          </table>
        </>
      )}
    </div>
  );
}

// --------------------------------------------------------------- webhooks

const MODES: [string, string][] = [["ok", "200 OK"], ["error", "500 Error"], ["delay", "10s Delay"]];

function Webhooks({ tenants }: { tenants: Tenant[] }) {
  return (
    <div className="card">
      <h2>Webhooks</h2>
      {tenants.map((t) => <TenantWebhooks key={t.id} tenant={t.id} />)}
    </div>
  );
}

const atLeast = (n: number, cap: number) => (n >= cap ? `${num(cap)}+` : num(n));

function TenantWebhooks({ tenant }: { tenant: string }) {
  const [live, setLive] = useState(false);
  const stats = usePoll<any>(() => api(`/tenants/${tenant}/webhooks/stats`), live ? 5000 : 1500, [tenant, live]);
  // Delivery summaries arrive every ~0.5s while busy; refresh at most once a second.
  const lastRefresh = useRef(0);
  const isLive = useLiveEvents(tenant, "webhooks", () => {
    if (Date.now() - lastRefresh.current > 1000) {
      lastRefresh.current = Date.now();
      stats.refresh();
    }
  });
  useEffect(() => setLive(isLive), [isLive]);
  const dead = usePoll<any[]>(() => api(`/tenants/${tenant}/webhooks/dead?limit=10`), 3000, [tenant]);
  const s = stats.data;

  const setMode = async (mode: string) => {
    await put(`/mock-webhook/${tenant}/mode`, { mode });
    stats.refresh();
  };
  const replay = async (id: number) => {
    await post(`/webhook-events/${id}/replay`);
    dead.refresh();
  };
  const replayAll = async () => {
    await post(`/tenants/${tenant}/webhooks/replay-dead`);
    dead.refresh();
  };

  return (
    <div className="tenant-wh">
      <div className="row between">
        <b>{tenant}</b>
        <div className="seg">
          {MODES.map(([m, label]) => (
            <button key={m} className={s?.mock_mode === m ? "active" : ""} onClick={() => setMode(m)}>{label}</button>
          ))}
        </div>
      </div>
      {s && (
        <div className="grid4">
          <Stat label="queued" value={atLeast(s.queued, s.count_cap)} />
          <Stat label="retrying" value={atLeast(s.retrying, s.count_cap)} />
          <Stat label="dead" value={atLeast(s.dead, s.count_cap)} />
          <Stat label="latency p50 / p95" value={`${s.latency_ms.p50 ?? "—"} / ${s.latency_ms.p95 ?? "—"} ms`} />
          <Stat label="receiver applied" value={num(s.receiver.applied ?? 0)} />
          <Stat label="receiver ignored stale" value={num(s.receiver.ignored_stale ?? 0)} />
        </div>
      )}
      {(dead.data?.length ?? 0) > 0 && (
        <details>
          <summary>Dead-lettered events ({num(s?.dead)}) <button onClick={replayAll}>Replay all</button></summary>
          <table>
            <thead><tr><th>id</th><th>type</th><th>payout</th><th>attempts</th><th>last error</th><th></th></tr></thead>
            <tbody>
              {dead.data!.map((e) => (
                <tr key={e.id}>
                  <td>{e.id}</td><td>{e.event_type}</td><td>{e.payout_id ?? "—"} v{e.payout_version ?? "-"}</td>
                  <td>{e.attempts}</td><td>{e.last_error}</td>
                  <td><button onClick={() => replay(e.id)}>Replay</button></td>
                </tr>
              ))}
            </tbody>
          </table>
        </details>
      )}
    </div>
  );
}

// ----------------------------------------------------------------- stress

function StressControls() {
  const [result, setResult] = useState<{ title: string; body: any } | null>(null);
  const [busy, setBusy] = useState<string | null>(null);
  const [burstId, setBurstId] = useState<string | null>(null);

  const run = async (title: string, fn: () => Promise<any>) => {
    setBusy(title);
    try {
      setResult({ title, body: await fn() });
    } catch (e) {
      setResult({ title, body: String(e) });
    } finally {
      setBusy(null);
    }
  };

  useEffect(() => {
    if (!burstId) return;
    const id = setInterval(async () => {
      try {
        setResult({ title: "Webhook burst (live)", body: await api(`/stress/webhook-burst/${burstId}`) });
      } catch { /* ignore */ }
    }, 1000);
    return () => clearInterval(id);
  }, [burstId]);

  return (
    <div className="card">
      <h2>Stress controls</h2>
      <div className="row wrap">
        <button disabled={!!busy} onClick={() => { setBurstId(null); run("50 concurrent opposing transfers", () => post("/stress/transfers?n=50")); }}>
          50 opposing transfers
        </button>
        <button disabled={!!busy} onClick={() => { setBurstId(null); run("100 simultaneous analytics refreshes (cold cache)", () => post("/stress/analytics?n=100&tenant=acme&cold=true")); }}>
          100 analytics refreshes
        </button>
        <button disabled={!!busy} onClick={() => run("Webhook burst", async () => {
          const r = await post("/stress/webhook-burst", { slow_tenant: "globex", healthy_tenant: "acme", events_per_tenant: 200 });
          setBurstId(r.burst_id);
          return r;
        })}>
          Webhook burst (globex slow, acme healthy)
        </button>
      </div>
      {busy && <p className="muted">Running: {busy}…</p>}
      {result && (
        <>
          <h3>{result.title}</h3>
          <pre>{typeof result.body === "string" ? result.body : JSON.stringify(result.body, null, 2)}</pre>
        </>
      )}
    </div>
  );
}

// ---------------------------------------------------------------- payouts

function Payouts({ tenant }: { tenant: string }) {
  const [status, setStatus] = useState("");
  const [cursors, setCursors] = useState<(string | null)[]>([null]);
  const [page, setPage] = useState<{ items: any[]; next_cursor: string | null } | null>(null);
  const [error, setError] = useState<string | null>(null);
  const current = cursors[cursors.length - 1];

  useEffect(() => { setCursors([null]); }, [tenant, status]);

  useEffect(() => {
    const qs = new URLSearchParams({ limit: "50" });
    if (current) qs.set("cursor", current);
    if (status) qs.set("status", status);
    api(`/tenants/${tenant}/payouts?${qs}`).then((p) => { setPage(p); setError(null); }).catch((e) => setError(String(e)));
  }, [tenant, status, current]);

  return (
    <div className="card">
      <div className="row between">
        <h2>Payouts <span className="muted small">page {cursors.length} · keyset pagination (stable during ingestion)</span></h2>
        <div className="row">
          <select value={status} onChange={(e) => setStatus(e.target.value)}>
            <option value="">all statuses</option>
            <option>CREATED</option><option>SETTLED</option><option>FAILED</option>
          </select>
          <button onClick={() => setCursors([null])}>Newest</button>
          <button disabled={cursors.length <= 1} onClick={() => setCursors(cursors.slice(0, -1))}>← Prev</button>
          <button disabled={!page?.next_cursor} onClick={() => setCursors([...cursors, page!.next_cursor])}>Next →</button>
        </div>
      </div>
      {error && <p className="err">{error}</p>}
      <table>
        <thead>
          <tr><th>id</th><th>external_ref</th><th>recipient</th><th>amount</th><th>fee</th><th>status</th><th>reason</th><th>v</th><th>source updated_at</th></tr>
        </thead>
        <tbody>
          {(page?.items ?? []).map((p) => (
            <tr key={p.id}>
              <td>{p.id}</td><td>{p.external_ref}</td><td>{p.recipient_account_id}</td>
              <td>{money(p.amount_cents)}</td><td>{money(p.fee_cents)}</td>
              <td><span className={`status ${p.status}`}>{p.status}</span></td>
              <td className="muted">{p.failure_reason ?? ""}</td><td>{p.version}</td>
              <td className="muted">{p.source_updated_at}</td>
            </tr>
          ))}
        </tbody>
      </table>
    </div>
  );
}
