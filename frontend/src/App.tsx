import { useCallback, useEffect, useRef, useState, type ReactNode } from "react";
import { api, money, num, post, put } from "./api";
import { useLiveEvents } from "./live";

// Minimal operations dashboard covering exactly section 3 of the assignment:
//   Batch upload  – upload a CSV, live progress (rows processed, errors, throughput), error CSV
//   Payouts       – paginated payouts table + live Total System Balance
//   Webhooks      – per-tenant mock mode (200 / 500 / 10s delay), latencies, failed events + Replay
//   Stress        – 50 opposing transfers, 100 analytics refreshes, slow/healthy webhook burst
// Raw ids are never shown: tenants and accounts by name, payouts by their external_ref.

type Tenant = { id: string; name: string };

const STATUS_LABEL: Record<string, string> = {
  QUEUED: "Queued", PROCESSING: "Processing", SETTLING: "Settling", COMPLETED: "Completed",
  CREATED: "Created", SETTLED: "Settled", FAILED: "Failed",
};
const REASON_LABEL: Record<string, string> = {
  recipient_not_found: "Recipient not found",
  insufficient_funds: "Insufficient funds",
};
const EVENT_LABEL: Record<string, string> = {
  "payout.created": "Payout created", "payout.settled": "Payout settled", "payout.failed": "Payout failed",
  "test.burst": "Test event (burst)",
};
const title = (s: string) => s.charAt(0).toUpperCase() + s.slice(1).replace(/_/g, " ");

function when(iso?: string | null) {
  if (!iso) return "—";
  return new Date(iso).toLocaleString(undefined, {
    month: "short", day: "numeric", hour: "2-digit", minute: "2-digit", second: "2-digit",
  });
}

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

function Card({ title, extra, children }: { title: ReactNode; extra?: ReactNode; children: ReactNode }) {
  return (
    <div className="card">
      <div className="card-head">
        <h2>{title}</h2>
        {extra}
      </div>
      {children}
    </div>
  );
}

function Badge({ status }: { status: string }) {
  return <span className={`badge ${status}`}>{STATUS_LABEL[status] ?? title(status)}</span>;
}

function Check({ ok, children }: { ok: boolean; children: ReactNode }) {
  return <li className={ok ? "pass" : "fail"}>{ok ? "✓" : "✗"} {children}</li>;
}

// -------------------------------------------------------------------- app

export default function App() {
  const tenants = usePoll<Tenant[]>(() => api("/tenants"), 10000);
  const [tenantId, setTenantId] = useState("");
  useEffect(() => {
    if (!tenantId && tenants.data?.length) setTenantId(tenants.data[0].id);
  }, [tenantId, tenants.data]);
  const tenant = tenants.data?.find((t) => t.id === tenantId);

  return (
    <div className="app">
      <header>
        <h1>PulsePay</h1>
        <SystemBalance />
        <label className="tenant">
          Tenant
          <select value={tenantId} onChange={(e) => setTenantId(e.target.value)}>
            {(tenants.data ?? []).map((t) => <option key={t.id} value={t.id}>{t.name}</option>)}
          </select>
        </label>
      </header>

      {tenant && (
        <main>
          <section className="col">
            <BatchUpload key={tenant.id} tenant={tenant} />
            <StressControls tenants={tenants.data ?? []} selected={tenant} />
          </section>
          <section className="col">
            <Webhooks tenants={tenants.data ?? []} />
          </section>
          <section className="wide">
            <Payouts tenant={tenant} />
          </section>
        </main>
      )}
    </div>
  );
}

// ---------------------------------------------------------------- balance

function SystemBalance() {
  const { data } = usePoll<any>(() => api("/system/balance"), 1500);
  return (
    <div className={`balance ${data ? (data.consistent ? "ok" : "bad") : ""}`}>
      <span className="label">Total System Balance</span>
      <b>{data ? money(data.total_balance_cents) : "…"}</b>
      {data && <span className="hint">{data.consistent ? "✓ consistent" : "✗ inconsistent"}</span>}
    </div>
  );
}

// ---------------------------------------------------------------- batches

function BatchUpload({ tenant }: { tenant: Tenant }) {
  const fileRef = useRef<HTMLInputElement>(null);
  const [busy, setBusy] = useState(false);
  const [msg, setMsg] = useState<{ text: string; error?: boolean } | null>(null);
  // Live progress pushed by the worker; polling is the fallback.
  const [liveBatches, setLiveBatches] = useState<Record<string, any>>({});
  const live = useLiveEvents(tenant.id, "batch", (b) => setLiveBatches((m) => ({ ...m, [b.id]: b })));
  const batches = usePoll<any[]>(() => api(`/tenants/${tenant.id}/payout-batches?limit=5`), live ? 5000 : 1000, [tenant.id, live]);
  const rows = (batches.data ?? []).map((b) => newest(b, liveBatches[b.id]));

  async function upload() {
    const f = fileRef.current?.files?.[0];
    if (!f) {
      setMsg({ text: "Choose a CSV file first.", error: true });
      return;
    }
    setBusy(true);
    setMsg({ text: `Uploading ${f.name}…` });
    try {
      const form = new FormData();
      form.append("file", f);
      const res = await api(`/tenants/${tenant.id}/payout-batches`, {
        method: "POST",
        body: form,
        headers: { "Idempotency-Key": crypto.randomUUID() },
      });
      setMsg({ text: `${f.name}: ${num(res.rows_total)} rows queued for ${tenant.name}.` });
      batches.refresh();
    } catch (e) {
      setMsg({ text: String(e), error: true });
    } finally {
      setBusy(false);
    }
  }

  return (
    <Card title="Batch upload" extra={<a href="/samples/payouts_sample.csv" download="payouts_sample.csv">⬇ Download sample CSV</a>}>
      <div className="row">
        <input type="file" accept=".csv,text/csv" ref={fileRef} />
        <button className="primary" disabled={busy} onClick={upload}>Upload CSV</button>
      </div>
      {msg && <p className={msg.error ? "err" : "note"}>{msg.text}</p>}

      {rows.map((b) => (
        <div key={b.id} className="batch">
          <div className="row between">
            <span><b>{b.filename || "upload"}</b> <span className="muted small">{when(b.created_at)}</span></span>
            <Badge status={b.status} />
          </div>
          <div className="bar"><div className={b.status} style={{ width: `${b.progress * 100}%` }} /></div>
          <div className="facts">
            <span>Rows processed <b>{num(b.rows_processed)}</b> / {num(b.rows_total)}</span>
            <span>Errors <b>{num(b.rows_failed)}</b></span>
            <span>Throughput <b>{num(Math.round(b.rows_per_second))}</b> rows/s</span>
          </div>
          {b.rows_failed > 0 && <a href={`/payout-batches/${b.id}/errors.csv`}>⬇ Download error CSV</a>}
        </div>
      ))}
    </Card>
  );
}

const STAGE = ["QUEUED", "PROCESSING", "SETTLING", "COMPLETED"];
// A polled row and a live snapshot can arrive in either order: keep the more advanced one.
function newest(polled: any, live?: any) {
  if (!live) return polled;
  const rank = (b: any) => STAGE.indexOf(b.status) * 1e9 + b.rows_processed;
  return rank(live) >= rank(polled) ? live : polled;
}

// --------------------------------------------------------------- webhooks

const MODES: [string, string][] = [["ok", "200 OK"], ["error", "500 Error"], ["delay", "10s Delay"]];

function Webhooks({ tenants }: { tenants: Tenant[] }) {
  return (
    <Card title="Webhooks">
      {tenants.map((t) => <TenantWebhooks key={t.id} tenant={t} />)}
    </Card>
  );
}

function TenantWebhooks({ tenant }: { tenant: Tenant }) {
  const stats = usePoll<any>(() => api(`/tenants/${tenant.id}/webhooks/stats`), 2000, [tenant.id]);
  // Delivery summaries are pushed while busy; refresh at most once a second.
  const lastRefresh = useRef(0);
  useLiveEvents(tenant.id, "webhooks", () => {
    if (Date.now() - lastRefresh.current > 1000) {
      lastRefresh.current = Date.now();
      stats.refresh();
    }
  });
  const failed = usePoll<any[]>(() => api(`/tenants/${tenant.id}/webhooks/dead?limit=10`), 3000, [tenant.id]);
  const s = stats.data;

  const setMode = async (mode: string) => {
    await put(`/mock-webhook/${tenant.id}/mode`, { mode });
    stats.refresh();
  };
  const replay = async (id: string) => {
    await post(`/webhook-events/${id}/replay`);
    failed.refresh();
  };

  return (
    <div className="tenant-wh">
      <div className="row between">
        <b>{tenant.name}</b>
        <div className="seg">
          {MODES.map(([m, label]) => (
            <button key={m} className={s?.mock_mode === m ? `active ${m}` : ""} onClick={() => setMode(m)}>{label}</button>
          ))}
        </div>
      </div>
      {s && (
        <div className="facts">
          <span>Delivery latency p50 <b>{s.latency_ms.p50 ?? "—"}</b> ms · p95 <b>{s.latency_ms.p95 ?? "—"}</b> ms · max <b>{s.latency_ms.max ?? "—"}</b> ms</span>
        </div>
      )}
      <h3>Failed events</h3>
      {(failed.data?.length ?? 0) === 0 ? (
        <p className="muted small">None</p>
      ) : (
        <table>
          <thead><tr><th>Event</th><th>Payout</th><th className="num">Attempts</th><th>Last error</th><th></th></tr></thead>
          <tbody>
            {failed.data!.map((e) => (
              <tr key={e.id}>
                <td>{EVENT_LABEL[e.event_type] ?? e.event_type ?? "Event"}</td>
                <td>{e.external_ref ?? "—"}</td>
                <td className="num">{e.attempts}</td>
                <td className="clip" title={e.last_error ?? ""}>{e.last_error ?? "—"}</td>
                <td><button onClick={() => replay(e.id)}>Replay</button></td>
              </tr>
            ))}
          </tbody>
        </table>
      )}
    </div>
  );
}

// ----------------------------------------------------------------- stress

type StressResult =
  | { kind: "transfers"; body: any }
  | { kind: "analytics"; body: any }
  | { kind: "burst"; body: any }
  | { kind: "error"; message: string };

function StressControls({ tenants, selected }: { tenants: Tenant[]; selected: Tenant }) {
  const [result, setResult] = useState<StressResult | null>(null);
  const [busy, setBusy] = useState(false);
  const [burstId, setBurstId] = useState<string | null>(null);
  const nameOf = (id: string) => tenants.find((t) => t.id === id)?.name ?? "tenant";

  const run = async (fn: () => Promise<StressResult>) => {
    setBusy(true);
    setBurstId(null);
    try {
      setResult(await fn());
    } catch (e) {
      setResult({ kind: "error", message: String(e) });
    } finally {
      setBusy(false);
    }
  };

  useEffect(() => {
    if (!burstId) return;
    const id = setInterval(async () => {
      try {
        const body = await api(`/stress/webhook-burst/${burstId}`);
        setResult({ kind: "burst", body });
        const all = Object.values(body.tenants) as any[];
        if (all.length && all.every((t) => t.delivered + t.dead >= t.total)) setBurstId(null);
      } catch { /* keep polling */ }
    }, 1000);
    return () => clearInterval(id);
  }, [burstId]);

  return (
    <Card title="Stress controls">
      <div className="row wrap">
        <button disabled={busy} onClick={() => run(async () => ({ kind: "transfers", body: await post("/stress/transfers?n=50") }))}>
          50 concurrent opposing transfers
        </button>
        <button disabled={busy} onClick={() => run(async () =>
          ({ kind: "analytics", body: await post(`/stress/analytics?n=100&tenant=${selected.name}&cold=true`) }))}>
          100 analytics refreshes
        </button>
        <button disabled={busy} onClick={() => run(async () => {
          const r = await post("/stress/webhook-burst", { slow_tenant: "globex", healthy_tenant: "acme", events_per_tenant: 200 });
          setTimeout(() => setBurstId(r.burst_id), 0);
          return { kind: "burst", body: { tenants: {} } };
        })}>
          Webhook burst (globex slow, acme healthy)
        </button>
      </div>
      {busy && <p className="note">Running…</p>}
      {result && <StressSummary result={result} nameOf={nameOf} />}
    </Card>
  );
}

function StressSummary({ result, nameOf }: { result: StressResult; nameOf: (id: string) => string }) {
  if (result.kind === "error") return <p className="err">{result.message}</p>;

  if (result.kind === "transfers") {
    const r = result.body;
    const ok = r.by_status["201"] ?? 0;
    return (
      <div className="result">
        <p><b>{r.requests}</b> transfers in {Math.round(r.wall_ms)} ms: <b>{ok}</b> succeeded, <b>{r.requests - ok}</b> rejected.</p>
        <table>
          <thead><tr><th>Account</th><th className="num">Before</th><th className="num">After</th></tr></thead>
          <tbody>
            {Object.keys(r.before).map((id) => (
              <tr key={id}><td>{r.accounts?.[id] ?? "account"}</td><td className="num">{money(r.before[id])}</td><td className="num">{money(r.after[id])}</td></tr>
            ))}
          </tbody>
        </table>
        <ul className="checks">
          <Check ok={r.pair_sum_preserved && r.matches_successful_transfers}>Total funds consistent</Check>
          <Check ok={r.no_negative_balance}>No negative balance</Check>
        </ul>
      </div>
    );
  }

  if (result.kind === "analytics") {
    const r = result.body;
    return (
      <div className="result">
        <p>
          <b>{r.ok}</b> of {r.requests} refreshes answered in {Math.round(r.wall_ms)} ms (p95 {r.latency_ms.p95} ms);
          the database was queried <b>{r.db_queries_executed}</b> time{r.db_queries_executed === 1 ? "" : "s"}.
        </p>
      </div>
    );
  }

  const entries = Object.entries(result.body.tenants ?? {}) as [string, any][];
  return (
    <div className="result">
      {entries.length === 0 && <p className="note">Queuing events…</p>}
      {entries.map(([id, t]) => (
        <div key={id} className="burst">
          <div className="row between">
            <b>{nameOf(id)}</b>
            <span className="muted small">{num(t.delivered)} / {num(t.total)} delivered{t.p95_ms != null && ` · p95 ${t.p95_ms} ms`}</span>
          </div>
          <div className="bar"><div className="COMPLETED" style={{ width: `${t.total ? (t.delivered / t.total) * 100 : 0}%` }} /></div>
        </div>
      ))}
    </div>
  );
}

// ---------------------------------------------------------------- payouts

function Payouts({ tenant }: { tenant: Tenant }) {
  const [cursors, setCursors] = useState<(string | null)[]>([null]);
  const [page, setPage] = useState<{ items: any[]; next_cursor: string | null } | null>(null);
  const [error, setError] = useState<string | null>(null);
  const current = cursors[cursors.length - 1];

  useEffect(() => { setCursors([null]); }, [tenant.id]);

  useEffect(() => {
    const load = () => {
      const qs = new URLSearchParams({ limit: "50" });
      if (current) qs.set("cursor", current);
      api(`/tenants/${tenant.id}/payouts?${qs}`).then((p) => { setPage(p); setError(null); }).catch((e) => setError(String(e)));
    };
    load();
    // The first page follows new payouts; deeper pages stay put while you read them.
    if (current) return;
    const id = setInterval(load, 3000);
    return () => clearInterval(id);
  }, [tenant.id, current]);

  return (
    <Card
      title={`Payouts · ${tenant.name}`}
      extra={
        <div className="row">
          <span className="muted small">Page {cursors.length}</span>
          <button disabled={cursors.length <= 1} onClick={() => setCursors(cursors.slice(0, -1))}>← Previous</button>
          <button disabled={!page?.next_cursor} onClick={() => setCursors([...cursors, page!.next_cursor])}>Next →</button>
        </div>
      }
    >
      {error && <p className="err">{error}</p>}
      {page && page.items.length === 0 && <p className="muted">No payouts yet.</p>}
      {page && page.items.length > 0 && (
        <table>
          <thead>
            <tr><th>Reference</th><th>Recipient</th><th className="num">Amount</th><th className="num">Fee</th><th>Status</th><th>Reason</th><th>Updated</th></tr>
          </thead>
          <tbody>
            {page.items.map((p) => (
              <tr key={p.id}>
                <td>{p.external_ref}</td>
                <td>{p.recipient_name ?? <span className="muted">Unknown account</span>}</td>
                <td className="num">{money(p.amount_cents)}</td>
                <td className="num">{p.fee_cents == null ? "—" : money(p.fee_cents)}</td>
                <td><Badge status={p.status} /></td>
                <td className="muted">{p.failure_reason ? (REASON_LABEL[p.failure_reason] ?? title(p.failure_reason)) : ""}</td>
                <td className="muted">{when(p.updated_at)}</td>
              </tr>
            ))}
          </tbody>
        </table>
      )}
    </Card>
  );
}
