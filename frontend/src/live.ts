// Live updates over Server-Sent Events (GET /tenants/:id/events, fed by NATS
// JetStream). One EventSource per tenant, shared by every panel. EventSource
// reconnects on its own and sends Last-Event-ID, so the server resumes the
// stream where it left off. Panels keep polling slowly as a fallback.
import { useEffect, useRef, useState } from "react";

type Handler = (data: any) => void;
type Channel = { source: EventSource; handlers: Map<string, Set<Handler>>; live: boolean; watchers: Set<(l: boolean) => void> };
const channels = new Map<string, Channel>();

function channel(tenant: string): Channel {
  let ch = channels.get(tenant);
  if (ch) return ch;
  const source = new EventSource(`/tenants/${tenant}/events`);
  const created: Channel = { source, handlers: new Map(), live: false, watchers: new Set() };
  const setLive = (l: boolean) => {
    created.live = l;
    created.watchers.forEach((w) => w(l));
  };
  source.onopen = () => setLive(true);
  source.onerror = () => setLive(false);
  for (const kind of ["batch", "webhooks"]) {
    source.addEventListener(kind, (e) => {
      const data = JSON.parse((e as MessageEvent).data);
      created.handlers.get(kind)?.forEach((h) => h(data));
    });
  }
  channels.set(tenant, created);
  return created;
}

/** Calls `onEvent` for each live event of `kind`; returns whether the stream is connected. */
export function useLiveEvents(tenant: string, kind: string, onEvent: Handler): boolean {
  const handler = useRef(onEvent);
  handler.current = onEvent;
  const [live, setLive] = useState(false);
  useEffect(() => {
    const ch = channel(tenant);
    const h: Handler = (d) => handler.current(d);
    if (!ch.handlers.has(kind)) ch.handlers.set(kind, new Set());
    ch.handlers.get(kind)!.add(h);
    ch.watchers.add(setLive);
    setLive(ch.live);
    return () => {
      ch.handlers.get(kind)!.delete(h);
      ch.watchers.delete(setLive);
    };
  }, [tenant, kind]);
  return live;
}
