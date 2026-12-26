export async function api<T = any>(path: string, init?: RequestInit): Promise<T> {
  const res = await fetch(path, init);
  const text = await res.text();
  const body = text ? JSON.parse(text) : null;
  if (!res.ok) {
    const detail = body?.detail ?? body?.message ?? res.statusText;
    throw new Error(`${res.status}: ${typeof detail === "string" ? detail : JSON.stringify(detail)}`);
  }
  return body as T;
}

export const post = <T = any>(path: string, body?: unknown, headers: Record<string, string> = {}) =>
  api<T>(path, {
    method: "POST",
    headers: body !== undefined ? { "Content-Type": "application/json", ...headers } : headers,
    body: body !== undefined ? JSON.stringify(body) : undefined,
  });

export const put = <T = any>(path: string, body: unknown) =>
  api<T>(path, { method: "PUT", headers: { "Content-Type": "application/json" }, body: JSON.stringify(body) });

export const money = (cents: number | null | undefined) =>
  cents == null
    ? "—"
    : (cents / 100).toLocaleString(undefined, { style: "currency", currency: "USD" });

export const num = (n: number | null | undefined) => (n == null ? "—" : n.toLocaleString());
