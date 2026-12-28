"""Prometheus metrics. The API serves them at /metrics; the worker and the
dispatcher each serve their own on METRICS_PORT. Prometheus scrapes all three.
Every process registers the same names; only the ones it updates move."""

import threading

from prometheus_client import Counter, Gauge, Histogram, start_http_server

# ---------------------------------------------------------------- api
HTTP_REQUESTS = Counter("pulsepay_http_requests_total", "HTTP requests", ["method", "route", "status"])
HTTP_LATENCY = Histogram("pulsepay_http_request_duration_seconds", "HTTP request latency", ["method", "route"],
                         buckets=(0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 15))
TRANSFERS = Counter("pulsepay_transfers_total", "P2P transfer outcomes", ["result"])
ANALYTICS_REQUESTS = Counter("pulsepay_analytics_requests_total", "Analytics requests by cache outcome", ["cache"])
ANALYTICS_DB_QUERIES = Counter("pulsepay_analytics_db_queries_total", "Analytics aggregates computed in Postgres")
SSE_CLIENTS = Gauge("pulsepay_sse_clients", "Browsers connected to the live event stream")

# ------------------------------------------------------------- worker
BATCH_ROWS = Counter("pulsepay_batch_rows_total", "CSV rows processed",
                     ["tenant", "outcome"])  # applied | invalid | duplicate | stale | finalized
PAYOUTS_FINALIZED = Counter("pulsepay_payouts_finalized_total", "Payouts settled or failed", ["tenant", "status"])
PAYOUT_VOLUME = Counter("pulsepay_payout_volume_cents_total", "Money paid out by settled payouts", ["tenant"])
CHUNK_SECONDS = Histogram("pulsepay_worker_chunk_seconds", "Duration of one ingest/settle chunk transaction",
                          ["stage"], buckets=(0.01, 0.05, 0.1, 0.25, 0.5, 1, 2, 5, 10))
WORKFLOWS_STARTED = Counter("pulsepay_workflows_started_total", "Batch workflows started", ["source"])

# --------------------------------------------------------- dispatcher
WEBHOOK_DELIVERIES = Counter("pulsepay_webhook_deliveries_total", "Webhook delivery attempts", ["tenant", "outcome"])
WEBHOOK_LATENCY = Histogram("pulsepay_webhook_delivery_seconds", "Webhook delivery latency", ["tenant"],
                            buckets=(0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 15))
WEBHOOK_INFLIGHT = Gauge("pulsepay_webhook_inflight", "Deliveries in flight", ["tenant"])
WEBHOOK_DEAD = Counter("pulsepay_webhook_dead_letters_total", "Events moved to the dead-letter queue", ["tenant"])

_started = threading.Lock()
_server_running = False


def serve(port: int) -> None:
    """Expose /metrics for a background process (idempotent)."""
    global _server_running
    with _started:
        if not _server_running:
            start_http_server(port)
            _server_running = True
