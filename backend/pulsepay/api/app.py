"""FastAPI application factory. Run with:  uvicorn pulsepay.api.app:app

Wires the Container (services) into the app, maps domain errors to HTTP
statuses in one place, mounts the routers and serves the built dashboard.
Observability: OpenTelemetry server spans (+ SQL spans), Prometheus request
metrics at /metrics, JSON logs carrying trace ids.
"""

import pathlib
import time
from contextlib import asynccontextmanager

from fastapi import FastAPI, Request, Response
from fastapi.responses import FileResponse, JSONResponse
from fastapi.staticfiles import StaticFiles
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest

from pulsepay.api.container import Container
from pulsepay.api.routers import (analytics, batches, events, mock_webhook, payouts, stress, system, transfers,
                                  webhooks)
from pulsepay.errors import PulsePayError
from pulsepay.infra import setup_logging
from pulsepay.metrics import HTTP_LATENCY, HTTP_REQUESTS
from pulsepay.telemetry import setup_tracing

STATIC_DIR = pathlib.Path(__file__).resolve().parents[2] / "static"  # the built React dashboard
SAMPLES_DIR = pathlib.Path(__file__).resolve().parents[2] / "samples"  # sample CSVs (repo samples/)

ROUTERS = (system, transfers, batches, payouts, analytics, webhooks, events, mock_webhook, stress)
UNTRACKED_PREFIXES = ("/assets", "/metrics", "/samples")


@asynccontextmanager
async def lifespan(app: FastAPI):
    app.state.container = await Container.create()
    yield
    await app.state.container.close()


async def handle_domain_error(_: Request, exc: PulsePayError) -> JSONResponse:
    return JSONResponse(status_code=exc.status_code, content={"detail": exc.message})


class MetricsMiddleware:
    """Request count + latency per route template. Plain ASGI (not
    BaseHTTPMiddleware), so it adds microseconds, not a task per request:
    it sits in front of the mock receiver's thousands of requests a second."""

    def __init__(self, app) -> None:
        self.app = app

    async def __call__(self, scope, receive, send):
        if scope["type"] != "http" or scope["path"].startswith(UNTRACKED_PREFIXES):
            return await self.app(scope, receive, send)
        started = time.perf_counter()
        status = 500

        async def send_wrapper(message):
            nonlocal status
            if message["type"] == "http.response.start":
                status = message["status"]
            await send(message)

        try:
            await self.app(scope, receive, send_wrapper)
        finally:
            route = getattr(scope.get("route"), "path", "unmatched")  # template, e.g. /payout-batches/{batch_id}
            HTTP_REQUESTS.labels(scope["method"], route, status).inc()
            HTTP_LATENCY.labels(scope["method"], route).observe(time.perf_counter() - started)


def create_app() -> FastAPI:
    setup_logging("api")
    tracing = setup_tracing("pulsepay-api")
    app = FastAPI(title="PulsePay", description="Multi-tenant bulk payout & webhook platform", lifespan=lifespan)
    app.add_exception_handler(PulsePayError, handle_domain_error)
    app.add_middleware(MetricsMiddleware)
    for module in ROUTERS:
        app.include_router(module.router)

    @app.get("/metrics", include_in_schema=False)
    async def prometheus_metrics():
        return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)

    if SAMPLES_DIR.is_dir():
        app.mount("/samples", StaticFiles(directory=SAMPLES_DIR), name="samples")

    if (STATIC_DIR / "index.html").exists():
        app.mount("/assets", StaticFiles(directory=STATIC_DIR / "assets"), name="assets")

        @app.get("/", include_in_schema=False)
        async def index():
            return FileResponse(STATIC_DIR / "index.html")

    if tracing:
        from opentelemetry.instrumentation.fastapi import FastAPIInstrumentor
        # The mock receiver traces itself, and only sampled deliveries (see routers/mock_webhook.py).
        FastAPIInstrumentor.instrument_app(app, excluded_urls="health,metrics,assets,samples,events,mock-webhook",
                                           exclude_spans=["receive", "send"])
    return app


app = create_app()
