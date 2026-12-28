"""OpenTelemetry tracing across process boundaries.

One trace follows a batch end to end:

  POST /payout-batches (api)  ->  NATS job header  ->  batch starter (worker)
  ->  Temporal StartWorkflow / RunWorkflow / RunActivity (TracingInterceptor)
  ->  ingest + settle chunks (with their SQL)  ->  webhook_events.trace_context
  ->  dispatcher delivery (traceparent header)  ->  mock receiver (api)

The context crosses each boundary as a W3C `traceparent`: in a NATS message
header, in Temporal headers, in a Postgres column, in an HTTP header.

Sampling (ParentBased(RootSampler)): a new trace starts only at a write
request (upload, transfer, replay, stress run). Dashboard polls, background
queries and webhook receipts never start one; anything continuing a sampled
trace is recorded. Only one webhook event per worker chunk carries the
context, so a 500k batch yields hundreds of delivery spans, not a million.
"""

from opentelemetry import propagate, trace
from opentelemetry.context import Context
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor
from opentelemetry.sdk.trace.sampling import Decision, ParentBased, Sampler, SamplingResult
from opentelemetry.trace import SpanKind

from pulsepay.config import settings

_NOT_TRACED_PATHS = ("/mock-webhook",)


class RootSampler(Sampler):
    def should_sample(self, parent_context, trace_id, name, kind=None, attributes=None, links=None,
                      trace_state=None) -> SamplingResult:
        method = name.split(" ", 1)[0]
        sample = (kind == SpanKind.SERVER and method in ("POST", "PUT", "PATCH", "DELETE")
                  and not any(p in name for p in _NOT_TRACED_PATHS))
        return SamplingResult(Decision.RECORD_AND_SAMPLE if sample else Decision.DROP,
                              attributes if sample else None)

    def get_description(self) -> str:
        return "PulsePayRootSampler(write requests only)"


def setup_tracing(service: str, instrument_asyncpg: bool = True) -> bool:
    """Install the tracer provider. No endpoint configured = tracing off
    (the OTel API stays a no-op, so instrumented code costs nothing)."""
    if not settings.otel_endpoint:
        return False
    from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter

    provider = TracerProvider(resource=Resource.create({"service.name": service}),
                              sampler=ParentBased(RootSampler()))
    provider.add_span_processor(BatchSpanProcessor(
        OTLPSpanExporter(endpoint=f"{settings.otel_endpoint.rstrip('/')}/v1/traces"), max_queue_size=8192))
    trace.set_tracer_provider(provider)
    if instrument_asyncpg:
        from opentelemetry.instrumentation.asyncpg import AsyncPGInstrumentor
        AsyncPGInstrumentor().instrument()
    return True


def tracer(name: str) -> trace.Tracer:
    return trace.get_tracer(name)


def current_traceparent() -> str | None:
    """The current span as a traceparent, only if it is being sampled."""
    if not trace.get_current_span().get_span_context().trace_flags.sampled:
        return None
    carrier: dict[str, str] = {}
    propagate.inject(carrier)
    return carrier.get("traceparent")


def inject(headers: dict[str, str]) -> dict[str, str]:
    propagate.inject(headers)
    return headers


def extract(headers: dict[str, str] | None) -> Context:
    return propagate.extract(headers or {})


def context_from_traceparent(traceparent: str | None) -> Context | None:
    return propagate.extract({"traceparent": traceparent}) if traceparent else None


def current_ids() -> tuple[str, str] | None:
    """(trace_id, span_id) of the current sampled span, for log correlation."""
    ctx = trace.get_current_span().get_span_context()
    if not ctx.is_valid or not ctx.trace_flags.sampled:
        return None
    return format(ctx.trace_id, "032x"), format(ctx.span_id, "016x")
