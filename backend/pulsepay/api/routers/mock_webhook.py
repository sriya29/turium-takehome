from fastapi import APIRouter, Request
from fastapi.responses import JSONResponse

from opentelemetry.trace import SpanKind

from pulsepay.api.deps import TenantPath, Receiver, TenantId
from pulsepay.api.schemas import ModeIn, ModeOut
from pulsepay.telemetry import context_from_traceparent, tracer

_tracer = tracer("pulsepay.mock_receiver")

router = APIRouter(tags=["mock webhook receiver"])


@router.put("/mock-webhook/{tenant_id}/mode", response_model=ModeOut)
async def set_mode(tenant_id: TenantId, body: ModeIn, receiver: Receiver):
    """ok = 200, error = 500, delay = 200 after 10s."""
    await receiver.set_mode(tenant_id, body.mode)
    return {"tenant_id": tenant_id, "mode": body.mode}


@router.post("/mock-webhook/{tenant_id}")
async def receive(tenant_id: TenantPath, request: Request, receiver: Receiver):
    """Built-in stand-in for a tenant's webhook endpoint."""
    signature, body = request.headers.get("X-PulsePay-Signature", ""), await request.body()
    parent = context_from_traceparent(request.headers.get("traceparent"))
    if parent is None:  # the common case: an unsampled delivery, no tracing cost at all
        status, out = await receiver.receive(tenant_id, signature, body)
    else:
        with _tracer.start_as_current_span("POST /mock-webhook/{tenant_id}", context=parent, kind=SpanKind.SERVER,
                                           attributes={"tenant": tenant_id}) as span:
            status, out = await receiver.receive(tenant_id, signature, body)
            span.set_attribute("http.status_code", status)
            span.set_attribute("outcome", out.get("outcome", out.get("error", "")))
    return JSONResponse(out, status_code=status)
