"""Live dashboard updates: Server-Sent Events fed by NATS JetStream.

Each browser gets its own ordered JetStream consumer on
`events.<tenant>.ui.>`, so every API replica can serve any browser: events
published by any worker or dispatcher replica reach all of them. The SSE id
is the stream sequence; when the browser reconnects (EventSource does this
on its own) it sends Last-Event-ID and resumes after it, so a dropped
connection or a switch to another replica loses no update.
"""

from fastapi import APIRouter, Header, Request
from fastapi.responses import StreamingResponse

from pulsepay.api.deps import Bus, TenantId
from pulsepay.bus import ui_subject
from pulsepay.errors import PulsePayError
from pulsepay.metrics import SSE_CLIENTS

router = APIRouter(tags=["live events"])
KEEPALIVE_SECONDS = 15


class BusUnavailable(PulsePayError):
    status_code = 503


@router.get("/tenants/{tenant_id}/events", response_class=StreamingResponse)
async def live_events(tenant_id: TenantId, request: Request, bus: Bus,
                      last_event_id: str | None = Header(None, alias="Last-Event-ID")):
    """`text/event-stream` of `batch` (progress snapshot) and `webhooks`
    (delivery summary) events for one tenant."""
    if not bus.connected:
        raise BusUnavailable("live events unavailable (NATS not connected); poll instead")
    after = int(last_event_id) if last_event_id and last_event_id.isdigit() else None
    sub = await bus.replay_events(ui_subject(tenant_id, ">"), after)

    async def stream():
        SSE_CLIENTS.inc()
        try:
            yield "retry: 2000\n\n"
            while not await request.is_disconnected():
                try:
                    msg = await sub.next_msg(timeout=KEEPALIVE_SECONDS)
                except TimeoutError:  # also nats.errors.TimeoutError
                    yield ": keepalive\n\n"
                    continue
                except Exception:  # noqa: BLE001 - connection lost: end; the browser reconnects and resumes
                    return
                kind = msg.subject.rsplit(".", 1)[-1]
                yield f"id: {msg.metadata.sequence.stream}\nevent: {kind}\ndata: {msg.data.decode()}\n\n"
        finally:
            SSE_CLIENTS.dec()
            await sub.unsubscribe()

    return StreamingResponse(stream(), media_type="text/event-stream",
                             headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"})
