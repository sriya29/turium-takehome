from uuid import UUID

from fastapi import APIRouter, Query

from pulsepay.api.deps import TenantPath, Webhooks
from pulsepay.api.schemas import DeadEventOut, ReplayAllOut, ReplayOut, WebhookStatsOut

router = APIRouter(tags=["webhooks"])


@router.get("/tenants/{tenant_id}/webhooks/stats", response_model=WebhookStatsOut)
async def webhook_stats(tenant_id: TenantPath, webhooks: Webhooks):
    return await webhooks.stats(tenant_id)


@router.get("/tenants/{tenant_id}/webhooks/dead", response_model=list[DeadEventOut])
async def dead_events(tenant_id: TenantPath, webhooks: Webhooks, limit: int = Query(50, ge=1, le=200)):
    """Permanently failed events (the dead-letter queue)."""
    return await webhooks.dead_events(tenant_id, limit)


@router.post("/webhook-events/{event_id}/replay", response_model=ReplayOut,
             responses={409: {"description": "Event is not DEAD or SUPERSEDED"}})
async def replay_event(event_id: UUID, webhooks: Webhooks):
    await webhooks.replay(str(event_id))
    return {"id": event_id, "status": "PENDING"}


@router.post("/tenants/{tenant_id}/webhooks/replay-dead", response_model=ReplayAllOut)
async def replay_all_dead(tenant_id: TenantPath, webhooks: Webhooks):
    return {"replayed": await webhooks.replay_dead(tenant_id)}
