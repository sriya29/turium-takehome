from fastapi import APIRouter, Query

from pulsepay.api.deps import Stress
from pulsepay.api.schemas import BurstIn, StressReport

router = APIRouter(prefix="/stress", tags=["stress"])


@router.post("/transfers", response_model=StressReport)
async def opposing_transfers(stress: Stress, n: int = Query(50, ge=2, le=500),
                             a: str = "wallet_alice", b: str = "wallet_bob"):
    """n concurrent opposing transfers between two wallets (account names or ids)."""
    return await stress.opposing_transfers(n, a, b)


@router.post("/analytics", response_model=StressReport)
async def analytics_refreshes(stress: Stress, n: int = Query(100, ge=1, le=1000), tenant: str = "acme",
                              cold: bool = True):
    """n simultaneous analytics refreshes (cold = drop the cache first). tenant: name or id."""
    return await stress.analytics_refreshes(n, tenant, cold)


@router.post("/webhook-burst", response_model=StressReport)
async def webhook_burst(body: BurstIn, stress: Stress):
    """A burst of webhook events across one slow tenant and one healthy tenant."""
    return await stress.webhook_burst(body.slow_tenant, body.healthy_tenant, body.events_per_tenant,
                                      body.set_slow_mode)


@router.get("/webhook-burst/{burst_id}", response_model=StressReport)
async def burst_status(burst_id: str, stress: Stress):
    return await stress.burst_status(burst_id)
