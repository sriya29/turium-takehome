from fastapi import APIRouter

from pulsepay.api.deps import Analytics, TenantId
from pulsepay.api.schemas import AnalyticsOut
from pulsepay.metrics import ANALYTICS_REQUESTS

router = APIRouter(tags=["analytics"])


@router.get("/tenants/{tenant_id}/analytics", response_model=AnalyticsOut)
async def tenant_analytics(tenant_id: TenantId, analytics: Analytics):
    """Last 24h: total volume, failure rate, top 10 recipients. Served from a
    shared cache with single-flight refresh, so 100+ concurrent refreshes cost
    at most one database query."""
    result = await analytics.get(tenant_id)
    ANALYTICS_REQUESTS.labels(result["cache"]).inc()
    return result
