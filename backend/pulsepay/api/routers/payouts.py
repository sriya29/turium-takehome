from fastapi import APIRouter, Query

from pulsepay.api.deps import TenantPath, Payouts
from pulsepay.api.schemas import PayoutOut, PayoutPage
from pulsepay.models import PayoutStatus

router = APIRouter(tags=["payouts"])


@router.get("/tenants/{tenant_id}/payouts", response_model=PayoutPage)
async def list_payouts(tenant_id: TenantPath, payouts: Payouts, limit: int = Query(50, ge=1, le=500),
                       cursor: str | None = None, status: PayoutStatus | None = None,
                       external_ref: str | None = Query(None, max_length=128)):
    """Newest first, keyset-paginated: no skipped or repeated rows even while
    a batch is being ingested. `external_ref` turns it into a point lookup."""
    if external_ref is not None:
        p = await payouts.find(tenant_id, external_ref)
        return PayoutPage(items=[PayoutOut.model_validate(p)] if p else [], next_cursor=None)
    items, next_cursor = await payouts.page(tenant_id, limit, cursor, status)
    return PayoutPage(items=[PayoutOut.model_validate(p) for p in items], next_cursor=next_cursor)
