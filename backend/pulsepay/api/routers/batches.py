from uuid import UUID
from typing import Annotated

from fastapi import APIRouter, File, Header, Query, UploadFile
from fastapi.responses import StreamingResponse

from pulsepay.api.deps import TenantPath, Batches, TenantId
from pulsepay.api.routers._idempotent import idempotent_response
from pulsepay.api.schemas import BatchCreatedOut, BatchOut

router = APIRouter(tags=["batches"])


@router.post("/tenants/{tenant_id}/payout-batches", status_code=202, response_model=BatchCreatedOut,
             responses={400: {"description": "Bad header / empty file / too many rows"},
                        409: {"description": "Idempotency-Key reused with a different file"}})
async def upload_batch(tenant_id: TenantId, batches: Batches, file: UploadFile = File(...),
                       idempotency_key: Annotated[str | None, Header(alias="Idempotency-Key", max_length=200)] = None):
    """Upload a CSV of up to 500,000 rows. Rows are processed in the
    background; follow progress with GET /payout-batches/{id}."""
    result = await batches.upload(tenant_id, file.filename, file.file, idempotency_key)
    return idempotent_response(result)


@router.get("/tenants/{tenant_id}/payout-batches", response_model=list[BatchOut])
async def list_batches(tenant_id: TenantPath, batches: Batches, limit: int = Query(20, ge=1, le=100)):
    return [BatchOut.from_batch(b) for b in await batches.list(tenant_id, limit)]


@router.get("/payout-batches/{batch_id}", response_model=BatchOut)
async def get_batch(batch_id: UUID, batches: Batches):
    return BatchOut.from_batch(await batches.get(str(batch_id)))


@router.get("/payout-batches/{batch_id}/errors.csv", response_class=StreamingResponse)
async def batch_errors(batch_id: UUID, batches: Batches):
    """Every rejected line: `line_no, reason, external_ref, error, raw_line`.
    reason is INVALID, DUPLICATE, STALE or FINALIZED."""
    stream = await batches.error_report(str(batch_id))
    return StreamingResponse(stream, media_type="text/csv",
                             headers={"Content-Disposition": f'attachment; filename="batch-{batch_id}-errors.csv"'})
