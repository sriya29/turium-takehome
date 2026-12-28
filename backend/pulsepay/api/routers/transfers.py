from typing import Annotated

from fastapi import APIRouter, Header

from pulsepay.api.deps import Transfers
from pulsepay.api.routers._idempotent import idempotent_response
from pulsepay.api.schemas import BusinessError, TransferIn, TransferOut

router = APIRouter(tags=["transfers"])

IdempotencyKey = Annotated[str, Header(alias="Idempotency-Key", min_length=1, max_length=200)]


@router.post("/transfers", status_code=201, response_model=TransferOut,
             responses={404: {"model": BusinessError}, 409: {"description": "Idempotency-Key reused with a different payload"},
                        422: {"model": BusinessError}})
async def create_transfer(body: TransferIn, idempotency_key: IdempotencyKey, transfers: Transfers):
    """Peer-to-peer wallet transfer. Retrying with the same Idempotency-Key
    returns the original response (header `Idempotent-Replayed: true`)."""
    result = await transfers.create(idempotency_key, str(body.from_account_id), str(body.to_account_id),
                                    body.amount_cents)
    return idempotent_response(result)
