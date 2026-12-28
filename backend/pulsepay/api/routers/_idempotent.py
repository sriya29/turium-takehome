from fastapi.responses import JSONResponse

from pulsepay.services.idempotency import IdempotentResult


def idempotent_response(result: IdempotentResult) -> JSONResponse:
    """The stored (or fresh) response, flagged when it is a replay."""
    headers = {"Idempotent-Replayed": "true"} if result.replayed else None
    return JSONResponse(status_code=result.status_code, content=result.body, headers=headers)
