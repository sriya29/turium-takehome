from fastapi import APIRouter

from pulsepay.api.deps import System
from pulsepay.api.schemas import AccountOut, HealthOut, InvariantsOut, SystemBalanceOut, TenantOut

router = APIRouter(tags=["system"])


@router.get("/health", response_model=HealthOut)
async def health(system: System):
    await system.health()
    return {"status": "ok"}


@router.get("/tenants", response_model=list[TenantOut])
async def list_tenants(system: System):
    return await system.tenants()


@router.get("/system/balance", response_model=SystemBalanceOut)
async def system_balance(system: System):
    """Total System Balance: must always equal the opening balances."""
    return await system.balance()


@router.get("/system/invariants", response_model=InvariantsOut)
async def system_invariants(system: System):
    """Full audit of balances against `transfers`, and of payouts paid exactly once."""
    return await system.invariants()


@router.get("/accounts/{account_id}", response_model=AccountOut)
async def get_account(account_id: str, system: System):
    return await system.account(account_id)
