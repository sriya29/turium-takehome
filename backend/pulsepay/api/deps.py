"""FastAPI dependencies: typed access to the services in the Container.

Usage in a router:  async def handler(svc: Transfers): ...
"""

from typing import Annotated
from uuid import UUID

from fastapi import Depends, Request

from pulsepay.api.container import Container
from pulsepay.bus import EventBus
from pulsepay.services.analytics import AnalyticsService
from pulsepay.services.batches import BatchService
from pulsepay.services.mock_receiver import MockReceiver
from pulsepay.services.payouts import PayoutService
from pulsepay.services.stress import StressService
from pulsepay.services.system import SystemService
from pulsepay.services.transfers import TransferService
from pulsepay.services.webhooks import WebhookService


def get_container(request: Request) -> Container:
    return request.app.state.container


ContainerDep = Annotated[Container, Depends(get_container)]


def _service(name: str):
    def dependency(container: ContainerDep):
        return getattr(container, name)
    dependency.__name__ = f"get_{name}"
    return Depends(dependency)


System = Annotated[SystemService, _service("system")]
Transfers = Annotated[TransferService, _service("transfers")]
Batches = Annotated[BatchService, _service("batches")]
Payouts = Annotated[PayoutService, _service("payouts")]
Analytics = Annotated[AnalyticsService, _service("analytics")]
Webhooks = Annotated[WebhookService, _service("webhooks")]
Receiver = Annotated[MockReceiver, _service("mock_receiver")]
Stress = Annotated[StressService, _service("stress")]


def tenant_path(tenant_id: UUID) -> str:
    """Path dependency: 422 unless tenant_id is a UUID; canonical string form. No query (hot paths)."""
    return str(tenant_id)


async def require_tenant(tenant_id: UUID, system: System) -> str:
    """Path dependency: like tenant_path, and 404 for an unknown tenant."""
    tid = str(tenant_id)
    await system.require_tenant(tid)
    return tid


TenantPath = Annotated[str, Depends(tenant_path)]
TenantId = Annotated[str, Depends(require_tenant)]


def get_bus(container: ContainerDep) -> EventBus:
    return container.bus


Bus = Annotated[EventBus, Depends(get_bus)]
