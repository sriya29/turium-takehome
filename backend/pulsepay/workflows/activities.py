"""Activities of BatchPipeline. Each loops over small Postgres transactions,
heartbeating after every chunk. If the worker dies, the heartbeat stops,
Temporal retries the activity (on this worker after restart, or any other),
and the loop simply continues from the checkpoint stored in Postgres."""

import asyncpg
from temporalio import activity
from temporalio.exceptions import ApplicationError

from pulsepay.bus import EventBus, outbox_subject, ui_subject
from pulsepay.infra import with_pg_retry
from pulsepay.models import Batch, BatchStatus
from pulsepay.workers.ingest import BatchIngestor
from pulsepay.workers.settlement import Settler


class BatchActivities:
    def __init__(self, pool: asyncpg.Pool, ingestor: BatchIngestor, settler: Settler, bus: EventBus) -> None:
        self._pool = pool
        self._ingestor = ingestor
        self._settler = settler
        self._bus = bus

    @activity.defn(name="ingest_batch")
    async def ingest_batch(self, batch_id: str) -> int:
        bid = batch_id
        batch = await self._batch(bid)
        if batch.status in (BatchStatus.QUEUED, BatchStatus.PROCESSING):
            await self._pool.execute(
                "UPDATE batches SET status = 'PROCESSING', started_at = COALESCE(started_at, now()) "
                "WHERE id = $1 AND status IN ('QUEUED', 'PROCESSING')", bid)
            while await with_pg_retry(lambda: self._ingestor.process_chunk(bid, batch.tenant_id)):
                activity.heartbeat()
                await self._progress(bid)
        await self._progress(bid)
        return batch.rows_total

    @activity.defn(name="settle_batch")
    async def settle_batch(self, batch_id: str) -> int:
        bid = batch_id
        batch = await self._batch(bid)
        if batch.status == BatchStatus.COMPLETED:
            return 0
        if batch.status != BatchStatus.SETTLING:
            raise ApplicationError(f"batch is {batch.status}, not SETTLING")
        total = 0
        while n := await with_pg_retry(lambda: self._settler.settle_chunk(bid, batch.tenant_id)):
            total += n
            activity.heartbeat(total)
            await self._bus.publish_event(outbox_subject(batch.tenant_id))  # wake the dispatcher lane
        if await self._settler.has_unsettled(bid):
            raise ApplicationError("payouts still locked by another attempt")
        return total

    @activity.defn(name="complete_batch")
    async def complete_batch(self, batch_id: str) -> None:
        bid = batch_id
        if not await self._settler.complete(bid):
            raise ApplicationError("batch has unsettled payouts")
        await self._progress(bid)

    async def _batch(self, bid: str) -> Batch:
        row = await self._pool.fetchrow("SELECT * FROM batches WHERE id = $1", bid)
        if row is None:
            raise ApplicationError(f"batch {bid} not found", non_retryable=True)
        return Batch.from_row(row)

    async def _progress(self, bid: str) -> None:
        """Live progress for the dashboard (best effort)."""
        b = await self._batch(bid)
        await self._bus.publish_event(ui_subject(b.tenant_id, "batch"), b.progress_view())
