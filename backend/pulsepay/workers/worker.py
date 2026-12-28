"""Background worker process. Run with:  python -m pulsepay.workers.worker

Three cooperating loops:

* Temporal worker: runs BatchPipeline workflows and their activities
  (ingest -> settle -> complete) on the `pulsepay-batches` task queue.
* BatchStarter: consumes `jobs.batch.uploaded` from NATS JetStream (durable,
  shared by all worker replicas) and starts the batch's workflow. The
  workflow id is derived from the batch id, so a redelivered job or a second
  replica can never start a batch twice.
* Reconciler: every few seconds, makes sure every unfinished batch in
  Postgres has a workflow. This is the safety net for the gap between the
  upload's commit and its NATS publish (or NATS being down): Postgres is the
  source of truth, the bus is the fast path.

A kill -9 at any instant is safe: Temporal re-runs the interrupted activity
after its heartbeat times out, and every chunk inside it is an atomic,
idempotent Postgres transaction.
"""

import asyncio
import json
import logging
import signal
from datetime import timedelta

import asyncpg
from nats.aio.msg import Msg
from temporalio.client import Client
from temporalio.common import WorkflowIDReusePolicy
from temporalio.contrib.opentelemetry import TracingInterceptor
from temporalio.exceptions import WorkflowAlreadyStartedError
from temporalio.worker import Worker

from pulsepay import metrics
from pulsepay.bus import BATCH_UPLOADED, EventBus
from pulsepay.config import settings
from pulsepay.infra import create_pool, log, setup_logging
from pulsepay.services.ledger import Ledger
from pulsepay.services.outbox import WebhookOutbox
from pulsepay.telemetry import extract, setup_tracing, tracer
from pulsepay.uploads import UploadStore
from pulsepay.workers.ingest import BatchIngestor
from pulsepay.workers.settlement import Settler
from pulsepay.workflows.activities import BatchActivities
from pulsepay.workflows.batch_pipeline import BatchPipeline, workflow_id

logger = setup_logging("worker")
_tracer = tracer("pulsepay.worker")


async def connect_temporal() -> Client:
    for attempt in range(120):
        try:
            return await Client.connect(settings.temporal_address, interceptors=[TracingInterceptor()])
        except Exception as e:  # noqa: BLE001 - Temporal still starting
            if attempt % 10 == 0:
                log(logger, "Temporal not reachable yet, retrying", logging.WARNING, error=str(e)[:200])
            await asyncio.sleep(1)
    raise RuntimeError(f"Temporal unreachable at {settings.temporal_address}")


class BatchStarter:
    """Starts (at most once) the workflow for a batch."""

    def __init__(self, client: Client) -> None:
        self._client = client

    async def start(self, batch_id: str, source: str) -> bool:
        try:
            await self._client.start_workflow(
                BatchPipeline.run, batch_id, id=workflow_id(batch_id), task_queue=settings.temporal_task_queue,
                # Re-startable only if a previous run failed or was terminated by an operator.
                id_reuse_policy=WorkflowIDReusePolicy.ALLOW_DUPLICATE_FAILED_ONLY,
            )
        except WorkflowAlreadyStartedError:
            return False
        metrics.WORKFLOWS_STARTED.labels(source).inc()
        log(logger, "batch workflow started", batch_id=batch_id, source=source)
        return True

    async def on_job(self, msg: Msg) -> None:
        job = json.loads(msg.data)
        # Continue the trace that the upload request started (the traceparent rides in the NATS header).
        with _tracer.start_as_current_span("batch.uploaded receive", context=extract(dict(msg.headers or {})),
                                           attributes={"batch_id": job["batch_id"]}):
            await self.start(job["batch_id"], "nats")


class Reconciler:
    def __init__(self, pool: asyncpg.Pool, starter: BatchStarter) -> None:
        self._pool = pool
        self._starter = starter

    async def run(self, stop: asyncio.Event) -> None:
        while not stop.is_set():
            try:
                rows = await self._pool.fetch(
                    "SELECT id FROM batches WHERE status <> 'COMPLETED' AND created_at < now() - interval '5 seconds' "
                    "ORDER BY created_at LIMIT 100")
                for r in rows:
                    await self._starter.start(str(r["id"]), "reconciler")
            except Exception:
                logger.exception("reconcile failed")
            try:
                await asyncio.wait_for(stop.wait(), timeout=settings.reconcile_seconds)
            except asyncio.TimeoutError:
                pass


async def main() -> None:
    setup_tracing("pulsepay-worker")
    metrics.serve(settings.metrics_port)
    pool = await create_pool()
    bus = EventBus()
    bus.start()
    client = await connect_temporal()

    outbox = WebhookOutbox()
    activities = BatchActivities(pool, BatchIngestor(pool, outbox, UploadStore(settings.upload_dir)), Settler(pool, Ledger(), outbox), bus)
    worker = Worker(
        client, task_queue=settings.temporal_task_queue, workflows=[BatchPipeline],
        activities=[activities.ingest_batch, activities.settle_batch, activities.complete_batch],
        max_concurrent_activities=settings.worker_max_activities,
        graceful_shutdown_timeout=timedelta(seconds=5),
    )
    starter = BatchStarter(client)

    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, stop.set)

    log(logger, "worker started", task_queue=settings.temporal_task_queue)
    tasks = [
        asyncio.create_task(worker.run()),
        asyncio.create_task(bus.consume_jobs(BATCH_UPLOADED, "batch-starter", starter.on_job, stop)),
        asyncio.create_task(Reconciler(pool, starter).run(stop)),
    ]
    await stop.wait()
    await worker.shutdown()
    await asyncio.gather(*tasks, return_exceptions=True)
    await bus.close()
    await pool.close()


if __name__ == "__main__":
    asyncio.run(main())
