"""BatchPipeline: the durable lifecycle of one CSV batch, run by Temporal.

    QUEUED --ingest_batch--> SETTLING --settle_batch--> --complete_batch--> COMPLETED
           (PROCESSING while rows are being validated and upserted)

Temporal owns *progress*: which step a batch is on, retries with backoff,
and re-running a step on another worker when its worker dies (heartbeat
timeout). Postgres owns *state*: every chunk inside a step is its own atomic,
idempotent transaction (see workers/ingest.py and workers/settlement.py), so
an activity that is retried, or even runs twice at once, can neither lose
nor duplicate a payout or a debit. That split keeps the money guarantees in
the database, where they can be audited, while the orchestration is durable.

This module runs in Temporal's workflow sandbox: deterministic code only,
activities referenced by name.
"""

from datetime import timedelta

from temporalio import workflow
from temporalio.common import RetryPolicy

WORKFLOW_ID_PREFIX = "batch-"

# Retried until they succeed: every failure here is transient (database
# restart, worker killed, rows still locked by an older attempt).
RETRY_FOREVER = RetryPolicy(initial_interval=timedelta(seconds=1), backoff_coefficient=2.0,
                            maximum_interval=timedelta(seconds=30), maximum_attempts=0)
LONG_STEP = dict(start_to_close_timeout=timedelta(hours=2), heartbeat_timeout=timedelta(seconds=15),
                 retry_policy=RETRY_FOREVER)


def workflow_id(batch_id: str) -> str:
    return f"{WORKFLOW_ID_PREFIX}{batch_id}"


@workflow.defn(name="BatchPipeline")
class BatchPipeline:
    def __init__(self) -> None:
        self._stage = "queued"

    @workflow.query
    def stage(self) -> str:
        return self._stage

    @workflow.run
    async def run(self, batch_id: str) -> dict:
        self._stage = "ingesting"
        rows = await workflow.execute_activity("ingest_batch", batch_id, **LONG_STEP)
        self._stage = "settling"
        finalized = await workflow.execute_activity("settle_batch", batch_id, **LONG_STEP)
        self._stage = "completing"
        await workflow.execute_activity("complete_batch", batch_id, start_to_close_timeout=timedelta(seconds=30),
                                        retry_policy=RETRY_FOREVER)
        self._stage = "completed"
        return {"batch_id": batch_id, "rows": rows, "payouts_finalized": finalized}
