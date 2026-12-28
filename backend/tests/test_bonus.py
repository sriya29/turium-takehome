"""Pure parts of the orchestration / observability layer."""

import uuid
from datetime import datetime, timedelta, timezone

from opentelemetry.sdk.trace.sampling import Decision
from opentelemetry.trace import SpanKind

from pulsepay.models import Batch, BatchStatus
from pulsepay.telemetry import RootSampler
from pulsepay.workflows.batch_pipeline import LONG_STEP, RETRY_FOREVER, workflow_id


def _decision(name: str, kind=SpanKind.SERVER) -> Decision:
    return RootSampler().should_sample(None, 1, name, kind).decision


def test_root_sampler_traces_write_requests_only():
    assert _decision("POST /tenants/{tenant_id}/payout-batches") == Decision.RECORD_AND_SAMPLE
    assert _decision("POST /transfers") == Decision.RECORD_AND_SAMPLE
    assert _decision("PUT /mock-webhook/{tenant_id}/mode") == Decision.DROP  # receiver paths never start traces
    assert _decision("GET /tenants/{tenant_id}/payouts") == Decision.DROP    # dashboard polls
    assert _decision("POST /mock-webhook/{tenant_id}") == Decision.DROP
    assert _decision("INSERT", kind=SpanKind.CLIENT) == Decision.DROP        # background SQL with no parent


def test_batch_progress_view_is_json_ready():
    started = datetime.now(timezone.utc) - timedelta(seconds=10)
    b = Batch(id=str(uuid.uuid4()), tenant_id=str(uuid.uuid4()), filename="f.csv", status=BatchStatus.PROCESSING, rows_total=1000,
              rows_processed=500, rows_failed=3, created_at=started, started_at=started, finished_at=None)
    v = b.progress_view()
    assert v["id"] == b.id and v["status"] == "PROCESSING"
    assert v["progress"] == 0.5
    assert 40 <= v["rows_per_second"] <= 55
    assert isinstance(v["created_at"], str)


def test_workflow_id_is_derived_from_batch_id():
    # Same batch -> same workflow id, so a redelivered job can't start a second pipeline.
    assert workflow_id("abc") == workflow_id("abc") == "batch-abc"


def test_long_steps_heartbeat_and_retry_forever():
    assert LONG_STEP["heartbeat_timeout"] <= timedelta(seconds=30)  # a dead worker is noticed quickly
    assert RETRY_FOREVER.maximum_attempts == 0                      # 0 = unlimited in Temporal
