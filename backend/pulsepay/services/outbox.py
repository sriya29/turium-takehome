"""Transactional outbox: webhook events are written in the same transaction
as the payout state change they describe, so an event exists if and only if
the state change committed."""

import json
from datetime import datetime, timezone

import asyncpg

from pulsepay.models import PayoutStatus

EVENT_TYPES = {
    PayoutStatus.CREATED: "payout.created",
    PayoutStatus.SETTLED: "payout.settled",
    PayoutStatus.FAILED: "payout.failed",
}

EventRow = tuple[str, int, int, str]  # (tenant_id, payout_id, payout_version, payload_json)


class WebhookOutbox:
    @staticmethod
    def payout_event(tenant_id: str, p: dict) -> EventRow:
        payload = {
            "type": EVENT_TYPES[PayoutStatus(p["status"])],
            "created_at": datetime.now(timezone.utc).isoformat(),
            "data": {
                "payout_id": p["id"],
                "tenant_id": tenant_id,
                "external_ref": p["external_ref"],
                "recipient_account_id": p["recipient_account_id"],
                "amount_cents": p["amount_cents"],
                "fee_cents": p.get("fee_cents"),
                "status": p["status"],
                "failure_reason": p.get("failure_reason"),
                # Monotonic per payout. Receivers must ignore an event whose
                # version is <= the last one they applied (at-least-once delivery).
                "version": p["version"],
            },
        }
        return tenant_id, p["id"], p["version"], json.dumps(payload)

    async def insert(self, conn: asyncpg.Connection, rows: list[EventRow], trace_context: str | None = None) -> None:
        """trace_context (a traceparent) is stored on the first event only:
        the dispatcher traces that one delivery as a sample of the chunk."""
        if not rows:
            return
        tenants, payout_ids, versions, payloads = (list(c) for c in zip(*rows))
        traces = [trace_context] + [None] * (len(rows) - 1)
        await conn.execute(
            """
            INSERT INTO webhook_events (tenant_id, payout_id, payout_version, payload, trace_context)
            SELECT t, p, v, pl::jsonb, tc
              FROM unnest($1::text[], $2::bigint[], $3::int[], $4::text[], $5::text[]) AS u(t, p, v, pl, tc)
            """,
            tenants, payout_ids, versions, payloads, traces,
        )
