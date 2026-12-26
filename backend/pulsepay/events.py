"""Transactional outbox: webhook events are written in the same transaction
as the payout state change they describe, so an event exists if and only if
the state change committed."""

import json
from datetime import datetime, timezone

import asyncpg

EVENT_TYPES = {"CREATED": "payout.created", "SETTLED": "payout.settled", "FAILED": "payout.failed"}


def payout_event(tenant_id: str, p: dict) -> tuple[str, int, int, str, str]:
    """Returns a row for webhook_events: (tenant_id, payout_id, version, type, payload_json)."""
    event_type = EVENT_TYPES[p["status"]]
    payload = {
        "type": event_type,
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
            # version is <= the last one they applied (out-of-order retries).
            "version": p["version"],
        },
    }
    return tenant_id, p["id"], p["version"], event_type, json.dumps(payload)


async def insert_events(conn: asyncpg.Connection, rows: list[tuple[str, int, int, str, str]]) -> None:
    if not rows:
        return
    tenants, payout_ids, versions, types, payloads = (list(c) for c in zip(*rows))
    await conn.execute(
        """
        INSERT INTO webhook_events (tenant_id, payout_id, payout_version, event_type, payload)
        SELECT t, p, v, e, pl::jsonb
        FROM unnest($1::text[], $2::bigint[], $3::int[], $4::text[], $5::text[]) AS u(t, p, v, e, pl)
        """,
        tenants, payout_ids, versions, types, payloads,
    )
