"""Payout explorer: keyset pagination and point lookups."""

import asyncpg

from pulsepay.domain import decode_cursor, encode_cursor
from pulsepay.errors import BadRequest
from pulsepay.models import Payout, PayoutStatus


class PayoutService:
    def __init__(self, pool: asyncpg.Pool) -> None:
        self._pool = pool

    async def page(self, tenant_id: str, limit: int, cursor: str | None = None,
                   status: PayoutStatus | None = None) -> tuple[list[Payout], str | None]:
        """Keyset pagination, newest first, on the immutable primary key.

        The cursor is "id of the last row you saw"; the next page is id < cursor.
        New rows always get larger ids, so they land *before* page 1 and never
        shift later pages: every row that existed when paging started is
        returned exactly once, however fast a batch is inserting. Cost is
        O(limit) per page at any depth (no OFFSET, no COUNT)."""
        try:
            c = decode_cursor(cursor) if cursor else {}
            before = int(c["before"]) if "before" in c else None
        except (ValueError, KeyError, TypeError):
            raise BadRequest("invalid cursor") from None

        rows = await self._pool.fetch(
            """
            SELECT * FROM payouts
             WHERE tenant_id = $1 AND ($2::bigint IS NULL OR id < $2)
               AND ($3::payout_status IS NULL OR status = $3::payout_status)
             ORDER BY id DESC
             LIMIT $4
            """,
            tenant_id, before, status.value if status else None, limit + 1,
        )
        has_more = len(rows) > limit
        rows = rows[:limit]
        next_cursor = encode_cursor({"before": rows[-1]["id"]}) if has_more and rows else None
        return [Payout.from_row(r) for r in rows], next_cursor

    async def find(self, tenant_id: str, external_ref: str) -> Payout | None:
        """Point lookup on the (tenant_id, external_ref) unique index."""
        row = await self._pool.fetchrow(
            "SELECT * FROM payouts WHERE tenant_id = $1 AND external_ref = $2", tenant_id, external_ref)
        return Payout.from_row(row) if row else None
