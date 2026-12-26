-- Hourly rollup maintained by settlement, in the same transaction that
-- finalizes the payouts (so it can never drift from the payouts table).
-- Analytics reads at most ~25 buckets x recipients instead of scanning every
-- payout of the last 24h.
CREATE TABLE payout_stats_hourly (
    tenant_id            TEXT NOT NULL REFERENCES tenants(id),
    hour                 TIMESTAMPTZ NOT NULL,
    recipient_account_id TEXT NOT NULL,
    settled_count        BIGINT NOT NULL DEFAULT 0,
    settled_volume_cents BIGINT NOT NULL DEFAULT 0,
    failed_count         BIGINT NOT NULL DEFAULT 0,
    PRIMARY KEY (tenant_id, hour, recipient_account_id)
);

-- Backfill from anything already finalized.
INSERT INTO payout_stats_hourly (tenant_id, hour, recipient_account_id, settled_count, settled_volume_cents, failed_count)
SELECT tenant_id, date_trunc('hour', finalized_at), recipient_account_id,
       COUNT(*) FILTER (WHERE status = 'SETTLED'),
       COALESCE(SUM(amount_cents) FILTER (WHERE status = 'SETTLED'), 0),
       COUNT(*) FILTER (WHERE status = 'FAILED')
  FROM payouts
 WHERE finalized_at IS NOT NULL
 GROUP BY 1, 2, 3;

-- The raw-scan index is no longer needed by analytics.
DROP INDEX IF EXISTS payouts_analytics_idx;
