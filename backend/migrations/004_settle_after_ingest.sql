-- Settlement now drains one fully-ingested batch at a time, so the pending
-- queue is indexed by batch rather than by tenant.
CREATE INDEX payouts_pending_batch_idx ON payouts (batch_id, id) WHERE status = 'CREATED';
DROP INDEX IF EXISTS payouts_pending_idx;

-- A still-CREATED payout re-written by a later batch moves to that batch.
-- Counting the move keeps every batch's numbers reconcilable:
--   settled_count + failed_count = payouts_created + payouts_adopted - payouts_moved_out
ALTER TABLE payout_batches
    ADD COLUMN payouts_adopted   INT NOT NULL DEFAULT 0,
    ADD COLUMN payouts_moved_out INT NOT NULL DEFAULT 0;

-- Per-payout webhook ordering: an event is only claimable while no older
-- version of the same payout is still PENDING.
CREATE INDEX webhook_events_pending_payout_idx ON webhook_events (payout_id, payout_version)
    WHERE status = 'PENDING' AND payout_id IS NOT NULL;
