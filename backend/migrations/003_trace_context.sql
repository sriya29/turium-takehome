-- W3C traceparent of the transaction that created the event, so webhook
-- delivery continues the trace that started at the upload. Set on one event
-- per worker chunk (a sample), NULL for the rest.
ALTER TABLE webhook_events ADD COLUMN IF NOT EXISTS trace_context TEXT;
