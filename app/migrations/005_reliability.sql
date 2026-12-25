-- Retry bookkeeping, so one bad event cannot block the queue.
ALTER TABLE events ADD COLUMN attempts INTEGER NOT NULL DEFAULT 0;
ALTER TABLE events ADD COLUMN last_error TEXT;
ALTER TABLE events ADD COLUMN next_attempt_at TIMESTAMPTZ NOT NULL DEFAULT now();
ALTER TABLE events ADD COLUMN dead_at TIMESTAMPTZ;
DROP INDEX events_unprocessed_idx;
CREATE INDEX events_unprocessed_idx ON events (received_at, id)
    WHERE processed_at IS NULL AND dead_at IS NULL;

-- Partial refunds.
ALTER TABLE payments ADD COLUMN refunded_paise BIGINT NOT NULL DEFAULT 0;
ALTER TABLE payments ADD COLUMN last_checked_at TIMESTAMPTZ;
CREATE TABLE refunds (
    gateway TEXT NOT NULL,
    gateway_refund_id TEXT NOT NULL,
    gateway_payment_id TEXT NOT NULL,
    amount_paise BIGINT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (gateway, gateway_refund_id)
);
CREATE INDEX refunds_payment_idx ON refunds (gateway, gateway_payment_id);

-- Late authorization is now a normal forward move, so 'conflict' no longer exists.
UPDATE payments p SET state = CASE
    WHEN EXISTS (SELECT 1 FROM events e WHERE e.gateway = p.gateway AND e.gateway_payment_id = p.gateway_payment_id
                 AND e.event_type IN ('refund.processed', 'payment.refunded')) THEN 'refunded'
    WHEN EXISTS (SELECT 1 FROM events e WHERE e.gateway = p.gateway AND e.gateway_payment_id = p.gateway_payment_id
                 AND e.event_type = 'payment.captured') THEN 'captured'
    WHEN EXISTS (SELECT 1 FROM events e WHERE e.gateway = p.gateway AND e.gateway_payment_id = p.gateway_payment_id
                 AND e.event_type = 'payment.authorized') THEN 'authorized'
    ELSE 'failed' END
WHERE p.state = 'conflict';

UPDATE payments SET refunded_paise = amount_paise
WHERE state = 'refunded' AND amount_paise IS NOT NULL;

-- Delivery order follows the payment version, not timestamps. Leases let a
-- worker send outside a database transaction.
ALTER TABLE outbox ADD COLUMN version INTEGER;
UPDATE outbox SET version = (payload->>'version')::int;
ALTER TABLE outbox ALTER COLUMN version SET NOT NULL;
CREATE UNIQUE INDEX outbox_payment_version_uniq ON outbox (payment_id, version);
ALTER TABLE outbox ADD COLUMN locked_until TIMESTAMPTZ;
ALTER TABLE outbox ADD COLUMN lease_token UUID;
ALTER TABLE outbox ADD COLUMN retry_since TIMESTAMPTZ NOT NULL DEFAULT now();
