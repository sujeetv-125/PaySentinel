CREATE TABLE outbox (
    id               UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    payment_id       UUID NOT NULL REFERENCES payments(id) ON DELETE CASCADE,
    transition_id    UUID NOT NULL UNIQUE REFERENCES payment_transitions(id) ON DELETE CASCADE,
    idempotency_key  TEXT NOT NULL UNIQUE,
    payload          JSONB NOT NULL,
    status           TEXT NOT NULL DEFAULT 'pending' CHECK (status IN ('pending','delivered','dead')),
    attempts         INTEGER NOT NULL DEFAULT 0,
    next_attempt_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    last_error       TEXT,
    created_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    delivered_at     TIMESTAMPTZ
);
CREATE INDEX outbox_ready_idx ON outbox (next_attempt_at) WHERE status = 'pending';
CREATE INDEX outbox_payment_idx ON outbox (payment_id, created_at);
