CREATE TABLE events (
    id                  UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    gateway             TEXT NOT NULL,
    gateway_event_id    TEXT NOT NULL,
    event_type          TEXT NOT NULL,
    gateway_payment_id  TEXT,
    payload             JSONB NOT NULL,
    received_at         TIMESTAMPTZ NOT NULL DEFAULT now(),
    processed_at        TIMESTAMPTZ,
    CONSTRAINT events_gateway_event_uniq UNIQUE (gateway, gateway_event_id)
);
CREATE INDEX events_payment_idx ON events (gateway, gateway_payment_id);
CREATE INDEX events_received_idx ON events (received_at);

CREATE TABLE payments (
    id                  UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    gateway             TEXT NOT NULL,
    gateway_payment_id  TEXT NOT NULL,
    order_id            TEXT,
    amount_paise        BIGINT,
    currency            TEXT NOT NULL DEFAULT 'INR',
    state               TEXT NOT NULL DEFAULT 'created',
    version             INTEGER NOT NULL DEFAULT 0,
    created_at          TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT payments_gateway_payment_uniq UNIQUE (gateway, gateway_payment_id)
);
