ALTER TABLE events ADD COLUMN source TEXT NOT NULL DEFAULT 'webhook';

CREATE TABLE repairs (
    id                  UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    gateway             TEXT NOT NULL,
    gateway_payment_id  TEXT NOT NULL,
    event_id            UUID NOT NULL UNIQUE REFERENCES events(id) ON DELETE CASCADE,
    kind                TEXT NOT NULL CHECK (kind IN ('missing','stale')),
    state_before        TEXT NOT NULL,
    gateway_status      TEXT NOT NULL,
    created_at          TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX repairs_created_idx ON repairs (created_at);
