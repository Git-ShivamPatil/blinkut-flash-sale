-- One row per notification. The unique key makes sending idempotent: a
-- redelivered event finds the row and sends nothing.
CREATE TABLE notifications (
    order_id       uuid        NOT NULL,
    kind           text        NOT NULL,
    user_id        text,
    event_id       uuid        NOT NULL,
    correlation_id text,
    message        text        NOT NULL,
    status         text        NOT NULL CHECK (status IN ('PENDING', 'SENT')),
    created_at     timestamptz NOT NULL DEFAULT now(),
    sent_at        timestamptz,
    PRIMARY KEY (order_id, kind)
);
CREATE INDEX notifications_pending ON notifications (created_at) WHERE status = 'PENDING';
