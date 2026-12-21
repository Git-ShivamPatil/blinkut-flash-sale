-- Checkout service schema: orders, the idempotency log that drives the
-- saga, the webhook inbox, the outbox.

-- One row per Idempotency-Key. It is created before any side effect and
-- records the saga's intent (which reservation, which order id), so a
-- retried or crashed checkout resumes with the same order id instead of
-- starting a second one.
CREATE TABLE idempotency_keys (
    user_id        text        NOT NULL,
    idem_key       text        NOT NULL,
    request_hash   text        NOT NULL,
    reservation_id text        NOT NULL,
    order_id       uuid        NOT NULL,
    state          text        NOT NULL CHECK (state IN ('IN_PROGRESS', 'RETRYABLE', 'DONE')),
    response_code  integer,
    response_body  jsonb,
    created_at     timestamptz NOT NULL DEFAULT now(),
    updated_at     timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (user_id, idem_key)
);
CREATE INDEX idempotency_stuck ON idempotency_keys (updated_at) WHERE state <> 'DONE';

-- Order status moves only by compare-and-set:
--   PENDING_PAYMENT -> CONFIRMED  (signed success webhook)
--   PENDING_PAYMENT -> CANCELLED  (payment failed or the window passed)
-- so an order can never be both confirmed and cancelled.
CREATE TABLE orders (
    order_id        uuid PRIMARY KEY,
    reservation_id  uuid    NOT NULL UNIQUE, -- one order per reservation
    user_id         text    NOT NULL,
    store_id        text    NOT NULL,
    product_id      text    NOT NULL,
    qty             integer NOT NULL CHECK (qty > 0),
    amount          bigint  NOT NULL CHECK (amount >= 0), -- minor units
    currency        text    NOT NULL,
    status          text    NOT NULL CHECK (status IN ('PENDING_PAYMENT', 'CONFIRMED', 'CANCELLED')),
    cancel_reason   text,
    payment_id      text UNIQUE,
    payment_status  text    NOT NULL DEFAULT 'PENDING'
                        CHECK (payment_status IN ('PENDING', 'SUCCEEDED', 'FAILED', 'REFUNDED')),
    payment_due_at  timestamptz NOT NULL,
    mock_scenario   text,
    correlation_id  text,    -- of the checkout request; reused by later saga steps
    version         integer NOT NULL DEFAULT 1,
    created_at      timestamptz NOT NULL DEFAULT now(),
    updated_at      timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX orders_payment_due ON orders (payment_due_at) WHERE status = 'PENDING_PAYMENT';
CREATE INDEX orders_unpaid_without_payment ON orders (created_at)
    WHERE status = 'PENDING_PAYMENT' AND payment_id IS NULL;

-- Webhook inbox: every accepted webhook, keyed so duplicates are detected.
CREATE TABLE payment_events (
    dedupe_key  text PRIMARY KEY,
    order_id    uuid,
    payment_id  text,
    outcome     text        NOT NULL,
    applied     text        NOT NULL, -- what it did: confirmed, cancelled, refund_requested, ignored
    body        jsonb       NOT NULL,
    received_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE outbox (
    id           bigserial PRIMARY KEY,
    event_id     uuid        NOT NULL UNIQUE,
    topic        text        NOT NULL,
    msg_key      text        NOT NULL,
    event_type   text        NOT NULL,
    envelope     jsonb       NOT NULL,
    created_at   timestamptz NOT NULL DEFAULT now(),
    published_at timestamptz
);
CREATE INDEX outbox_unpublished ON outbox (id) WHERE published_at IS NULL;
