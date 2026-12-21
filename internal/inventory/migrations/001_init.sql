-- Inventory service schema. This database is the source of truth for stock.

CREATE TABLE stores (
    store_id   text PRIMARY KEY,
    name       text NOT NULL,
    lat        double precision,
    lng        double precision,
    created_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE products (
    product_id text PRIMARY KEY,
    name       text    NOT NULL,
    price      bigint  NOT NULL CHECK (price >= 0), -- minor units (paise)
    currency   text    NOT NULL DEFAULT 'INR',
    is_flash   boolean NOT NULL DEFAULT false,
    created_at timestamptz NOT NULL DEFAULT now()
);

-- One row per product per store. Every reservation, confirmation and
-- release changes this row with a single conditional UPDATE, so the row lock
-- serializes all changes for one product at one store.
--
-- The CHECK constraints make overselling impossible even if application
-- code had a bug: available can never go below zero, and units are
-- conserved (every unit is available, reserved or sold).
CREATE TABLE stock (
    store_id   text   NOT NULL REFERENCES stores (store_id),
    product_id text   NOT NULL REFERENCES products (product_id),
    epoch      bigint NOT NULL DEFAULT 1, -- bumped on every re-seed
    version    bigint NOT NULL DEFAULT 1, -- bumped on every counter change
    total      bigint NOT NULL CHECK (total >= 0),
    available  bigint NOT NULL CHECK (available >= 0),
    reserved   bigint NOT NULL DEFAULT 0 CHECK (reserved >= 0),
    sold       bigint NOT NULL DEFAULT 0 CHECK (sold >= 0),
    updated_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (store_id, product_id),
    CONSTRAINT stock_units_conserved CHECK (available + reserved + sold = total)
);

CREATE TABLE reservations (
    reservation_id  uuid    PRIMARY KEY,
    store_id        text    NOT NULL,
    product_id      text    NOT NULL,
    epoch           bigint  NOT NULL,
    user_id         text    NOT NULL,
    qty             integer NOT NULL CHECK (qty > 0),
    status          text    NOT NULL CHECK (status IN
                        ('RESERVED', 'CHECKOUT_PENDING', 'CONFIRMED', 'RELEASED', 'EXPIRED', 'VOIDED')),
    order_id        uuid,
    release_reason  text,
    idempotency_key text,
    expires_at      timestamptz NOT NULL,
    hold_until      timestamptz,
    created_at      timestamptz NOT NULL DEFAULT now(),
    updated_at      timestamptz NOT NULL DEFAULT now(),
    FOREIGN KEY (store_id, product_id) REFERENCES stock (store_id, product_id)
);

-- A client retry with the same Idempotency-Key gets the same reservation.
CREATE UNIQUE INDEX reservations_idempotency
    ON reservations (user_id, idempotency_key) WHERE idempotency_key IS NOT NULL;

-- The TTL sweeper scans only reservations that can still expire.
CREATE INDEX reservations_due ON reservations (expires_at) WHERE status = 'RESERVED';

CREATE INDEX reservations_open_by_product
    ON reservations (store_id, product_id) WHERE status IN ('RESERVED', 'CHECKOUT_PENDING');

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

-- Consumers record each event they applied, in the same transaction as the
-- change, so a redelivered event is skipped.
CREATE TABLE processed_events (
    consumer     text        NOT NULL,
    event_id     uuid        NOT NULL,
    processed_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (consumer, event_id)
);
