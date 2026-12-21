-- Catalog read model (CQRS query side). Built only from inventory events;
-- it can be dropped and rebuilt at any time by replaying the topic.

CREATE TABLE store_products (
    store_id   text    NOT NULL,
    product_id text    NOT NULL,
    name       text,
    price      bigint,
    currency   text,
    is_flash   boolean NOT NULL DEFAULT false,
    epoch      bigint  NOT NULL,
    version    bigint  NOT NULL, -- inventory stock version of the last applied event
    total      bigint  NOT NULL,
    available  bigint  NOT NULL,
    reserved   bigint  NOT NULL,
    sold       bigint  NOT NULL,
    as_of      timestamptz NOT NULL, -- when that event happened in inventory
    applied_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (store_id, product_id)
);

-- Units sold per product per store per minute, for restock suggestions.
CREATE TABLE sales_minutes (
    store_id   text        NOT NULL,
    product_id text        NOT NULL,
    minute     timestamptz NOT NULL,
    units      bigint      NOT NULL,
    PRIMARY KEY (store_id, product_id, minute)
);

-- Counting sales is not idempotent by itself, so those events are deduped.
CREATE TABLE processed_events (
    consumer     text        NOT NULL,
    event_id     uuid        NOT NULL,
    processed_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (consumer, event_id)
);
