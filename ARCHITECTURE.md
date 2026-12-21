# Architecture

> Draft. Sections marked TODO are filled in as the services are built.

## Goals

1. **Zero oversell** for one product at one store under heavy concurrency.
2. **Checkout survives the spike**: no double charge, no double confirm, stock always comes
   back when a payment fails or times out.
3. **Catalog stock is fresh within seconds** and the catalog stays up when inventory is slow.

## Services

```mermaid
flowchart TB
  client[Clients and grader tests] --> gw[API gateway<br/>JWT auth, rate limits, waiting room,<br/>backpressure, correlation IDs]
  gw --> catalog[Catalog service<br/>CQRS read model + Redis cache]
  gw --> inventory[Inventory service<br/>source of truth, TTL reservations]
  gw --> checkout[Checkout service<br/>saga orchestrator, idempotency keys]
  checkout -- hold reservation --> inventory
  checkout -- create payment --> payment[Payment mock<br/>delayed, signed, sometimes failing webhooks]
  payment -- signed webhook --> gw
  inventory -- outbox relay --> broker[(Redpanda)]
  checkout -- outbox relay --> broker
  broker -- inventory.events.v1 --> catalog
  broker -- order.events.v1 --> inventory
  broker -- order.events.v1 --> notify[Notification worker]
  broker -. after retries .-> dlq[(Dead-letter topics)]
```

| Service | Owns | Talks to |
| --- | --- | --- |
| Gateway | Auth, limits, waiting room, routing | All public traffic enters here |
| Catalog | `catalog` database and Redis cache (read model) | Reads only its own store; fed by inventory events |
| Inventory | `inventory` database: stock, reservations, outbox | Publishes inventory events; consumes order events |
| Checkout | `checkout` database: orders, payments, idempotency keys, outbox | Calls inventory (hold) and the payment provider |
| Payment mock | Nothing durable | Sends signed webhooks to the gateway |
| Notification worker | `notification` database: sent notifications | Consumes order events |

Each service has its own database and role; no service reads another's tables.

## Consistency model

- **Inventory is strongly consistent per product.** A reservation is one conditional update
  (`available >= qty`) on the product's stock row, in the same transaction as the reservation
  row and its outbox event. Postgres row locking makes reserves for one product linearizable,
  so the sum of reservations can never exceed stock.
- **The catalog is eventually consistent**, normally under one second behind inventory. Each
  inventory event carries a full stock snapshot and a version, so the projection is a
  "replace if newer" and duplicates or replays cannot corrupt it.
- **Checkout spans services with a saga.** The order's state in the checkout database is the
  single decision point: a compare-and-set moves `PENDING_PAYMENT` to either `CONFIRMED` or
  `CANCELLED`, never both. Inventory follows that decision through events.
- **Delivery is at-least-once, effects are exactly-once** through idempotency keys on the API,
  `processed_events` tables in consumers, and compare-and-set state changes.

## Event flow

TODO: sequence diagram of reserve, checkout, webhook, confirm and the compensation paths.

## Data model

TODO: tables per service.

## Spike protection

TODO: rate limits, waiting room, admission gate, backpressure, caching and invalidation.

## Trade-offs

TODO: decisions, the alternatives considered, and what breaks first at 10x.
