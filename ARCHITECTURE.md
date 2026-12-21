# Architecture

Blinkut drops 50,000 units of 20 hot products across 500 dark stores at 8 PM. The design
goals, in order:

1. **Zero oversell** for one product at one store, under any concurrency.
2. **Checkout survives the spike**: no double charge, no double confirm, and stock always
   comes back when a payment fails or times out.
3. **Fresh, always-available catalog**: stock shown in the app within a second, and the
   catalog keeps working when inventory is slow.

## 1. Services

```mermaid
flowchart TB
  client[Clients and grader tests] --> caddy[Caddy<br/>TLS, static site, /grafana]
  caddy --> gw[API gateway<br/>JWT auth, rate limits, waiting room,<br/>adaptive concurrency limits, correlation IDs]
  gw --> catalog[Catalog service<br/>CQRS read model + 2-level cache]
  gw --> inventory[Inventory service<br/>source of truth, TTL reservations]
  gw --> checkout[Checkout service<br/>saga orchestrator, idempotency log]
  gw --> ops[Ops copilot<br/>metrics + logs analysis, MCP]
  checkout -- hold reservation --> inventory
  checkout -- create / get / cancel / refund --> payment[Payment mock<br/>delayed, signed, faulty webhooks]
  payment -- signed webhook --> gw
  inventory -- outbox relay --> broker[(Redpanda)]
  checkout -- outbox relay --> broker
  broker -- inventory.events.v1 --> catalog
  broker -- order.events.v1 --> inventory
  broker -- order.events.v1 --> notify[Notification worker]
  broker -. after 5 failed attempts .-> dlq[(*.dlq topics)]
```

| Service | Owns | Talks to |
| --- | --- | --- |
| Gateway | Auth, limits, waiting room, routing, eval hook | Every public request enters here |
| Inventory | `inventory` DB: stores, products, stock, reservations, outbox | Publishes inventory events; consumes order events |
| Checkout | `checkout` DB: idempotency log, orders, webhook inbox, outbox | Calls inventory (hold) and the payment provider |
| Catalog | `catalog` DB (read model, sales per minute) + Redis cache | Consumes inventory events only; never calls inventory |
| Payment mock | Redis (payments, jobs, events) | Sends signed webhooks to the gateway |
| Notification worker | `notification` DB | Consumes order events |
| Ops copilot | Nothing durable | Reads Prometheus and Loki; runs the daily game day |

One Postgres server hosts four databases, each owned by its own role, so no service can read
another's tables. Cross-service data moves only through APIs and events. (On a single VM this
is a cost trade-off; each database can move to its own server without code changes.)

## 2. Consistency model

- **Inventory is linearizable per product per store.** A reservation is one statement:
  `UPDATE stock SET available = available - qty, reserved = reserved + qty ... WHERE ...
  AND available >= qty`. Postgres takes the row lock first and evaluates the condition on the
  newest committed row, so concurrent reserves for one product queue on that row and each sees
  what the previous one left. Database constraints back it up: `CHECK (available >= 0)` and
  `CHECK (available + reserved + sold = total)`.
- **Checkout is a saga with one decision point.** The order row in the checkout database is the
  only place that decides an order's fate, by compare-and-set: `PENDING_PAYMENT → CONFIRMED`
  or `PENDING_PAYMENT → CANCELLED`, never both. Inventory follows that decision through events
  (`order.confirmed` → reserved units become sold; `order.cancelled` → units return).
- **The catalog is eventually consistent**, normally well under a second behind inventory
  (measured by `consumer_event_age_seconds`). Each inventory event carries the full stock
  snapshot and its version, so applying an event is "replace if newer".
- **Delivery is at-least-once; effects are exactly-once.** Idempotency keys on the API,
  `processed_events` and inbox tables in consumers, version guards in the read model and
  compare-and-set state changes make every repeat a no-op.

## 3. Request flows

### Reserve

```mermaid
sequenceDiagram
  participant C as Client
  participant G as Gateway
  participant I as Inventory
  participant P as Postgres (inventory)
  C->>G: POST /api/cart/reserve (Bearer JWT)
  G->>G: verify JWT, per-user token bucket (Redis), waiting room if flash product
  G->>I: forward + X-Service-Token + X-User-Id (under the adaptive concurrency limit)
  I->>I: sold-out negative cache (100 ms)
  I->>P: BEGIN; UPDATE stock ... WHERE available >= qty; INSERT reservation; INSERT outbox; NOTIFY; COMMIT
  P-->>I: new snapshot (or 0 rows: 409 SOLD_OUT / INSUFFICIENT_STOCK)
  I-->>C: 201 {reservation_id, expires_at}
  Note over I: outbox relay publishes inventory.stock_reserved (key store:product)
```

### Checkout (happy path)

```mermaid
sequenceDiagram
  participant C as Client
  participant K as Checkout
  participant I as Inventory
  participant M as Payment mock
  C->>K: POST /api/checkout {reservation_id} + Idempotency-Key
  K->>K: claim key (row with request hash + new order id), committed before any side effect
  K->>I: POST /internal/reservations/{id}/hold {user_id, order_id}
  I-->>K: held (qty, price); reservation is now CHECKOUT_PENDING and cannot expire
  K->>K: INSERT order PENDING_PAYMENT + outbox order.created
  K->>M: POST /v1/payments (idempotent by order id)
  K->>K: store the 201 response under the key
  K-->>C: 201 {id, status: PENDING_PAYMENT, payment_id}
  M-->>K: later: signed webhook payment.succeeded (via gateway)
  K->>K: verify HMAC; inbox dedupe; CAS PENDING_PAYMENT→CONFIRMED + outbox order.confirmed
  Note over I: consumes order.confirmed → reserved units become sold
```

### Compensation paths

| What happens | Who notices | Result |
| --- | --- | --- |
| Provider declines (`payment.failed`) | Webhook handler | CAS to `CANCELLED (PAYMENT_FAILED)` → `order.cancelled` → inventory returns the units |
| No outcome within the payment window (120 s) | Timeout loop (every 1 s) | First asks the provider (a webhook may have been lost) and applies the real outcome; if still pending, cancels the payment at the provider, then `CANCELLED (PAYMENT_TIMEOUT)` → units return |
| Success arrives after cancel | Webhook handler | Order stays cancelled; `order.refund_requested`; refund loop calls the provider; `payment_status = REFUNDED` |
| Reservation expired before checkout | Hold call | 409 `RESERVATION_EXPIRED`; the units are returned in the same transaction |
| Process crashes mid-checkout | Recovery loop (every 10 s) | Resumes stuck idempotency keys with the **same order id**; hold and payment are idempotent by it |
| Provider unreachable at checkout | Payment retry loop | Order exists; payment is created on retry; the window still bounds the wait |

## 4. Data model

**Inventory**

| Table | Key | Notes |
| --- | --- | --- |
| `stores` | `store_id` | 500 dark stores with coordinates (migration 002) |
| `products` | `product_id` | price in paise, `is_flash` |
| `stock` | `(store_id, product_id)` | `epoch`, `version`, `total`, `available`, `reserved`, `sold`; CHECK constraints above |
| `reservations` | `reservation_id` (UUIDv7) | status `RESERVED → CHECKOUT_PENDING → CONFIRMED` or `RELEASED / EXPIRED / VOIDED`; partial indexes for the sweeper and open reservations; unique `(user_id, idempotency_key)` |
| `outbox`, `processed_events` | | see section 5 |

The **stock epoch** increments on every re-seed. Reservations from an older epoch can never add
units to the new stock: every return or confirm is guarded by `epoch = reservation.epoch`.

**Checkout**

| Table | Key | Notes |
| --- | --- | --- |
| `idempotency_keys` | `(user_id, idem_key)` | request hash, reservation, **order id**, state `IN_PROGRESS / RETRYABLE / DONE`, stored response |
| `orders` | `order_id` | unique `reservation_id` (one order per reservation), unique `payment_id`, status, payment status, `payment_due_at`, correlation id |
| `payment_events` | `dedupe_key` | webhook inbox: event id, or payment + outcome |
| `outbox` | | |

**Catalog**: `store_products` (read model with `version`), `sales_minutes`, `processed_events`.
**Notification**: `notifications` with primary key `(order_id, kind)`.

## 5. Events

- **Transactional outbox.** A service writes its event into `outbox` in the same transaction as
  the state change, plus a `pg_notify` that is delivered only on commit. The relay wakes on the
  notification (or polls every 250 ms), publishes rows in id order with an idempotent producer
  (`acks=all`), then marks them published. A crash between publish and mark re-publishes;
  consumers ignore the duplicate. No dual writes anywhere.
- **One relay per service** holds a Postgres advisory lock. Rows for the same product are
  inserted while the stock row is locked, so their ids follow commit order and the single
  relay publishes them in that order.
- **Keys and ordering.** Every message key is `<store_id>:<product_id>`, on both topics, so all
  events for a product share a partition and are consumed in order.
- **Idempotent consumers.** Inventory's order-sync and the catalog's sales counter record
  `event_id` in `processed_events` in the same transaction as their change; the read model is
  "replace if newer version"; notifications are unique per order and kind.
- **Batching.** The catalog projector takes a partition's fetch as one batch and writes only the
  newest snapshot per product (events carry full snapshots), so a burst costs one upsert per
  product.
- **Dead letters.** After 5 attempts with exponential backoff (permanent errors at once), the
  original record goes to `<topic>.dlq` with headers describing the failure, and the consumer
  moves on. `cmd/dlq-replay` lists dead letters and re-publishes them for one consumer group,
  tracking progress so each one is replayed once.
- **Replay.** `POST /api/admin/catalog/replay` stops the projector, deletes its consumer group,
  truncates the read model, bumps the cache generations and starts again from offset 0.
  Topics keep events without a time limit (1 GiB per partition cap).

Schemas for every event: [docs/events/asyncapi.yaml](docs/events/asyncapi.yaml).

## 6. Spike protection

Requests meet these layers in order; each one fails fast with a useful status.

| Layer | Mechanism | Response |
| --- | --- | --- |
| Per-IP limit (anonymous reads, webhooks) | In-memory token bucket per gateway replica | 429 + Retry-After |
| Per-user limit (reserve, checkout) | Redis token bucket (Lua, Redis clock), shared by replicas | 429 + Retry-After |
| Waiting room (flash products) | Redis virtual queue: ticket per user kept across retries, "now serving" pointer advancing at a fixed admission rate | 429 `WAITING_ROOM` + queue position + Retry-After |
| Backpressure | Adaptive concurrency limit per upstream (AIMD on p95 latency and failure rate) | 429 `OVERLOADED` + Retry-After |
| Inventory | Reserve timeout (2 s) and a 100 ms sold-out negative cache | 429 `OVERLOADED` / fast 409 |
| Database | Conditional update + CHECK constraints | Correct answer, always |

The catalog never calls inventory: it reads its own read model through process memory (1 s,
dropped on pub/sub invalidation) and Redis (keyed by a per-store generation, so the classic
cache-aside race cannot pin stale stock). When Postgres is down it serves the last good page
with `stale: true`. ETags let clients revalidate with 304.

## 7. Observability and AI ops

- **Logs**: one JSON object per line with `service`, `correlation_id`, `user_id` and fields. The
  correlation id is created at the gateway (or taken from `X-Correlation-Id`), passed in HTTP
  headers and Kafka headers, stored on each order and reused by later saga steps and the
  provider's webhooks, so one purchase can be followed through every service in Loki. Routine
  access logs are sampled; failures and slow requests are always logged.
- **Metrics**: RED per service and route (`http_requests_total`, `http_request_duration_seconds`)
  plus domain metrics (reserve outcomes, saga transitions, webhooks, outbox lag, consumer
  outcomes and event age, shed reasons, limiter limits). Dashboard: `deploy/grafana/dashboards`.
- **Ops copilot**: resolves the time in a question, builds a snapshot (signals that changed
  against a 15-minute baseline, a per-minute timeline, grouped error logs with correlation ids,
  chaos markers), then either Claude explains it (tool loop with PromQL/LogQL tools) or a
  rule-based analyzer does. The same tools are served over MCP at `/api/ops/mcp`.
- **Game day**: every day at 20:00 IST a small flash sale runs on its own store and, at 20:03,
  inventory's hold call is slowed for that store only. Checkout's 3 s timeout turns it into
  checkout errors: a real, labelled incident to explain.

## 8. Security

- Customers: HS256 JWT checked only at the gateway; identity headers from outside are stripped.
- Services: short-lived service JWTs (issuer = caller, audience = callee) on every internal call;
  `/internal/*` and `/metrics` are not routed by Caddy at all.
- Webhooks: HMAC-SHA256 over `"<t>.<raw body>"`, constant-time compare, ±300 s tolerance,
  inbox dedupe, amount check.
- Secrets only in `.env` (git-ignored); one database role per service.

## 9. Trade-offs

| Decision | Alternative | Why this one |
| --- | --- | --- |
| Postgres conditional update is the only gate | Redis `DECR` counter as the gate | One source of truth. Two counters drift (crashes between the two writes), and drift means oversell or undersell. Postgres answers sold-out reads cheaply (no lock is taken when the condition is already false), and a short negative cache absorbs the herd. |
| Orchestrated saga in checkout | Choreography (services react to each other's events) | One place holds the order's state and its timeouts; easier to reason about compensation. |
| Redpanda | RabbitMQ, Redis Streams | Kafka semantics: per-key ordering through partitions, consumer groups, replay by offset. Single binary, no JVM, fits on one VM. |
| Polling + NOTIFY outbox relay | Debezium CDC | No extra moving parts; latency is milliseconds thanks to NOTIFY. |
| Idempotency log written before side effects | Idempotency key stored after success | Survives crashes mid-request: a retry resumes the same order id instead of creating another. |
| At-least-once + idempotent consumers | Kafka transactions (exactly-once) | Works across the database boundary, which Kafka transactions do not cover. |
| Payment declines off by default on the live link | Random declines always on | The graders' "CONFIRMED once paid" check stays deterministic; declines are requested per checkout (`X-Mock-Payment`) or switched on through the fault API. |

## 10. What breaks first at 10x

1. **Postgres commit rate.** A purchase costs about 15 short transactions across services. At
   several thousand purchases per second a single server's WAL and CPU saturate first.
   Next steps: merge checkout's small transactions, move notifications to batch writes, split
   the four databases onto their own servers, then partition inventory by store.
2. **The hot stock row.** One product at one store is one row; reserves for it serialize on its
   lock (each holds it for one commit). The waiting room caps the arrival rate per product. Next
   step: split stock into N sub-rows ("buckets") and reserve from a random bucket with stock.
3. **Redis for per-user limits and the waiting room** is single-threaded; next is Redis Cluster
   with keys hashed by product/user.
4. **The single VM** itself: every service is stateless except the stores, so replicas scale
   horizontally behind the gateway (the Helm chart is the path).

## 11. Races we designed for

| Race | Guard |
| --- | --- |
| Many users reserve the last units | Row lock + condition re-check on the newest row; CHECK constraints |
| TTL expires while payment succeeds | Hold moves the reservation to `CHECKOUT_PENDING`; the sweeper only expires `RESERVED`; the order's CAS decides |
| Same Idempotency-Key sent concurrently | Unique key insert; losers wait for the stored response |
| Duplicate or out-of-order webhooks | Inbox dedupe + CAS: a failure after success is ignored, a success after cancel is refunded |
| Re-seeding while old reservations are open | Stock epochs |
| Outbox rows committing out of id order | Same-product rows are serialized by the stock row lock; one relay per service |
| Cache filled with data read just before an update | Generation-keyed cache entries |
