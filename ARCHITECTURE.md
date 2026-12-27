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

## 12. Failure modes

Every row below is exercised by a script that breaks the dependency during live purchases
and then checks the same invariants: nothing oversold and counters equal to their
reservations, every order in a final state, units sold equal to confirmed orders, the
catalog equal to inventory, one notification per confirmed order, empty outboxes, and no
event dead-lettered (an outage may delay events, never park them).
Results: [docs/evidence/chaos-drills-local.md](docs/evidence/chaos-drills-local.md).

| Failure | What the system does meanwhile | How it recovers | Script |
| --- | --- | --- | --- |
| Redpanda down | Purchases continue; events wait in the outboxes (about 600 during a 20 s outage); consumers retry the connection | Relays drain in batches that grow to 5,000; consumers resume from committed offsets; the read model converges | `chaos_drills.py broker` |
| Redis frozen | Rate limits and the waiting room fail open (the concurrency limits still guard upstreams); every Redis call has a 50–300 ms deadline, so the catalog serves from memory or Postgres; the payment mock pauses | Payments are created on retry, atomically and idempotently by order id | `chaos_drills.py redis` |
| Postgres down | Reserve and checkout answer 503 with Retry-After within milliseconds; the catalog serves cached pages; relays and sweepers retry; consumers recognise "database unavailable" errors and retry them (backoff capped at 5 s) without committing past them, instead of dead-lettering events | Connection pools reconnect; nothing committed is lost, nothing uncommitted half-applies, no event needs a manual replay | `chaos_drills.py postgres` |
| Payment provider down | Orders are created; payment creation is retried every 2 s; the payment window bounds the wait | Payments created on retry; a timed-out order first asks the provider, then is compensated | `chaos_drills.py payments` |
| Inventory down | The catalog is unaffected (it never calls inventory); reserve fails fast with 503 | Gateway resumes forwarding | `chaos_inventory_down.py` |
| A consumer is killed mid-batch | Its partitions stay assigned to the dead member until its session times out (10 s, down from the client default of 45 s); uncommitted records are then redelivered to the replacement | Idempotent handlers make the repeats no-ops; the read model converged 4.6 s after the restart (39 s with the old default) | `chaos_kill_consumer.py` |
| Webhooks lost, duplicated, late or out of order | Provider retries with backoff; inbox dedupe; compare-and-set transitions | Timeouts reconcile with the provider before cancelling; a success after cancel is refunded | `conformance.py --slow` |
| A process crashes mid-checkout | The idempotency row (with the order id) was written first | Recovery loop resumes the key with the same order id | design, `checkout/loops.go` |
| Clocks differ between hosts | Tokens accept 60 s of skew; rate-limit buckets use Redis's clock; webhooks allow ±300 s | Nothing to recover | `auth_test.go` |
| A transaction hangs holding a lock | `statement_timeout` 15 s and `idle_in_transaction_session_timeout` 30 s on every service connection; reserve has a 2 s deadline | Postgres aborts it; the caller gets a retryable error | compose DSNs |

## 13. Large data

| Pressure | What happens | Why it holds |
| --- | --- | --- |
| Expiry storm (a whole sale's reservations share one TTL) | The sweeper expires 2,000 per transaction, grouped by product: one stock update per product per batch, rows locked in sorted order | 4,500 simultaneous expiries cost at most 3 writes per product (`TestExpiryStorm…`) |
| Outbox backlog of millions of rows | Batches double from 500 up to 5,000 while full; the backlog gauge reads one index entry instead of `count(*)` per batch | Draining stays linear |
| Tables that only grow | Retention per table (published outbox 24 h, processed events 7 d, idempotency keys 24 h, finished reservations 30 d, …) in 5,000-row transactions | Never a long lock or a giant delete (`TestRunOnce…`) |
| A hot store page invalidated hundreds of times a second | Pages go stale instead of disappearing; one background refresh per page at most every 200 ms; concurrent misses share one load | Database reads per page stay bounded however fast the store changes (3× fewer in the smoke test) |
| Large catalogs | Keyset pagination (`limit` up to 2,000, `cursor`) | Constant cost per page |
| Re-seeding a product with many open reservations | The stock epoch makes old reservations harmless at once; marking them voided runs afterwards in batches | The seed stays fast |
| Seeding the whole festival (10,000 stock rows) | One `INSERT ... SELECT` writes the stock and the 10,000 events; the relay and the projector move the burst in batches | One round trip instead of 10,000 |
| Replaying a large topic | The projector writes only the newest snapshot per product per batch | Replay time grows with products, not events |
| Oversized or hostile requests | Body limits (4–64 KiB), eval users capped at 20,000, keyset limits, rate limits | Bounded work per request |
| Memory on a small server | Per-container caps, `GOMEMLIMIT` below them, Redis `volatile-lru`, sampled access logs | One service cannot starve the others |

## 14. Design principles (SOLID, applied where they pay)

Interfaces exist where there are two real implementations, or where a test needs a fake to
check a rule quickly. Elsewhere the code uses concrete types: inventory's conditional
`UPDATE` *is* its business rule, so it is tested against real Postgres rather than hidden
behind an interface a mock would make meaningless.

| Principle | Where it shows | Why it matters here |
| --- | --- | --- |
| **Single responsibility** | Checkout is split by reason to change: `decide.go` holds the saga's rules (a pure function), `store.go` the SQL and transactions, `service.go` the orchestration (idempotency, calls, metrics), `http.go` the HTTP shape, `clients.go` the remote calls. The notification `Worker` decides what to send and guarantees at-most-once; a `Sender` only delivers. The edge serves pages and failure pages; the gateway authenticates and limits; services own the business. In the pages, `api.js` moves bytes, `failures.js` holds the words, `ui.js` renders, `shop.js` runs the flow. | A change to the SQL cannot change a rule by accident, and a rule change is a one-line diff with its own test. |
| **Open/closed** | A new payment provider is a new `PaymentProvider` (`checkout/ports.go`); a new channel is a new `Sender`, and chaos is added by wrapping one (`FlakySender`, a decorator) without touching the worker (`notification/sender.go`); a new copilot engine is a new `Explainer` (`ops/copilot.go`); gateway protections compose per route (`public`, `customer`, `gate`); the Kafka consumer takes its behaviour as strategies (`Handler`, `BatchHandler`, `Transient`, `ReplayUntil`). | Extending is adding a type and one line of wiring; the tested code stays as it is. |
| **Liskov substitution** | The in-memory store the saga tests use and the Postgres store run the same steps with the same results (`checkout/saga_test.go` against `checkout/store_test.go`). Every `Sender` keeps one contract: nil means on its way, an error means try again (`TestSendersShareOneContract`). The rule-based `Explainer` never fails, so it can always end the chain. | A fake that behaved differently would make the fast tests lie; this keeps them honest. |
| **Interface segregation** | Checkout's persistence is four role interfaces (`idempotencyKeys`, `orders`, `orderScans`, `timelineSource`) composed into `OrderStore`; `Inventory` has two methods and `PaymentProvider` four. Each is declared by the code that uses it, in the consumer's package. | A test or a new implementation needs only what its caller calls. |
| **Dependency inversion** | `checkout.NewService(store OrderStore, inv Inventory, pay PaymentProvider, cfg)`, `notification.NewWorker(pool, sender)`, `ops.Copilot{Explainers: …}`. The concrete pieces are chosen once, in each `cmd/<service>/main.go`. | The saga's rules run in milliseconds without a database or network (14 tests), while two Postgres tests prove the real store behaves the same. |

## 15. What a person sees when something fails

A failure is answered twice over: a page for a person, and the API's JSON shape for a program.
The status code is kept either way, so monitors and graders see the truth.

| Layer | Failure | A person sees | A program gets |
| --- | --- | --- | --- |
| Edge (Caddy) | A page that does not exist | A 404 page with links home, to the shop and to the API | `404 {"error":"NOT_FOUND"}` |
| Edge | Gateway or Grafana restarting | Usually nothing: a refused connection is retried for up to 5 s (`lb_try_duration`), safe even for a POST because it never reached the upstream. Past that, "It's us, not you", with the broken hop highlighted, retrying by itself | `503 {"error":"UNAVAILABLE","error_id":…}` with `Retry-After: 5` |
| Gateway / services | A route or method that does not exist | (API only) | `404 NOT_FOUND` or `405 METHOD_NOT_ALLOWED` with `Allow` (`httpx.JSONFallback`) |
| Shop page | Every API error code | Its own message from the failure catalog (`assets/js/failures.js`): plain words, what happens next, then the technical detail | The JSON it came from |
| Shop page | No connection, or no answer in 10 s | "You're offline" (waits for the `online` event) or "taking too long", then a retry with the same idempotency key | — |
| Beyond us | The machine or the tunnel is down | Cloudflare's own error page (a free quick tunnel cannot customise it); the portfolio page falls back to recorded data | Cloudflare's 5xx |

Retries are designed not to become the next outage. Pages honour `Retry-After`, back off
exponentially (error page: 5 s doubling to 60 s; shop: 1 s doubling to 30 s), add ±20–25%
jitter so thousands of open tabs do not retry in step when the system comes back, pause while
the tab is hidden, and give up after a bounded number of tries. Every write carries an
idempotency key made once per intent and reused on each retry, so a retry can never buy
twice. Countdowns use the server's clock (from the `Date` header), so a phone with a wrong
clock still shows the right time left on its hold.

## 16. One link, one app

Everything a person can open is one page (`deploy/caddy/site/app.html`) with six views: home,
shop, copilot, dashboard, API reference and event catalogue. Caddy answers `/`, `/shop`, `/ops`,
`/dashboard`, `/docs` and `/events` with that page, so any address can be opened, bookmarked or
refreshed directly, and the router (`assets/js/app.js`) shows the matching view.

| Concern | Choice | Why |
| --- | --- | --- |
| Moving between views | History API (`pushState`, `popstate`), real paths, no hash routing | Back and Forward walk the person's own path; every view has a shareable address |
| Scroll | `history.scrollRestoration = 'manual'`; each history entry stores its scroll, each view remembers its own | Back lands where you were; the tab bar behaves like an app's tabs, and tapping the current tab goes to the top |
| Inputs and choices | Views are hidden, never destroyed; the shop session and call log in `sessionStorage`; marked fields (`data-persist`) in `localStorage` | Nothing to re-enter after visiting another view or refreshing; the session (tokens) dies with the tab |
| Dashboard and API reference | Same-origin iframes of Grafana (kiosk) and Redoc; their address is saved, so the time range survives a refresh | One link for everything; Grafana and `/reference` send `X-Frame-Options: SAMEORIGIN` and `frame-ancestors 'self'`, so no other site can frame them |
| Cost of a hidden dashboard | Unloaded after 60 s out of sight, reopened at the same address | A hidden Grafana still queries Prometheus every 5 s per open tab |
| Loading | Each view's script is fetched in the background after the first view is ready; a view that fails to load says so and retries | First clicks are instant; a dropped connection is a message, not a dead button |
| Motion | Short entrance and hover motion, a moving diagram; all of it off for `prefers-reduced-motion` | Feedback without making anyone wait |

Client addresses behind the tunnel: the tunnel reaches Caddy from a private address, so Caddy
trusts private peers (`trusted_proxies static private_ranges`) to name the client in
`Cf-Connecting-Ip`, and sets `X-Forwarded-For` to that address for the gateway. Per-IP limits
therefore apply per visitor. A request from the internet cannot choose its address: Cloudflare
overwrites `Cf-Connecting-Ip`, and a public peer is never trusted.
