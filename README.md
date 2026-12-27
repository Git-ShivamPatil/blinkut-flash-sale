# Blinkut Flash Sale

A festival-spike backend for 500 dark stores: **zero-oversell inventory**, a **checkout saga**
with signed payment webhooks, a **CQRS catalog** fed by events, and **spike protection**, with
correlated logs, RED metrics and an **AI ops copilot**.

- **Live link:** https://blinkut.tail6e66ba.ts.net (permanent: Tailscale Funnel; also reachable at
  https://albany-involving-bolt-dating.trycloudflare.com): one app with every part
  of the project inside it: the landing page with live numbers, a **shopper storefront at `/shop`**
  that walks a real purchase and every edge case, the copilot at `/ops`, the live dashboard at
  `/dashboard`, the API reference at `/docs` and the event catalogue at `/events`. Nothing opens a
  new tab, Back and Forward retrace your steps, and what you typed or chose is still there when you
  return. It runs the full Compose stack on the author's machine (free hosting without a card was
  not available), published by Tailscale Funnel at a fixed address and by a Cloudflare tunnel;
  `scripts/mac-autostart.sh` makes the stack and the Funnel come back by themselves after a
  restart. See "Deploy" for the server path.
- **Design:** [ARCHITECTURE.md](ARCHITECTURE.md) · **API:** [docs/api/openapi.yaml](docs/api/openapi.yaml) ·
  **Events:** [docs/events/asyncapi.yaml](docs/events/asyncapi.yaml)

## Feature status

| ID | Requirement | Status | Where |
| --- | --- | --- | --- |
| M1 | OpenAPI and event schemas; client and service-to-service auth | Done | `docs/`, `internal/platform/auth` |
| M2 | Reserve, confirm, release with TTL; zero oversell under concurrency | Done | `internal/inventory` |
| M3 | Saga with delayed, signed, failing webhooks; compensation; idempotent everywhere | Done | `internal/checkout`, `internal/paymentmock` |
| M4 | Outbox, idempotent consumers, per-product ordering, read model within seconds, replay | Done | `internal/platform/outbox`, `internal/catalog` |
| M5 | Rate limits, waiting room, backpressure, cache invalidation, catalog up when inventory is slow | Done | `internal/gateway`, `internal/catalog` |
| M6 | k6 load test with RPS, p95, error rate and oversell count | Done; run through the live link (see Evidence) | `loadtest/` |
| M7 | Correlated JSON logs, RED metrics, dashboard, AI ops copilot and MCP server | Done | `internal/ops`, `deploy/grafana` |
| G1 | Chaos test: kill consumers mid-flow, show recovery | Done | `scripts/chaos_kill_consumer.py` |
| G2 | Dead-letter queue with a replay tool | Done | `internal/platform/kafka`, `cmd/dlq-replay` |
| B1 | Fulfil from the nearest store with stock | Done | `POST /api/cart/reserve-nearest` |
| B2 | Restock suggestions from sales velocity | Done | `GET /api/stores/{id}/restock-suggestions` |
| B3 | Kubernetes / Helm | Chart written and validated (helm lint, kubeconform); the live link runs Compose | `deploy/helm/blinkut` |

## Run it locally

Requirements: Docker with Compose v2 (the stack needs about 6 GB of RAM).

```bash
cp .env.example .env          # then replace every CHANGE_ME value
docker compose up -d --build
open http://localhost:8000    # landing page, links to docs, dashboard and copilot
```

| URL | What |
| --- | --- |
| `http://localhost:8000/` | The app: landing page and the way to everything else |
| `http://localhost:8000/shop` | Shopper storefront on the live API, with every failure on purpose |
| `http://localhost:8000/ops` | AI ops copilot |
| `http://localhost:8000/dashboard` | Live dashboard inside the app (Grafana at `/grafana/`, anonymous, read-only) |
| `http://localhost:8000/docs` | API reference inside the app (Redoc at `/reference`, spec at `/openapi.yaml`) |
| `http://localhost:8000/events` | Event catalogue (AsyncAPI at `/asyncapi.yaml`) |
| `POST http://localhost:8000/api/ops/mcp` | MCP server (streamable HTTP) |
| `GET http://localhost:8000/api/public/stats` | Live summary for public pages: rates, p95s, read-model lag, and a stock audit (0 oversold) |
| `GET http://localhost:8000/api/orders/{id}/timeline` | One order's story across services (owner's token), with its correlation id |

## Test logins

There are no fixed passwords. `POST /api/eval/setup` (enabled by `EVAL_MODE=true`, which the
live deployment has on) seeds stock and returns test users with bearer tokens:

```bash
BASE=http://localhost:8000
curl -s -X POST $BASE/api/eval/setup -H 'Content-Type: application/json' \
  -d '{"store_id":"store-001","product_id":"sku-001","stock":100,"users":3}'
# {"users":[{"id":"u_...","token":"eyJ..."}, ...], "stock_epoch":1, ...}
```

Use a token as `Authorization: Bearer <token>`. Admin endpoints (`/api/admin/*`) need the
`ADMIN_TOKEN` from `.env`.

## The contract in four calls

```bash
TOKEN=<users[0].token>
# Reserve: 201 {reservation_id}, 409 when sold out, 429 + Retry-After when shedding load
curl -s -X POST $BASE/api/cart/reserve -H "Authorization: Bearer $TOKEN" \
  -H 'Content-Type: application/json' -d '{"store_id":"store-001","product_id":"sku-001","qty":1}'
# Checkout: 201 {id, status: PENDING_PAYMENT, payment_id}; the same key replays the same order
curl -s -X POST $BASE/api/checkout -H "Authorization: Bearer $TOKEN" -H 'Idempotency-Key: k1' \
  -H 'Content-Type: application/json' -d '{"reservation_id":"<id>"}'
# The mock provider pays by signed webhook within ~1.5 s
curl -s $BASE/api/orders/<order id> -H "Authorization: Bearer $TOKEN"   # status: CONFIRMED
# Catalog read model
curl -s $BASE/api/stores/store-001/products
```

A grader can also sign its own webhook with the shared secret `whsec_aiopen_r2_test`:
`X-Signature: t=<unix>,v1=<hex HMAC-SHA256(secret, "<t>.<raw body>")>` with a body such as
`{"order_id":"<id>","status":"succeeded"}`. Other common provider shapes are accepted too (see
the OpenAPI description of `/api/payments/webhook`).

For demos, `X-Mock-Payment` on checkout asks the mock for an outcome: `succeed`, `fail`,
`timeout`, `late` (success after the window, which gets refunded), `duplicate`, `drop` or
`random`.

## Tests

| What | Command | Covers |
| --- | --- | --- |
| Unit + integration (real Postgres) | `TEST_PG_ADMIN_URL=postgres://postgres:<pw>@localhost:5432/postgres go test -race ./...` | 20 rounds of 2,000 concurrent reserves on 100 units (no oversell, no undersell), TTL, holds, epochs, idempotency, webhook signatures, time parsing |
| Conformance (black box, grader-style) | `python3 scripts/conformance.py --base $BASE --admin-token $ADMIN_TOKEN [--slow]` | 67 checks (71 with `--slow`): the contract, saga outcomes, a 300-user hammer, idempotency race, catalog freshness, replay; trust boundary (forged identity headers, internal paths) and 429 + Retry-After; the order timeline, public stats and CORS; failure answers (a page for browsers, JSON for programs, 404/405 shapes, idempotent nearest-store reserve); `--slow` adds timeout and late-success refund |
| Chaos (G1) | `python3 scripts/chaos_kill_consumer.py --base $BASE` | SIGKILLs the catalog projector and the notification worker during 300 purchases |
| Chaos (M5) | `python3 scripts/chaos_inventory_down.py --base $BASE` | Stops inventory: catalog keeps answering from the read model; reserve fails fast with 503 + Retry-After; recovery |
| Failure drills | `python3 scripts/chaos_drills.py --base $BASE all` | Kafka outage, Redis freeze, Postgres restart, payment provider outage during live purchases; 7 invariants checked after each, including "no event dead-lettered" |
| Load (M6) | `k6 run -e BASE_URL=$BASE [-e PROFILE=smoke] loadtest/flash-sale.js` | Browse + buy at up to 3,000 req/s, then a stock audit; fails unless oversell is 0 |
| Festival scale | `k6 run -e BASE_URL=$BASE -e ADMIN_TOKEN=$ADMIN_TOKEN loadtest/festival.js` | The brief's own scenario: 500 stores × 20 products, 50,000 units seeded at once, bought until sold out, then the whole festival audited in one query |
| DLQ replay (G2) | `go run ./cmd/dlq-replay -topic order.events.v1.dlq -list` | List, then `-group <consumer>` to replay |

CI runs the Go tests, the contract linters, and the full stack with the conformance and chaos
suites on every push (`.github/workflows/ci.yml`).

## Evidence

- Failure drills: [docs/evidence/chaos-drills-local.md](docs/evidence/chaos-drills-local.md)
- Festival-scale run: [docs/evidence/festival-local.md](docs/evidence/festival-local.md)
- Load test through the live link (k6 smoke profile, 26 Dec 23:05 IST, after the SOLID refactor;
  k6 on the same machine, so every request crossed Cloudflare and back): 12,940 requests at 145/s,
  **0 errors, oversell 0**, 1,775 reservations and 1,775 checkouts. Client-side p95 was 193 ms,
  almost all of it the tunnel round trip; server-side p95 at the gateway over the same run was
  reserve 2.5 ms, checkout 8.0 ms, catalog 1.0 ms (Prometheus). Only the browse threshold
  (p95 < 150 ms, set for a direct connection) was crossed. An earlier run the same evening
  (12,695 requests, 0 errors, oversell 0) saw a 1.2 s client p95 from a slower tunnel route.
- Conformance through the live link: 65/65 (27 Dec 22:28 IST, after the one-page app and the client-address change; 67/67 on 26 Dec after the failure-page and SOLID changes).
- Failure drills after the checkout refactor: 28/28 (Kafka, Redis, Postgres and the payment
  provider each knocked out during live purchases).

Failure modes and large-data handling are explained in ARCHITECTURE.md sections 12 and 13.

## Configuration

Every setting is in [.env.example](.env.example) with a comment. Secrets live only in `.env`
(git-ignored).

## Deploy

On a fresh Ubuntu server: copy the repository, then `sudo ./deploy/vm/bootstrap.sh`. It
installs Docker from Docker's apt repository, adds swap and firewall rules, writes `.env` with
random secrets and an HTTPS host on `<ip>.sslip.io`, and starts the stack.

## Repository layout

```
cmd/                 one main per service, plus dlq-replay
internal/platform/   shared: auth, config, logs, HTTP, Postgres, outbox, Kafka consumer, webhook signing
internal/<service>/  inventory, checkout, catalog, gateway, paymentmock, notification, ops
docs/                OpenAPI and AsyncAPI
deploy/              Caddy, Postgres init, Redpanda topics, Prometheus, Loki, Alloy, Grafana, VM bootstrap
deploy/caddy/site/   the one-page app the edge serves (app.html: every view; assets/js/app.js: the router),
                     the error page, shared JS and CSS
loadtest/            k6 script
scripts/             conformance and chaos suites, dashboard generator
```

## AI usage log

AI tools are allowed in this contest. This log records where AI helped, what was checked by
hand or by tests, and what was decided without AI.

| Date (IST) | Tool | Used for | How it was checked |
| --- | --- | --- | --- |
| 22 Dec | Claude Code | Turning the brief into a requirements checklist, test plan and day plan | Read against the brief line by line |
| 22 Dec | Claude Code | First draft of the Compose stack | Ran it locally; every service healthy, topics and per-service databases created |
| 22 Dec | Claude Code | OpenAPI contract and AsyncAPI event schemas | Redocly lint, AsyncAPI CLI validate; paths and fields compared with the brief's test hooks |
| 22 Dec | Claude Code | Inventory service and its concurrency tests | `go test -race`: 20 × 2,000 concurrent reserves, no oversell or undersell; the conditional-update design and CHECK constraints reviewed by hand |
| 22 Dec | Claude Code | Gateway (auth, limits, waiting room, adaptive limiter) | End-to-end curl checks (401, 409, 429, forged headers ignored, internal paths blocked) |
| 22 Dec | Claude Code | Checkout saga, payment mock, webhook verification | Signature tests against the brief's exact recipe; conformance suite (duplicates, stale and bad signatures, declines, drops, timeouts) |
| 22 Dec | Claude Code | Catalog read model, notification worker, DLQ tool, chaos script | Conformance (freshness, ETag, replay), chaos run (exactly-once notifications, read model = inventory) |
| 22 Dec | Claude Code | Ops copilot, MCP server, game day; Grafana dashboard | Staged a game day and checked the copilot's explanation against the metrics and logs |
| 22 Dec | Claude Code | k6 script and load tuning (log sampling, local per-IP limits, batched projection) | Smoke and full runs; oversell 0 in every run |
| 22 Dec | Claude Code | Large-data hardening (backlog draining, batched retention, expiry storms, catalog stale-while-revalidate, pagination) | Tests: 4,500 simultaneous expiries, 12,345-row retention; smoke run showed 3× fewer catalog database reads |
| 22 Dec | Claude Code | Failure drills and the fixes they forced (Redis deadlines, atomic payment creation, waiting-room cold start, unique bulk event ids) | Each bug reproduced first, then fixed and re-run: drills 24/24 checks, festival audit 0 oversold |
| 22 Dec | Claude Code | Endpoints for the portfolio project page: CORS for its origins, a cached public stats summary with a live stock audit, the order timeline across services | Conformance: timeline steps in order and owner-only, stats audit 0 oversold, CORS allowed and refused (56/56); unit tests for CORS |
| 22 Dec | Claude Code | Consumer robustness: 10 s group session timeout; database outages retried instead of dead-lettered | Measured before and after: crashed-consumer recovery 39.1 s → 4.6 s; a 20 s Postgres outage dead-lettered 4 events → 0; drills 28/28 with a new no-dead-letter check |
| 26 Dec | Claude Code | Serving the live link from the Mac through a Cloudflare tunnel; conformance's header lookup made case-insensitive (Cloudflare lower-cases header names) | Conformance and the k6 smoke run through the public link; README numbers from those runs |
| 26 Dec | Claude Code | A page for every failure (Caddy `handle_errors`: a page for browsers, the JSON shape for programs, 5 s ride-through of restarts) and JSON 404/405 for unknown routes in every service | 11 new conformance checks; the "it's us" page tested by breaking the upstream in a second Caddy and watching it recover on its own |
| 26 Dec | Claude Code | Shopper storefront at `/shop` and the landing page (plain words first, then technical; diagrams) | Clicked through in a browser on the live link: purchase, decline, double-click (one order), sold out → nearest store, 30-shopper race (0 oversold), broken session, phone width |
| 26 Dec | Claude Code | Bugs the UI work exposed: reserve-nearest was not idempotent (a retry could hold stock at a second store); the catalog-lag p95 counted a rebuild's old events as lag (60 s shown, ~20 ms real) | Each reproduced first; new tests (`TestReserveNearestRetryWithSameKeyHoldsOnce`, `TestEventAgeIgnoresReplayedHistory`) and a conformance check |
| 26 Dec | Claude Code | SOLID refactor: checkout's rules as a pure function, the saga on three interfaces with the SQL in the store; pluggable notification senders and copilot engines | 14 fake-based saga tests and 2 Postgres tests running the same steps on the real store; drills 28/28 and conformance 67/67 afterwards |
| 27 Dec | Claude Code | One-page app: every view in one shell with History API routing, per-view scroll memory, inputs kept across views and refreshes, the dashboard and API reference embedded (framed only by this site), logos and motion | In the browser on the live link: Back/Forward through 9 steps landed on the right view and scroll position each time; the quantity, call log, copilot question and answer and the dashboard's time range survived a refresh; a purchase still confirmed; phone width |
| 27 Dec | Claude Code | Real client addresses behind the tunnel: Caddy trusts private peers for `Cf-Connecting-Ip`, so per-IP limits apply per visitor instead of to all visitors at once | Through the tunnel the gateway saw the visitor's public address (before: one private address for everyone); a forged `X-Forwarded-For` from the internet was ignored |
| 27 Dec | Claude Code | A permanent live link: Tailscale Funnel (userspace, no root) at https://blinkut.tail6e66ba.ts.net, plus LaunchAgents so Colima and the Funnel come back after a restart (`scripts/mac-autostart.sh`, `deploy/mac/`) | From outside: every view 200, the 404 page, CSP headers, and a full purchase to CONFIRMED through the new link; the Funnel came back on the same address after tailscaled was restarted under launchd |
| 27 Dec | Claude Code | Copilot: "anything wrong in the last 30 minutes?" looked at only 5 minutes in the middle of that span; it now examines the whole span (capped at 24 h) | Found by asking the question on the live link; `TestResolveFocusCoversTheWholeSpan`; the live answer now covers 21:54 to 22:24 |
| 27 Dec | Claude Code | The live link went down when the Mac slept (Cloudflare deletes an idle quick tunnel); sleep disabled with `pmset`, tunnel restarted | The new link checked from outside; conformance's rate-limit check now reports when a slow link cannot reach the limit instead of failing |
