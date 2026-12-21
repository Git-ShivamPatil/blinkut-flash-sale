# Blinkut Flash Sale

Zero-oversell inventory, a checkout saga and a fast catalog for a festival flash sale:
500 dark stores, 20 hot products, 50,000 units dropped at 8 PM, and a spike of thousands of
requests per second.

> Status: in development (India AI Open, Round 2). This README is updated as each part lands.

## Live link

Not deployed yet.

## Feature status

| ID | Requirement | Status |
| --- | --- | --- |
| M1 | Services and contracts: OpenAPI, event schemas, client and service auth | Contracts written ([OpenAPI](docs/api/openapi.yaml), [AsyncAPI](docs/events/asyncapi.yaml)); services not built |
| M2 | Inventory: reserve, confirm, release with TTL; zero oversell under concurrency | Not started |
| M3 | Checkout saga with mock payment webhooks, compensation, idempotency | Not started |
| M4 | Outbox, idempotent consumers, per-product ordering, read model within seconds, replay | Topics created; services not built |
| M5 | Rate limiting, waiting room, backpressure, cache invalidation, catalog up when inventory is slow | Not started |
| M6 | Load test on the deployment: RPS, p95, error rate, oversell = 0 | Not started |
| M7 | Correlated JSON logs, RED metrics, dashboard, AI ops copilot / MCP server | Log and metric stack running; services not built |
| G1 | Chaos test: kill a consumer mid-flow and recover | Not started |
| G2 | Dead-letter queue with a replay tool | DLQ topics created; tool not built |
| B1 | Fulfil from the nearest store with stock | Not started |
| B2 | Restock suggestions from sales velocity | Not started |
| B3 | Kubernetes / Helm manifests | Not started |

## Run it locally

Requirements: Docker with Compose v2.

```bash
cp .env.example .env      # then replace every CHANGE_ME value
docker compose up -d
docker compose ps
```

Local ports (bound to 127.0.0.1 only): Postgres 5432, Redis 6379, Redpanda 19092,
Prometheus 9090, Grafana 3000.

## Configuration

Every setting is in [.env.example](.env.example) with a comment. Secrets never go in the repo.

## Test logins

`POST /api/eval/setup` (enabled with `EVAL_MODE=true`) seeds stock and returns users with
bearer tokens:

```bash
curl -s -X POST "$BASE/api/eval/setup" \
  -H 'Content-Type: application/json' \
  -d '{"store_id":"store-001","product_id":"sku-001","stock":100,"users":3}'
```

## API and events

- HTTP API: [docs/api/openapi.yaml](docs/api/openapi.yaml)
- Event schemas: [docs/events/asyncapi.yaml](docs/events/asyncapi.yaml)
- Design and trade-offs: [ARCHITECTURE.md](ARCHITECTURE.md)

## AI usage log

AI tools are allowed in this contest. This log records where AI helped, what was checked by
hand or by tests, and what was decided without AI.

| Date (IST) | Tool | Used for | How it was checked |
| --- | --- | --- | --- |
| 22 Dec | Claude Code | Turning the brief into a requirements checklist, test plan and day plan | Read against the brief line by line |
| 22 Dec | Claude Code | First draft of the Compose stack (Postgres, Redis, Redpanda, Prometheus, Loki, Alloy, Grafana) | Ran it locally; every service healthy, topics and per-service databases created |
| 22 Dec | Claude Code | First draft of the OpenAPI contract and AsyncAPI event schemas | Redocly lint (valid), AsyncAPI CLI validate (valid); paths and fields compared with the brief's test hooks |
