# Festival-scale runs (laptop)

The brief's scenario, end to end: 500 dark stores × 20 hot products × 5 units = **10,000 stock
rows, 50,000 units**, dropped at once, then bought by up to 450 purchases per second plus 600
catalog reads per second for 3 minutes (`loadtest/festival.js`). Machine: one MacBook running
k6 and the whole stack (15 containers in a 6-CPU Docker VM), so absolute throughput is bounded
by the laptop; the numbers that matter here are the correctness ones.

## Seeding

| Step | Result |
| --- | --- |
| Bulk seed (10,000 stock rows + 10,000 events, one `INSERT ... SELECT`) | 269 ms |
| Until the catalog read model showed all 10,000 rows (outbox → Redpanda → projector) | 1.3 s |

## Run 1

| Metric | Value |
| --- | --- |
| Requests | 243,692 (1,140/s average) |
| Error rate (5xx and unexpected 4xx) | 0.00% |
| p95 latency, all requests | 197 ms |
| Reservations granted / checkouts created | 49,707 / 49,707 (about 10% of payments declined on purpose, so their units were resold) |
| Units sold | 44,740 of 50,000 (89.5%); 6,581 of 10,000 stock rows sold out |
| Answers "sold out" (409) | 26,258 |
| **Units oversold** | **0** |
| **Stock rows whose counters disagree with their reservations** | **0** |
| Catalog read model vs inventory | Identical (sold 44,740, available 5,260) |
| Read-model lag, p95 | 94 ms |

Run 1 also exposed a bug: 9,790 requests were queued by the waiting room although no product
was busy. A brand-new room started with no admission credit, so its first visitor always
waited one second, and the festival has 10,000 rooms. Fixed (a new room starts with a full
burst) and covered by `TestWaitingRoomColdStartAndOrder`.

## Run 2 (after the waiting-room fix)

| Metric | Value |
| --- | --- |
| Requests | 230,707 |
| **Units oversold** | **0** |
| **Mismatched stock rows** | **0** |
| Gateway status codes | 200, 201, 409, 429 only: no 5xx |

With the waiting room no longer spreading first visits, all purchases reached inventory at
once and the laptop saturated: inventory p95 rose to 0.9 s, the adaptive limiter shed about
10,000 requests with 429 and Retry-After, and the laptop's Docker port forwarding reset 258
client connections (seen only by k6; the gateway never saw those requests). Correctness held
throughout. Throughput numbers for the brief come from the live server, where k6 runs on
another machine.
