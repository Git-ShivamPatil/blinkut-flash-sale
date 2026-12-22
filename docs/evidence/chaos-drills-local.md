# Failure drills

Run 2026-12-22 10:03 IST against `http://localhost:8000`.

## Redpanda stopped for 20 s

512 orders placed during the drill. Responses seen: `{'checkout 201': 512, 'reserve 201': 512}`.
During the outage: `{'outbox backlog during outage': {'inventory': '299', 'checkout': '296'}, 'catalog status during outage': 200}`.

| Check | Result | Detail |
| --- | --- | --- |
| nothing oversold, counters match reservations | PASS | total=5000 sold=512 reserved=0 available=4488 |
| every order reached a final state | PASS | by status {'CONFIRMED': '512'} |
| confirmed orders = units sold in inventory | PASS | confirmed=512 sold=512 |
| catalog read model equals inventory | PASS | catalog sold=512 available=4488 |
| one notification per confirmed order | PASS | sent=512 duplicates=0 |
| outboxes fully drained | PASS | unpublished {'inventory': 0, 'checkout': 0} |

## Redis frozen for 15 s

464 orders placed during the drill. Responses seen: `{'checkout 201': 464, 'reserve 201': 464}`.
During the outage: `{'outbox backlog during outage': {'inventory': '0', 'checkout': '0'}, 'catalog status during outage': 504}`.

| Check | Result | Detail |
| --- | --- | --- |
| nothing oversold, counters match reservations | PASS | total=5000 sold=464 reserved=0 available=4536 |
| every order reached a final state | PASS | by status {'CONFIRMED': '464'} |
| confirmed orders = units sold in inventory | PASS | confirmed=464 sold=464 |
| catalog read model equals inventory | PASS | catalog sold=464 available=4536 |
| one notification per confirmed order | PASS | sent=464 duplicates=0 |
| outboxes fully drained | PASS | unpublished {'inventory': 0, 'checkout': 0} |

## Postgres restarted

353 orders placed during the drill. Responses seen: `{'checkout 201': 353, 'reserve 201': 353, 'reserve 429': 1, 'reserve 503': 887}`.
During the outage: `{'outbox backlog during outage': {'inventory': '', 'checkout': ''}, 'catalog status during outage': 200}`.

| Check | Result | Detail |
| --- | --- | --- |
| nothing oversold, counters match reservations | PASS | total=5000 sold=353 reserved=0 available=4647 |
| every order reached a final state | PASS | by status {'CONFIRMED': '353'} |
| confirmed orders = units sold in inventory | PASS | confirmed=353 sold=353 |
| catalog read model equals inventory | PASS | catalog sold=353 available=4647 |
| one notification per confirmed order | PASS | sent=353 duplicates=0 |
| outboxes fully drained | PASS | unpublished {'inventory': 0, 'checkout': 0} |

## Payment provider stopped for 20 s

509 orders placed during the drill. Responses seen: `{'checkout 201': 509, 'reserve 201': 509}`.
During the outage: `{'outbox backlog during outage': {'inventory': '0', 'checkout': '0'}, 'catalog status during outage': 200}`.

| Check | Result | Detail |
| --- | --- | --- |
| nothing oversold, counters match reservations | PASS | total=5000 sold=509 reserved=0 available=4491 |
| every order reached a final state | PASS | by status {'CONFIRMED': '509'} |
| confirmed orders = units sold in inventory | PASS | confirmed=509 sold=509 |
| catalog read model equals inventory | PASS | catalog sold=509 available=4491 |
| one notification per confirmed order | PASS | sent=509 duplicates=0 |
| outboxes fully drained | PASS | unpublished {'inventory': 0, 'checkout': 0} |
