# Failure drills

Run 2026-12-22 10:28 IST against `http://localhost:8000`.

## Redpanda stopped for 20 s

515 orders placed during the drill. Responses seen: `{'checkout 201': 515, 'reserve 201': 515}`.
During the outage: `{'outbox backlog during outage': {'inventory': '302', 'checkout': '302'}, 'catalog status during outage': 200}`.

| Check | Result | Detail |
| --- | --- | --- |
| nothing oversold, counters match reservations | PASS | total=5000 sold=515 reserved=0 available=4485 |
| every order reached a final state | PASS | by status {'CONFIRMED': '515'} |
| confirmed orders = units sold in inventory | PASS | confirmed=515 sold=515 |
| catalog read model equals inventory | PASS | catalog sold=515 available=4485 |
| one notification per confirmed order | PASS | sent=515 duplicates=0 |
| outboxes fully drained | PASS | unpublished {'inventory': 0, 'checkout': 0} |

## Redis frozen for 15 s

446 orders placed during the drill. Responses seen: `{'checkout 201': 446, 'reserve 201': 446}`.
During the outage: `{'outbox backlog during outage': {'inventory': '1', 'checkout': '0'}, 'catalog status during outage': 200}`.

| Check | Result | Detail |
| --- | --- | --- |
| nothing oversold, counters match reservations | PASS | total=5000 sold=446 reserved=0 available=4554 |
| every order reached a final state | PASS | by status {'CONFIRMED': '446'} |
| confirmed orders = units sold in inventory | PASS | confirmed=446 sold=446 |
| catalog read model equals inventory | PASS | catalog sold=446 available=4554 |
| one notification per confirmed order | PASS | sent=446 duplicates=0 |
| outboxes fully drained | PASS | unpublished {'inventory': 0, 'checkout': 0} |

## Postgres restarted

342 orders placed during the drill. Responses seen: `{'checkout 201': 342, 'reserve 201': 342, 'reserve 503': 843}`.
During the outage: `{'outbox backlog during outage': {'inventory': '', 'checkout': ''}, 'catalog status during outage': 200}`.

| Check | Result | Detail |
| --- | --- | --- |
| nothing oversold, counters match reservations | PASS | total=5000 sold=342 reserved=0 available=4658 |
| every order reached a final state | PASS | by status {'CONFIRMED': '342'} |
| confirmed orders = units sold in inventory | PASS | confirmed=342 sold=342 |
| catalog read model equals inventory | PASS | catalog sold=342 available=4658 |
| one notification per confirmed order | PASS | sent=342 duplicates=0 |
| outboxes fully drained | PASS | unpublished {'inventory': 0, 'checkout': 0} |

## Payment provider stopped for 20 s

511 orders placed during the drill. Responses seen: `{'checkout 201': 511, 'reserve 201': 511}`.
During the outage: `{'outbox backlog during outage': {'inventory': '0', 'checkout': '0'}, 'catalog status during outage': 200}`.

| Check | Result | Detail |
| --- | --- | --- |
| nothing oversold, counters match reservations | PASS | total=5000 sold=511 reserved=0 available=4489 |
| every order reached a final state | PASS | by status {'CONFIRMED': '511'} |
| confirmed orders = units sold in inventory | PASS | confirmed=511 sold=511 |
| catalog read model equals inventory | PASS | catalog sold=511 available=4489 |
| one notification per confirmed order | PASS | sent=511 duplicates=0 |
| outboxes fully drained | PASS | unpublished {'inventory': 0, 'checkout': 0} |
