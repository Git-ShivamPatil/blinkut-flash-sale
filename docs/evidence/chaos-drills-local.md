# Failure drills

Run 2026-12-22 11:49 IST against `http://localhost:8000`.

## Redpanda stopped for 20 s

500 orders placed during the drill. Responses seen: `{'checkout 201': 500, 'reserve 201': 500}`.
During the outage: `{'outbox backlog during outage': {'inventory': '292', 'checkout': '292'}, 'catalog status during outage': 200}`.

| Check | Result | Detail |
| --- | --- | --- |
| nothing oversold, counters match reservations | PASS | total=5000 sold=500 reserved=0 available=4500 |
| every order reached a final state | PASS | by status {'CONFIRMED': '500'} |
| confirmed orders = units sold in inventory | PASS | confirmed=500 sold=500 |
| catalog read model equals inventory | PASS | catalog sold=500 available=4500 |
| one notification per confirmed order | PASS | sent=500 duplicates=0 |
| outboxes fully drained | PASS | unpublished {'inventory': 0, 'checkout': 0} |
| no event dead-lettered | PASS | dead letters before=6 after=6 |

## Redis frozen for 15 s

436 orders placed during the drill. Responses seen: `{'checkout 201': 436, 'reserve 201': 436}`.
During the outage: `{'outbox backlog during outage': {'inventory': '0', 'checkout': '0'}, 'catalog status during outage': 200}`.

| Check | Result | Detail |
| --- | --- | --- |
| nothing oversold, counters match reservations | PASS | total=5000 sold=436 reserved=0 available=4564 |
| every order reached a final state | PASS | by status {'CONFIRMED': '436'} |
| confirmed orders = units sold in inventory | PASS | confirmed=436 sold=436 |
| catalog read model equals inventory | PASS | catalog sold=436 available=4564 |
| one notification per confirmed order | PASS | sent=436 duplicates=0 |
| outboxes fully drained | PASS | unpublished {'inventory': 0, 'checkout': 0} |
| no event dead-lettered | PASS | dead letters before=6 after=6 |

## Postgres restarted

337 orders placed during the drill. Responses seen: `{'checkout 201': 337, 'reserve 201': 337, 'reserve 503': 857}`.
During the outage: `{'outbox backlog during outage': {'inventory': '', 'checkout': ''}, 'catalog status during outage': 200}`.

| Check | Result | Detail |
| --- | --- | --- |
| nothing oversold, counters match reservations | PASS | total=5000 sold=337 reserved=0 available=4663 |
| every order reached a final state | PASS | by status {'CONFIRMED': '337'} |
| confirmed orders = units sold in inventory | PASS | confirmed=337 sold=337 |
| catalog read model equals inventory | PASS | catalog sold=337 available=4663 |
| one notification per confirmed order | PASS | sent=337 duplicates=0 |
| outboxes fully drained | PASS | unpublished {'inventory': 0, 'checkout': 0} |
| no event dead-lettered | PASS | dead letters before=6 after=6 |

## Payment provider stopped for 20 s

496 orders placed during the drill. Responses seen: `{'checkout 201': 496, 'reserve 201': 496}`.
During the outage: `{'outbox backlog during outage': {'inventory': '0', 'checkout': '0'}, 'catalog status during outage': 200}`.

| Check | Result | Detail |
| --- | --- | --- |
| nothing oversold, counters match reservations | PASS | total=5000 sold=496 reserved=0 available=4504 |
| every order reached a final state | PASS | by status {'CONFIRMED': '496'} |
| confirmed orders = units sold in inventory | PASS | confirmed=496 sold=496 |
| catalog read model equals inventory | PASS | catalog sold=496 available=4504 |
| one notification per confirmed order | PASS | sent=496 duplicates=0 |
| outboxes fully drained | PASS | unpublished {'inventory': 0, 'checkout': 0} |
| no event dead-lettered | PASS | dead letters before=6 after=6 |
