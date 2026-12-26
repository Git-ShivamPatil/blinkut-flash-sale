# Failure drills

Run 2026-12-26 23:00 IST against `http://localhost:8000`.

## Redpanda stopped for 20 s

660 orders placed during the drill. Responses seen: `{'checkout 201': 660, 'reserve 201': 660}`.
During the outage: `{'outbox backlog during outage': {'inventory': '298', 'checkout': '300'}, 'catalog status during outage': 200}`.

| Check | Result | Detail |
| --- | --- | --- |
| nothing oversold, counters match reservations | PASS | total=5000 sold=660 reserved=0 available=4340 |
| every order reached a final state | PASS | by status {'CONFIRMED': '660'} |
| confirmed orders = units sold in inventory | PASS | confirmed=660 sold=660 |
| catalog read model equals inventory | PASS | catalog sold=660 available=4340 |
| one notification per confirmed order | PASS | sent=660 duplicates=0 |
| outboxes fully drained | PASS | unpublished {'inventory': 0, 'checkout': 0} |
| no event dead-lettered | PASS | dead letters before=6 after=6 |

## Redis frozen for 15 s

588 orders placed during the drill. Responses seen: `{'checkout 201': 588, 'reserve 201': 588}`.
During the outage: `{'outbox backlog during outage': {'inventory': '0', 'checkout': '0'}, 'catalog status during outage': 200}`.

| Check | Result | Detail |
| --- | --- | --- |
| nothing oversold, counters match reservations | PASS | total=5000 sold=588 reserved=0 available=4412 |
| every order reached a final state | PASS | by status {'CONFIRMED': '588'} |
| confirmed orders = units sold in inventory | PASS | confirmed=588 sold=588 |
| catalog read model equals inventory | PASS | catalog sold=588 available=4412 |
| one notification per confirmed order | PASS | sent=588 duplicates=0 |
| outboxes fully drained | PASS | unpublished {'inventory': 0, 'checkout': 0} |
| no event dead-lettered | PASS | dead letters before=6 after=6 |

## Postgres restarted

485 orders placed during the drill. Responses seen: `{'checkout 201': 485, 'reserve 201': 485, 'reserve 503': 834}`.
During the outage: `{'outbox backlog during outage': {'inventory': '', 'checkout': ''}, 'catalog status during outage': 200}`.

| Check | Result | Detail |
| --- | --- | --- |
| nothing oversold, counters match reservations | PASS | total=5000 sold=485 reserved=0 available=4515 |
| every order reached a final state | PASS | by status {'CONFIRMED': '485'} |
| confirmed orders = units sold in inventory | PASS | confirmed=485 sold=485 |
| catalog read model equals inventory | PASS | catalog sold=485 available=4515 |
| one notification per confirmed order | PASS | sent=485 duplicates=0 |
| outboxes fully drained | PASS | unpublished {'inventory': 0, 'checkout': 0} |
| no event dead-lettered | PASS | dead letters before=6 after=6 |

## Payment provider stopped for 20 s

637 orders placed during the drill. Responses seen: `{'checkout 201': 637, 'reserve 201': 637}`.
During the outage: `{'outbox backlog during outage': {'inventory': '0', 'checkout': '0'}, 'catalog status during outage': 200}`.

| Check | Result | Detail |
| --- | --- | --- |
| nothing oversold, counters match reservations | PASS | total=5000 sold=637 reserved=0 available=4363 |
| every order reached a final state | PASS | by status {'CONFIRMED': '637'} |
| confirmed orders = units sold in inventory | PASS | confirmed=637 sold=637 |
| catalog read model equals inventory | PASS | catalog sold=637 available=4363 |
| one notification per confirmed order | PASS | sent=637 duplicates=0 |
| outboxes fully drained | PASS | unpublished {'inventory': 0, 'checkout': 0} |
| no event dead-lettered | PASS | dead letters before=6 after=6 |
