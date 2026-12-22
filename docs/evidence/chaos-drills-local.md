# Failure drills

Run 2026-12-22 12:27 IST against `http://localhost:8000`.

## Redpanda stopped for 20 s

514 orders placed during the drill. Responses seen: `{'checkout 201': 514, 'reserve 201': 514}`.
During the outage: `{'outbox backlog during outage': {'inventory': '298', 'checkout': '301'}, 'catalog status during outage': 200}`.

| Check | Result | Detail |
| --- | --- | --- |
| nothing oversold, counters match reservations | PASS | total=5000 sold=514 reserved=0 available=4486 |
| every order reached a final state | PASS | by status {'CONFIRMED': '514'} |
| confirmed orders = units sold in inventory | PASS | confirmed=514 sold=514 |
| catalog read model equals inventory | PASS | catalog sold=514 available=4486 |
| one notification per confirmed order | PASS | sent=514 duplicates=0 |
| outboxes fully drained | PASS | unpublished {'inventory': 0, 'checkout': 0} |
| no event dead-lettered | PASS | dead letters before=6 after=6 |

## Redis frozen for 15 s

444 orders placed during the drill. Responses seen: `{'checkout 201': 444, 'reserve 201': 444}`.
During the outage: `{'outbox backlog during outage': {'inventory': '0', 'checkout': '0'}, 'catalog status during outage': 200}`.

| Check | Result | Detail |
| --- | --- | --- |
| nothing oversold, counters match reservations | PASS | total=5000 sold=444 reserved=0 available=4556 |
| every order reached a final state | PASS | by status {'CONFIRMED': '444'} |
| confirmed orders = units sold in inventory | PASS | confirmed=444 sold=444 |
| catalog read model equals inventory | PASS | catalog sold=444 available=4556 |
| one notification per confirmed order | PASS | sent=444 duplicates=0 |
| outboxes fully drained | PASS | unpublished {'inventory': 0, 'checkout': 0} |
| no event dead-lettered | PASS | dead letters before=6 after=6 |

## Postgres restarted

342 orders placed during the drill. Responses seen: `{'checkout 201': 342, 'reserve 201': 342, 'reserve 503': 833}`.
During the outage: `{'outbox backlog during outage': {'inventory': '', 'checkout': ''}, 'catalog status during outage': 200}`.

| Check | Result | Detail |
| --- | --- | --- |
| nothing oversold, counters match reservations | PASS | total=5000 sold=342 reserved=0 available=4658 |
| every order reached a final state | PASS | by status {'CONFIRMED': '342'} |
| confirmed orders = units sold in inventory | PASS | confirmed=342 sold=342 |
| catalog read model equals inventory | PASS | catalog sold=342 available=4658 |
| one notification per confirmed order | PASS | sent=342 duplicates=0 |
| outboxes fully drained | PASS | unpublished {'inventory': 0, 'checkout': 0} |
| no event dead-lettered | PASS | dead letters before=6 after=6 |

## Payment provider stopped for 20 s

498 orders placed during the drill. Responses seen: `{'checkout 201': 498, 'reserve 201': 498}`.
During the outage: `{'outbox backlog during outage': {'inventory': '0', 'checkout': '0'}, 'catalog status during outage': 200}`.

| Check | Result | Detail |
| --- | --- | --- |
| nothing oversold, counters match reservations | PASS | total=5000 sold=498 reserved=0 available=4502 |
| every order reached a final state | PASS | by status {'CONFIRMED': '498'} |
| confirmed orders = units sold in inventory | PASS | confirmed=498 sold=498 |
| catalog read model equals inventory | PASS | catalog sold=498 available=4502 |
| one notification per confirmed order | PASS | sent=498 duplicates=0 |
| outboxes fully drained | PASS | unpublished {'inventory': 0, 'checkout': 0} |
| no event dead-lettered | PASS | dead letters before=6 after=6 |
