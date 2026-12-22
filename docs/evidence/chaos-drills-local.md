# Failure drills

Run 2026-12-22 12:39 IST against `http://localhost:8000`.

## Redpanda stopped for 20 s

638 orders placed during the drill. Responses seen: `{'checkout 201': 638, 'reserve 201': 638}`.
During the outage: `{'outbox backlog during outage': {'inventory': '288', 'checkout': '293'}, 'catalog status during outage': 200}`.

| Check | Result | Detail |
| --- | --- | --- |
| nothing oversold, counters match reservations | PASS | total=5000 sold=638 reserved=0 available=4362 |
| every order reached a final state | PASS | by status {'CONFIRMED': '638'} |
| confirmed orders = units sold in inventory | PASS | confirmed=638 sold=638 |
| catalog read model equals inventory | PASS | catalog sold=638 available=4362 |
| one notification per confirmed order | PASS | sent=638 duplicates=0 |
| outboxes fully drained | PASS | unpublished {'inventory': 0, 'checkout': 0} |
| no event dead-lettered | PASS | dead letters before=6 after=6 |

## Redis frozen for 15 s

574 orders placed during the drill. Responses seen: `{'checkout 201': 574, 'reserve 201': 574}`.
During the outage: `{'outbox backlog during outage': {'inventory': '0', 'checkout': '0'}, 'catalog status during outage': 200}`.

| Check | Result | Detail |
| --- | --- | --- |
| nothing oversold, counters match reservations | PASS | total=5000 sold=574 reserved=0 available=4426 |
| every order reached a final state | PASS | by status {'CONFIRMED': '574'} |
| confirmed orders = units sold in inventory | PASS | confirmed=574 sold=574 |
| catalog read model equals inventory | PASS | catalog sold=574 available=4426 |
| one notification per confirmed order | PASS | sent=574 duplicates=0 |
| outboxes fully drained | PASS | unpublished {'inventory': 0, 'checkout': 0} |
| no event dead-lettered | PASS | dead letters before=6 after=6 |

## Postgres restarted

474 orders placed during the drill. Responses seen: `{'checkout 201': 474, 'reserve 201': 474, 'reserve 503': 827}`.
During the outage: `{'outbox backlog during outage': {'inventory': '', 'checkout': ''}, 'catalog status during outage': 200}`.

| Check | Result | Detail |
| --- | --- | --- |
| nothing oversold, counters match reservations | PASS | total=5000 sold=474 reserved=0 available=4526 |
| every order reached a final state | PASS | by status {'CONFIRMED': '474'} |
| confirmed orders = units sold in inventory | PASS | confirmed=474 sold=474 |
| catalog read model equals inventory | PASS | catalog sold=474 available=4526 |
| one notification per confirmed order | PASS | sent=474 duplicates=0 |
| outboxes fully drained | PASS | unpublished {'inventory': 0, 'checkout': 0} |
| no event dead-lettered | PASS | dead letters before=6 after=6 |

## Payment provider stopped for 20 s

634 orders placed during the drill. Responses seen: `{'checkout 201': 634, 'reserve 201': 634}`.
During the outage: `{'outbox backlog during outage': {'inventory': '0', 'checkout': '0'}, 'catalog status during outage': 200}`.

| Check | Result | Detail |
| --- | --- | --- |
| nothing oversold, counters match reservations | PASS | total=5000 sold=634 reserved=0 available=4366 |
| every order reached a final state | PASS | by status {'CONFIRMED': '634'} |
| confirmed orders = units sold in inventory | PASS | confirmed=634 sold=634 |
| catalog read model equals inventory | PASS | catalog sold=634 available=4366 |
| one notification per confirmed order | PASS | sent=634 duplicates=0 |
| outboxes fully drained | PASS | unpublished {'inventory': 0, 'checkout': 0} |
| no event dead-lettered | PASS | dead letters before=6 after=6 |
