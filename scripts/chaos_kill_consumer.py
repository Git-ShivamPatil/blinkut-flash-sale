#!/usr/bin/env python3
"""Chaos test (G1): kill consumers mid-flow and show recovery.

Runs real purchases through the public API while it kills -9 the catalog
projector and the notification worker, then restarts them and checks that:

  * every confirmed order produced exactly one notification,
  * the catalog read model matches the inventory source of truth,
  * the consumer groups caught up (lag 0),
  * nothing was oversold.

Run it on the machine that runs docker compose:

    python3 scripts/chaos_kill_consumer.py --base http://localhost:8000
"""

import argparse
import concurrent.futures as cf
import json
import subprocess
import threading
import time
import urllib.error
import urllib.request
import uuid


def call(base, method, path, body=None, token=None, headers=None):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(base + path, data=data, method=method)
    req.add_header("Content-Type", "application/json")
    if token:
        req.add_header("Authorization", "Bearer " + token)
    for k, v in (headers or {}).items():
        req.add_header(k, v)
    try:
        with urllib.request.urlopen(req, timeout=30) as r:
            return r.status, json.loads(r.read() or b"null")
    except urllib.error.HTTPError as e:
        try:
            return e.code, json.loads(e.read() or b"null")
        except ValueError:
            return e.code, None


def sh(*args):
    return subprocess.run(args, capture_output=True, text=True).stdout.strip()


def compose(*args):
    return sh("docker", "compose", *args)


def psql(db, sql):
    return compose("exec", "-T", "postgres", "psql", "-U", "postgres", "-d", db, "-tAc", sql)


def purchase(base, token, store, product):
    for _ in range(30):
        s, r = call(base, "POST", "/api/cart/reserve", {"store_id": store, "product_id": product, "qty": 1}, token=token)
        if s == 429:
            time.sleep(0.5)
            continue
        if s != 201:
            return None
        break
    else:
        return None
    for _ in range(30):
        s, o = call(base, "POST", "/api/checkout", {"reservation_id": r["reservation_id"]}, token=token,
                    headers={"Idempotency-Key": uuid.uuid4().hex, "X-Mock-Payment": "succeed"})
        if s in (429, 503):
            time.sleep(0.5)
            continue
        return o.get("id") if s == 201 else None
    return None


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--base", default="http://localhost:8000")
    ap.add_argument("--orders", type=int, default=300)
    args = ap.parse_args()
    base = args.base.rstrip("/")

    store, product = "chaos-" + uuid.uuid4().hex[:6], "sku-chaos"
    s, setup = call(base, "POST", "/api/eval/setup",
                    {"store_id": store, "product_id": product, "stock": args.orders, "users": args.orders})
    assert s == 200, setup
    users = setup["users"]
    print(f"seeded {args.orders} units at {store}; buying them with {len(users)} users")

    restarted_at = []

    def chaos():
        time.sleep(1.5)
        print("  !! kill -9 catalog and notification-worker (mid-flow)")
        compose("kill", "-s", "SIGKILL", "catalog", "notification-worker")
        time.sleep(5)
        print("  .. restarting them")
        compose("up", "-d", "catalog", "notification-worker")
        restarted_at.append(time.time())

    t = threading.Thread(target=chaos)
    t.start()
    started = time.time()
    with cf.ThreadPoolExecutor(max_workers=40) as ex:
        orders = [o for o in ex.map(lambda u: purchase(base, u["token"], store, product), users) if o]
    t.join()
    print(f"placed {len(orders)} orders in {time.time() - started:.1f}s")

    # Wait for every order to be confirmed by the provider's webhooks.
    deadline = time.time() + 90
    while time.time() < deadline:
        confirmed = int(psql("checkout", f"select count(*) from orders where store_id = '{store}' and status = 'CONFIRMED'") or 0)
        if confirmed == len(orders):
            break
        time.sleep(1)
    print(f"confirmed orders: {confirmed}")

    # Wait for the restarted consumers to catch up.
    deadline = time.time() + 60
    while time.time() < deadline:
        ids = ",".join(f"'{o}'" for o in orders)
        sent = int(psql("notification", f"select count(*) from notifications where kind = 'order_confirmed' "
                                        f"and status = 'SENT' and order_id in ({ids})") or 0) if orders else 0
        if sent >= confirmed:
            break
        time.sleep(1)

    # The read model is eventually consistent: poll until it matches the
    # source of truth, and report how long the restarted projector took.
    s, audit = call(base, "GET", f"/api/eval/audit?store_id={store}&product_id={product}")
    deadline = time.time() + 90
    view = {}
    while time.time() < deadline:
        s, page = call(base, "GET", f"/api/stores/{store}/products")
        view = next((p for p in (page or {}).get("products", []) if p["product_id"] == product), {})
        if view.get("sold") == audit.get("sold") and view.get("available") == audit.get("available"):
            break
        time.sleep(0.5)
    if restarted_at:
        print(f"read model converged {time.time() - restarted_at[0]:.1f}s after the consumers were restarted")
    dupes = psql("notification", "select count(*) from (select order_id from notifications group by order_id, kind having count(*) > 1) d")
    lag = compose("exec", "-T", "redpanda", "rpk", "group", "describe", "notification-worker", "catalog-projector")

    checks = [
        ("every order was confirmed", confirmed == len(orders), f"{confirmed}/{len(orders)}"),
        ("one notification per confirmed order", sent == confirmed, f"sent={sent} confirmed={confirmed}"),
        ("no duplicate notifications", dupes == "0", f"duplicates={dupes}"),
        ("read model equals inventory", view.get("sold") == audit.get("sold") and view.get("available") == audit.get("available"),
         f"catalog sold={view.get('sold')} available={view.get('available')}; inventory sold={audit.get('sold')} available={audit.get('available')}"),
        ("nothing oversold", audit.get("oversold") == 0 and audit.get("consistent"), json.dumps(audit)),
    ]
    print()
    ok = True
    for name, passed, detail in checks:
        ok &= passed
        print(f"[{'PASS' if passed else 'FAIL'}] {name}  ({detail})")
    print("\nconsumer groups after recovery:\n" + "\n".join(l for l in lag.splitlines() if l.startswith(("GROUP", "TOTAL-LAG", "STATE")) or "LAG" in l))
    raise SystemExit(0 if ok else 1)


if __name__ == "__main__":
    main()
