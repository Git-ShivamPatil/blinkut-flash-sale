#!/usr/bin/env python3
"""Failure drills: break a dependency during real traffic and prove recovery.

Each drill buys units through the public API while it breaks one piece of the
platform, then waits for the system to settle and checks the invariants:

  * nothing was oversold, and inventory counters match their reservations,
  * every order reached a final state (no order stuck in PENDING_PAYMENT),
  * every confirmed order's units are sold in inventory,
  * the catalog read model equals inventory,
  * every confirmed order got exactly one notification,
  * no event is left unpublished in any outbox.

Drills:
  broker     stop Redpanda for 20 s     (outboxes absorb events, then drain)
  redis      freeze Redis for 15 s      (limits fail open, cache falls back to Postgres)
  postgres   restart Postgres           (fast 503s, pools reconnect, nothing lost)
  payments   stop the payment provider  (orders wait; payments retried idempotently)

Run on the machine that runs docker compose:

    python3 scripts/chaos_drills.py --base http://localhost:8000 all
    python3 scripts/chaos_drills.py --base http://localhost:8000 broker --report docs/evidence/chaos-drills.md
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


def call(base, method, path, body=None, token=None, headers=None, timeout=15):
    req = urllib.request.Request(base + path, data=json.dumps(body).encode() if body is not None else None, method=method)
    req.add_header("Content-Type", "application/json")
    if token:
        req.add_header("Authorization", "Bearer " + token)
    for k, v in (headers or {}).items():
        req.add_header(k, v)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return r.status, json.loads(r.read() or b"null")
    except urllib.error.HTTPError as e:
        try:
            return e.code, json.loads(e.read() or b"null")
        except ValueError:
            return e.code, None
    except Exception:  # connection reset or timeout while a dependency is down
        return 0, None


def compose(*args):
    subprocess.run(["docker", "compose", *args], check=True, capture_output=True)


def psql(db, sql):
    out = subprocess.run(["docker", "compose", "exec", "-T", "postgres", "psql", "-U", "postgres", "-d", db, "-tAc", sql],
                         capture_output=True, text=True)
    return out.stdout.strip()


def dead_letters():
    """Total records ever written to the dead-letter topics (high watermarks)."""
    total = 0
    for topic in ("inventory.events.v1.dlq", "order.events.v1.dlq"):
        out = subprocess.run(["docker", "compose", "exec", "-T", "redpanda", "rpk", "topic", "describe", topic, "-p"],
                             capture_output=True, text=True).stdout
        for line in out.splitlines():
            parts = line.split()
            if parts and parts[0].isdigit():
                total += int(parts[-1])
    return total


class Traffic:
    """Buys one unit per request at a steady rate until stopped."""

    def __init__(self, base, store, product, tokens, rate):
        self.base, self.store, self.product, self.tokens, self.rate = base, store, product, tokens, rate
        self.stop = threading.Event()
        self.orders, self.codes, self.lock = [], {}, threading.Lock()

    def count(self, code):
        with self.lock:
            self.codes[code] = self.codes.get(code, 0) + 1

    def buy(self, i):
        tok = self.tokens[i % len(self.tokens)]
        for _ in range(20):
            s, r = call(self.base, "POST", "/api/cart/reserve", {"store_id": self.store, "product_id": self.product, "qty": 1}, tok)
            self.count(f"reserve {s}")
            if s == 201:
                break
            if s == 409:
                return
            time.sleep(0.5)
        else:
            return
        key = "drill-" + uuid.uuid4().hex
        for _ in range(20):  # retry with the same Idempotency-Key, as a client should
            s, o = call(self.base, "POST", "/api/checkout", {"reservation_id": r["reservation_id"]}, tok,
                        {"Idempotency-Key": key, "X-Mock-Payment": "succeed"})
            self.count(f"checkout {s}")
            if s == 201:
                with self.lock:
                    self.orders.append(o["id"])
                return
            if s in (400, 403, 404, 409, 422):
                return
            time.sleep(0.5)

    def run(self):
        with cf.ThreadPoolExecutor(max_workers=64) as ex:
            i = 0
            while not self.stop.is_set():
                ex.submit(self.buy, i)
                i += 1
                time.sleep(1 / self.rate)


def settle_and_check(base, store, product, orders, dlq_before, timeout=200):
    """Waits for every order to finish, then checks every invariant."""
    ids = ",".join(f"'{o}'" for o in orders) or "NULL"
    deadline = time.time() + timeout
    pending = None
    while time.time() < deadline:
        pending = int(psql("checkout", f"SELECT count(*) FROM orders WHERE order_id IN ({ids}) AND status = 'PENDING_PAYMENT'") or 0)
        backlog = sum(int(psql(db, "SELECT count(*) FROM outbox WHERE published_at IS NULL") or 0) for db in ("inventory", "checkout"))
        if pending == 0 and backlog == 0:
            break
        time.sleep(2)
    time.sleep(3)  # let consumers apply the last events
    by_status = dict(line.split("|") for line in psql("checkout", f"SELECT status, count(*) FROM orders WHERE order_id IN ({ids}) GROUP BY status").splitlines() if line)
    confirmed = int(by_status.get("CONFIRMED", 0))
    _, audit = call(base, "GET", f"/api/eval/audit?store_id={store}&product_id={product}")
    view = {}
    for _ in range(30):  # the read model may still be applying the last events
        _, page = call(base, "GET", f"/api/stores/{store}/products")
        view = next((p for p in (page or {}).get("products", []) if p["product_id"] == product), {})
        if audit and view.get("sold") == audit.get("sold") and view.get("available") == audit.get("available"):
            break
        time.sleep(1)
    sent = int(psql("notification", f"SELECT count(*) FROM notifications WHERE kind = 'order_confirmed' AND status = 'SENT' AND order_id IN ({ids})") or 0)
    dupes = psql("notification", "SELECT count(*) FROM (SELECT order_id FROM notifications GROUP BY order_id, kind HAVING count(*) > 1) d")
    backlog = {db: int(psql(db, "SELECT count(*) FROM outbox WHERE published_at IS NULL") or 0) for db in ("inventory", "checkout")}
    audit = audit or {}
    return [
        ("nothing oversold, counters match reservations", audit.get("oversold") == 0 and audit.get("consistent") is True,
         f"total={audit.get('total')} sold={audit.get('sold')} reserved={audit.get('reserved')} available={audit.get('available')}"),
        ("every order reached a final state", pending == 0, f"by status {by_status}"),
        ("confirmed orders = units sold in inventory", confirmed == audit.get("sold"), f"confirmed={confirmed} sold={audit.get('sold')}"),
        ("catalog read model equals inventory", view.get("sold") == audit.get("sold") and view.get("available") == audit.get("available"),
         f"catalog sold={view.get('sold')} available={view.get('available')}"),
        ("one notification per confirmed order", sent == confirmed and dupes == "0", f"sent={sent} duplicates={dupes}"),
        ("outboxes fully drained", sum(backlog.values()) == 0, f"unpublished {backlog}"),
        # An outage must delay events, never dead-letter them: a dead letter
        # is work that needs a manual replay.
        ("no event dead-lettered", dead_letters() == dlq_before, f"dead letters before={dlq_before} after={dead_letters()}"),
    ]


def drill(base, name, break_it, fix_it, outage_s, rate=15, stock=5000):
    store, product = f"drill-{name}-{uuid.uuid4().hex[:5]}", "sku"
    s, setup = call(base, "POST", "/api/eval/setup", {"store_id": store, "product_id": product, "stock": stock, "users": 200})
    assert s == 200, setup
    tokens = [u["token"] for u in setup["users"]]
    dlq_before = dead_letters()
    traffic = Traffic(base, store, product, tokens, rate)
    t = threading.Thread(target=traffic.run)
    traffic_at = time.time()
    t.start()
    # Steady traffic before the break, so the recorded series show the
    # normal rate first (a 10 s rate window needs that long to settle).
    time.sleep(15)
    observed = {}
    print(f"  breaking: {name}")
    started = time.time()
    break_it()
    time.sleep(outage_s / 2)
    observed["outbox backlog during outage"] = {db: psql(db, "SELECT count(*) FROM outbox WHERE published_at IS NULL") for db in ("inventory", "checkout")}
    s, _ = call(base, "GET", f"/api/stores/{store}/products")
    observed["catalog status during outage"] = s
    time.sleep(outage_s / 2)
    fix_it()
    fixed = time.time()
    print(f"  fixed after {fixed - started:.0f} s; traffic continues 10 s")
    time.sleep(10)
    traffic.stop.set()
    t.join()
    stopped = time.time()
    print(f"  settling {len(traffic.orders)} orders…")
    checks = settle_and_check(base, store, product, traffic.orders, dlq_before)
    # Unix times of each phase, so the run can be lined up with metrics later.
    times = {"traffic_started": traffic_at, "broken": started, "fixed": fixed, "traffic_stopped": stopped, "settled": time.time()}
    return {"name": name, "store": store, "orders": len(traffic.orders), "codes": traffic.codes, "observed": observed,
            "checks": checks, "times": times}


DRILLS = {
    "broker": ("Redpanda stopped for 20 s", lambda: compose("stop", "redpanda"), lambda: compose("start", "redpanda"), 20),
    "redis": ("Redis frozen for 15 s", lambda: compose("pause", "redis"), lambda: compose("unpause", "redis"), 15),
    "postgres": ("Postgres restarted", lambda: compose("stop", "postgres"), lambda: compose("start", "postgres"), 8),
    "payments": ("Payment provider stopped for 20 s", lambda: compose("stop", "payment-mock"), lambda: compose("start", "payment-mock"), 20),
}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--base", default="http://localhost:8000")
    ap.add_argument("--report", help="also write a markdown report here")
    ap.add_argument("--json", help="also write the results, with phase timestamps, as JSON here")
    ap.add_argument("drills", nargs="+", choices=[*DRILLS, "all"])
    args = ap.parse_args()
    names = list(DRILLS) if "all" in args.drills else args.drills
    base = args.base.rstrip("/")

    results, ok = [], True
    for n in names:
        title, b, f, outage = DRILLS[n]
        print(f"\n== {title}")
        r = drill(base, n, b, f, outage)
        r["title"] = title
        results.append(r)
        for check, passed, detail in r["checks"]:
            ok &= passed
            print(f"[{'PASS' if passed else 'FAIL'}] {check}  ({detail})")
        print(f"  during the outage: {r['observed']}")
        print(f"  responses: {dict(sorted(r['codes'].items()))}")

    if args.report:
        lines = ["# Failure drills", "", f"Run {time.strftime('%Y-%m-%d %H:%M %Z')} against `{base}`.", ""]
        for r in results:
            lines += [f"## {r['title']}", "", f"{r['orders']} orders placed during the drill. Responses seen: `{dict(sorted(r['codes'].items()))}`.",
                      f"During the outage: `{r['observed']}`.", "", "| Check | Result | Detail |", "| --- | --- | --- |"]
            lines += [f"| {c} | {'PASS' if p else 'FAIL'} | {d} |" for c, p, d in r["checks"]]
            lines.append("")
        with open(args.report, "w") as fh:
            fh.write("\n".join(lines))
        print(f"\nreport written to {args.report}")
    if args.json:
        with open(args.json, "w") as fh:
            json.dump([{**r, "checks": [{"check": c, "passed": p, "detail": d} for c, p, d in r["checks"]]} for r in results],
                      fh, indent=1, default=str)
        print(f"results written to {args.json}")
    raise SystemExit(0 if ok else 1)


if __name__ == "__main__":
    main()
