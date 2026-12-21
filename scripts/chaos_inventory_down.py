#!/usr/bin/env python3
"""Chaos test (M5): the catalog stays up when inventory is slow or down.

Stops the inventory service, then checks that:
  * catalog reads keep answering 200 from the read model (no call to inventory),
  * reserve fails fast with a retryable status (503/429 with Retry-After) instead of hanging,
and that everything works again after inventory comes back.

Run it on the machine that runs docker compose:

    python3 scripts/chaos_inventory_down.py --base http://localhost:8000
"""

import argparse
import json
import subprocess
import time
import urllib.error
import urllib.request
import uuid


def call(base, method, path, body=None, token=None):
    req = urllib.request.Request(base + path, data=json.dumps(body).encode() if body else None, method=method)
    req.add_header("Content-Type", "application/json")
    if token:
        req.add_header("Authorization", "Bearer " + token)
    start = time.time()
    try:
        with urllib.request.urlopen(req, timeout=15) as r:
            return r.status, dict(r.headers), time.time() - start
    except urllib.error.HTTPError as e:
        return e.code, dict(e.headers), time.time() - start


def compose(*args):
    subprocess.run(["docker", "compose", *args], check=True, capture_output=True)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--base", default="http://localhost:8000")
    base = ap.parse_args().base.rstrip("/")

    store = "down-" + uuid.uuid4().hex[:6]
    req = urllib.request.Request(base + "/api/eval/setup", method="POST", data=json.dumps(
        {"store_id": store, "product_id": "sku", "stock": 10, "users": 1}).encode())
    req.add_header("Content-Type", "application/json")
    token = json.load(urllib.request.urlopen(req))["users"][0]["token"]
    time.sleep(1)

    results = []

    def check(name, ok, detail):
        results.append(ok)
        print(f"[{'PASS' if ok else 'FAIL'}] {name}  ({detail})")

    print("stopping inventory…")
    compose("stop", "inventory")
    try:
        statuses, slowest = [], 0.0
        for _ in range(50):
            s, _, took = call(base, "GET", f"/api/stores/{store}/products")
            statuses.append(s)
            slowest = max(slowest, took)
            time.sleep(0.1)
        check("catalog answers while inventory is down", all(s == 200 for s in statuses),
              f"{statuses.count(200)}/50 OK, slowest {slowest * 1000:.0f} ms")
        s, h, took = call(base, "POST", "/api/cart/reserve", {"store_id": store, "product_id": "sku", "qty": 1}, token)
        check("reserve fails fast and retryable", s in (503, 429) and took < 4 and "Retry-After" in h,
              f"status {s} in {took * 1000:.0f} ms, Retry-After={h.get('Retry-After')}")
    finally:
        print("starting inventory…")
        compose("start", "inventory")

    deadline = time.time() + 60
    s = 0
    while time.time() < deadline:
        s, _, _ = call(base, "POST", "/api/cart/reserve", {"store_id": store, "product_id": "sku", "qty": 1}, token)
        if s == 201:
            break
        time.sleep(1)
    check("reserve works again after recovery", s == 201, f"status {s}")
    raise SystemExit(0 if all(results) else 1)


if __name__ == "__main__":
    main()
