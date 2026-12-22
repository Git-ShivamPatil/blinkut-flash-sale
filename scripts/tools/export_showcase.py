#!/usr/bin/env python3
"""Exports real data from a running stack for the portfolio's project page.

Everything the page replays comes from here, so each number on it can be
traced back to a run of this system:

  stores.json     the 500 dark stores and their coordinates (inventory DB)
  festival.json   the festival run, as cumulative units sold per store in
                  2-second frames (confirmed reservations of one epoch)
  drills.json     the failure drills: phases, checks, and metric series from
                  Prometheus over each drill's window
  recorded.json   one race and one order timeline recorded against the API,
                  plus a stats snapshot, for when the live system is offline

  python3 scripts/tools/export_showcase.py --out ../portfolio/public/aihacathon \
      --drills docs/evidence/chaos-drills-local.json --festival-epoch 1

Needs the stack running locally (docker compose) and Prometheus on :9090.
"""

import argparse
import concurrent.futures as cf
import datetime as dt
import json
import os
import subprocess
import threading
import time
import urllib.error
import urllib.parse
import urllib.request

PROM = "http://127.0.0.1:9090"


def psql(db, sql):
    out = subprocess.run(["docker", "compose", "exec", "-T", "postgres", "psql", "-U", "postgres", "-d", db, "-tAF", "|", "-c", sql],
                         capture_output=True, text=True, check=True)
    return [line.split("|") for line in out.stdout.strip().splitlines() if line]


def prom_range(expr, start, end, step=5):
    url = f"{PROM}/api/v1/query_range?" + urllib.parse.urlencode({"query": expr, "start": start, "end": end, "step": step})
    res = json.load(urllib.request.urlopen(url))["data"]["result"]
    return res


def call(base, method, path, body=None, token=None, headers=None):
    req = urllib.request.Request(base + path, method=method, data=json.dumps(body).encode() if body is not None else None)
    req.add_header("Content-Type", "application/json")
    if token:
        req.add_header("Authorization", "Bearer " + token)
    for k, v in (headers or {}).items():
        req.add_header(k, v)
    try:
        with urllib.request.urlopen(req, timeout=30) as r:
            return r.status, json.loads(r.read() or b"{}"), dict(r.headers)
    except urllib.error.HTTPError as e:
        return e.code, json.loads(e.read() or b"{}"), dict(e.headers)


def write(out, name, data):
    path = os.path.join(out, name)
    with open(path, "w") as fh:
        json.dump(data, fh, separators=(",", ":"))
    print(f"wrote {path} ({os.path.getsize(path) / 1024:.1f} KiB)")


def export_stores(out):
    rows = psql("inventory", "SELECT store_id, round(lat::numeric, 5), round(lng::numeric, 5) FROM stores "
                             "WHERE lat IS NOT NULL AND store_id ~ '^store-[0-9]{3}$' ORDER BY store_id")
    write(out, "stores.json", {"source": "inventory.stores (migration 002: 500 dark stores across Bengaluru)",
                               "stores": [[r[0], float(r[1]), float(r[2])] for r in rows]})


def export_festival(out, epoch, frame_s):
    stores = [r[0] for r in psql("inventory", "SELECT store_id FROM stores WHERE store_id ~ '^store-[0-9]{3}$' ORDER BY store_id")]
    index = {s: i for i, s in enumerate(stores)}
    stock = {r[0]: int(r[1]) for r in psql("inventory", f"""
        SELECT store_id, sum(qty) FROM reservations WHERE product_id LIKE 'fest-%' AND epoch = {epoch} AND status = 'CONFIRMED'
        GROUP BY store_id""")}
    seeded = {r[0]: int(r[1]) for r in psql("inventory", "SELECT store_id, count(*) * 5 FROM stock WHERE product_id LIKE 'fest-%' GROUP BY store_id")}
    t0 = psql("inventory", f"SELECT extract(epoch from min(created_at)) FROM reservations WHERE product_id LIKE 'fest-%' AND epoch = {epoch}")[0][0]
    rows = psql("inventory", f"""
        SELECT store_id, floor(extract(epoch from (updated_at - to_timestamp({t0}))) / {frame_s})::int, sum(qty)
          FROM reservations WHERE product_id LIKE 'fest-%' AND epoch = {epoch} AND status = 'CONFIRMED'
         GROUP BY 1, 2 ORDER BY 2""")
    n_frames = max(int(r[1]) for r in rows) + 1
    per_frame = [[0] * len(stores) for _ in range(n_frames)]
    for s, f, q in rows:
        per_frame[int(f)][index[s]] += int(q)
    cumulative, running = [], [0] * len(stores)
    for f in range(n_frames):
        running = [a + b for a, b in zip(running, per_frame[f])]
        cumulative.append(running[:])
    started = dt.datetime.fromtimestamp(float(t0), dt.timezone(dt.timedelta(hours=5, minutes=30)))
    write(out, "festival.json", {
        "source": f"confirmed reservations of festival run epoch {epoch} (laptop, {started:%d %b %Y %H:%M} IST)",
        "frame_seconds": frame_s,
        "units_per_store": [seeded.get(s, 0) for s in stores],
        "frames": cumulative,
        "totals": {"stores": len(stores), "units": sum(seeded.values()), "sold": sum(stock.values()),
                   "stores_sold_out": sum(1 for s in stores if seeded.get(s) and stock.get(s, 0) >= seeded[s])},
    })


# Rates over 10 s: the shortest window that always holds two 5 s scrapes, so
# an outage of a few seconds is not smeared into the next drill.
DRILL_SERIES = {
    "purchases_per_s": 'sum(rate(http_requests_total{service="gateway",route="POST /api/checkout",code="201"}[10s])) or vector(0)',
    "reserve_errors_per_s": 'sum(rate(http_requests_total{service="gateway",route="POST /api/cart/reserve",code=~"5.."}[10s])) or vector(0)',
    "confirmations_per_s": 'sum(rate(checkout_saga_total{transition="confirmed"}[10s])) or vector(0)',
    "outbox_backlog": 'sum(outbox_pending) or vector(0)',
    "read_model_lag_ms": '1000 * histogram_quantile(0.95, sum by (le) (rate(consumer_event_age_seconds_bucket{group="catalog-projector"}[20s])))',
    "redis_failures_per_s": 'sum(rate(gateway_redis_failures_total[10s])) or vector(0)',
    "provider_errors_per_s": 'sum(rate(payment_provider_errors_total[10s])) or vector(0)',
}


def export_drills(out, drills_json):
    with open(drills_json) as fh:
        drills = json.load(fh)
    result = []
    for n, d in enumerate(drills):
        t = d["times"]
        # Each window stops before the next drill's traffic starts.
        nxt = drills[n + 1]["times"]["traffic_started"] if n + 1 < len(drills) else float("inf")
        # Start once the 10 s rate window holds only this drill's steady traffic.
        start, end = t["traffic_started"] + 10, min(t["settled"] + 4, nxt - 1)
        series = {}
        for name, expr in DRILL_SERIES.items():
            res = prom_range(expr, start, end, step=2.5)
            pts = res[0]["values"] if res else []
            series[name] = [[round(float(ts) - t["broken"], 1), round(float(v), 2) if v not in ("NaN", "+Inf", "-Inf") else None]
                            for ts, v in pts]
        result.append({
            "name": d["name"], "title": d["title"], "orders": d["orders"], "codes": d["codes"],
            "observed": d["observed"], "checks": d["checks"],
            "phases": {k: round(v - t["broken"], 1) for k, v in t.items()},
            "series": series,
        })
    stamp = dt.datetime.fromtimestamp(drills[0]["times"]["traffic_started"], dt.timezone(dt.timedelta(hours=5, minutes=30)))
    write(out, "drills.json", {"source": f"scripts/chaos_drills.py all (laptop, {stamp:%d %b %Y %H:%M} IST); series from Prometheus",
                               "drills": result})


def record_race(base, stock, buyers):
    store, product = f"store-rec-{int(time.time())}", "sku-race"
    s, setup, _ = call(base, "POST", "/api/eval/setup", {"store_id": store, "product_id": product, "stock": stock, "users": buyers})
    assert s == 200, setup
    t0 = time.perf_counter()
    barrier = threading.Barrier(min(buyers, 100))

    def buy(i_user):
        i, user = i_user
        try:
            barrier.wait(timeout=5)
        except threading.BrokenBarrierError:
            pass
        a = time.perf_counter()
        code, body, _ = call(base, "POST", "/api/cart/reserve", {"store_id": store, "product_id": product, "qty": 1}, token=user["token"])
        return {"i": i, "code": code, "start_ms": round((a - t0) * 1000, 1), "end_ms": round((time.perf_counter() - t0) * 1000, 1),
                "reservation_id": body.get("reservation_id")}

    with cf.ThreadPoolExecutor(100) as ex:
        results = list(ex.map(buy, enumerate(setup["users"])))
    _, audit, _ = call(base, "GET", f"/api/eval/audit?store_id={store}&product_id={product}")
    winner = next(r for r in results if r["code"] == 201)
    return {"stock": stock, "buyers": buyers, "results": [{k: r[k] for k in ("i", "code", "start_ms", "end_ms")} for r in results],
            "audit": {k: audit.get(k) for k in ("total", "available", "reserved", "sold", "oversold", "consistent")}}, \
        setup["users"][winner["i"]]["token"], winner["reservation_id"]


def record_timeline(base, token, reservation_id):
    s, order, _ = call(base, "POST", "/api/checkout", {"reservation_id": reservation_id}, token=token,
                       headers={"Idempotency-Key": f"rec-{int(time.time())}"})
    assert s == 201, order
    for _ in range(80):
        s, o, _ = call(base, "GET", f"/api/orders/{order['id']}", token=token)
        if o.get("status") == "CONFIRMED":
            break
        time.sleep(0.25)
    for _ in range(40):
        s, t, _ = call(base, "GET", f"/api/orders/{order['id']}/timeline", token=token)
        if any(x["step"] == "units sold" for x in t.get("steps", [])):
            return t
        time.sleep(0.25)
    return t


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", required=True)
    ap.add_argument("--base", default="http://localhost:8000")
    ap.add_argument("--drills", help="JSON written by chaos_drills.py --json")
    ap.add_argument("--festival-epoch", type=int, default=1)
    ap.add_argument("--frame-seconds", type=int, default=2)
    ap.add_argument("--race-stock", type=int, default=100)
    ap.add_argument("--race-buyers", type=int, default=400)
    args = ap.parse_args()
    os.makedirs(args.out, exist_ok=True)

    export_stores(args.out)
    export_festival(args.out, args.festival_epoch, args.frame_seconds)
    if args.drills:
        export_drills(args.out, args.drills)
    race, token, rid = record_race(args.base, args.race_stock, args.race_buyers)
    timeline = record_timeline(args.base, token, rid)
    _, stats, _ = call(args.base, "GET", "/api/public/stats")
    write(args.out, "recorded.json", {"source": f"recorded against {args.base} on {time.strftime('%d %b %Y %H:%M %Z')}",
                                      "race": race, "timeline": timeline, "stats": stats})


if __name__ == "__main__":
    main()
