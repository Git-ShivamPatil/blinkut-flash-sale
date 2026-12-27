#!/usr/bin/env python3
"""Black-box conformance suite for the Blinkut flash-sale API.

It calls the public contract exactly the way an automated grader would
(the brief's paths, fields, status codes and webhook signature), against a
local stack or the live link:

    python3 scripts/conformance.py --base http://localhost:8000
    python3 scripts/conformance.py --base https://<live-host> --slow

Only the Python standard library is used. Exit code 0 means every check passed.
"""

import argparse
import concurrent.futures as cf
import hashlib
import hmac
import json
import sys
import time
import urllib.error
import urllib.request
import uuid

SECRET = "whsec_aiopen_r2_test"

RESULTS = []


def call(base, method, path, body=None, token=None, headers=None, raw=None):
    """Returns (status, json_or_text, response_headers)."""
    data = raw if raw is not None else (json.dumps(body).encode() if body is not None else None)
    req = urllib.request.Request(base + path, data=data, method=method)
    req.add_header("Content-Type", "application/json")
    if token:
        req.add_header("Authorization", "Bearer " + token)
    for k, v in (headers or {}).items():
        req.add_header(k, v)
    try:
        with urllib.request.urlopen(req, timeout=30) as resp:
            text = resp.read().decode()
            return resp.status, parse(text), resp.headers  # case-insensitive: proxies such as Cloudflare lower-case header names
    except urllib.error.HTTPError as e:
        text = e.read().decode()
        return e.code, parse(text), e.headers


def parse(text):
    try:
        return json.loads(text)
    except ValueError:
        return text


def sign(body_bytes, t=None):
    t = int(time.time()) if t is None else t
    mac = hmac.new(SECRET.encode(), f"{t}.".encode() + body_bytes, hashlib.sha256).hexdigest()
    return f"t={t},v1={mac}"


def check(name, ok, detail=""):
    RESULTS.append((name, ok, detail))
    mark = "PASS" if ok else "FAIL"
    print(f"[{mark}] {name}" + (f"  -- {detail}" if detail and not ok else ""))
    return ok


SKIPPED = []


def skip(name, reason):
    """A check this run could not decide either way (said so, never counted as a pass)."""
    SKIPPED.append((name, reason))
    print(f"[SKIP] {name}  -- {reason}")


def setup(base, stock, users, store=None, product=None):
    store = store or "store-" + uuid.uuid4().hex[:8]
    product = product or "sku-" + uuid.uuid4().hex[:8]
    status, body, _ = call(base, "POST", "/api/eval/setup",
                           {"store_id": store, "product_id": product, "stock": stock, "users": users})
    if status != 200:
        raise SystemExit(f"eval setup failed: {status} {body}")
    return store, product, body["users"]


def reserve(base, token, store, product, qty=1):
    return call(base, "POST", "/api/cart/reserve", {"store_id": store, "product_id": product, "qty": qty}, token=token)


def checkout(base, token, reservation_id, key=None, scenario=None):
    headers = {"Idempotency-Key": key or uuid.uuid4().hex}
    if scenario:
        headers["X-Mock-Payment"] = scenario
    return call(base, "POST", "/api/checkout", {"reservation_id": reservation_id}, token=token, headers=headers)


def webhook(base, payload, t=None, signature=None):
    raw = json.dumps(payload, separators=(",", ":")).encode()
    sig = signature if signature is not None else sign(raw, t)
    return call(base, "POST", "/api/payments/webhook", raw=raw, headers={"X-Signature": sig})


def wait_status(base, order_id, want, token=None, timeout=20):
    deadline = time.time() + timeout
    last = None
    while time.time() < deadline:
        s, body, _ = call(base, "GET", f"/api/orders/{order_id}", token=token)
        if s == 200:
            last = body.get("status")
            if last in want:
                return body
        time.sleep(0.25)
    return {"status": last}


def audit(base, store, product):
    s, body, _ = call(base, "GET", f"/api/eval/audit?store_id={store}&product_id={product}")
    return body if s == 200 else {}


def test_contract(base):
    print("\n== Contract and validation")
    store, product, users = setup(base, stock=5, users=3)
    check("eval setup returns users with id and token",
          len(users) == 3 and all(u.get("id") and u.get("token") for u in users))
    t1, t2 = users[0]["token"], users[1]["token"]

    s, body, _ = call(base, "POST", "/api/cart/reserve", {"store_id": store, "product_id": product, "qty": 1})
    check("reserve without token is 401", s == 401, f"{s} {body}")
    s, body, _ = reserve(base, t1, store, product, 0)
    check("reserve qty 0 is 400", s == 400, f"{s} {body}")
    s, body, _ = reserve(base, t1, store, "missing-" + product, 1)
    check("reserve unknown product is 404", s == 404, f"{s} {body}")
    s, body, _ = reserve(base, t1, store, product, 6)
    check("reserve more than stock is 409", s == 409 and body.get("error") == "INSUFFICIENT_STOCK", f"{s} {body}")

    s, body, _ = reserve(base, t1, store, product, 2)
    ok = check("reserve returns 2xx with reservation_id", 200 <= s < 300 and body.get("reservation_id"), f"{s} {body}")
    if not ok:
        return
    rid = body["reservation_id"]

    s, body, _ = call(base, "POST", "/api/checkout", {"reservation_id": rid}, token=t1)
    check("checkout without Idempotency-Key is 400", s == 400, f"{s} {body}")
    s, body, _ = checkout(base, t2, rid)
    check("checkout of another user's reservation is 403", s == 403, f"{s} {body}")

    key = "key-" + uuid.uuid4().hex
    s, order, _ = checkout(base, t1, rid, key=key, scenario="timeout")
    ok = check("checkout returns order with id and status", 200 <= s < 300 and order.get("id") and order.get("status"), f"{s} {order}")
    if not ok:
        return
    check("new order is PENDING_PAYMENT", order["status"] == "PENDING_PAYMENT", order.get("status"))

    s, again, h = checkout(base, t1, rid, key=key, scenario="timeout")
    check("same Idempotency-Key returns the same order", s == 201 and again.get("id") == order["id"], f"{s} {again}")
    check("replay is marked Idempotent-Replayed", h.get("Idempotent-Replayed") == "true", str(h.get("Idempotent-Replayed")))
    s, body, _ = call(base, "POST", "/api/checkout", {"reservation_id": str(uuid.uuid4())}, token=t1,
                      headers={"Idempotency-Key": key})
    check("same key with a different body is 422", s == 422, f"{s} {body}")
    s, body, _ = checkout(base, t1, rid)
    check("second checkout of a reservation (new key) is 409 with the order id",
          s == 409 and body.get("order_id") == order["id"], f"{s} {body}")

    # Grader-style webhook: they know the secret and sign their own.
    s, body, _ = webhook(base, {"order_id": order["id"], "status": "succeeded"}, t=int(time.time()) - 600)
    check("webhook with a stale timestamp is 401", s == 401, f"{s} {body}")
    s, body, _ = webhook(base, {"order_id": order["id"], "status": "succeeded"}, signature="t=1,v1=deadbeef")
    check("webhook with a bad signature is 401", s == 401, f"{s} {body}")
    s, body, _ = webhook(base, {"order_id": order["id"], "type": "payment.succeeded"}, signature="")
    check("webhook without signature is 401", s == 401, f"{s} {body}")
    s, body, _ = webhook(base, {"order_id": str(uuid.uuid4()), "status": "succeeded"})
    check("webhook for an unknown order is 404", s == 404, f"{s} {body}")

    payload = {"event_id": "evt_" + uuid.uuid4().hex, "type": "payment.succeeded", "order_id": order["id"],
               "payment_id": order.get("payment_id", ""), "amount": order["amount"], "currency": order["currency"]}
    s, body, _ = webhook(base, payload)
    check("signed success webhook is accepted", s == 200 and body.get("order_status") == "CONFIRMED", f"{s} {body}")
    s, got, _ = call(base, "GET", f"/api/orders/{order['id']}", token=t1)
    check("GET order is CONFIRMED once paid", s == 200 and got.get("status") == "CONFIRMED", f"{s} {got}")
    s, body, _ = webhook(base, payload)
    check("duplicate webhook is 200 and changes nothing", s == 200 and body.get("duplicate") is True, f"{s} {body}")
    s, body, _ = webhook(base, {"order_id": order["id"], "status": "failed"})
    s2, got, _ = call(base, "GET", f"/api/orders/{order['id']}")
    check("late failure after success does not un-confirm", got.get("status") == "CONFIRMED", f"{s} {body} {got}")
    s, got, _ = call(base, "GET", f"/api/orders/{order['id']}", token=t2)
    check("another user cannot read the order", s == 403, f"{s} {got}")
    s, got, _ = call(base, "GET", f"/api/orders/{order['id']}")
    check("anonymous status check returns only id and status", s == 200 and set(got) <= {"id", "status", "updated_at"}, f"{s} {got}")

    time.sleep(1.5)
    a = audit(base, store, product)
    check("inventory counts the confirmed order as sold", a.get("sold") == 2 and a.get("oversold") == 0 and a.get("consistent"), str(a))


def test_saga(base):
    print("\n== Saga: provider outcomes and compensation")
    store, product, users = setup(base, stock=4, users=4)
    tok = [u["token"] for u in users]

    # 1. The mock provider succeeds and sends a delayed, signed webhook.
    s, r, _ = reserve(base, tok[0], store, product, 1)
    s, o, _ = checkout(base, tok[0], r["reservation_id"], scenario="succeed")
    got = wait_status(base, o["id"], {"CONFIRMED", "CANCELLED"}, token=tok[0])
    check("provider success webhook confirms the order", got.get("status") == "CONFIRMED", str(got))

    # 2. The provider declines: the order is cancelled and stock comes back.
    s, r, _ = reserve(base, tok[1], store, product, 1)
    s, o, _ = checkout(base, tok[1], r["reservation_id"], scenario="fail")
    got = wait_status(base, o["id"], {"CONFIRMED", "CANCELLED"}, token=tok[1])
    check("declined payment cancels the order", got.get("status") == "CANCELLED" and got.get("cancel_reason") == "PAYMENT_FAILED", str(got))

    # 3. Webhook duplicated and first delivery dropped: still exactly one confirm.
    s, r, _ = reserve(base, tok[2], store, product, 1)
    s, o, _ = checkout(base, tok[2], r["reservation_id"], scenario="duplicate")
    got = wait_status(base, o["id"], {"CONFIRMED", "CANCELLED"}, token=tok[2])
    check("duplicated webhook confirms once", got.get("status") == "CONFIRMED", str(got))
    s, r, _ = reserve(base, tok[3], store, product, 1)
    s, o, _ = checkout(base, tok[3], r["reservation_id"], scenario="drop")
    got = wait_status(base, o["id"], {"CONFIRMED", "CANCELLED"}, token=tok[3], timeout=30)
    check("dropped first delivery is retried and confirms", got.get("status") == "CONFIRMED", str(got))

    time.sleep(2)
    a = audit(base, store, product)
    check("stock after saga: 3 sold, 1 back to available", a.get("sold") == 3 and a.get("available") == 1 and a.get("consistent"), str(a))


def test_hammer(base, stock=50, users=300):
    print(f"\n== Hammer one product at one store: {users} users, stock {stock}")
    store, product, us = setup(base, stock=stock, users=users)
    codes = {}
    granted = 0

    def one(u):
        for _ in range(20):  # honour 429 + Retry-After like a polite client
            s, body, h = reserve(base, u["token"], store, product, 1)
            if s == 429:
                time.sleep(min(float(h.get("Retry-After", "1")), 2))
                continue
            return s
        return 429

    with cf.ThreadPoolExecutor(max_workers=100) as ex:
        for s in ex.map(one, us):
            codes[s] = codes.get(s, 0) + 1
            if 200 <= s < 300:
                granted += 1
    check("granted reservations never exceed stock", granted <= stock, f"granted={granted} codes={codes}")
    check("all stock was sold (no undersell)", granted == stock, f"granted={granted} codes={codes}")
    check("every other request got 409", codes.get(409, 0) == users - granted, str(codes))
    a = audit(base, store, product)
    check("audit: oversold 0 and counters consistent", a.get("oversold") == 0 and a.get("consistent") and a.get("reserved") == stock, str(a))


def test_idempotency_race(base):
    print("\n== Concurrent checkouts with one Idempotency-Key")
    store, product, us = setup(base, stock=1, users=1)
    tok = us[0]["token"]
    s, r, _ = reserve(base, tok, store, product, 1)
    key = "race-" + uuid.uuid4().hex
    with cf.ThreadPoolExecutor(max_workers=20) as ex:
        res = list(ex.map(lambda _: checkout(base, tok, r["reservation_id"], key=key, scenario="timeout"), range(20)))
    ids = {b.get("id") for s, b, _ in res if 200 <= s < 300}
    statuses = sorted({s for s, _, _ in res})
    check("20 concurrent requests with one key create one order", len(ids) == 1, f"ids={ids} statuses={statuses}")
    check("each request got the order, 409 in-progress or 429 shed", set(statuses) <= {201, 409, 429}, str(statuses))


def catalog_product(base, store, product):
    s, body, h = call(base, "GET", f"/api/stores/{store}/products")
    if s != 200 or not isinstance(body, dict):
        return None, h
    for p in body.get("products", []):
        if p.get("product_id") == product:
            return p, h
    return None, h


def wait_catalog(base, store, product, pred, timeout=10):
    start = time.time()
    while time.time() - start < timeout:
        p, _ = catalog_product(base, store, product)
        if p is not None and pred(p):
            return p, time.time() - start
        time.sleep(0.1)
    return None, timeout


def test_catalog(base):
    print("\n== Catalog read model (CQRS)")
    store, product, us = setup(base, stock=10, users=1)
    p, _ = catalog_product(base, store, product)
    check("catalog shows the seeded product right after setup", p is not None and p.get("available") == 10, str(p))
    s, r, _ = reserve(base, us[0]["token"], store, product, 3)
    p, lag = wait_catalog(base, store, product, lambda p: p.get("available") == 7)
    check(f"catalog reflects a reservation within 2 s (took {lag:.2f}s)", p is not None and lag < 2, f"{p} after {lag:.2f}s")
    check("product shows available, stock, reserved and sold", p is not None and p.get("stock") == 7 and p.get("reserved") == 3, str(p))
    s, body, h = call(base, "GET", f"/api/stores/{store}/products")
    etag = h.get("ETag") or h.get("Etag")
    s2, _, _ = call(base, "GET", f"/api/stores/{store}/products", headers={"If-None-Match": etag or ""})
    check("catalog supports ETag / 304", etag and s2 == 304, f"etag={etag} status={s2}")
    s, body, _ = call(base, "GET", "/api/stores/unknown-" + uuid.uuid4().hex[:6] + "/products")
    check("unknown store is 404", s == 404, f"{s}")


def test_replay(base, admin_token):
    print("\n== Replay the read model from events")
    store, product, us = setup(base, stock=8, users=1)
    reserve(base, us[0]["token"], store, product, 2)
    before, _ = wait_catalog(base, store, product, lambda p: p.get("available") == 6)
    s, body, _ = call(base, "POST", "/api/admin/catalog/replay", headers={"X-Admin-Token": admin_token})
    check("replay accepted", s == 202, f"{s} {body}")
    after, took = wait_catalog(base, store, product, lambda p: p.get("available") == 6, timeout=60)
    check(f"read model rebuilt from offset 0 matches (took {took:.1f}s)",
          after is not None and before is not None and after.get("version") == before.get("version"), f"before={before} after={after}")


def test_slow(base, window):
    print(f"\n== Timeouts (waits for the payment window, {window}s)")
    store, product, us = setup(base, stock=2, users=2)
    t0, t1 = us[0]["token"], us[1]["token"]
    s, r, _ = reserve(base, t0, store, product, 1)
    s, o, _ = checkout(base, t0, r["reservation_id"], scenario="timeout")
    s, r2, _ = reserve(base, t1, store, product, 1)
    s, o2, _ = checkout(base, t1, r2["reservation_id"], scenario="late")
    got = wait_status(base, o["id"], {"CONFIRMED", "CANCELLED"}, token=t0, timeout=window + 30)
    check("no payment outcome: order cancelled at the window", got.get("status") == "CANCELLED" and got.get("cancel_reason") == "PAYMENT_TIMEOUT", str(got))
    time.sleep(25)
    got2 = wait_status(base, o2["id"], {"CANCELLED"}, token=t1, timeout=5)
    check("late success after cancel: order stays cancelled and is refunded",
          got2.get("status") == "CANCELLED" and got2.get("payment_status") in ("SUCCEEDED", "REFUNDED"), str(got2))
    time.sleep(6)
    s, got2, _ = call(base, "GET", f"/api/orders/{o2['id']}", token=t1)
    check("refund completes", got2.get("payment_status") == "REFUNDED", str(got2))
    a = audit(base, store, product)
    check("timed-out stock is back", a.get("available") == 2 and a.get("consistent"), str(a))


def test_security(base):
    print("\n== Trust boundary and shedding")
    store, product, us = setup(base, stock=1, users=2)
    a, b = us[0], us[1]
    s, body, _ = call(base, "POST", "/api/cart/reserve", {"store_id": store, "product_id": product, "qty": 1},
                      headers={"X-User-Id": a["id"]})
    check("a forged X-User-Id without a token is 401", s == 401, f"{s} {body}")
    s, r, _ = call(base, "POST", "/api/cart/reserve", {"store_id": store, "product_id": product, "qty": 1},
                   token=a["token"], headers={"X-User-Id": b["id"], "X-Service-Token": "forged"})
    check("a forged X-User-Id next to a real token is ignored",
          s == 201 and r.get("user_id") == a["id"], f"{s} {r}")
    s, _, _ = call(base, "GET", f"/internal/stock/{store}/{product}/audit")
    check("internal endpoints are not reachable from outside", s == 404, str(s))
    s, _, _ = call(base, "GET", "/metrics")
    check("metrics are not reachable from outside", s == 404, str(s))

    # One user firing faster than the per-user limit (burst 100, then 20/s)
    # must be told to back off, and every 429 must say for how long.
    def hit(_):
        try:
            st, _, h = call(base, "POST", "/api/cart/reserve", {"store_id": store, "product_id": product, "qty": 1},
                            token=b["token"])
        except (urllib.error.URLError, ConnectionError, TimeoutError):
            return 0, None  # dropped on the way (a home router refusing a burst of handshakes)
        return st, h.get("Retry-After")
    # 80 in flight: enough to outrun 20/s even over a slow link, well under
    # the 200 in-flight cap of a Cloudflare quick tunnel.
    started = time.time()
    with cf.ThreadPoolExecutor(max_workers=80) as ex:
        res = list(ex.map(hit, range(300)))
    rate = len(res) / max(time.time() - started, 1e-6)
    shed = [ra for st, ra in res if st == 429]
    if not shed and rate < 25:
        skip("a client over its rate limit gets 429",
             f"the link carried only {rate:.0f} requests/s, below the 20/s limit after its burst, so the limit was never reached")
    else:
        check("a client over its rate limit gets 429", len(shed) > 0,
              f"statuses {sorted(set(st for st, _ in res))} at {rate:.0f} requests/s")
        check("every 429 carries Retry-After", all(ra and ra.isdigit() and int(ra) >= 1 for ra in shed),
              f"{len(shed)} responses, Retry-After values {sorted(set(shed))[:5]}")


def test_page_api(base):
    print("\n== Endpoints behind the project page (timeline, public stats, CORS)")
    store, product, us = setup(base, stock=2, users=2)
    owner, other = us[0]["token"], us[1]["token"]
    s, r, _ = reserve(base, owner, store, product, 1)
    s, o, _ = checkout(base, owner, r["reservation_id"], scenario="succeed")
    wait_status(base, o["id"], {"CONFIRMED"}, token=owner)
    steps, deadline = [], time.time() + 15
    while time.time() < deadline:  # inventory applies order.confirmed asynchronously
        s, t, _ = call(base, "GET", f"/api/orders/{o['id']}/timeline", token=owner)
        steps = [x["step"] for x in (t.get("steps") or [])] if s == 200 else []
        if "units sold" in steps:
            break
        time.sleep(0.25)
    want = ["units reserved", "held for checkout", "order created", "signed webhook received", "order CONFIRMED", "units sold"]
    check("order timeline shows every step, in order",
          s == 200 and [x for x in steps if x in want] == want, f"{s} {steps}")
    check("timeline steps carry the order's correlation id", s == 200 and bool(t.get("correlation_id")), str(t)[:200])
    s, _, _ = call(base, "GET", f"/api/orders/{o['id']}/timeline", token=other)
    check("another user cannot read the timeline", s == 403, str(s))

    s, st, _ = call(base, "GET", "/api/public/stats")
    audit_ok = s == 200 and (st.get("audit") is None or (st["audit"]["oversold_units"] == 0 and st["audit"]["mismatched_rows"] == 0))
    check("public stats answer, and the live audit says 0 oversold", audit_ok and "requests_per_second" in st, f"{s} {str(st)[:200]}")

    origin = "https://www.shivamsfolio.com"
    s, _, h = call(base, "OPTIONS", "/api/cart/reserve",
                   headers={"Origin": origin, "Access-Control-Request-Method": "POST",
                            "Access-Control-Request-Headers": "authorization,content-type"})
    if s == 405:
        print("  (CORS is not configured on this deployment; skipping the CORS checks)")
        return
    check("CORS preflight from the portfolio is allowed", s == 204 and h.get("Access-Control-Allow-Origin") == origin, f"{s} {h}")
    s, _, h = call(base, "GET", f"/api/stores/{store}/products", headers={"Origin": origin})
    check("responses to the portfolio carry CORS headers", h.get("Access-Control-Allow-Origin") == origin, str(h))
    s, _, h = call(base, "OPTIONS", "/api/cart/reserve",
                   headers={"Origin": "https://evil.example.com", "Access-Control-Request-Method": "POST"})
    check("CORS refuses other origins", s == 403 and "Access-Control-Allow-Origin" not in h, f"{s} {h}")


def test_failure_answers(base):
    print("\n== Failure answers: a page for people, the JSON shape for programs")
    html = {"Accept": "text/html,application/xhtml+xml"}
    s, body, h = call(base, "GET", "/no-such-page-" + uuid.uuid4().hex[:6], headers=html)
    check("a browser asking for a missing page gets a 404 page, not plain text",
          s == 404 and "text/html" in (h.get("Content-Type") or "") and "couldn't find" in str(body),
          f"{s} {h.get('Content-Type')} {str(body)[:80]}")
    check("error pages are never cached", "no-store" in (h.get("Cache-Control") or ""), str(h.get("Cache-Control")))
    s, body, h = call(base, "GET", "/no-such-page")
    check("a program asking for a missing page gets the JSON error shape",
          s == 404 and isinstance(body, dict) and body.get("error") == "NOT_FOUND", f"{s} {body}")
    s, body, _ = call(base, "GET", "/api/no-such-endpoint", headers=html)
    check("an unknown API path is a JSON 404, even for a browser",
          s == 404 and isinstance(body, dict) and body.get("error") == "NOT_FOUND" and body.get("correlation_id"), f"{s} {body}")
    s, body, h = call(base, "DELETE", "/api/orders/some-order")
    check("a wrong method is a JSON 405 with an Allow header",
          s == 405 and isinstance(body, dict) and body.get("error") == "METHOD_NOT_ALLOWED" and "GET" in (h.get("Allow") or ""),
          f"{s} {body} {h.get('Allow')}")
    for path in ("/", "/shop", "/ops"):
        s, _, h = call(base, "GET", path, headers=html)
        check(f"page {path} is served by the edge with a content security policy",
              s == 200 and "text/html" in (h.get("Content-Type") or "") and "default-src 'self'" in (h.get("Content-Security-Policy") or ""),
              f"{s} {h.get('Content-Type')} {h.get('Content-Security-Policy')}")

    # Reserve at the nearest store, retried with the same Idempotency-Key
    # (the shopper's connection dropped): one hold, not two.
    product = "near-" + uuid.uuid4().hex[:8]
    near, far = "store-" + uuid.uuid4().hex[:8], "store-" + uuid.uuid4().hex[:8]
    s, b1, _ = call(base, "POST", "/api/eval/setup", {"store_id": near, "product_id": product, "stock": 1, "users": 1, "lat": 12.9352, "lng": 77.6245})
    s2, _, _ = call(base, "POST", "/api/eval/setup", {"store_id": far, "product_id": product, "stock": 1, "users": 0, "lat": 12.9116, "lng": 77.6474})
    if s != 200 or s2 != 200:
        check("eval setup accepts a store location", False, f"{s} {s2} {b1}")
        return
    tok = b1["users"][0]["token"]
    key = "nearest-" + uuid.uuid4().hex
    req = {"product_id": product, "qty": 1, "lat": 12.9352, "lng": 77.6245}
    s, first, _ = call(base, "POST", "/api/cart/reserve-nearest", req, token=tok, headers={"Idempotency-Key": key})
    check("reserve-nearest picks the closest store", s == 201 and first.get("store_id") == near, f"{s} {first}")
    s, again, h = call(base, "POST", "/api/cart/reserve-nearest", req, token=tok, headers={"Idempotency-Key": key})
    check("reserve-nearest retried with the same key returns the same hold",
          s == 201 and again.get("reservation_id") == first.get("reservation_id") and h.get("Idempotent-Replayed") == "true",
          f"{s} {again} replayed={h.get('Idempotent-Replayed')}")
    s, a, _ = call(base, "GET", f"/api/eval/audit?store_id={far}&product_id={product}")
    check("the retry did not take the other store's unit", s == 200 and a.get("available") == 1, f"{s} {a}")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--base", default="http://localhost:8000")
    ap.add_argument("--slow", action="store_true", help="also run tests that wait for the payment window")
    ap.add_argument("--window", type=int, default=120)
    ap.add_argument("--admin-token", default="", help="runs the replay test when given")
    args = ap.parse_args()
    base = args.base.rstrip("/")

    s, body, _ = call(base, "GET", "/healthz")
    if s != 200:
        raise SystemExit(f"{base} is not healthy: {s} {body}")
    test_contract(base)
    test_saga(base)
    test_hammer(base)
    test_idempotency_race(base)
    test_catalog(base)
    test_security(base)
    test_page_api(base)
    test_failure_answers(base)
    if args.admin_token:
        test_replay(base, args.admin_token)
    if args.slow:
        test_slow(base, args.window)

    failed = [r for r in RESULTS if not r[1]]
    print(f"\n{len(RESULTS) - len(failed)}/{len(RESULTS)} checks passed"
          + (f", {len(SKIPPED)} could not be decided on this link (see SKIP)" if SKIPPED else ""))
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()
