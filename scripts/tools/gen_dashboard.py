#!/usr/bin/env python3
"""Generates deploy/grafana/dashboards/blinkut.json (the provisioned dashboard).

Panels are defined here as data so the dashboard is reviewable in git:
    python3 scripts/tools/gen_dashboard.py
"""
import json
import pathlib

PROM = {"type": "prometheus", "uid": "prometheus"}
LOKI = {"type": "loki", "uid": "loki"}

panels = []
y = 0


def row(title):
    global y
    panels.append({"type": "row", "title": title, "collapsed": False,
                   "gridPos": {"h": 1, "w": 24, "x": 0, "y": y}, "id": len(panels) + 1})
    y += 1


def ts(title, exprs, x, w=8, h=8, unit="short", legend="{{service}}", stack=False, desc=""):
    panels.append({
        "type": "timeseries", "title": title, "description": desc, "datasource": PROM,
        "id": len(panels) + 1, "gridPos": {"h": h, "w": w, "x": x, "y": y},
        "fieldConfig": {"defaults": {"unit": unit, "custom": {"lineWidth": 1, "fillOpacity": 10,
                                                              "stacking": {"mode": "normal" if stack else "none"}}},
                        "overrides": []},
        "options": {"legend": {"displayMode": "list", "placement": "bottom"}, "tooltip": {"mode": "multi"}},
        "targets": [{"datasource": PROM, "expr": e, "legendFormat": lf, "refId": chr(65 + i)}
                    for i, (e, lf) in enumerate(exprs if isinstance(exprs[0], tuple) else [(exprs[0], legend)])],
    })


def stat(title, expr, x, w=4, h=4, unit="short", thresholds=None, desc=""):
    steps = thresholds or [{"color": "green", "value": None}]
    panels.append({
        "type": "stat", "title": title, "description": desc, "datasource": PROM, "id": len(panels) + 1,
        "gridPos": {"h": h, "w": w, "x": x, "y": y},
        "fieldConfig": {"defaults": {"unit": unit, "thresholds": {"mode": "absolute", "steps": steps}}, "overrides": []},
        "options": {"reduceOptions": {"calcs": ["lastNotNull"]}, "colorMode": "background", "graphMode": "area"},
        "targets": [{"datasource": PROM, "expr": expr, "refId": "A"}],
    })


def advance(h):
    global y
    y += h


RED = [{"color": "green", "value": None}, {"color": "red", "value": 1}]

row("Headline")
stat("Oversold (must be 0)", "sum(inventory_confirm_conflicts_total) or vector(0)", 0, thresholds=RED,
     desc="Confirmations that arrived after a reservation had ended. The design makes this impossible; it is watched anyway.")
stat("Gateway req/s", 'sum(rate(http_requests_total{service="gateway"}[1m]))', 4, unit="reqps")
stat("5xx share", '(sum(rate(http_requests_total{service="gateway",code=~"5.."}[1m])) or vector(0)) / clamp_min(sum(rate(http_requests_total{service="gateway"}[1m])), 1)', 8, unit="percentunit",
     thresholds=[{"color": "green", "value": None}, {"color": "orange", "value": 0.01}, {"color": "red", "value": 0.05}])
stat("Reserve p95", 'histogram_quantile(0.95, sum(rate(http_request_duration_seconds_bucket{service="inventory",route="POST /api/cart/reserve"}[1m])) by (le))', 12, unit="s")
stat("Read-model lag", 'histogram_quantile(0.95, sum(rate(consumer_event_age_seconds_bucket{group="catalog-projector"}[1m])) by (le))', 16, unit="s",
     desc="Time from an inventory change to the catalog read model applying it.")
stat("Dead letters 1h", "sum(increase(consumer_events_total{outcome=\"dlq\"}[1h])) or vector(0)", 20,
     thresholds=[{"color": "green", "value": None}, {"color": "orange", "value": 1}])
advance(4)

row("RED: rate, errors, duration")
ts("Requests per second by service", ['sum(rate(http_requests_total[1m])) by (service)'], 0, unit="reqps")
ts("Error rate (5xx/s) by service and route", [('sum(rate(http_requests_total{code=~"5.."}[1m])) by (service, route)', "{{service}} {{route}}")], 8, unit="reqps")
ts("p95 latency by service", [('histogram_quantile(0.95, sum(rate(http_request_duration_seconds_bucket[1m])) by (le, service))', "{{service}}")], 16, unit="s")
advance(8)
ts("Status codes at the gateway", [('sum(rate(http_requests_total{service="gateway"}[1m])) by (code)', "{{code}}")], 0, w=12, unit="reqps", stack=True)
ts("p95 latency by route", [('histogram_quantile(0.95, sum(rate(http_request_duration_seconds_bucket{service!="gateway"}[1m])) by (le, route))', "{{route}}")], 12, w=12, unit="s")
advance(8)

row("Flash sale: inventory and spike protection")
ts("Reserve outcomes", [("sum(rate(inventory_reserve_total[1m])) by (outcome)", "{{outcome}}")], 0, unit="ops", stack=True)
ts("Units moved", [("sum(rate(inventory_units_total[1m])) by (change, reason)", "{{change}} {{reason}}")], 8, unit="short")
ts("Load shed with 429 (by reason)", [("sum(rate(gateway_shed_total[1m])) by (reason)", "{{reason}}")], 16, unit="reqps", stack=True)
advance(8)
ts("Adaptive concurrency limit vs in-flight", [("gateway_concurrency_limit", "limit {{upstream}}"), ("gateway_inflight_requests", "in flight {{upstream}}")], 0, w=12)
ts("Waiting room decisions", [("sum(rate(gateway_waiting_room_total[1m])) by (decision)", "{{decision}}")], 12, w=12, unit="ops")
advance(8)

row("Checkout saga and payments")
ts("Saga transitions", [("sum(rate(checkout_saga_total[1m])) by (transition)", "{{transition}}")], 0, unit="ops")
ts("Payment webhooks by result", [("sum(rate(payment_webhooks_total[1m])) by (result)", "{{result}}")], 8, unit="ops")
ts("Provider: deliveries and errors", [("sum(rate(mock_webhook_deliveries_total[1m])) by (result)", "delivery {{result}}"),
                                       ("sum(rate(payment_provider_errors_total[1m])) by (op)", "provider error {{op}}")], 16, unit="ops")
advance(8)

row("Events: outbox, consumers, read model")
ts("Outbox pending and publish lag p95", [("outbox_pending", "pending {{service}}"),
                                          ('histogram_quantile(0.95, sum(rate(outbox_publish_lag_seconds_bucket[1m])) by (le, service))', "lag p95 {{service}}")], 0)
ts("Consumer outcomes", [("sum(rate(consumer_events_total[1m])) by (group, outcome)", "{{group}} {{outcome}}")], 8, unit="ops")
ts("End-to-end event age p95 by consumer", [('histogram_quantile(0.95, sum(rate(consumer_event_age_seconds_bucket[1m])) by (le, group))', "{{group}}")], 16, unit="s")
advance(8)
ts("Catalog reads by cache level", [("sum(rate(catalog_cache_lookups_total[1m])) by (source)", "{{source}}")], 0, w=12, unit="ops", stack=True)
ts("Notifications", [("sum(rate(notifications_total[1m])) by (kind, result)", "{{kind}} {{result}}")], 12, w=12, unit="ops")
advance(8)

row("Logs")
panels.append({
    "type": "logs", "title": "Errors and warnings (all services)", "datasource": LOKI, "id": len(panels) + 1,
    "gridPos": {"h": 10, "w": 24, "x": 0, "y": y},
    "options": {"showTime": True, "wrapLogMessage": True, "sortOrder": "Descending"},
    "targets": [{"datasource": LOKI, "expr": '{project="blinkut", level=~"error|warn"}', "refId": "A"}],
})
advance(10)

dash = {
    "uid": "blinkut-flash-sale", "title": "Blinkut flash sale", "tags": ["blinkut"], "timezone": "Asia/Kolkata",
    "schemaVersion": 39, "version": 1, "refresh": "5s", "time": {"from": "now-30m", "to": "now"},
    "panels": panels,
}
out = pathlib.Path(__file__).resolve().parents[2] / "deploy/grafana/dashboards/blinkut.json"
out.write_text(json.dumps(dash, indent=2) + "\n")
print(f"wrote {out} with {len(panels)} panels")
