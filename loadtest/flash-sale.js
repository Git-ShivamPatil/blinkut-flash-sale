// Flash-sale load test (k6).
//
//   k6 run -e BASE_URL=https://<live-host> loadtest/flash-sale.js                 # full run
//   k6 run -e BASE_URL=https://<live-host> -e PROFILE=smoke loadtest/flash-sale.js # smaller re-run
//
// What it does
//   setup:    seeds hot products at several stores (POST /api/eval/setup) and
//             collects user tokens.
//   browse:   catalog reads (the CQRS read model), most of the traffic.
//   buy:      reserve 1 unit of a hot product, then checkout with an
//             Idempotency-Key; the mock provider settles the payment by webhook
//             (about 10% declined, which exercises compensation).
//   teardown: waits for webhooks, then audits every product: units sold and
//             held can never exceed the seeded stock. The oversell count must
//             be 0 (a threshold), and the run fails otherwise.
//
// Expected outcomes are not errors: 409 (sold out) and 429 (shed with
// Retry-After) are the system working as designed; only 5xx and unexpected
// 4xx count as failures.

import http from 'k6/http';
import { check, sleep } from 'k6';
import { Counter, Trend } from 'k6/metrics';

const BASE = (__ENV.BASE_URL || 'http://localhost:8000').replace(/\/$/, '');
const PROFILE = __ENV.PROFILE || 'full';

const profiles = {
  // Peak arrival rate in requests per second for each scenario.
  smoke: { browse: 150, buy: 50, ramp: '20s', hold: '40s', stores: 4, products: 2, stock: 200, users: 400 },
  full: { browse: 2400, buy: 600, ramp: '1m', hold: '2m', stores: 20, products: 3, stock: 500, users: 4000 },
};
const P = profiles[PROFILE];
if (!P) throw new Error(`unknown PROFILE ${PROFILE}`);

const reserveOK = new Counter('reserve_ok');
const reserveSoldOut = new Counter('reserve_sold_out');
const shed = new Counter('shed_429');
const checkoutOK = new Counter('checkout_ok');
const serverErrors = new Counter('server_errors');
const oversell = new Counter('oversell_count');
const reserveLatency = new Trend('reserve_latency', true);
const checkoutLatency = new Trend('checkout_latency', true);
const browseLatency = new Trend('browse_latency', true);

http.setResponseCallback(http.expectedStatuses({ min: 200, max: 299 }, 304, 409, 429));

export const options = {
  discardResponseBodies: false,
  setupTimeout: '3m',
  teardownTimeout: '3m',
  scenarios: {
    browse: {
      executor: 'ramping-arrival-rate', exec: 'browse', startRate: 10, timeUnit: '1s',
      preAllocatedVUs: 100, maxVUs: 1500,
      stages: [{ target: P.browse, duration: P.ramp }, { target: P.browse, duration: P.hold }, { target: 0, duration: '10s' }],
    },
    buy: {
      executor: 'ramping-arrival-rate', exec: 'buy', startRate: 5, timeUnit: '1s',
      preAllocatedVUs: 100, maxVUs: 1500,
      stages: [{ target: P.buy, duration: P.ramp }, { target: P.buy, duration: P.hold }, { target: 0, duration: '10s' }],
    },
  },
  thresholds: {
    oversell_count: ['count==0'],
    http_req_failed: ['rate<0.01'],
    browse_latency: ['p(95)<150'],
    reserve_latency: ['p(95)<300'],
    checkout_latency: ['p(95)<600'],
  },
  summaryTrendStats: ['avg', 'med', 'p(90)', 'p(95)', 'p(99)', 'max'],
};

const json = { headers: { 'Content-Type': 'application/json' } };

export function setup() {
  const run = Date.now().toString(36);
  const targets = [];
  let tokens = [];
  for (let s = 0; s < P.stores; s++) {
    for (let p = 0; p < P.products; p++) {
      const store = `lt-${run}-store-${s}`;
      const product = `lt-sku-${p}`;
      const users = Math.ceil(P.users / (P.stores * P.products));
      const body = JSON.stringify({
        store_id: store, product_id: product, stock: P.stock, users, name: `Festival box ${p}`, price: 29900,
      });
      let res = http.post(`${BASE}/api/eval/setup`, body, json);
      for (let i = 0; i < 10 && res.status === 429; i++) {
        sleep(Number(res.headers['Retry-After'] || 1)); // the setup hook is rate limited too
        res = http.post(`${BASE}/api/eval/setup`, body, json);
      }
      if (res.status !== 200) throw new Error(`setup failed: ${res.status} ${res.body}`);
      targets.push({ store, product });
      tokens = tokens.concat(res.json('users').map((u) => u.token));
    }
  }
  return { targets, tokens, seeded: P.stock };
}

function pick(arr) {
  return arr[Math.floor(Math.random() * arr.length)];
}

export function browse(data) {
  const t = pick(data.targets);
  const res = http.get(`${BASE}/api/stores/${t.store}/products`, { tags: { name: 'GET /api/stores/:id/products' } });
  browseLatency.add(res.timings.duration);
  if (res.status >= 500) serverErrors.add(1);
  check(res, { 'catalog 200/304': (r) => r.status === 200 || r.status === 304 || r.status === 429 });
}

export function buy(data) {
  const t = pick(data.targets);
  const token = pick(data.tokens);
  const auth = { headers: { 'Content-Type': 'application/json', Authorization: `Bearer ${token}` } };

  const r = http.post(`${BASE}/api/cart/reserve`, JSON.stringify({ store_id: t.store, product_id: t.product, qty: 1 }),
    Object.assign({ tags: { name: 'POST /api/cart/reserve' } }, auth));
  reserveLatency.add(r.timings.duration);
  if (r.status === 409) { reserveSoldOut.add(1); return; }
  if (r.status === 429) { shed.add(1); return; }
  if (r.status >= 500) { serverErrors.add(1); return; }
  if (!check(r, { 'reserve 201': (x) => x.status === 201 })) return;
  reserveOK.add(1);

  const key = `lt-${__VU}-${__ITER}-${Date.now()}`;
  const c = http.post(`${BASE}/api/checkout`, JSON.stringify({ reservation_id: r.json('reservation_id') }), {
    headers: Object.assign({}, auth.headers, { 'Idempotency-Key': key, 'X-Mock-Payment': 'random' }),
    tags: { name: 'POST /api/checkout' },
  });
  checkoutLatency.add(c.timings.duration);
  if (c.status === 429) { shed.add(1); return; }
  if (c.status >= 500) { serverErrors.add(1); return; }
  if (check(c, { 'checkout 201': (x) => x.status === 201 })) checkoutOK.add(1);
}

export function teardown(data) {
  sleep(15); // let delayed webhooks settle
  let over = 0;
  let sold = 0;
  let held = 0;
  for (const t of data.targets) {
    const a = http.get(`${BASE}/api/eval/audit?store_id=${t.store}&product_id=${t.product}`).json();
    const beyond = Math.max(0, a.sold + a.reserved - a.total);
    over += Math.max(a.oversold, beyond);
    sold += a.sold;
    held += a.reserved;
    if (!a.consistent) over += 1; // a counter mismatch is treated as a failure too
  }
  oversell.add(over);
  console.log(`audit: ${data.targets.length} products, seeded ${data.seeded} each, sold ${sold}, still held ${held}, oversold ${over}`);
}

export function handleSummary(data) {
  const m = data.metrics;
  const v = (name, stat) => (m[name] && m[name].values[stat] !== undefined ? m[name].values[stat] : 0);
  const durationS = data.state.testRunDurationMs / 1000;
  const report = {
    profile: PROFILE,
    base_url: BASE,
    finished_at: new Date().toISOString(),
    duration_s: Math.round(durationS),
    requests: v('http_reqs', 'count'),
    rps_avg: Math.round(v('http_reqs', 'rate')),
    error_rate: v('http_req_failed', 'rate'),
    p95_ms: {
      all: Math.round(v('http_req_duration', 'p(95)')),
      browse: Math.round(v('browse_latency', 'p(95)')),
      reserve: Math.round(v('reserve_latency', 'p(95)')),
      checkout: Math.round(v('checkout_latency', 'p(95)')),
    },
    reserve_ok: v('reserve_ok', 'count'),
    reserve_sold_out: v('reserve_sold_out', 'count'),
    shed_429: v('shed_429', 'count'),
    checkout_ok: v('checkout_ok', 'count'),
    server_errors: v('server_errors', 'count'),
    oversell_count: v('oversell_count', 'count'),
    thresholds_passed: Object.values(m).every((x) => !x.thresholds || Object.values(x.thresholds).every((t) => t.ok)),
  };
  const md = [
    `# Load test result (${PROFILE})`,
    '',
    `Target: ${BASE} · finished ${report.finished_at} · ${report.duration_s} s`,
    '',
    '| Metric | Value |',
    '| --- | --- |',
    `| Requests | ${report.requests} |`,
    `| Average requests/s | ${report.rps_avg} |`,
    `| Error rate (5xx and unexpected 4xx) | ${(report.error_rate * 100).toFixed(2)}% |`,
    `| p95 all / browse / reserve / checkout (ms) | ${report.p95_ms.all} / ${report.p95_ms.browse} / ${report.p95_ms.reserve} / ${report.p95_ms.checkout} |`,
    `| Reservations granted / sold out (409) / shed (429) | ${report.reserve_ok} / ${report.reserve_sold_out} / ${report.shed_429} |`,
    `| Checkouts created | ${report.checkout_ok} |`,
    `| **Oversell count** | **${report.oversell_count}** |`,
    `| Thresholds passed | ${report.thresholds_passed} |`,
    '',
  ].join('\n');
  const stamp = report.finished_at.replace(/[:.]/g, '-');
  const out = {
    stdout: md + '\n',
  };
  out[`loadtest/results/${PROFILE}-${stamp}.json`] = JSON.stringify(report, null, 2);
  out[`loadtest/results/${PROFILE}-${stamp}.md`] = md;
  return out;
}
