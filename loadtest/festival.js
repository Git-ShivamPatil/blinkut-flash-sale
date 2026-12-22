// Festival-scale run: the brief's own scenario.
//
//   k6 run -e BASE_URL=https://<host> -e ADMIN_TOKEN=<token> loadtest/festival.js
//
// 500 dark stores × 20 hot products = 10,000 stock rows and 50,000 units,
// dropped at once (one bulk seed). Buyers pick a random store and product
// and keep buying until everything is gone; browsers read random store pages.
// At the end the whole festival is audited in one query: units sold or held
// beyond stock (must be 0), counters that disagree with their reservations
// (must be 0), and the catalog read model against inventory.

import http from 'k6/http';
import { check, sleep } from 'k6';
import { Counter } from 'k6/metrics';

const BASE = (__ENV.BASE_URL || 'http://localhost:8000').replace(/\/$/, '');
const ADMIN = __ENV.ADMIN_TOKEN || '';
const STORES = Number(__ENV.STORES || 500);
const PRODUCTS = Number(__ENV.PRODUCTS || 20);
const UNITS = Number(__ENV.UNITS_PER_STOCK || 5);
const BUY_RPS = Number(__ENV.BUY_RPS || 400);
const BROWSE_RPS = Number(__ENV.BROWSE_RPS || 800);
const DURATION = __ENV.DURATION || '3m';

const reserved = new Counter('festival_reserved');
const soldOut = new Counter('festival_sold_out');
const shed = new Counter('festival_shed');
const checkouts = new Counter('festival_checkouts');
const oversell = new Counter('oversell_count');
const mismatched = new Counter('mismatched_skus');

http.setResponseCallback(http.expectedStatuses({ min: 200, max: 299 }, 304, 409, 429));

export const options = {
  setupTimeout: '5m',
  teardownTimeout: '5m',
  scenarios: {
    buy: {
      executor: 'ramping-arrival-rate', exec: 'buy', startRate: 50, timeUnit: '1s', preAllocatedVUs: 200, maxVUs: 2000,
      stages: [{ target: BUY_RPS, duration: '20s' }, { target: BUY_RPS, duration: DURATION }],
    },
    browse: {
      executor: 'constant-arrival-rate', exec: 'browse', rate: BROWSE_RPS, timeUnit: '1s', duration: DURATION,
      preAllocatedVUs: 200, maxVUs: 2000,
    },
  },
  thresholds: {
    oversell_count: ['count==0'],
    mismatched_skus: ['count==0'],
    http_req_failed: ['rate<0.01'],
  },
};

const admin = { headers: { 'Content-Type': 'application/json', 'X-Admin-Token': ADMIN } };
const pad = (n, w) => String(n).padStart(w, '0');
const productId = (i) => `fest-${pad(i, 2)}`;

export function setup() {
  if (!ADMIN) throw new Error('set ADMIN_TOKEN');
  const products = [];
  for (let i = 1; i <= PRODUCTS; i++) {
    products.push({ id: productId(i), name: `Festival box ${i}`, price: 19900 + i * 1000, is_flash: true });
  }
  const t0 = Date.now();
  const seed = http.post(`${BASE}/api/admin/seed-festival`, JSON.stringify({ stores: STORES, products, units_per_stock: UNITS }), admin);
  if (seed.status !== 200) throw new Error(`seed failed: ${seed.status} ${seed.body}`);
  const seededMs = Date.now() - t0;

  // How long until the read model shows every stock row (events through the outbox, Redpanda, projector).
  let catalogMs = -1;
  for (let i = 0; i < 300; i++) {
    const s = http.get(`${BASE}/api/admin/catalog/summary?product_prefix=fest-`, admin).json();
    if (s.skus === STORES * PRODUCTS && s.available === STORES * PRODUCTS * UNITS) { catalogMs = Date.now() - t0; break; }
    sleep(0.2);
  }
  const users = http.post(`${BASE}/api/eval/setup`, JSON.stringify({ store_id: 'users-pool', product_id: 'users-pool', stock: 0, users: 5000 }),
    { headers: { 'Content-Type': 'application/json' } }).json('users');
  console.log(`seeded ${seed.json('stock_rows')} stock rows (${seed.json('units')} units) in ${seededMs} ms; catalog had all of them after ${catalogMs} ms`);
  return { tokens: users.map((u) => u.token), seededMs, catalogMs };
}

const pick = (n) => 1 + Math.floor(Math.random() * n);

export function buy(data) {
  const store = `store-${pad(pick(STORES), 3)}`;
  const product = productId(pick(PRODUCTS));
  const token = data.tokens[Math.floor(Math.random() * data.tokens.length)];
  const auth = { 'Content-Type': 'application/json', Authorization: `Bearer ${token}` };
  const r = http.post(`${BASE}/api/cart/reserve`, JSON.stringify({ store_id: store, product_id: product, qty: 1 }),
    { headers: auth, tags: { name: 'reserve' } });
  if (r.status === 409) { soldOut.add(1); return; }
  if (r.status === 429) { shed.add(1); return; }
  if (!check(r, { 'reserve 201': (x) => x.status === 201 })) return;
  reserved.add(1);
  const c = http.post(`${BASE}/api/checkout`, JSON.stringify({ reservation_id: r.json('reservation_id') }),
    { headers: Object.assign({ 'Idempotency-Key': `fest-${__VU}-${__ITER}`, 'X-Mock-Payment': 'random' }, auth), tags: { name: 'checkout' } });
  if (c.status === 201) checkouts.add(1);
}

export function browse() {
  http.get(`${BASE}/api/stores/store-${pad(pick(STORES), 3)}/products`, { tags: { name: 'catalog' } });
}

export function teardown(data) {
  // Let delayed webhooks, compensations and the read model settle.
  const getJSON = (url) => {
    const r = http.get(url, Object.assign({ timeout: '30s' }, admin));
    return r.status === 200 && r.body ? r.json() : null;
  };
  let inv = {};
  let cat = {};
  for (let i = 0; i < 60; i++) {
    sleep(2);
    inv = getJSON(`${BASE}/api/admin/audit-summary?product_prefix=fest-`) || inv;
    cat = getJSON(`${BASE}/api/admin/catalog/summary?product_prefix=fest-`) || cat;
    if (inv.skus && inv.reserved === 0 && cat.sold === inv.sold && cat.available === inv.available) break;
  }
  if (!inv.skus) throw new Error('could not read the festival audit');
  oversell.add(inv.oversold_units + inv.broken_counters);
  mismatched.add(inv.mismatched_skus + (cat.sold === inv.sold && cat.available === inv.available ? 0 : 1));
  console.log(`festival audit: ${JSON.stringify(inv)}`);
  console.log(`catalog read model: ${JSON.stringify(cat)}`);
  console.log(`sell-through: ${inv.sold} of ${inv.total} units (${((100 * inv.sold) / inv.total).toFixed(1)}%), ${inv.sold_out_skus} of ${inv.skus} stock rows sold out`);
}

export function handleSummary(d) {
  const m = d.metrics;
  const v = (n, s) => (m[n] && m[n].values[s] !== undefined ? m[n].values[s] : 0);
  const report = {
    finished_at: new Date().toISOString(),
    target: BASE,
    shape: `${STORES} stores × ${PRODUCTS} products × ${UNITS} units = ${STORES * PRODUCTS * UNITS} units`,
    requests: v('http_reqs', 'count'),
    rps_avg: Math.round(v('http_reqs', 'rate')),
    error_rate: v('http_req_failed', 'rate'),
    p95_ms: Math.round(v('http_req_duration', 'p(95)')),
    reserved: v('festival_reserved', 'count'),
    sold_out_answers: v('festival_sold_out', 'count'),
    shed_429: v('festival_shed', 'count'),
    checkouts: v('festival_checkouts', 'count'),
    oversell_count: v('oversell_count', 'count'),
    mismatched_skus: v('mismatched_skus', 'count'),
  };
  const stamp = report.finished_at.replace(/[:.]/g, '-');
  const md = `# Festival-scale run\n\n${report.shape}, target ${BASE}\n\n| Metric | Value |\n| --- | --- |\n` +
    Object.entries(report).map(([k, val]) => `| ${k} | ${typeof val === 'number' && k === 'error_rate' ? (val * 100).toFixed(2) + '%' : val} |`).join('\n') + '\n';
  const out = { stdout: md };
  out[`loadtest/results/festival-${stamp}.json`] = JSON.stringify(report, null, 2);
  out[`loadtest/results/festival-${stamp}.md`] = md;
  return out;
}
