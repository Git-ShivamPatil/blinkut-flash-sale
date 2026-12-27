// The storefront: a shopper's whole flash-sale journey on the live API,
// with every failure shown the way a shopper should meet it.
//
// Rules this page follows, because a shop under a spike must:
//   - every write carries an Idempotency-Key made once per intent and reused
//     on every retry (double clicks, refreshes, timeouts never buy twice);
//   - automatic retries honour Retry-After and back off with jitter;
//   - countdowns use the server's clock, not the device's;
//   - the session lives in sessionStorage, so a refresh resumes mid-payment;
//   - nothing from a response is inserted as HTML.

import { api, ApiError, newKey, serverNow, onCall } from './api.js';
import { FAILURES, failureFor } from './failures.js';
import { h, money, clock, time, retrying, failureCard, sleep } from './ui.js';

const KEY = 'blinkut:shop:v1';
const HOME = { name: 'Koramangala', lat: 12.9352, lng: 77.6245 };
const NEAR = { name: 'HSR Layout', lat: 12.9116, lng: 77.6474 };
const SCENARIOS = [
  { id: 'succeed', label: 'Bank approves', tech: 'signed payment.succeeded webhook after 0.3–1.5 s' },
  { id: 'fail', label: 'Card is declined', tech: 'payment.failed webhook → order cancelled, units returned' },
  { id: 'duplicate', label: 'Bank sends the approval twice', tech: 'the same signed webhook arrives twice; applied once' },
  { id: 'drop', label: "Bank's message gets lost", tech: 'no webhook; at the 2:00 deadline checkout asks the provider and confirms' },
  { id: 'timeout', label: 'Bank never answers', tech: 'no decision; cancelled at the 2:00 deadline, units returned' },
  { id: 'late', label: 'Bank approves after we gave up', tech: 'success about 15 s after the deadline → automatic refund' },
];
const $ = (id) => document.getElementById(id);

let st = load();
const ui = { busy: false, watching: false, product: null, page: null, holdTimer: 0, dueTimer: 0, orderSig: '', checkingHold: false };

// The call log is kept for the tab's lifetime, so it is still there after a refresh.
const CALLS = 'blinkut:shop:calls';
const calls = (() => { try { return JSON.parse(sessionStorage.getItem(CALLS)) || []; } catch { return []; } })();

function load() {
  try { const s = JSON.parse(sessionStorage.getItem(KEY)); return s && s.v === 1 ? s : null; } catch { return null; }
}
function save() {
  try { if (st) sessionStorage.setItem(KEY, JSON.stringify(st)); else sessionStorage.removeItem(KEY); } catch { /* private mode: no resume */ }
}
const asApiError = (err) => (err instanceof ApiError ? err : new ApiError({ code: 'INTERNAL', message: String((err && err.message) || err) }));
const ctx = () => ({ ttlText: '5 minutes', windowText: 'two minutes' });

function msg(area, node) { $(`msg-${area}`).replaceChildren(...(node ? [node] : [])); }

// Shown when the shop view opens again: refresh the shelf, nothing else.
export function shown() { if (st && !ui.busy) loadProduct({ quiet: true }); }
function info(title, text, tone = 'info') {
  return h('div', { class: `state ${tone}` }, h('h3', { text: title }), h('p', { text }));
}
function setBusy(b) {
  ui.busy = b;
  document.querySelectorAll('[data-busy]').forEach((el) => { el.disabled = b || el.dataset.blocked === 'true'; });
}

// ---------------------------------------------------------------- start

async function openStore() {
  if (ui.busy) return;
  setBusy(true);
  msg('start', h('p', { class: 'muted', text: 'Opening the store…' }));
  const id = Math.random().toString(36).slice(2, 8);
  const storeA = `demo-${id}-kor`;
  const storeB = `demo-${id}-hsr`;
  const product = `diya-${id}`;
  try {
    const wait = (err, s, n) => msg('start', failureCard(err, { wait: s, attempt: n, maxAttempts: 5 }));
    const a = await retrying(() => api('/api/eval/setup', {
      method: 'POST', label: 'Open the demo store',
      body: { store_id: storeA, product_id: product, stock: 3, users: 4, name: 'Festival diya set', price: 14900, is_flash: true, lat: HOME.lat, lng: HOME.lng },
    }), { attempts: 5, onWait: wait });
    await retrying(() => api('/api/eval/setup', {
      method: 'POST', label: 'Stock a second store nearby',
      body: { store_id: storeB, product_id: product, stock: 5, users: 0, lat: NEAR.lat, lng: NEAR.lng },
    }), { attempts: 5, onWait: wait });
    const [me, ...others] = a.data.users;
    st = { v: 1, storeA, storeB, product, me, others, scenario: 'succeed', reservation: null, reserveKey: null, reserveQty: 1, checkoutKey: null, orderId: null };
    save();
    msg('start', null);
    show();
    await loadProduct();
  } catch (err) {
    msg('start', failureCard(asApiError(err), { ctx: ctx(), actions: [{ label: 'Try again', primary: true, onClick: openStore }] }));
  } finally {
    setBusy(false);
  }
}

function startOver() {
  calls.length = 0;
  try { sessionStorage.removeItem(CALLS); } catch { /* ignore */ }
  $('calls').replaceChildren(h('li', { class: 'muted small', text: 'No calls yet.' }));
  clearInterval(ui.holdTimer);
  clearInterval(ui.dueTimer);
  st = null;
  save();
  ['product', 'cart', 'order', 'tricks'].forEach((a) => msg(a, null));
  ui.orderSig = '';
  show();
}

function show() {
  $('start').hidden = !!st;
  $('product').hidden = !st;
  $('cart').hidden = !(st && st.reservation && !st.orderId);
  $('order').hidden = !(st && st.orderId);
  document.querySelectorAll('.trick[data-trick]').forEach((b) => { b.disabled = !st; });
}

// ---------------------------------------------------------------- product

// The catalog is a read model fed by events, usually a fraction of a second
// behind inventory; after a change, look again shortly.
function refreshSoon() {
  [700, 2000].forEach((ms) => setTimeout(() => { if (st) loadProduct({ quiet: true }); }, ms));
}

async function loadProduct({ quiet = false } = {}) {
  try {
    const { data } = await api(`/api/stores/${encodeURIComponent(st.storeA)}/products?limit=50`, { label: 'Read the catalog', quiet });
    ui.page = data;
    ui.product = (data.products || []).find((p) => p.product_id === st.product) || null;
    renderProduct();
  } catch (err) {
    if (!quiet) msg('product', failureCard(asApiError(err), { ctx: ctx(), actions: [{ label: 'Try again', primary: true, onClick: () => loadProduct() }] }));
  }
}

function shelf(p) {
  const units = [];
  for (let i = 0; i < Math.min(p.total, 24); i++) {
    const kind = i < p.sold ? 'sold' : (i < p.sold + p.reserved ? 'held' : 'free');
    units.push(h('i', { class: `unit ${kind}`, title: kind === 'free' ? 'on the shelf' : kind === 'held' ? 'held in a cart' : 'sold' }));
  }
  return h('div', { class: 'shelf', 'aria-hidden': 'true' }, units);
}

function renderProduct() {
  const body = $('product-body');
  const p = ui.product;
  if (!p) {
    body.replaceChildren(h('p', { class: 'muted', text: 'The catalog has not caught up with the new product yet. Refreshing…' }));
    setTimeout(() => loadProduct({ quiet: true }), 800);
    return;
  }
  const left = p.available;
  const status = left <= 0 ? h('span', { class: 'badge bad', text: 'Sold out here' })
    : left === 1 ? h('span', { class: 'badge warn', text: 'Only 1 left' })
      : h('span', { class: 'badge ok', text: `${left} left` });
  const qty = h('select', { class: 'qty', id: 'qty', 'aria-label': 'Quantity' },
    [1, 2, 3, 4].map((n) => h('option', { value: String(n), text: `Qty ${n}`, selected: n === (st.reserveQty || 1) })));
  // The choice is kept, so it is still selected after a refresh or a trip to another page.
  qty.addEventListener('change', () => { st.reserveQty = Number(qty.value); st.reserveKey = null; save(); });
  const hasCart = !!(st.reservation && !st.orderId);
  const add = h('button', { class: 'btn', type: 'button', id: 'add', 'data-busy': '', 'data-blocked': String(hasCart), onclick: addToCart, text: hasCart ? 'In your cart' : 'Add to cart' });
  add.disabled = ui.busy || hasCart;
  body.replaceChildren(
    h('div', { class: 'product' },
      h('div', { class: 'art', 'aria-hidden': 'true' }, diya()),
      h('div', {},
        h('div', { class: 'row', style: 'gap:8px' }, h('span', { class: 'badge info', text: 'Flash deal' }), status),
        h('h3', { style: 'margin-top:6px', text: p.name }),
        h('div', { class: 'price', text: money(p.price, p.currency) }),
        h('p', { class: 'small muted', style: 'margin:2px 0 0', text: `Blinkut ${HOME.name} dark store` }))),
    shelf(p),
    h('div', { class: 'legend' }, h('span', {}, h('i', { class: 'free' }), 'on the shelf'), h('span', {}, h('i', { class: 'held' }), 'in someone\'s cart'), h('span', {}, h('i', { class: 'sold' }), 'sold')),
    h('div', { class: 'row', style: 'margin-top:14px' }, qty, add,
      h('button', { class: 'btn secondary small', type: 'button', onclick: () => loadProduct(), text: 'Refresh stock' }),
      h('button', { class: 'btn secondary small', type: 'button', onclick: startOver, text: 'Start over' })),
    h('details', { class: 'tech' }, h('summary', { text: 'Technical details' }),
      h('p', { text: 'The shelf comes from the catalog read model (CQRS): inventory publishes every stock change as an event through its outbox, and the catalog projector applies it, usually within a second. It is a fast copy for reading; the reserve itself always asks inventory, the source of truth, so a slightly old count can never cause an oversell.' }),
      h('dl', { class: 'kv' },
        h('dt', { text: 'store' }), h('dd', { text: st.storeA }),
        h('dt', { text: 'product' }), h('dd', { text: st.product }),
        h('dt', { text: 'stock' }), h('dd', { text: `total ${p.total} · available ${p.available} · reserved ${p.reserved} · sold ${p.sold} · version ${p.version}` }),
        h('dt', { text: 'read model as of' }), h('dd', { text: `${ui.page && ui.page.as_of ? time(ui.page.as_of) : '?'}${ui.page && ui.page.stale ? ' (stale: served from cache while the database is slow)' : ''}` }))),
  );
}

function diya() {
  const ns = 'http://www.w3.org/2000/svg';
  const svg = document.createElementNS(ns, 'svg');
  svg.setAttribute('viewBox', '0 0 64 64');
  svg.setAttribute('width', '60');
  svg.setAttribute('height', '60');
  const flame = document.createElementNS(ns, 'path');
  flame.setAttribute('d', 'M32 8c6 8 7 13 0 20-7-7-6-12 0-20z');
  flame.setAttribute('fill', '#f5a623');
  const bowl = document.createElementNS(ns, 'path');
  bowl.setAttribute('d', 'M8 34h48c-2 12-12 20-24 20S10 46 8 34z');
  bowl.setAttribute('fill', '#c4542b');
  svg.append(flame, bowl);
  return svg;
}

// ---------------------------------------------------------------- cart

async function addToCart({ auto = false } = {}) {
  if (ui.busy && !auto) return;
  const qty = Number(($('qty') || {}).value || 1);
  // One key per intent: a retry of this click reuses it, a new quantity is a new intent.
  if (!st.reserveKey || st.reserveQty !== qty) { st.reserveKey = newKey('reserve'); st.reserveQty = qty; }
  save();
  setBusy(true);
  msg('product', h('p', { class: 'muted', text: 'Reserving…' }));
  try {
    const { data, meta } = await retrying(() => api('/api/cart/reserve', {
      method: 'POST', token: st.me.token, idempotencyKey: st.reserveKey, label: 'Add to cart',
      body: { store_id: st.storeA, product_id: st.product, qty },
    }), { attempts: 8, onWait: (err, s, n) => msg('product', failureCard(err, { ctx: ctx(), wait: s, attempt: n, maxAttempts: 8 })) });
    st.reservation = { id: data.reservation_id, qty: data.qty, expiresAt: data.expires_at, createdAt: data.created_at, store: data.store_id, storeName: HOME.name, replayed: meta.replayed };
    st.reserveKey = null;
    st.checkoutKey = null;
    save();
    msg('product', null);
    show();
    renderCart();
    refreshSoon();
  } catch (e) {
    const err = asApiError(e);
    if (failureFor(err).retry !== 'auto') st.reserveKey = null; // a definite no; a retryable failure keeps its key
    save();
    const actions = [];
    if (err.code === 'SOLD_OUT' || err.code === 'INSUFFICIENT_STOCK') actions.push({ label: `Find it nearby (${qty})`, primary: true, onClick: () => reserveNearest(qty) });
    if (err.code === 'UNAUTHORIZED') actions.push({ label: 'Start again', primary: true, onClick: startOver });
    if (failureFor(err).retry === 'auto') actions.push({ label: 'Try again', primary: true, onClick: () => addToCart() });
    msg('product', failureCard(err, { ctx: ctx(), actions }));
    loadProduct({ quiet: true });
  } finally {
    setBusy(false);
    renderProduct();
  }
}

async function reserveNearest(qty) {
  if (ui.busy) return;
  const key = newKey('nearest');
  setBusy(true);
  msg('product', h('p', { class: 'muted', text: 'Looking for the closest store with stock…' }));
  try {
    const { data, meta } = await retrying(() => api('/api/cart/reserve-nearest', {
      method: 'POST', token: st.me.token, idempotencyKey: key, label: 'Reserve at the nearest store',
      body: { product_id: st.product, qty, lat: HOME.lat, lng: HOME.lng },
    }), { attempts: 6, onWait: (err, s, n) => msg('product', failureCard(err, { ctx: ctx(), wait: s, attempt: n, maxAttempts: 6 })) });
    const name = data.store_id === st.storeB ? NEAR.name : data.store_id === st.storeA ? HOME.name : data.store_id;
    st.reservation = { id: data.reservation_id, qty: data.qty, expiresAt: data.expires_at, createdAt: data.created_at, store: data.store_id, storeName: name, distanceKm: data.distance_km, replayed: meta.replayed };
    st.checkoutKey = null;
    save();
    msg('product', h('div', { class: 'state ok' },
      h('h3', { text: `Found it ${data.distance_km} km away` }),
      h('p', { text: `${HOME.name} is sold out, so we reserved ${data.qty} at ${name}. Same price, a few minutes longer to deliver.` }),
      h('details', { class: 'tech' }, h('summary', { text: 'Technical details' }),
        h('p', { text: 'POST /api/cart/reserve-nearest ranks stores that have the product by great-circle distance (haversine in SQL) and walks them closest first, each with the same atomic conditional UPDATE, because stock can sell out between the lookup and the reserve. The Idempotency-Key goes to every attempt, so a retry returns this hold instead of taking a second one.' }),
        h('dl', { class: 'kv' }, (data.stores_tried || []).flatMap((c) => [h('dt', { text: c.store_id }), h('dd', { text: `${c.distance_km} km · had ${c.available}` })])))));
    show();
    renderCart();
  } catch (e) {
    const err = asApiError(e);
    msg('product', failureCard(err, { ctx: ctx(), actions: err.code === 'UNAUTHORIZED' ? [{ label: 'Start again', primary: true, onClick: startOver }] : [] }));
  } finally {
    setBusy(false);
    renderProduct();
  }
}

function renderCart() {
  const r = st && st.reservation;
  if (!r || st.orderId) { clearInterval(ui.holdTimer); show(); return; }
  const timer = h('div', { class: 'timer', id: 'hold-left', text: '–:––' });
  const bar = h('i', { id: 'hold-bar' });
  const choices = SCENARIOS.map((s) => h('label', {},
    h('input', { type: 'radio', name: 'scenario', value: s.id, checked: st.scenario === s.id, onchange: () => { st.scenario = s.id; save(); } }),
    h('span', { text: s.label }), h('small', { text: s.tech })));
  const pay = h('button', { class: 'btn', type: 'button', id: 'pay', 'data-busy': '', onclick: () => payNow(), text: 'Pay now' });
  pay.disabled = ui.busy;
  $('cart-body').replaceChildren(
    h('p', { style: 'margin-top:0', text: `${r.qty} × Festival diya set, held for you at ${r.storeName}${r.distanceKm ? ` (${r.distanceKm} km)` : ''}.` }),
    h('div', { class: 'hold' }, timer, h('div', { class: 'meter', 'aria-hidden': 'true' }, bar), h('span', { class: 'small muted', text: 'left to pay before it goes back on the shelf' })),
    h('fieldset', { class: 'pay' }, h('legend', { text: 'How should the bank behave? (mock provider)' }), choices),
    h('div', { class: 'row' }, pay, h('button', { class: 'btn secondary', type: 'button', 'data-busy': '', onclick: removeFromCart, text: 'Remove' })),
    h('details', { class: 'tech' }, h('summary', { text: 'Technical details' }),
      h('p', { text: 'The hold is a reservation row with a TTL (RESERVATION_TTL_SECONDS = 300). Units moved from available to reserved in one transaction. The countdown uses the server\'s clock (from the Date header), so a wrong phone clock cannot show the wrong time left. At zero a sweeper returns the units; Pay first moves the hold to CHECKOUT_PENDING, which the sweeper can no longer touch.' }),
      h('dl', { class: 'kv' },
        h('dt', { text: 'reservation' }), h('dd', { text: r.id }),
        h('dt', { text: 'expires at' }), h('dd', { text: `${time(r.expiresAt)} (server time)` }),
        h('dt', { text: 'replayed' }), h('dd', { text: r.replayed ? 'yes: same Idempotency-Key, same hold' : 'no' }))),
  );
  show();
  startHoldTimer();
}

function startHoldTimer() {
  clearInterval(ui.holdTimer);
  const tick = () => {
    const r = st && st.reservation;
    const el = $('hold-left');
    if (!r || !el || st.orderId) { clearInterval(ui.holdTimer); return; }
    // The hold's own length (expires_at - created_at), so the clock never
    // shows more than the server granted.
    const total = Date.parse(r.expiresAt) - Date.parse(r.createdAt) || 300000;
    const left = Math.min(total, Date.parse(r.expiresAt) - serverNow());
    el.textContent = clock(left);
    el.classList.toggle('low', left < 60000);
    const bar = $('hold-bar');
    if (bar) bar.style.transform = `scaleX(${Math.max(0, Math.min(1, left / total))})`;
    if (left <= 0) checkHold();
  };
  tick();
  ui.holdTimer = setInterval(tick, 1000);
}

// At zero, ask the server; the sweeper runs every few seconds, so the hold
// may still be RESERVED for a moment.
async function checkHold() {
  if (ui.checkingHold || !st || !st.reservation) return;
  ui.checkingHold = true;
  try {
    const { data } = await api(`/api/reservations/${encodeURIComponent(st.reservation.id)}`, { token: st.me.token, label: 'Check the hold' });
    if (data.status === 'EXPIRED' || data.status === 'RELEASED') {
      clearInterval(ui.holdTimer);
      st.reservation = null;
      st.checkoutKey = null;
      save();
      show();
      msg('product', failureCard(new ApiError({ status: 409, code: data.status === 'EXPIRED' ? 'RESERVATION_EXPIRED' : 'RESERVATION_RELEASED', message: `release_reason ${data.release_reason || '?'}` }), { ctx: ctx() }));
      loadProduct({ quiet: true });
    } else {
      $('hold-left').textContent = 'Expiring…';
      await sleep(3000);
    }
  } catch { await sleep(3000); } finally { ui.checkingHold = false; }
}

async function removeFromCart() {
  if (ui.busy || !st.reservation) return;
  setBusy(true);
  try {
    await retrying(() => api('/api/cart/release', { method: 'POST', token: st.me.token, label: 'Remove from cart', body: { reservation_id: st.reservation.id } }),
      { attempts: 5, onWait: (err, s, n) => msg('cart', failureCard(err, { ctx: ctx(), wait: s, attempt: n, maxAttempts: 5 })) });
    st.reservation = null;
    st.checkoutKey = null;
    save();
    msg('cart', null);
    msg('product', info('Removed', 'The item went straight back on the shelf for other shoppers.'));
    show();
    refreshSoon();
  } catch (e) {
    const err = asApiError(e);
    if (['RESERVATION_EXPIRED', 'RESERVATION_RELEASED'].includes(err.code)) { st.reservation = null; save(); show(); msg('product', failureCard(err, { ctx: ctx() })); } else msg('cart', failureCard(err, { ctx: ctx() }));
  } finally {
    setBusy(false);
    renderProduct();
  }
}

// ---------------------------------------------------------------- checkout

const scenarioHeader = () => ({ 'X-Mock-Payment': st.scenario || 'succeed' });

async function payNow() {
  if (ui.busy || !st.reservation) return;
  st.checkoutKey = st.checkoutKey || newKey('checkout'); // same key for every retry of this purchase
  save();
  setBusy(true);
  msg('cart', h('p', { class: 'muted', text: 'Sending your order…' }));
  try {
    const { data } = await retrying(() => api('/api/checkout', {
      method: 'POST', token: st.me.token, idempotencyKey: st.checkoutKey, headers: scenarioHeader(), label: 'Pay',
      body: { reservation_id: st.reservation.id },
    }), { attempts: 8, onWait: (err, s, n) => msg('cart', failureCard(err, { ctx: ctx(), wait: s, attempt: n, maxAttempts: 8 })) });
    startOrder(data.id);
  } catch (e) {
    checkoutFailed(asApiError(e));
  } finally {
    setBusy(false);
  }
}

function checkoutFailed(err) {
  if (err.code === 'ALREADY_CHECKED_OUT' && err.orderId) {
    msg('cart', null);
    startOrder(err.orderId, failureCard(err, { ctx: ctx() }));
    return;
  }
  if (['RESERVATION_EXPIRED', 'RESERVATION_RELEASED'].includes(err.code)) {
    st.reservation = null;
    st.checkoutKey = null;
    save();
    show();
    msg('product', failureCard(err, { ctx: ctx() }));
    loadProduct({ quiet: true });
    return;
  }
  const actions = failureFor(err).retry === 'auto' ? [{ label: 'Try again (same order)', primary: true, onClick: payNow }] : [];
  if (err.code === 'UNAUTHORIZED') actions.push({ label: 'Start again', primary: true, onClick: startOver });
  msg('cart', failureCard(err, { ctx: ctx(), actions }));
}

function startOrder(orderId, note) {
  st.orderId = orderId;
  save();
  clearInterval(ui.holdTimer);
  msg('cart', null);
  show();
  ui.orderSig = '';
  $('order-body').replaceChildren(h('p', { class: 'muted', text: 'Order placed. Waiting for your bank…' }));
  msg('order', note || null);
  watchOrder();
}

async function watchOrder() {
  if (ui.watching || !st || !st.orderId) return;
  ui.watching = true;
  const id = st.orderId;
  const started = Date.now();
  let failures = 0;
  try {
    while (st && st.orderId === id) {
      let order;
      try {
        ({ data: order } = await api(`/api/orders/${encodeURIComponent(id)}`, { token: st.me.token, label: 'Check the order', quiet: ui.orderSig !== '' }));
        failures = 0;
      } catch (e) {
        const err = asApiError(e);
        if (failureFor(err).retry === 'auto' && failures < 30) {
          failures++;
          const s = Math.max(err.retryAfter || 0, Math.min(8, 2 ** failures / 2));
          msg('order', failureCard(err, { ctx: ctx(), wait: s }));
          await sleep(s * 1000);
          continue;
        }
        msg('order', failureCard(err, { ctx: ctx(), actions: [{ label: 'Check again', primary: true, onClick: watchOrder }] }));
        return;
      }
      let tl = null;
      try { ({ data: tl } = await api(`/api/orders/${encodeURIComponent(id)}/timeline`, { token: st.me.token, quiet: true })); } catch { /* the timeline is a bonus */ }
      const was = ui.orderSig.split('|')[0];
      renderOrder(order, tl);
      const done = order.status !== 'PENDING_PAYMENT';
      if (done && was !== order.status) refreshSoon();
      const refundPending = order.status === 'CANCELLED' && order.payment_status !== 'REFUNDED' && st.scenario === 'late' && Date.now() - started < 240000;
      if (done && !refundPending) break;
      await sleep(Date.now() - started < 15000 ? 1000 : 2000);
    }
  } finally {
    ui.watching = false;
  }
}

function outcome(order) {
  if (order.status === 'CONFIRMED') return null;
  if (order.status === 'CANCELLED') {
    if (order.payment_status === 'REFUNDED') return 'REFUNDED';
    return order.cancel_reason === 'PAYMENT_TIMEOUT' ? 'PAYMENT_TIMEOUT' : 'PAYMENT_FAILED';
  }
  return '';
}

function renderOrder(order, tl) {
  const steps = (tl && tl.steps) || [];
  const sig = `${order.status}|${order.payment_status}|${steps.length}`;
  if (sig !== ui.orderSig) {
    ui.orderSig = sig;
    const head = [];
    if (order.status === 'PENDING_PAYMENT') {
      head.push(h('div', { class: 'state info' },
        h('h3', { text: 'Waiting for your bank' }),
        h('p', {}, 'Your order is placed and the item is held for you. ', h('span', { id: 'due', text: '' })),
        h('p', { class: 'small muted', text: 'You can close this tab: the order finishes on the server either way.' })));
    } else if (order.status === 'CONFIRMED') {
      head.push(h('div', { class: 'state ok', role: 'status' },
        h('h3', { text: 'Order confirmed' }),
        h('p', { text: `Paid ${money(order.amount, order.currency)}. Your diya set is packed at the dark store and on its way.` })));
    } else {
      const code = outcome(order);
      const f = FAILURES[code];
      head.push(h('div', { class: `state ${f.tone}`, role: 'status' },
        h('p', { style: 'margin:0 0 6px' }, h('span', { class: `badge ${f.tone}`, text: `order ${order.status} · ${order.cancel_reason || ''}${order.payment_status === 'REFUNDED' ? ' · REFUNDED' : ''}` })),
        h('h3', { text: f.title }), h('p', { text: f.plain(ctx()) }),
        h('details', { class: 'tech' }, h('summary', { text: 'Technical details' }), h('p', { text: f.tech(ctx()) }))));
    }
    const t0 = steps.length ? Date.parse(steps[0].at) : 0;
    const list = h('ol', { class: 'steps', 'aria-label': 'What happened, service by service' },
      steps.map((s) => h('li', { class: /cancel|fail|returned|refund/i.test(s.step) ? 'warn' : '' },
        h('span', { class: 'svc', text: s.service }), h('b', { text: s.step }),
        h('span', { class: 'when', text: `+${((Date.parse(s.at) - t0) / 1000).toFixed(2)} s` }),
        s.detail ? h('span', { class: 'detail', text: s.detail }) : null)));
    if (order.status === 'PENDING_PAYMENT') list.append(h('li', { class: 'wait' }, h('b', { text: 'waiting for the bank…' })));
    const again = order.status !== 'PENDING_PAYMENT'
      ? h('div', { class: 'row', style: 'margin-top:12px' },
        h('button', { class: 'btn', type: 'button', onclick: shopAgain, text: 'Shop again' }),
        h('button', { class: 'btn secondary', type: 'button', onclick: startOver, text: 'Start over' }))
      : null;
    $('order-body').replaceChildren(...head,
      h('h3', { style: 'margin-top:16px;font-size:15px', text: 'What happened, service by service' }),
      steps.length ? list : h('p', { class: 'small muted', text: 'Collecting the timeline…' }),
      h('details', { class: 'tech' }, h('summary', { text: 'Technical details' }),
        h('p', { text: 'Built from what each service recorded for this order: inventory\'s reservation and the moments it applied the order\'s events, checkout\'s order, its outbox (when each event was written and published to Kafka), and its webhook inbox. The order\'s correlation id ties them together in the logs.' }),
        h('dl', { class: 'kv' },
          h('dt', { text: 'order' }), h('dd', { text: order.id }),
          h('dt', { text: 'status' }), h('dd', { text: `${order.status} · payment ${order.payment_status}${order.cancel_reason ? ` · ${order.cancel_reason}` : ''}` }),
          h('dt', { text: 'amount' }), h('dd', { text: money(order.amount, order.currency) }),
          h('dt', { text: 'idempotency key' }), h('dd', { text: st.checkoutKey || '(from another tab)' }),
          h('dt', { text: 'correlation id' }), h('dd', { text: (tl && tl.correlation_id) || '…' }),
          h('dt', { text: 'mock scenario' }), h('dd', { text: st.scenario }))),
      again);
  }
  clearInterval(ui.dueTimer);
  if (order.status === 'PENDING_PAYMENT') {
    const due = Date.parse(order.payment_due_at);
    const tick = () => {
      const el = $('due');
      if (!el) { clearInterval(ui.dueTimer); return; }
      const left = due - serverNow();
      el.textContent = left > 0 ? `If the bank stays silent, we stop waiting in ${clock(left)} and you are not charged.` : 'The bank missed the deadline; settling the order now…';
    };
    tick();
    ui.dueTimer = setInterval(tick, 1000);
  }
}

function shopAgain() {
  st.reservation = null;
  st.orderId = null;
  st.checkoutKey = null;
  st.reserveKey = null;
  save();
  ui.orderSig = '';
  ['cart', 'order'].forEach((a) => msg(a, null));
  show();
  loadProduct();
}

// ---------------------------------------------------------------- tricks

async function trick(name) {
  if (!st) { msg('tricks', info('Open the store first', 'The tricks need your demo store and shoppers.')); return; }
  if (ui.busy) return;
  ({ rival, double: doublePay, refresh, session: brokenSession, rush })[name]();
}

async function rival() {
  setBusy(true);
  msg('tricks', h('p', { class: 'small muted', text: 'Another shopper is buying…' }));
  try {
    await loadProduct({ quiet: true });
    const left = ui.product ? ui.product.available : 0;
    if (left > 0) {
      await api('/api/cart/reserve', {
        method: 'POST', token: st.others[0].token, idempotencyKey: newKey('rival'), label: 'Another shopper reserves the rest',
        body: { store_id: st.storeA, product_id: st.product, qty: left },
      });
    }
    msg('tricks', info('Another shopper took the rest', left > 0 ? `They reserved the last ${left}. Now watch what happens when you try to buy.` : 'There was nothing left to take. Now watch what happens when you try to buy.'));
    await loadProduct({ quiet: true });
    if (!st.reservation || st.orderId) { setBusy(false); await addToCart({ auto: true }); return; }
    msg('product', info('You still have yours', 'You reserved before they did, so your hold is safe: a reservation is yours until it expires or you pay.', 'ok'));
  } catch (e) {
    msg('tricks', failureCard(asApiError(e), { ctx: ctx() }));
  } finally {
    setBusy(false);
  }
}

async function doublePay() {
  if (!st.reservation || st.orderId) {
    msg('tricks', info('Add the item to your cart first', 'Double-click Pay needs something in the cart. If it is sold out, use "Start over".'));
    return;
  }
  setBusy(true);
  st.checkoutKey = st.checkoutKey || newKey('checkout');
  save();
  const call = (tag) => api('/api/checkout', {
    method: 'POST', token: st.me.token, idempotencyKey: st.checkoutKey, headers: scenarioHeader(), label: `Pay (click ${tag})`,
    body: { reservation_id: st.reservation.id },
  }).then((r) => ({ tag, ok: true, data: r.data, meta: r.meta }), (e) => ({ tag, ok: false, err: asApiError(e) }));
  try {
    const both = await Promise.all([call('A'), call('B')]);
    // A click that found the first one still running waits for its answer.
    const settled = await Promise.all(both.map(async (r) => (r.ok || r.err.code !== 'IDEMPOTENCY_IN_PROGRESS' ? r
      : { ...r, waited: true, ...(await retrying(() => call(r.tag).then((x) => (x.ok ? x : Promise.reject(x.err))), { attempts: 6 }).catch((err) => ({ ok: false, err }))) })));
    const line = (r) => (r.ok
      ? `click ${r.tag}: HTTP ${r.meta.status}${r.meta.replayed ? ' · Idempotent-Replayed: true' : ''}${r.waited ? ' · waited for click A' : ''}\norder ${r.data.id}`
      : `click ${r.tag}: ${r.err.status || ''} ${r.err.code}`);
    const ids = new Set(settled.filter((r) => r.ok).map((r) => r.data.id));
    msg('tricks', h('div', { class: `state ${ids.size === 1 ? 'ok' : 'warn'}` },
      h('h3', { text: ids.size === 1 ? 'Two clicks, one order' : 'Unexpected result' }),
      h('p', { text: ids.size === 1 ? 'Both clicks carried the same Idempotency-Key, so the server ran the purchase once and gave the second click the same answer. One order, one charge.' : 'The two clicks did not agree; see the details.' }),
      h('div', { class: 'twin' }, settled.map((r) => h('div', { style: 'white-space:pre-wrap', text: line(r) }))),
      h('details', { class: 'tech' }, h('summary', { text: 'Technical details' }),
        h('p', { text: 'The first request claims the key with INSERT … ON CONFLICT DO NOTHING before any side effect and stores the order id in it. The second either replays the stored response (Idempotent-Replayed: true) or, while the first is still running, gets 409 IDEMPOTENCY_IN_PROGRESS with Retry-After and asks again. The provider is also keyed by order id, so even a crash between steps cannot charge twice.' }))));
    const first = settled.find((r) => r.ok);
    if (first) startOrder(first.data.id);
    else checkoutFailed(settled[0].err);
  } finally {
    setBusy(false);
  }
}

function refresh() {
  if (!st.orderId || $('order').hidden) {
    msg('tricks', info('Start a payment first', 'Pick "Bank never answers" or "Bank\'s message gets lost" for a long wait, press Pay now, then use this button.'));
    return;
  }
  location.reload();
}

async function brokenSession() {
  const broken = `${st.me.token.slice(0, -6)}AAAAAA`;
  try {
    await api('/api/cart/reserve', { method: 'POST', token: broken, label: 'Reserve with a damaged token', body: { store_id: st.storeA, product_id: st.product, qty: 1 } });
    msg('tricks', info('Unexpected', 'The damaged token was accepted.', 'bad'));
  } catch (e) {
    const err = asApiError(e);
    const card = failureCard(err, { ctx: ctx(), actions: [{ label: 'Got it', onClick: () => msg('tricks', null) }] });
    card.prepend(h('p', { class: 'small muted', style: 'margin:0 0 8px', text: 'We changed the last characters of your token on purpose. Your real session still works.' }));
    msg('tricks', card);
  }
}

async function rush() {
  setBusy(true);
  const id = Math.random().toString(36).slice(2, 8);
  const store = `demo-${id}-rush`;
  const product = `lamp-${id}`;
  msg('tricks', h('p', { class: 'small muted', text: 'Creating 30 shoppers and 10 lamps…' }));
  try {
    const setup = await api('/api/eval/setup', { method: 'POST', label: 'Rush: 10 units, 30 shoppers', body: { store_id: store, product_id: product, stock: 10, users: 30, name: 'Rush lamp', price: 9900, is_flash: true } });
    const users = setup.data.users;
    msg('tricks', h('p', { class: 'small muted', text: '30 shoppers press Buy at once…' }));
    const t0 = performance.now();
    const results = await Promise.all(users.map((u) => api('/api/cart/reserve', {
      method: 'POST', token: u.token, idempotencyKey: newKey('rush'), quiet: true, timeoutMs: 20000,
      body: { store_id: store, product_id: product, qty: 1 },
    }).then(() => 'won', (e) => (e.code === 'SOLD_OUT' || e.code === 'INSUFFICIENT_STOCK' ? 'lost' : e.status === 429 ? 'shed' : 'err'))));
    const ms = Math.round(performance.now() - t0);
    const { data: audit } = await api(`/api/eval/audit?store_id=${encodeURIComponent(store)}&product_id=${encodeURIComponent(product)}`, { label: 'Rush: audit the stock' });
    const count = (k) => results.filter((r) => r === k).length;
    msg('tricks', h('div', { class: `state ${audit.oversold === 0 ? 'ok' : 'bad'}` },
      h('h3', { text: `${count('won')} got one, ${count('lost')} saw sold out, ${audit.oversold} oversold` }),
      h('div', { class: 'rush', 'aria-hidden': 'true' }, results.map((r) => h('i', { class: r, title: r }))),
      h('p', { class: 'small', text: `30 requests in ${ms} ms from your browser.${count('shed') ? ` ${count('shed')} were asked to wait (429).` : ''}${count('err') ? ` ${count('err')} failed in transit.` : ''}` }),
      h('details', { class: 'tech' }, h('summary', { text: 'Technical details' }),
        h('p', { text: 'Each reserve is one UPDATE … WHERE available >= 1. Postgres locks the stock row, so concurrent reserves queue on it and each sees what the previous one left; the CHECK (available >= 0) constraint backs that up. The audit recounts the reservation rows behind the counters.' }),
        h('dl', { class: 'kv' },
          h('dt', { text: 'total' }), h('dd', { text: String(audit.total) }),
          h('dt', { text: 'reserved' }), h('dd', { text: `${audit.reserved} (rows: ${audit.reserved_by_reservations})` }),
          h('dt', { text: 'available' }), h('dd', { text: String(audit.available) }),
          h('dt', { text: 'oversold' }), h('dd', { text: String(audit.oversold) }),
          h('dt', { text: 'consistent' }), h('dd', { text: String(audit.consistent) })))));
  } catch (e) {
    msg('tricks', failureCard(asApiError(e), { ctx: ctx() }));
  } finally {
    setBusy(false);
  }
}

// ---------------------------------------------------------------- call log

function renderCalls() {
  if (!calls.length) return;
  $('calls').replaceChildren(...calls.map((x) => {
    const tone = !x.status ? 'bad' : x.status < 300 ? 'ok' : x.status < 500 && x.status !== 429 ? 'warn' : x.status === 429 ? 'warn' : 'bad';
    return h('li', {},
      h('span', { class: `st ${tone}`, text: x.status ? String(x.status) : x.code }),
      h('span', { text: `${x.label}` }),
      h('span', { class: 'cid', text: `${x.method} ${x.path.split('?')[0]} · ${x.ms} ms${x.code ? ` · ${x.code}` : ''}${x.replayed ? ' · replayed' : ''}${x.correlationId ? ` · ${x.correlationId.slice(0, 13)}…` : ''}` }));
  }));
}
onCall((c) => {
  calls.unshift({ label: c.label, status: c.status, code: c.code, method: c.method, path: c.path, ms: c.ms, replayed: c.replayed, correlationId: c.correlationId });
  calls.length = Math.min(calls.length, 60);
  try { sessionStorage.setItem(CALLS, JSON.stringify(calls)); } catch { /* storage full: the log still shows */ }
  renderCalls();
});
renderCalls();

// ---------------------------------------------------------------- gallery

function gallery() {
  const samples = {
    SOLD_OUT: { status: 409 }, INSUFFICIENT_STOCK: { status: 409, message: 'only 2 units left' }, RESERVATION_EXPIRED: { status: 409 },
    ALREADY_CHECKED_OUT: { status: 409 }, IDEMPOTENCY_IN_PROGRESS: { status: 409, retryAfter: 1 },
    WAITING_ROOM: { status: 429, retryAfter: 3, queuePosition: 214 }, RATE_LIMITED: { status: 429, retryAfter: 2 }, OVERLOADED: { status: 429, retryAfter: 1 },
    TOO_MANY_REQUESTS: { status: 429, retryAfter: 1 }, UNAVAILABLE: { status: 503, retryAfter: 5 }, TIMEOUT: { status: 504, retryAfter: 2 },
    ORIGIN_DOWN: { status: 530 }, UNAUTHORIZED: { status: 401 }, FORBIDDEN: { status: 403 },
    OFFLINE: {}, NETWORK: {}, CLIENT_TIMEOUT: { timeoutS: 10 },
    PAYMENT_FAILED: {}, PAYMENT_TIMEOUT: {}, REFUNDED: {},
  };
  $('gallery').replaceChildren(...Object.entries(samples).map(([code, s]) => failureCard(new ApiError({ code, ...s }), { ctx: ctx() })));
}

// ---------------------------------------------------------------- boot

gallery();
$('open').addEventListener('click', openStore);
$('open').dataset.busy = '';
document.querySelectorAll('.trick[data-trick]').forEach((b) => b.addEventListener('click', () => trick(b.dataset.trick)));
show();
if (st) {
  loadProduct();
  if (st.orderId) watchOrder();
  else if (st.reservation) renderCart();
}
