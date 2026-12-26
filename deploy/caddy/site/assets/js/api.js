// One way for the pages to call the API: a timeout on every call, JSON in
// and out, and every failure turned into an ApiError the failure catalog
// understands, whether it came from Blinkut, from a proxy, or from the
// network never answering.

import { codeForStatus } from './failures.js';

export class ApiError extends Error {
  constructor(f) {
    super(f.message || f.code);
    Object.assign(this, { status: 0, retryAfter: 0, correlationId: '', errorId: '', queuePosition: 0, orderId: '', ms: 0 }, f);
  }
}

// The server's clock, learned from the Date header of every response. Hold
// countdowns use it, so a phone whose clock is minutes off still shows the
// right time left.
let skewMs = 0;
export const serverNow = () => Date.now() + skewMs;

// Every call is reported to these listeners (the "under the hood" log).
const listeners = new Set();
export const onCall = (fn) => { listeners.add(fn); return () => listeners.delete(fn); };
const report = (entry) => entry.quiet || listeners.forEach((fn) => { try { fn(entry); } catch { /* a listener must not break a call */ } });

export async function api(path, { method = 'GET', body, token, idempotencyKey, headers = {}, timeoutMs = 10000, label, quiet = false } = {}) {
  const entry = { label: label || `${method} ${path}`, method, path, at: new Date(), status: 0, ms: 0, code: '', correlationId: '', replayed: false, quiet };
  if (navigator.onLine === false) {
    const err = new ApiError({ code: 'OFFLINE', message: 'the device is offline' });
    report({ ...entry, code: 'OFFLINE' });
    throw err;
  }
  const h = { Accept: 'application/json', ...headers };
  if (body !== undefined) h['Content-Type'] = 'application/json';
  if (token) h.Authorization = `Bearer ${token}`;
  if (idempotencyKey) h['Idempotency-Key'] = idempotencyKey;

  const ctrl = new AbortController();
  const timer = setTimeout(() => ctrl.abort(), timeoutMs);
  const started = performance.now();
  let res;
  try {
    res = await fetch(path, {
      method, headers: h, body: body === undefined ? undefined : JSON.stringify(body),
      signal: ctrl.signal, cache: 'no-store', credentials: 'same-origin',
    });
  } catch (e) {
    clearTimeout(timer);
    const ms = Math.round(performance.now() - started);
    const code = ctrl.signal.aborted ? 'CLIENT_TIMEOUT' : (navigator.onLine === false ? 'OFFLINE' : 'NETWORK');
    report({ ...entry, ms, code });
    throw new ApiError({ code, message: String((e && e.message) || e), timeoutS: timeoutMs / 1000, ms });
  }
  clearTimeout(timer);
  const ms = Math.round(performance.now() - started);
  const date = Date.parse(res.headers.get('Date') || '');
  if (!Number.isNaN(date)) skewMs = date + ms / 2 - Date.now(); // the Date header has 1 s resolution

  const text = await res.text().catch(() => '');
  let data = null;
  try { data = text ? JSON.parse(text) : null; } catch { data = null; }
  const meta = {
    status: res.status,
    ms,
    correlationId: res.headers.get('X-Correlation-Id') || (data && data.correlation_id) || '',
    replayed: res.headers.get('Idempotent-Replayed') === 'true',
    retryAfter: Number(res.headers.get('Retry-After')) || (data && data.retry_after_seconds) || 0,
  };
  const code = res.ok ? '' : ((data && data.error) || codeForStatus(res.status));
  report({ ...entry, ...meta, code });
  if (res.ok) return { data, meta };
  throw new ApiError({
    status: res.status, code, message: (data && data.message) || res.statusText,
    retryAfter: meta.retryAfter, correlationId: meta.correlationId, errorId: (data && data.error_id) || '',
    queuePosition: Number(res.headers.get('X-Queue-Position')) || (data && data.queue_position) || 0,
    orderId: (data && data.order_id) || '', ms, body: data,
  });
}

// A fresh idempotency key: one per user intent, reused for every retry of it.
export const newKey = (prefix = 'k') => `${prefix}-${uuid()}`;

// crypto.randomUUID needs a secure context (HTTPS or localhost); fall back
// to getRandomValues on a plain-HTTP host.
function uuid() {
  if (crypto.randomUUID) return crypto.randomUUID();
  const b = crypto.getRandomValues(new Uint8Array(16));
  b[6] = (b[6] & 0x0f) | 0x40;
  b[8] = (b[8] & 0x3f) | 0x80;
  const x = [...b].map((v) => v.toString(16).padStart(2, '0')).join('');
  return `${x.slice(0, 8)}-${x.slice(8, 12)}-${x.slice(12, 16)}-${x.slice(16, 20)}-${x.slice(20)}`;
}
