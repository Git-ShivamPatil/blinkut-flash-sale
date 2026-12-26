// Small DOM helpers shared by the pages. Text is always set with
// textContent, never innerHTML, so nothing from a response can inject markup.

import { failureFor } from './failures.js';

export function h(tag, props = {}, ...kids) {
  const node = document.createElement(tag);
  for (const [k, v] of Object.entries(props || {})) {
    if (v === undefined || v === null || v === false) continue;
    if (k === 'class') node.className = v;
    else if (k === 'text') node.textContent = v;
    else if (k.startsWith('on') && typeof v === 'function') node.addEventListener(k.slice(2), v);
    else node.setAttribute(k, v === true ? '' : String(v));
  }
  for (const kid of kids.flat()) {
    if (kid === undefined || kid === null || kid === false) continue;
    node.append(kid instanceof Node ? kid : document.createTextNode(String(kid)));
  }
  return node;
}

export const money = (minor, currency = 'INR') => {
  try { return new Intl.NumberFormat('en-IN', { style: 'currency', currency }).format((minor || 0) / 100); } catch { return `${currency} ${((minor || 0) / 100).toFixed(2)}`; }
};
export const clock = (ms) => {
  const s = Math.max(0, Math.ceil(ms / 1000));
  return `${Math.floor(s / 60)}:${String(s % 60).padStart(2, '0')}`;
};
export const time = (d) => new Date(d).toLocaleTimeString([], { hour: '2-digit', minute: '2-digit', second: '2-digit' });

export const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
export const waitOnline = () => (navigator.onLine === false ? new Promise((r) => addEventListener('online', r, { once: true })) : Promise.resolve());
export const waitVisible = () => (document.visibilityState === 'hidden'
  ? new Promise((r) => { const f = () => { if (document.visibilityState === 'visible') { document.removeEventListener('visibilitychange', f); r(); } }; document.addEventListener('visibilitychange', f); })
  : Promise.resolve());

// Seconds to wait before retry number `attempt` (1-based): the server's
// Retry-After when it gave one, else 1 s, 2 s, 4 s … capped at 30 s, with
// ±20% jitter so many shoppers do not retry in lockstep.
export function backoff(err, attempt) {
  const base = Math.min(30, 2 ** (attempt - 1));
  const wanted = Math.max(err.retryAfter || 0, base);
  return wanted * (0.8 + Math.random() * 0.4);
}

// retrying runs fn and, while it fails with a failure the catalog marks
// retry: auto, waits and tries again (up to `attempts` times). onWait is
// told about each wait so the page can show a countdown.
export async function retrying(fn, { attempts = 6, onWait } = {}) {
  for (let attempt = 1; ; attempt++) {
    try {
      return await fn(attempt);
    } catch (err) {
      const f = failureFor(err);
      if (f.retry !== 'auto' || attempt >= attempts) throw err;
      if (err.code === 'OFFLINE') {
        onWait && onWait(err, 0, attempt);
        await waitOnline();
        continue;
      }
      const seconds = backoff(err, attempt);
      onWait && onWait(err, seconds, attempt);
      await sleep(seconds * 1000);
      await waitVisible();
    }
  }
}

// The technical facts of one failed call, as a definition list.
export function techFacts(err) {
  const rows = [
    ['status', err.status ? String(err.status) : 'no response'],
    ['code', err.code],
    err.message && err.message !== err.code ? ['message', err.message] : null,
    err.retryAfter ? ['retry-after', `${err.retryAfter} s`] : null,
    err.queuePosition ? ['queue position', String(err.queuePosition)] : null,
    err.correlationId ? ['correlation id', err.correlationId] : null,
    err.errorId ? ['edge error id', err.errorId] : null,
    err.ms ? ['answered in', `${err.ms} ms`] : null,
  ].filter(Boolean);
  return h('dl', { class: 'kv' }, rows.map(([k, v]) => [h('dt', { text: k }), h('dd', { text: v })]));
}

// failureCard renders one failure: shopper's words first, then a
// collapsible technical layer. `wait` (seconds) adds a countdown bar.
export function failureCard(err, { ctx = {}, actions = [], wait = 0, attempt = 0, maxAttempts = 0 } = {}) {
  const f = failureFor(err);
  const c = { ...ctx, ...err };
  const status = err.status ? `HTTP ${err.status} · ${err.code}` : err.code;
  const card = h('div', { class: `state ${f.tone}`, role: f.tone === 'bad' ? 'alert' : 'status' },
    h('p', { style: 'margin:0 0 6px' }, h('span', { class: `badge ${f.tone}`, text: status })),
    h('h3', { text: f.title }),
    h('p', { text: f.plain(c) }));
  if (wait > 0 || err.code === 'OFFLINE') {
    const line = h('p', { class: 'small', style: 'margin:8px 0 0' });
    const bar = h('i');
    card.append(line, h('div', { class: 'countdown', 'aria-hidden': 'true' }, bar));
    const end = Date.now() + wait * 1000;
    const tick = () => {
      if (!card.isConnected) return;
      if (err.code === 'OFFLINE' && navigator.onLine === false) {
        line.textContent = 'Waiting for your connection…';
        bar.style.transform = 'scaleX(1)';
      } else {
        const left = Math.max(0, end - Date.now());
        line.textContent = left > 0 ? `Trying again in ${Math.ceil(left / 1000)} s${maxAttempts ? ` (attempt ${attempt + 1} of ${maxAttempts})` : ''}…` : 'Trying again…';
        bar.style.transform = `scaleX(${wait > 0 ? left / (wait * 1000) : 0})`;
        if (left === 0) return;
      }
      requestAnimationFrame(() => setTimeout(tick, 200));
    };
    tick();
  }
  if (actions.length) {
    card.append(h('div', { class: 'row', style: 'margin-top:12px' },
      actions.map((a) => h('button', { class: `btn ${a.primary ? '' : 'secondary'} small`, type: 'button', onclick: a.onClick, text: a.label }))));
  }
  card.append(h('details', { class: 'tech' }, h('summary', { text: 'Technical details' }), h('p', { text: f.tech(c) }), techFacts(err)));
  return card;
}

// A banner across the top of the page while the device is offline.
export function installOfflineBanner() {
  const banner = h('div', { class: 'banner warn', role: 'status', hidden: true },
    h('div', { class: 'wrap', text: "You're offline. Anything you start now waits and continues when your connection is back." }));
  document.body.prepend(banner);
  const sync = () => { banner.hidden = navigator.onLine !== false; };
  addEventListener('online', sync);
  addEventListener('offline', sync);
  sync();
}
