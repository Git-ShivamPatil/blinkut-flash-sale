// The landing page's live part: the numbers from the public stats
// endpoint. If the call fails, the page says so in words and keeps the
// recorded numbers; nothing else on it depends on this call. (The health
// light is the shell's, in the header of every view.)

import { api } from './api.js';

const $ = (id) => document.getElementById(id);
const curl = $('curl');
if (curl) curl.textContent = curl.textContent.replace('https://THIS_HOST', location.origin);

const ms = (v) => (v === null || v === undefined ? null : v >= 1000 ? `${(v / 1000).toFixed(1)} s` : `${v < 10 ? v.toFixed(1) : Math.round(v)} ms`);
const int = (v) => (v === null || v === undefined ? null : Math.round(v).toLocaleString('en-IN'));
function put(id, text, fallback = 'no data yet') {
  const el = $(id);
  if (!el) return;
  const next = text ?? fallback;
  el.classList.remove('skel');
  if (el.textContent !== next && el.dataset.seen) {
    // A changed number gives a small bump, so a live update is visible.
    const card = el.closest('.stat');
    if (card) { card.classList.remove('bump'); void card.offsetWidth; card.classList.add('bump'); }
  }
  el.dataset.seen = '1';
  el.textContent = next;
  el.classList.toggle('na', text === null || text === undefined);
}

async function stats() {
  try {
    const { data: s } = await api('/api/public/stats', { quiet: true, timeoutMs: 8000 });
    const a = s.audit;
    put('s-oversold', a ? int(a.oversold_units) : null, 'audit pending');
    put('s-rows', a ? int(a.stock_rows) : null, '…');
    put('s-reserve', ms(s.reserve_p95_ms), 'no traffic');
    put('s-checkout', ms(s.checkout_p95_ms), 'no traffic');
    put('s-lag', ms(s.read_model_lag_p95_ms), 'no events');
    put('s-orders', int(s.orders_confirmed_last_hour));
    put('s-dlq', int(s.dead_letters_last_hour));
    $('live-badge').className = 'badge ok small';
    $('live-badge').textContent = 'live';
    $('live-note').textContent = `Read from Prometheus and a full stock audit at ${new Date(s.at).toLocaleTimeString()}, refreshed every 15 seconds.`;
  } catch (err) {
    $('live-badge').className = 'badge warn small';
    $('live-badge').textContent = 'paused';
    $('live-note').textContent = err.code === 'OFFLINE'
      ? "You're offline; the live numbers will come back with your connection."
      : `The live numbers are unavailable for a moment (${err.status ? `HTTP ${err.status} ` : ''}${err.code}); the tested numbers below still stand. Retrying.`;
  }
}

document.querySelectorAll('#live .stat b').forEach((b) => b.classList.add('skel'));
stats();
// Poll only while this view is on screen.
const onScreen = () => document.visibilityState === 'visible' && document.body.dataset.view === 'home';
setInterval(() => { if (onScreen()) stats(); }, 15000);
export function shown() { stats(); }
addEventListener('online', stats);
