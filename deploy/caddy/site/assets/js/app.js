// The master shell: one page, every part of the project a view inside it.
//
//   - Links to our own pages never reload or open a tab: the router swaps
//     the view and records it with history.pushState, so Back and Forward
//     walk the same path the person took, each step at the scroll position
//     it was left at.
//   - The navigation works like an app's tab bar: each view remembers where
//     it was scrolled to, and tapping the view you are already on goes back
//     to its top.
//   - A view, once opened, stays in the page (hidden, not destroyed), so
//     whatever was typed, chosen or shown is exactly as it was on return.
//     Fields marked data-persist also survive a refresh (localStorage), the
//     shop keeps its whole session in sessionStorage, and the embedded
//     dashboard and API reference reopen where they were left.
//   - Each view's script loads the first time the view opens. If it cannot
//     load (a dropped connection), the view says so and offers a retry.

import { ApiError, api } from './api.js';
import { failureCard, installOfflineBanner } from './ui.js';

const TITLE = 'Blinkut flash sale';
const ROUTES = {
  '/': { view: 'home', title: `${TITLE} · zero oversell at festival scale`, load: () => import('./home.js') },
  '/shop': { view: 'shop', title: `Shop · ${TITLE}`, load: () => import('./shop.js') },
  '/ops': { view: 'ops', title: `Ops copilot · ${TITLE}`, load: () => import('./ops.js') },
  '/dashboard': { view: 'dashboard', title: `Live dashboard · ${TITLE}` },
  '/docs': { view: 'docs', title: `API reference · ${TITLE}` },
  '/events': { view: 'events', title: `Event catalogue · ${TITLE}`, load: () => import('./events.js') },
};
// A hidden live dashboard still queries Prometheus every 5 s, so it is
// unloaded after this long out of sight (its address, time range included,
// is kept and reopened on return).
const UNLOAD_HIDDEN_FRAME_MS = 60000;

const loaded = new Map();
const reduceMotion = matchMedia('(prefers-reduced-motion: reduce)').matches;
const viewScroll = readJSON(sessionStorage, 'blinkut:scroll') || {};
let current = null;
let navSeq = 0;

history.scrollRestoration = 'manual';

function readJSON(store, key) { try { return JSON.parse(store.getItem(key)); } catch { return null; } }
function writeJSON(store, key, value) { try { store.setItem(key, JSON.stringify(value)); } catch { /* storage blocked or full */ } }
const routeOf = (url) => (ROUTES[url.pathname] ? url.pathname : null);
const viewEl = (path) => document.querySelector(`.view[data-route="${CSS.escape(path)}"]`);

// ---------------------------------------------------------------- frames

function frameKey(f) { return `blinkut:frame:${f.closest('.view').dataset.view}`; }

// Only an address under the frame's own path is reused, so a stored value
// can never point the frame somewhere else.
function frameStart(f) {
  const base = new URL(f.dataset.src, location.origin);
  const saved = readJSON(sessionStorage, frameKey(f));
  if (saved) {
    try {
      const u = new URL(saved, location.origin);
      const prefix = base.pathname.split('/').slice(0, 2).join('/');
      if (u.origin === location.origin && u.pathname.startsWith(prefix)) return u.pathname + u.search + u.hash;
    } catch { /* ignore a damaged value */ }
  }
  return f.dataset.src;
}

function saveFrame(f) {
  try {
    const href = f.contentWindow && f.contentWindow.location.href;
    if (href && href.startsWith(location.origin)) writeJSON(sessionStorage, frameKey(f), href);
  } catch { /* not loaded yet */ }
}

function openFrames(el) {
  el.querySelectorAll('iframe[data-src]').forEach((f) => {
    clearTimeout(f._unload);
    if (!f.getAttribute('src') || f.getAttribute('src') === 'about:blank') f.src = frameStart(f);
  });
}

function leaveFrames(el) {
  el.querySelectorAll('iframe[data-src]').forEach((f) => {
    saveFrame(f);
    if (f.dataset.unload === 'hidden') {
      f._unload = setTimeout(() => { saveFrame(f); f.src = 'about:blank'; }, UNLOAD_HIDDEN_FRAME_MS);
    }
  });
}

// ---------------------------------------------------------------- views

async function loadView(path, el) {
  const r = ROUTES[path];
  if (!r.load) return null;
  if (!loaded.has(path)) {
    loaded.set(path, r.load().catch((err) => {
      loaded.delete(path); // the next visit tries again
      throw err;
    }));
  }
  try {
    const mod = await loaded.get(path);
    el.querySelector(':scope > .view-error')?.remove();
    return mod;
  } catch {
    if (!el.querySelector(':scope > .view-error')) {
      const card = failureCard(new ApiError({ code: navigator.onLine === false ? 'OFFLINE' : 'NETWORK' }), {
        actions: [{ label: 'Try again', primary: true, onClick: () => show(new URL(location.href)) }],
      });
      card.classList.add('view-error');
      card.style.margin = '0 0 18px';
      el.prepend(card);
    }
    return null;
  }
}

async function show(url, { scroll = null, focus = true } = {}) {
  const seq = ++navSeq;
  const path = routeOf(url) || '/';
  const r = ROUTES[path];
  const el = viewEl(path);
  const changed = current !== path;
  if (current && changed) {
    viewScroll[current] = window.scrollY;
    writeJSON(sessionStorage, 'blinkut:scroll', viewScroll);
    leaveFrames(viewEl(current));
  }
  document.querySelectorAll('.view').forEach((v) => { v.hidden = v !== el; });
  document.body.dataset.view = r.view;
  document.title = r.title;
  document.querySelectorAll('[data-nav]').forEach((a) => {
    if (a.dataset.nav === path) a.setAttribute('aria-current', 'page'); else a.removeAttribute('aria-current');
  });
  const firstVisit = !loaded.has(path);
  current = path;
  openFrames(el);
  const mod = await loadView(path, el);
  if (seq !== navSeq) return; // the person has already moved on
  if (!firstVisit && mod && typeof mod.shown === 'function') mod.shown();
  if (scroll !== null) restoreScroll(scroll, seq);
  else if (url.hash) document.getElementById(decodeURIComponent(url.hash.slice(1)))?.scrollIntoView({ behavior: reduceMotion ? 'auto' : 'smooth' });
  else if (changed) restoreScroll(viewScroll[path] || 0, seq);
  if (focus && changed) el.querySelector('h1')?.focus({ preventScroll: true });
}

// Scroll to y now; if the view is still filling in (data arriving after a
// refresh) and is not tall enough yet, keep trying as it grows, for up to
// 3 s, unless the person scrolls first.
function restoreScroll(y, seq) {
  const reached = () => { window.scrollTo(0, y); return Math.abs(window.scrollY - y) < 2; };
  if (reached() || typeof ResizeObserver === 'undefined') return;
  const until = performance.now() + 3000;
  let done = false;
  let ro = null;
  const stop = () => {
    if (done) return;
    done = true;
    if (ro) ro.disconnect();
    ['wheel', 'touchstart', 'keydown', 'mousedown'].forEach((ev) => removeEventListener(ev, stop));
  };
  ro = new ResizeObserver(() => { if (seq !== navSeq || performance.now() > until || reached()) stop(); });
  ro.observe(document.body);
  ['wheel', 'touchstart', 'keydown', 'mousedown'].forEach((ev) => addEventListener(ev, stop, { passive: true }));
  setTimeout(stop, 3000);
}

function remember() {
  try { history.replaceState({ ...(history.state || {}), scroll: window.scrollY }, ''); } catch { /* rate-limited by the browser */ }
}

function go(url) {
  const same = url.pathname === location.pathname && url.search === location.search;
  if (same && !url.hash) {
    // The view you are on: back to its top, like tapping an app's tab again.
    if (location.hash) history.replaceState(history.state, '', url.pathname + url.search);
    window.scrollTo({ top: 0, behavior: reduceMotion ? 'auto' : 'smooth' });
    return;
  }
  remember();
  if (url.pathname + url.search + url.hash !== location.pathname + location.search + location.hash) {
    history.pushState({ scroll: null }, '', url.pathname + url.search + url.hash);
  }
  show(url);
}

// Same-site links that name a view stay in the app; everything else (the
// API, YAML files, other sites) is a normal link in the same tab.
document.addEventListener('click', (e) => {
  if (e.defaultPrevented || e.button !== 0 || e.metaKey || e.ctrlKey || e.shiftKey || e.altKey) return;
  const a = e.target.closest('a[href]');
  if (!a || a.hasAttribute('download') || (a.target && a.target !== '_self')) return;
  const url = new URL(a.href, location.href);
  if (url.origin !== location.origin || !routeOf(url)) return;
  e.preventDefault();
  go(url);
});

addEventListener('popstate', (e) => show(new URL(location.href), { scroll: e.state && typeof e.state.scroll === 'number' ? e.state.scroll : null }));

let scrollTimer = 0;
addEventListener('scroll', () => { clearTimeout(scrollTimer); scrollTimer = setTimeout(remember, 150); }, { passive: true });
addEventListener('pagehide', () => {
  remember();
  if (current) { viewScroll[current] = window.scrollY; writeJSON(sessionStorage, 'blinkut:scroll', viewScroll); }
  document.querySelectorAll('iframe[data-src]').forEach(saveFrame);
});

// ---------------------------------------------------------------- fields

// Fields marked data-persist keep their value across views and refreshes.
function persistFields(root = document) {
  root.querySelectorAll('[data-persist]').forEach((f) => {
    const key = `blinkut:field:${f.id || f.name}`;
    const box = f.type === 'checkbox' || f.type === 'radio';
    try {
      const v = localStorage.getItem(key);
      if (v !== null) { if (box) f.checked = v === 'true'; else f.value = v; }
    } catch { /* storage blocked */ }
    const save = () => { try { localStorage.setItem(key, box ? String(f.checked) : f.value); } catch { /* storage blocked */ } };
    f.addEventListener('input', save);
    f.addEventListener('change', save);
  });
}

// ---------------------------------------------------------------- health

// One health light in the header for every view.
async function health() {
  const dot = document.getElementById('hdr-dot');
  const text = document.getElementById('hdr-text');
  const pill = document.getElementById('hdr-health');
  try {
    await api('/healthz', { quiet: true, timeoutMs: 6000 });
    dot.className = 'dot ok live';
    pill.className = 'pill ok';
    text.textContent = 'all systems up';
  } catch (err) {
    dot.className = 'dot bad';
    pill.className = 'pill bad';
    text.textContent = err.code === 'OFFLINE' ? 'you are offline' : 'restarting, retrying';
  }
}

// ---------------------------------------------------------------- boot

installOfflineBanner();
persistFields();
const first = new URL(location.href);
const firstScroll = history.state && typeof history.state.scroll === 'number' ? history.state.scroll : null;
history.replaceState({ ...(history.state || {}), scroll: firstScroll }, '');
show(routeOf(first) ? first : new URL('/', location.href), { scroll: firstScroll, focus: false }).then(() => {
  // Then fetch the other views in the background, so the first click on
  // any of them is instant and their buttons work straight away.
  setTimeout(() => Object.keys(ROUTES).forEach((p) => { if (ROUTES[p].load && !loaded.has(p)) loadView(p, viewEl(p)); }), 1200);
});
health();
setInterval(() => { if (document.visibilityState === 'visible') health(); }, 15000);
addEventListener('online', health);
