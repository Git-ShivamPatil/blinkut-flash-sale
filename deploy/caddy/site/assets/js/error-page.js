// Behaviour of the edge's error page (error.html).
//
// A failure page that reloads itself is a load generator: when the system
// comes back, every open error page retries at once. So retries back off
// (5 s, 10 s, 20 s ... capped at 60 s), carry ±25% jitter so tabs spread
// out, probe with a cheap HEAD before reloading, wait while the tab is
// hidden or the device is offline, and stop after 10 attempts.
(() => {
  'use strict';
  const body = document.body;
  const kind = body.dataset.kind;
  const base = Number(body.dataset.retry) || 5;

  // Show the time in the reader's own time zone too.
  const when = document.getElementById('when');
  if (when) {
    const d = new Date(when.dataset.utc);
    if (!Number.isNaN(d.getTime())) when.textContent = `${d.toLocaleString()} (your time) · ${when.dataset.utc}`;
  }

  // One click copies what support would ask for.
  const copy = document.getElementById('copy');
  if (copy) {
    copy.addEventListener('click', async () => {
      const dl = document.querySelector('#details dl');
      const text = `${location.href}\n${dl ? dl.innerText : ''}`;
      try {
        await navigator.clipboard.writeText(text);
        copy.textContent = 'Copied';
      } catch {
        copy.textContent = 'Copy blocked: select the text above';
      }
    });
  }

  if (kind === 'notfound') return;

  const MAX_ATTEMPTS = 10;
  const KEY = `blinkut:retry:${location.pathname}`;
  const text = document.getElementById('retry-text');
  const count = document.getElementById('retry-count');
  const bar = document.getElementById('bar');
  const now = document.getElementById('now');

  // The attempt counter survives reloads of this tab, so a page that keeps
  // failing keeps backing off instead of starting at 5 s every time. A gap
  // of two minutes starts a new incident.
  const load = () => {
    try { return JSON.parse(sessionStorage.getItem(KEY) || '{}'); } catch { return {}; }
  };
  const save = (st) => {
    try { sessionStorage.setItem(KEY, JSON.stringify(st)); } catch { /* private mode */ }
  };
  let st = load();
  if (!st.last || Date.now() - st.last > 120000) st = { n: 0 };
  st.n += 1;
  st.last = Date.now();
  save(st);

  const delayFor = (n) => Math.min(60, base * 2 ** (n - 1)) * (0.75 + Math.random() * 0.5);
  let timer = 0;
  let busy = false;

  function show(message) {
    text.textContent = message;
    count.textContent = `attempt ${Math.min(st.n, MAX_ATTEMPTS)} of ${MAX_ATTEMPTS}`;
  }

  function giveUp() {
    clearInterval(timer);
    bar.style.transform = 'scaleX(0)';
    show("Still not working after several tries. It isn't your connection; it's on our side. Keep this tab open and press Try now in a minute.");
  }

  function schedule(seconds) {
    clearInterval(timer);
    const total = seconds * 1000;
    const deadline = Date.now() + total;
    const tick = () => {
      const left = Math.max(0, deadline - Date.now());
      bar.style.transform = `scaleX(${left / total})`;
      show(`Trying again in ${Math.ceil(left / 1000)} s…`);
      if (left === 0) {
        clearInterval(timer);
        attempt();
      }
    };
    tick();
    timer = setInterval(tick, 250);
  }

  // Ask the server whether the page works now, without loading it.
  async function probe() {
    try {
      const res = await fetch(location.href, { method: 'HEAD', cache: 'no-store', credentials: 'same-origin' });
      if (res.ok) return { ok: true };
      return { ok: false, retryAfter: Number(res.headers.get('Retry-After')) || 0 };
    } catch {
      return { ok: false, retryAfter: 0 };
    }
  }

  async function attempt() {
    if (busy) return;
    if (navigator.onLine === false) {
      show("You're offline. We'll try again as soon as your connection is back.");
      return; // the online event resumes
    }
    if (document.visibilityState === 'hidden') {
      show('Paused while this tab is in the background.');
      return; // visibilitychange resumes
    }
    busy = true;
    show('Checking…');
    const res = await probe();
    busy = false;
    if (res.ok) {
      show('Back up. Loading…');
      location.reload();
      return;
    }
    st.n += 1;
    st.last = Date.now();
    save(st);
    if (st.n > MAX_ATTEMPTS) {
      giveUp();
      return;
    }
    schedule(Math.max(res.retryAfter, delayFor(st.n)));
  }

  now.addEventListener('click', () => {
    clearInterval(timer);
    if (st.n > MAX_ATTEMPTS) st.n = MAX_ATTEMPTS; // a person asked: one more try
    attempt();
  });
  addEventListener('online', () => { clearInterval(timer); attempt(); });
  document.addEventListener('visibilitychange', () => {
    if (document.visibilityState === 'visible' && text.textContent.startsWith('Paused')) attempt();
  });

  if (st.n > MAX_ATTEMPTS) giveUp();
  else schedule(delayFor(st.n));
})();
