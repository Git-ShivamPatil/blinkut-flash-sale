import { api, ApiError } from './api.js';
import { h, failureCard, retrying } from './ui.js';

const LAST = 'blinkut:ops:last';
const form = document.getElementById('ask');
const q = document.getElementById('q');
const go = document.getElementById('go');
const out = document.getElementById('out');

document.querySelectorAll('#chips button').forEach((chip) => {
  chip.addEventListener('click', () => { q.value = chip.textContent; q.dispatchEvent(new Event('input')); form.requestSubmit(); });
});

// The last answer comes back with the page, so a trip elsewhere loses nothing.
try { const last = JSON.parse(sessionStorage.getItem(LAST)); if (last && last.answer) render(last); } catch { /* none yet */ }

function render(a) {
  try { sessionStorage.setItem(LAST, JSON.stringify(a)); } catch { /* storage blocked */ }
  const start = a.window ? new Date(a.window.start).toLocaleTimeString() : '?';
  const end = a.window ? new Date(a.window.end).toLocaleTimeString() : '?';
  out.replaceChildren(
    h('p', { class: 'small muted', text: `Looked at ${start} to ${end} · engine: ${a.engine}${a.model ? ` (${a.model})` : ''}` }),
    h('pre', { style: 'white-space:pre-wrap', text: a.answer }),
    h('details', { class: 'tech' }, h('summary', { text: 'Evidence: the queries it ran' }),
      h('pre', { style: 'white-space:pre-wrap', text: (a.evidence || []).map((x) => `[${x.kind}] ${x.query}`).join('\n') || 'none' })),
  );
}

form.addEventListener('submit', async (e) => {
  e.preventDefault();
  const question = q.value.trim();
  if (!question) { q.focus(); return; }
  go.disabled = true;
  out.replaceChildren(h('p', { class: 'muted', text: 'Reading metrics and logs…' }));
  try {
    const { data } = await retrying(
      () => api('/api/ops/ask', { method: 'POST', body: { question }, timeoutMs: 30000 }),
      { attempts: 4, onWait: (err, s, n) => out.replaceChildren(failureCard(err, { wait: s, attempt: n, maxAttempts: 4 })) },
    );
    render(data);
  } catch (err) {
    const e2 = err instanceof ApiError ? err : new ApiError({ code: 'INTERNAL', message: String(err) });
    out.replaceChildren(failureCard(e2, { actions: [{ label: 'Try again', primary: true, onClick: () => form.requestSubmit() }] }));
  } finally {
    go.disabled = false;
  }
});
