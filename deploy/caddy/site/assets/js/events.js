// The event catalogue: reads /asyncapi.yaml and lists every message with
// the topic it travels on. A tiny line reader is enough for this one file;
// the full document is shown underneath for anyone who wants the schemas.

import { ApiError } from './api.js';
import { h, failureCard, retrying } from './ui.js';

const list = document.getElementById('events-list');
const raw = document.getElementById('events-raw');

function parse(text) {
  const lines = text.split('\n');
  const topicOf = {};
  const messages = [];
  let section = '';
  let channel = null;
  let inMessages = false;
  let msg = null;
  for (const line of lines) {
    if (/^\S/.test(line)) { section = line.replace(/:.*/, ''); inMessages = false; continue; }
    if (section === 'channels') {
      const c = line.match(/^ {2}(\w+):\s*$/);
      if (c) { channel = { address: '' }; continue; }
      const addr = line.match(/^ {4}address:\s*(\S+)/);
      if (addr && channel) channel.address = addr[1];
      const ref = line.match(/^ {8}\$ref: "#\/components\/messages\/(\w+)"/);
      if (ref && channel) (topicOf[ref[1]] ||= new Set()).add(channel.address);
    }
    if (section === 'components') {
      if (/^ {2}messages:\s*$/.test(line)) { inMessages = true; continue; }
      if (/^ {2}\w/.test(line)) { inMessages = false; continue; }
      if (!inMessages) continue;
      const m = line.match(/^ {4}(\w+):\s*$/);
      if (m) { msg = { id: m[1], name: '', title: m[1], summary: '' }; messages.push(msg); continue; }
      const f = msg && line.match(/^ {6}(name|title|summary):\s*(.+)$/);
      if (f) msg[f[1]] = f[2].replace(/^["']|["']$/g, '');
    }
  }
  return messages.map((m) => ({ ...m, topics: [...(topicOf[m.id] || [])] }));
}

async function load() {
  try {
    const res = await retrying(() => fetch('/asyncapi.yaml', { headers: { Accept: 'application/yaml' } }).then((r) => {
      if (!r.ok) throw new ApiError({ status: r.status, code: r.status >= 500 ? 'UNAVAILABLE' : 'NOT_FOUND' });
      return r.text();
    }), { attempts: 4 });
    raw.textContent = res;
    const msgs = parse(res);
    list.replaceChildren(...msgs.map((m) => h('div', { class: 'card' },
      h('b', { text: m.name || m.id }),
      h('span', { style: 'display:block;color:var(--fg);margin:2px 0 4px', text: m.title }),
      // `name` in a summary is a field or value: shown as code, never as HTML.
      h('span', {}, ...m.summary.split('`').map((s, i) => (i % 2 ? h('code', { text: s }) : s))),
      h('p', { class: 'small', style: 'margin:8px 0 0' }, ...m.topics.map((t) => h('span', { class: 'badge info', style: 'margin-right:6px', text: t }))))));
  } catch (err) {
    list.replaceChildren(failureCard(err instanceof ApiError ? err : new ApiError({ code: 'NETWORK' }), { actions: [{ label: 'Try again', primary: true, onClick: load }] }));
  }
}

load();
