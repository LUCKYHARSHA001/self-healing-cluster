'use strict';
const input = document.querySelector('#endpoints');
const nodes = document.querySelector('#nodes');
const events = document.querySelector('#events');
const summary = document.querySelector('#summary');
let endpoints = input.value.split(',');
let generation = 0;
document.querySelector('#settings').addEventListener('submit', (event) => {
  event.preventDefault();
  const values = input.value.split(',').map(value => value.trim().replace(/\/$/, '')).filter(Boolean);
  try {
    if (!values.length) throw new Error('Enter at least one endpoint.');
    values.forEach(value => { if (!['http:', 'https:'].includes(new URL(value).protocol)) throw new Error('Use HTTP or HTTPS endpoints.'); });
    endpoints = values; generation++;
  } catch (error) { summary.textContent = error.message; }
});
function element(tag, text, className) {
  const item = document.createElement(tag);
  if (text !== undefined) item.textContent = text;
  if (className) item.className = className;
  return item;
}
async function status(url) {
  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(), 1800);
  try {
    const response = await fetch(`${url}/api/status`, {signal: controller.signal, cache: 'no-store'});
    if (!response.ok) throw new Error(`HTTP ${response.status}`);
    const data = await response.json();
    if (!data.node || !data.metrics) throw new Error('Invalid status response');
    return {url, ...data};
  } catch (error) { return {url, error: error.message}; }
  finally { clearTimeout(timer); }
}
async function poll() {
  const version = generation;
  const data = await Promise.all(endpoints.map(status));
  if (version !== generation) { setTimeout(poll, 0); return; }
  nodes.replaceChildren(); events.replaceChildren();
  const allEvents = [];
  let reachable = 0; let leaders = 0;
  for (const item of data) {
    const card = element('article', undefined, 'card');
    if (item.error) {
      card.classList.add('offline'); card.append(element('h2', 'Unreachable'), element('p', item.url), element('p', item.error));
      nodes.append(card); continue;
    }
    reachable++;
    const n = item.node; const m = item.metrics;
    if (n.role === 'leader') { leaders++; card.classList.add('leader'); }
    card.append(element('h2', n.id), element('p', `${n.role.toUpperCase()} · term ${n.term}`, 'role'), element('p', item.url, 'address'));
    const details = element('dl');
    const values = {
      Health: n.healthy ? 'Healthy' : 'Degraded',
      Leader: n.leader_id || 'Unknown',
      'Commit / applied': `${n.commit_index} / ${n.last_applied}`,
      'Log entries': n.log_length,
      'Heap': `${(m.heap_bytes / 1048576).toFixed(1)} MiB`,
      'Scheduler delay': `${m.scheduler_delay_ms.toFixed(1)} ms`,
      'Self-healing': m.self_healing ? 'Enabled' : 'Disabled',
      'Transfers / attempts': `${m.transfer_successes} / ${m.transfer_attempts}`,
      'Handover': n.transferring ? 'In progress' : 'Idle'
    };
    Object.entries(values).forEach(([label, value]) => details.append(element('dt', label), element('dd', String(value))));
    card.append(details);
    if (n.storage_error) card.append(element('p', n.storage_error, 'error'));
    if (m.last_transfer_error) card.append(element('p', `Last transfer: ${m.last_transfer_error}`, 'error'));
    nodes.append(card);
    (n.events || []).forEach(event => allEvents.push({...event, node: n.id}));
  }
  allEvents.sort((a, b) => new Date(b.time) - new Date(a.time));
  allEvents.slice(0, 50).forEach(event => {
    const row = element('tr');
    [new Date(event.time).toLocaleTimeString(), event.node, event.type, event.detail].forEach(value => row.append(element('td', value)));
    events.append(row);
  });
  summary.textContent = `${reachable}/${data.length} reachable · ${leaders} reported leader(s) · refreshed ${new Date().toLocaleTimeString()}`;
  setTimeout(poll, 1000);
}
poll().catch(error => { summary.textContent = `Dashboard error: ${error.message}`; });