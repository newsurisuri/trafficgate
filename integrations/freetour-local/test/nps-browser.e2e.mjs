import test from 'node:test';
import assert from 'node:assert/strict';
import { createServer } from 'node:http';
import { spawn } from 'node:child_process';
import { once } from 'node:events';
import { mkdtemp, readFile, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { readNpsPark } from '../lib/nps-source.mjs';
import { browserEnabled as enabled, chrome } from './browser-isolation.mjs';

const delay = ms => new Promise(resolve => setTimeout(resolve, ms));

test('planner displays the official NPS fallback and rejects a spoofed booking link', { skip: !enabled, timeout: 30000 }, async t => {
  const assets = new URL('../public/', import.meta.url);
  const upstream = async url => new Response(JSON.stringify(url.includes('/parks?')
    ? { data: [{ parkCode: 'grca', fullName: 'Grand Canyon', url: 'https://evilnps.gov/park' }] }
    : { data: [{ parkCode: 'grca', title: 'Synthetic alert', category: 'Notice', url: 'https://evilnps.gov/alert' }] }));
  const server = createServer(async (request, response) => {
    const url = new URL(request.url, 'http://127.0.0.1');
    if (url.pathname === '/api/nps/park') {
      const result = await readNpsPark(url.searchParams.get('code'), 'synthetic-key', upstream);
      response.writeHead(200, { 'Content-Type': 'application/json' }).end(JSON.stringify(result));
      return;
    }
    const name = url.pathname.slice(1);
    if (!/^[a-z0-9][a-z0-9.-]*$/i.test(name)) { response.writeHead(404).end(); return; }
    try {
      const content = await readFile(new URL(name, assets));
      const type = name.endsWith('.html') ? 'text/html' : name.endsWith('.js') || name.endsWith('.mjs') ? 'text/javascript' : 'text/plain';
      response.writeHead(200, { 'Content-Type': type }).end(content);
    } catch { response.writeHead(404).end(); }
  });
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  t.after(() => new Promise(resolve => server.close(resolve)));
  const profile = await mkdtemp(join(tmpdir(), 'trafficgate-nps-browser-'));
  t.after(() => rm(profile, { recursive: true, force: true }));
  const browser = spawn(chrome, ['--headless=new', '--no-first-run', '--disable-background-networking',
    '--host-resolver-rules=MAP unpkg.com ~NOTFOUND', '--remote-debugging-address=127.0.0.1',
    '--remote-debugging-port=0', `--user-data-dir=${profile}`, 'about:blank'], { stdio: 'ignore' });
  t.after(async () => { if (browser.exitCode === null) { browser.kill('SIGTERM'); await once(browser, 'exit'); } });
  let port;
  for (let i = 0; i < 100 && !port; i++) {
    try { port = Number((await readFile(join(profile, 'DevToolsActivePort'), 'utf8')).split('\n')[0]); }
    catch { await delay(100); }
  }
  assert.ok(port, 'Chrome DevTools did not start');
  const pages = await (await fetch(`http://127.0.0.1:${port}/json`)).json();
  const page = pages.find(item => item.type === 'page');
  assert.ok(page?.webSocketDebuggerUrl);
  const socket = new WebSocket(page.webSocketDebuggerUrl);
  await new Promise((resolve, reject) => { socket.onopen = resolve; socket.onerror = reject; });
  t.after(() => socket.close());
  let nextId = 0;
  const pending = new Map();
  socket.onmessage = event => {
    const message = JSON.parse(event.data), handler = pending.get(message.id);
    if (!handler) return;
    pending.delete(message.id);
    if (message.error) handler.reject(new Error(message.error.message));
    else handler.resolve(message.result);
  };
  const command = (method, params = {}) => new Promise((resolve, reject) => {
    const id = ++nextId;
    pending.set(id, { resolve, reject });
    socket.send(JSON.stringify({ id, method, params }));
  });
  const state = { title: 'Synthetic trip', destination: '', region: 'overseas', startDate: '2026-11-09',
    travelers: 1, transport: 'transit', idp: false, tripDays: 1, routeChecks: {}, lodgingQuotes: [], expenses: [],
    days: [{ id: 'day-1', items: [{ id: 'item-1', type: 'activity', title: 'Grand Canyon', start: '09:00', end: '10:00',
      bookingUrl: 'https://official.example@attacker.example/' }] }],
    costs: { flight: 0, stay: 0, fuel: 0, tickets: 0, car: 0, foodOther: 0 }, sample: false };
  await command('Page.enable');
  await command('Page.addScriptToEvaluateOnNewDocument', { source: `localStorage.setItem('journey-planner-v1', ${JSON.stringify(JSON.stringify(state))})` });
  await command('Page.navigate', { url: `http://127.0.0.1:${server.address().port}/planner.html` });
  const evaluated = await command('Runtime.evaluate', { awaitPromise: true, returnByValue: true, expression: `(async () => {
    for (let i = 0; i < 150 && !document.querySelector('[data-nps="grca"]'); i++) await new Promise(r => setTimeout(r, 50));
    const button = document.querySelector('[data-nps="grca"]');
    if (!button) return { error: 'NPS button missing' };
    button.click();
    for (let i = 0; i < 100 && !document.querySelector('.nps-result a'); i++) await new Promise(r => setTimeout(r, 50));
    return { href: document.querySelector('.nps-result a')?.href, text: document.querySelector('.nps-result')?.textContent,
      spoofedLink: !!document.querySelector('a[href*="attacker.example"]') };
  })()` });
  assert.equal(evaluated.exceptionDetails, undefined);
  assert.equal(evaluated.result.value.href, 'https://www.nps.gov/grca/index.htm');
  assert.match(evaluated.result.value.text, /Synthetic alert/);
  assert.equal(evaluated.result.value.spoofedLink, false);
  const sample = await command('Runtime.evaluate', { awaitPromise: true, returnByValue: true, expression: `(async () => {
    window.confirm = () => true;
    document.querySelector('#loadExample').click();
    for (let i = 0; i < 100; i++) {
      const current = JSON.parse(localStorage.getItem('journey-planner-v1'));
      if (current?.sample && current.title.includes('가상')) return {
        days: current.days.length, expenses: current.expenses.length,
        note: document.querySelector('#sourceNote').textContent,
        title: document.querySelector('#tripTitle').value
      };
      await new Promise(r => setTimeout(r, 50));
    }
    return { error: 'synthetic example not loaded' };
  })()` });
  assert.equal(sample.exceptionDetails, undefined);
  assert.equal(sample.result.value.days, 3);
  assert.equal(sample.result.value.expenses, 6);
  assert.match(sample.result.value.note, /가상/);
  assert.match(sample.result.value.title, /가상/);
});
