import { test } from 'node:test';
import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { createServer } from 'node:http';
import { mkdtemp, readFile, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { browserEnabled as enabled, chrome } from './browser-isolation.mjs';

const delay = ms => new Promise(resolve => setTimeout(resolve, ms));

test('browser displays a tampered timezone error as text', { skip: !enabled, timeout: 30000 }, async () => {
  const publicDir = new URL('../public/', import.meta.url);
  const files = new Map([
    ['/day3.html', ['day3.html', 'text/html']],
    ['/day3.mjs', ['day3.mjs', 'text/javascript']],
    ['/time-core.mjs', ['time-core.mjs', 'text/javascript']],
  ]);
  const server = createServer(async (request, response) => {
    const file = files.get(new URL(request.url, 'http://127.0.0.1').pathname);
    if (!file) { response.writeHead(404).end(); return; }
    try { response.writeHead(200, { 'Content-Type': file[1] }).end(await readFile(new URL(file[0], publicDir))); }
    catch { response.writeHead(500).end(); }
  });
  const profile = await mkdtemp(join(tmpdir(), 'trafficgate-day3-browser-'));
  let browser;
  let socket;
  try {
    await new Promise(resolve => server.listen(0, '127.0.0.1', resolve));
    browser = spawn(chrome, [
      '--headless=new', '--no-first-run', '--disable-background-networking',
      '--remote-debugging-address=127.0.0.1', '--remote-debugging-port=0',
      `--user-data-dir=${profile}`, `http://127.0.0.1:${server.address().port}/day3.html`,
    ], { stdio: 'ignore' });
    let debugPort;
    for (let attempt = 0; attempt < 100 && !debugPort; attempt++) {
      try { debugPort = Number((await readFile(join(profile, 'DevToolsActivePort'), 'utf8')).split('\n')[0]); }
      catch { await delay(100); }
    }
    assert.ok(debugPort, 'Chrome DevTools did not start');
    let page;
    const expectedUrl = `http://127.0.0.1:${server.address().port}/day3.html`;
    for (let attempt = 0; attempt < 100 && !page; attempt++) {
      const pages = await (await fetch(`http://127.0.0.1:${debugPort}/json`)).json();
      page = pages.find(item => item.type === 'page' && item.url === expectedUrl);
      if (!page) await delay(100);
    }
    assert.ok(page?.webSocketDebuggerUrl, 'Chrome page was not available');
    socket = new WebSocket(page.webSocketDebuggerUrl);
    await new Promise((resolve, reject) => { socket.onopen = resolve; socket.onerror = reject; });
    const evaluate = expression => new Promise((resolve, reject) => {
      socket.onmessage = event => {
        const result = JSON.parse(event.data);
        if (result.id !== 1) return;
        if (result.error || result.result.exceptionDetails) reject(new Error(`Browser evaluation failed: ${result.error?.message || result.result.exceptionDetails?.exception?.description || result.result.exceptionDetails?.text}`));
        else resolve(result.result.result.value);
      };
      socket.send(JSON.stringify({ id: 1, method: 'Runtime.evaluate', params: { expression, awaitPromise: true, returnByValue: true } }));
    });
    let ready = false;
    for (let attempt = 0; attempt < 100 && !ready; attempt++) {
      try { ready = await evaluate("document.readyState === 'complete'"); }
      catch (error) { if (!error.message.includes('Execution context was destroyed')) throw error; }
      if (!ready) await delay(100);
    }
    assert.equal(ready, true, 'Chrome page did not finish loading');
    let result;
    try { result = await evaluate(`(async () => {
      for (let i = 0; i < 100 && !document.querySelector('#resultCards article'); i++) await new Promise(r => setTimeout(r, 50));
      const normal = document.querySelectorAll('#resultCards article').length;
      const select = document.querySelector('[name="departureZone"]');
      const payload = '<img src=x onerror="window.injected=1">';
      select.add(new Option('invalid', payload));
      select.value = payload;
      document.querySelector('#scenario').requestSubmit();
      await new Promise(r => setTimeout(r, 100));
      const cards = document.querySelector('#resultCards');
      return { normal, text: cards.textContent, images: cards.querySelectorAll('img').length, injected: !!window.injected };
    })()`); } catch (error) {
      const pages = await (await fetch(`http://127.0.0.1:${debugPort}/json`)).json();
      const current = pages.find(item => item.type === 'page');
      throw new Error(`${error.message}; page path: ${current ? new URL(current.url).pathname : 'unavailable'}; query present: ${current ? Boolean(new URL(current.url).search) : false}`);
    }
    assert.ok(result.normal > 0, 'normal results did not render');
    assert.match(result.text, /<img src=x onerror=/);
    assert.equal(result.images, 0);
    assert.equal(result.injected, false);
  } finally {
    socket?.close();
    if (browser && browser.exitCode === null) {
      const exited = new Promise(resolve => browser.once('exit', resolve));
      browser.kill('SIGTERM');
      await exited;
    }
    await new Promise(resolve => server.close(resolve));
    await rm(profile, { recursive: true, force: true });
  }
});
