import { test } from 'node:test';
import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { createServer } from 'node:http';
import { mkdtemp, readFile, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { browserEnabled as enabled, chrome } from './browser-isolation.mjs';

const delay = ms => new Promise(resolve => setTimeout(resolve, ms));

test('import validates before changing the visible plan or saved data', { skip: !enabled, timeout: 30000 }, async () => {
  const publicDir = new URL('../public/', import.meta.url);
  const requests = [];
  const server = createServer(async (request, response) => {
    const path = new URL(request.url, 'http://127.0.0.1').pathname;
    requests.push(path);
    if (!/^\/[a-zA-Z0-9.-]+$/.test(path)) return response.writeHead(404).end();
    if (path.startsWith('/trafficgate-')) return response.writeHead(200, { 'Content-Type': 'text/javascript' }).end('');
    try {
      const type = path.endsWith('.html') ? 'text/html' : path.endsWith('.css') ? 'text/css' : 'text/javascript';
      let content = await readFile(new URL(`.${path}`, publicDir));
      if (path === '/planner.html') content = content.toString().replace(/<link rel="stylesheet" href="https:\/\/unpkg\.com[^>]*>/, '').replace(/<script src="https:\/\/unpkg\.com[^>]*><\/script>/, '').replace('<head>', '<head><script>window.testErrors=[];window.addEventListener("error", e => testErrors.push(e.message));window.addEventListener("unhandledrejection", e => testErrors.push(String(e.reason)))</script>');
      response.writeHead(200, { 'Content-Type': type }).end(content);
    } catch { response.writeHead(404).end(); }
  });
  const profile = await mkdtemp(join(tmpdir(), 'tg6-import-browser-'));
  let browser, socket;
  try {
    await new Promise(resolve => server.listen(0, '127.0.0.1', resolve));
    const pageUrl = `http://127.0.0.1:${server.address().port}/planner.html`;
    browser = spawn(chrome, ['--headless=new', '--no-first-run', '--disable-background-networking',
      '--no-proxy-server', '--remote-debugging-address=127.0.0.1',
      '--remote-debugging-port=0', `--user-data-dir=${profile}`, pageUrl], { stdio: 'ignore' });
    let port;
    for (let i = 0; i < 100 && !port; i++) {
      try { port = Number((await readFile(join(profile, 'DevToolsActivePort'), 'utf8')).split('\n')[0]); }
      catch { await delay(100); }
    }
    assert.ok(port, 'Chrome DevTools did not start');
    let page;
    for (let i = 0; i < 100 && !page; i++) {
      page = (await (await fetch(`http://127.0.0.1:${port}/json`)).json()).find(p => p.url === pageUrl);
      if (!page) await delay(100);
    }
    assert.ok(page?.webSocketDebuggerUrl);
    socket = new WebSocket(page.webSocketDebuggerUrl);
    await new Promise((resolve, reject) => { socket.onopen = resolve; socket.onerror = reject; });
    let id = 0;
    const evaluate = expression => new Promise((resolve, reject) => {
      const current = ++id;
      const handler = event => {
        const result = JSON.parse(event.data);
        if (result.id !== current) return;
        socket.removeEventListener('message', handler);
        if (result.error || result.result.exceptionDetails) reject(new Error(result.error?.message || result.result.exceptionDetails?.text));
        else resolve(result.result.result.value);
      };
      socket.addEventListener('message', handler);
      socket.send(JSON.stringify({ id: current, method: 'Runtime.evaluate', params: { expression, awaitPromise: true, returnByValue: true } }));
    });
    // A freshly advertised target can still be in its initial about:blank context.
    try { await evaluate(`if (location.href === 'about:blank') location.assign(${JSON.stringify(pageUrl)}); true`); }
    catch { /* navigation replaces the execution context */ }
    let ready = false;
    for (let i = 0; i < 100 && !ready; i++) {
      try { ready = await evaluate("document.readyState === 'complete' && !!localStorage.getItem('journey-planner-v1')"); }
      catch { /* page navigation may replace the execution context */ }
      if (!ready) await delay(100);
    }
    if (!ready) {
      const diagnostics = await evaluate('({state:document.readyState,errors:window.testErrors,title:document.title,path:location.pathname,protocol:location.protocol,body:document.body?.textContent.slice(0,120)})');
      assert.fail(`planner did not initialize: ${JSON.stringify(diagnostics)}; requests=${JSON.stringify(requests)}`);
    }
    const result = await evaluate(`(async () => {
      const title = document.querySelector('#tripTitle');
      title.value = '기존 합성 계획'; title.dispatchEvent(new Event('input', {bubbles:true}));
      const baseline = localStorage.getItem('journey-planner-v1');
      const messages = []; window.alert = text => messages.push(text); window.confirm = () => true;
      async function importFile(contents) {
        const input = document.querySelector('#importFile'), transfer = new DataTransfer();
        transfer.items.add(new File([contents], 'synthetic.json', {type:'application/json'}));
        input.files = transfer.files; input.dispatchEvent(new Event('change', {bubbles:true}));
        await new Promise(resolve => setTimeout(resolve, 150));
      }
      const invalid = { title:'불완전 계획', startDate:'2030-01-01', costs:{}, days:[{items:[{title:'A',start:3},{title:'B',start:''}]}] };
      await importFile(JSON.stringify(invalid));
      const visibleAfterInvalid = title.value;
      document.querySelector('#destination').dispatchEvent(new Event('input', {bubbles:true}));
      const storedAfterInvalid = JSON.parse(localStorage.getItem('journey-planner-v1')).title;
      await importFile(' '.repeat(2 * 1024 * 1024 + 1));
      const afterLarge = {visible:title.value,stored:JSON.parse(localStorage.getItem('journey-planner-v1')).title};
      const candidate = {...JSON.parse(baseline), title:'가져온 합성 계획'};
      candidate.days[0].items = [{id:'item-a',title:'합성 관광지',type:'activity',start:'09:00',end:'10:00',reservation:false}];
      candidate.expenses = [{id:'expense-a',date:'2030-06-01',category:'foodOther',title:'합성 식비',krw:12000}];
      window.confirm = () => false;
      await importFile(JSON.stringify(candidate));
      const afterCancel = {visible:title.value,stored:JSON.parse(localStorage.getItem('journey-planner-v1')).title};
      window.confirm = () => true;
      const originalSetItem = Storage.prototype.setItem;
      Storage.prototype.setItem = function() { throw new Error('synthetic storage failure'); };
      try { await importFile(JSON.stringify(candidate)); } finally { Storage.prototype.setItem = originalSetItem; }
      const afterStorageError = {visible:title.value,stored:JSON.parse(localStorage.getItem('journey-planner-v1')).title};
      await importFile(JSON.stringify(candidate));
      const afterValid = {visible:title.value,stored:JSON.parse(localStorage.getItem('journey-planner-v1')).title,
        timeline:document.querySelector('#timeline').textContent.includes('합성 관광지'),
        expense:document.querySelector('#expenseRows').textContent.includes('합성 식비')};
      return {baseline:JSON.parse(baseline).title, visibleAfterInvalid, storedAfterInvalid, afterLarge, afterCancel, afterStorageError, afterValid, messages};
    })()`);
    assert.equal(result.visibleAfterInvalid, result.baseline);
    assert.equal(result.storedAfterInvalid, result.baseline);
    for (const phase of ['afterLarge','afterCancel','afterStorageError']) {
      assert.deepEqual(result[phase], {visible:result.baseline, stored:result.baseline}, phase);
    }
    assert.deepEqual(result.afterValid, {visible:'가져온 합성 계획',stored:'가져온 합성 계획',timeline:true,expense:true});
    assert.equal(result.messages.length, 3);
    assert.ok(result.messages.every(message => message.includes('기존 계획은 유지됩니다')));
    await evaluate('location.reload(); true');
    let restored = false;
    for (let i = 0; i < 100 && !restored; i++) {
      try { restored = await evaluate("document.readyState === 'complete' && document.querySelector('#tripTitle')?.value === '가져온 합성 계획' && document.querySelector('#timeline')?.textContent.includes('합성 관광지')"); }
      catch { /* reload replaces the execution context */ }
      if (!restored) await delay(100);
    }
    assert.equal(restored, true, 'imported plan did not survive reload');
  } finally {
    socket?.close();
    if (browser && browser.exitCode === null) {
      const exited = new Promise(resolve => browser.once('exit', resolve)); browser.kill('SIGTERM'); await exited;
    }
    await new Promise(resolve => server.close(resolve));
    await rm(profile, { recursive: true, force: true });
  }
});
