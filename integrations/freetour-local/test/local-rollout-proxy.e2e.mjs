import test from 'node:test';
import assert from 'node:assert/strict';
import http from 'node:http';
import { once } from 'node:events';
import { createLocalRolloutProxy } from '../scripts/local-rollout-proxy.mjs';
import { runLocalControl } from '../scripts/local-rollout-control.mjs';

const secret = 'Z'.repeat(43);
async function listen(server) { server.listen(0, '127.0.0.1'); await once(server, 'listening'); return server.address().port; }
async function close(server) { await new Promise(resolve => server.close(resolve)); }
const until = async check => {
  for (let i = 0; i < 100; i++) { const result = await check(); if (result) return result; await new Promise(resolve => setTimeout(resolve, 20)); }
  throw new Error('timed out');
};

test('draining stops new traffic and waits for an existing response to finish', { timeout: 15_000 }, async t => {
  let releaseOld, oldRequests = 0;
  const oldWorker = http.createServer((req, res) => { oldRequests++; releaseOld = () => res.end('old'); });
  const newWorker = http.createServer((req, res) => res.end('new'));
  const oldPort = await listen(oldWorker), newPort = await listen(newWorker);
  let proxy;
  t.after(async () => { releaseOld?.(); if (proxy) await proxy.close(); oldWorker.closeAllConnections(); newWorker.closeAllConnections(); await close(oldWorker); await close(newWorker); });
  proxy = createLocalRolloutProxy({ trafficPort: 0, controlPort: 0, secret,
    nodes: [{ id: 'old', port: oldPort, enabled: true }, { id: 'new', port: newPort, enabled: true }] });
  await proxy.start();
  const traffic = `http://127.0.0.1:${proxy.trafficPort}`, control = `http://127.0.0.1:${proxy.controlPort}`;
  const headers = { Authorization: `Bearer ${secret}` };
  assert.equal((await fetch(`${control}/v1/status`)).status, 401);
  const duplicateAuth = await new Promise((resolve, reject) => {
    const request = http.request({ hostname: '127.0.0.1', port: proxy.controlPort, path: '/v1/status', method: 'GET',
      headers: ['Host', `127.0.0.1:${proxy.controlPort}`, 'Authorization', `Bearer ${secret}`, 'Authorization', `Bearer ${secret}`] }, response => {
      response.resume(); resolve(response.statusCode);
    });
    request.on('error', reject); request.end();
  });
  assert.equal(duplicateAuth, 401);
  assert.equal((await fetch(`${control}/v1/nodes/old/drain`, { method: 'POST', headers: { ...headers, Origin: 'https://attacker.test' } })).status, 403);
  const pending = fetch(`${traffic}/hold`);
  await until(() => releaseOld);
  let status = await (await fetch(`${control}/v1/status`, { headers })).json();
  const processId = status.processId;
  assert.equal((await fetch(`${control}/v1/nodes/old/drain`, { method: 'POST', headers })).status, 409);
  headers['X-TrafficGate-Proxy-Process'] = processId;
  assert.equal((await fetch(`${control}/v1/nodes/old/drain`, { method: 'POST', headers })).status, 409);
  headers['X-TrafficGate-Proxy-Revision'] = String(status.revision);
  assert.equal(status.nodes[0].inFlight, 1);
  assert.equal((await fetch(`${control}/v1/nodes/old/drain`, { method: 'POST', headers })).status, 200);
  status = await (await fetch(`${control}/v1/status`, { headers })).json();
  headers['X-TrafficGate-Proxy-Revision'] = String(status.revision);
  assert.equal(status.nodes[0].state, 'draining');
  assert.equal(status.nodes[0].inFlight, 1);
  assert.equal(await (await fetch(`${traffic}/next`)).text(), 'new');
  assert.equal(oldRequests, 1);
  releaseOld();
  assert.equal(await (await pending).text(), 'old');
  status = await until(async () => { const value = await (await fetch(`${control}/v1/status`, { headers })).json(); return value.nodes[0].state === 'drained' && value; });
  assert.equal(status.processId, processId);
  assert.equal(status.nodes[0].inFlight, 0);
  assert.equal(status.nodes[0].uncertain, 0);
  assert.equal((await fetch(`${control}/v1/nodes/new/drain`, { method: 'POST', headers })).status, 409);
  assert.equal((await fetch(`${control}/v1/nodes/old/enable`, { method: 'POST', headers })).status, 200);
  const invalidHost = await new Promise((resolve, reject) => {
    const request = http.get({ hostname: '127.0.0.1', port: proxy.trafficPort, path: '/test', headers: { Host: 'attacker.test' } }, response => {
      response.resume(); resolve(response.statusCode);
    });
    request.on('error', reject);
  });
  assert.equal(invalidHost, 400);
});

test('a client abort leaves uncertainty that cannot be cleared by re-enabling the node', { timeout: 15_000 }, async t => {
  let started = false;
  const oldWorker = http.createServer((req, res) => { started = true; res.on('close', () => {}); });
  const newWorker = http.createServer((req, res) => res.end('new'));
  const oldPort = await listen(oldWorker), newPort = await listen(newWorker);
  let proxy;
  t.after(async () => { if (proxy) await proxy.close(); oldWorker.closeAllConnections(); newWorker.closeAllConnections(); await close(oldWorker); await close(newWorker); });
  proxy = createLocalRolloutProxy({ trafficPort: 0, controlPort: 0, secret,
    nodes: [{ id: 'old', port: oldPort, enabled: true }, { id: 'new', port: newPort, enabled: true }] });
  await proxy.start();
  const traffic = `http://127.0.0.1:${proxy.trafficPort}`, control = `http://127.0.0.1:${proxy.controlPort}`;
  const headers = { Authorization: `Bearer ${secret}` }, abort = new AbortController();
  const initial = await (await fetch(`${control}/v1/status`, { headers })).json();
  headers['X-TrafficGate-Proxy-Process'] = initial.processId;
  headers['X-TrafficGate-Proxy-Revision'] = String(initial.revision);
  const pending = fetch(`${traffic}/abort`, { signal: abort.signal }).catch(error => error);
  await until(() => started);
  abort.abort(); await pending;
  await until(async () => (await (await fetch(`${control}/v1/status`, { headers })).json()).nodes[0].uncertain === 1);
  const firstDrain = await fetch(`${control}/v1/nodes/old/drain`, { method: 'POST', headers });
  assert.equal(firstDrain.status, 200);
  headers['X-TrafficGate-Proxy-Revision'] = String((await firstDrain.json()).revision);
  let status = await (await fetch(`${control}/v1/status`, { headers })).json();
  assert.equal(status.nodes[0].state, 'uncertain');
  const enabled = await fetch(`${control}/v1/nodes/old/enable`, { method: 'POST', headers });
  assert.equal(enabled.status, 200);
  headers['X-TrafficGate-Proxy-Revision'] = String((await enabled.json()).revision);
  assert.equal((await fetch(`${control}/v1/nodes/old/drain`, { method: 'POST', headers })).status, 200);
  status = await (await fetch(`${control}/v1/status`, { headers })).json();
  assert.equal(status.nodes[0].state, 'uncertain');
  assert.equal(status.nodes[0].uncertain, 1);
  const checked = await runLocalControl(['check', initial.processId, String(status.revision), 'old'], {
    TRAFFICGATE_LOCAL_PROXY_CONTROL_PORT: String(proxy.controlPort), TRAFFICGATE_LOCAL_PROXY_CONTROL_SECRET: secret
  });
  assert.equal(checked.processMatches, true);
  assert.equal(checked.drained, false);
});

test('an interrupted upstream response cannot be mistaken for a drained node', { timeout: 15_000 }, async t => {
  const oldWorker = http.createServer((req, res) => { res.writeHead(200); res.write('partial'); res.socket.destroy(); });
  const newWorker = http.createServer((req, res) => res.end('new'));
  const oldPort = await listen(oldWorker), newPort = await listen(newWorker);
  let proxy;
  t.after(async () => { if (proxy) await proxy.close(); oldWorker.closeAllConnections(); newWorker.closeAllConnections(); await close(oldWorker); await close(newWorker); });
  proxy = createLocalRolloutProxy({ trafficPort: 0, controlPort: 0, secret,
    nodes: [{ id: 'old', port: oldPort, enabled: true }, { id: 'new', port: newPort, enabled: true }] });
  await proxy.start();
  const traffic = `http://127.0.0.1:${proxy.trafficPort}`, control = `http://127.0.0.1:${proxy.controlPort}`;
  const headers = { Authorization: `Bearer ${secret}` };
  const initial = await (await fetch(`${control}/v1/status`, { headers })).json();
  headers['X-TrafficGate-Proxy-Process'] = initial.processId;
  headers['X-TrafficGate-Proxy-Revision'] = String(initial.revision);
  try { await (await fetch(`${traffic}/cut`)).text(); } catch { /* premature close is expected */ }
  const failed = await until(async () => { const value = await (await fetch(`${control}/v1/status`, { headers })).json(); return value.nodes[0].uncertain && value; });
  assert.equal(failed.nodes[0].uncertain, 1);
  assert.equal((await fetch(`${control}/v1/nodes/old/drain`, { method: 'POST', headers })).status, 200);
  assert.equal((await (await fetch(`${control}/v1/status`, { headers })).json()).nodes[0].state, 'uncertain');
});

test('drain counts simultaneous requests until the final old response completes', { timeout: 15_000 }, async t => {
  const held = [];
  const oldWorker = http.createServer((req, res) => held.push(res));
  const newWorker = http.createServer((req, res) => res.end('new'));
  const oldPort = await listen(oldWorker), newPort = await listen(newWorker);
  let proxy;
  t.after(async () => { for (const res of held) if (!res.destroyed) res.end('cleanup'); if (proxy) await proxy.close();
    oldWorker.closeAllConnections(); newWorker.closeAllConnections(); await close(oldWorker); await close(newWorker); });
  proxy = createLocalRolloutProxy({ trafficPort: 0, controlPort: 0, secret,
    nodes: [{ id: 'old', port: oldPort, enabled: true }, { id: 'new', port: newPort, enabled: false }] });
  await proxy.start();
  const traffic = `http://127.0.0.1:${proxy.trafficPort}`, control = `http://127.0.0.1:${proxy.controlPort}`;
  const headers = { Authorization: `Bearer ${secret}` };
  const pending = Array.from({ length: 20 }, (_, index) => fetch(`${traffic}/held-${index}`).catch(error => error));
  await until(() => held.length === 20);
  let status = await (await fetch(`${control}/v1/status`, { headers })).json();
  assert.equal(status.nodes[0].inFlight, 20);
  headers['X-TrafficGate-Proxy-Process'] = status.processId;
  headers['X-TrafficGate-Proxy-Revision'] = String(status.revision);
  const enabled = await fetch(`${control}/v1/nodes/new/enable`, { method: 'POST', headers });
  assert.equal(enabled.status, 200);
  headers['X-TrafficGate-Proxy-Revision'] = String((await enabled.json()).revision);
  const started = await fetch(`${control}/v1/nodes/old/drain`, { method: 'POST', headers });
  assert.equal(started.status, 200);
  headers['X-TrafficGate-Proxy-Revision'] = String((await started.json()).revision);
  assert.equal(await (await fetch(`${traffic}/new`)).text(), 'new');
  assert.equal(held.length, 20);
  for (const response of held.slice(0, 19)) response.end('old');
  status = await until(async () => { const value = await (await fetch(`${control}/v1/status`, { headers })).json();
    return value.nodes[0].inFlight === 1 && value; });
  assert.equal(status.nodes[0].state, 'draining');
  held[19].end('old');
  assert.ok((await Promise.all(pending)).every(response => response instanceof Response && response.status === 200));
  status = await until(async () => { const value = await (await fetch(`${control}/v1/status`, { headers })).json();
    return value.nodes[0].state === 'drained' && value; });
  assert.equal(status.nodes[0].uncertain, 0);
});
