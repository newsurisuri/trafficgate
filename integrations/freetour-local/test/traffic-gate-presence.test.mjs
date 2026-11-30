import test from 'node:test';
import assert from 'node:assert/strict';
import { createPresenceClient } from '../public/trafficgate-presence.mjs';

const tick = () => new Promise(resolve => setImmediate(resolve));
const credential = 'abc.DEF';
const socketUrl = 'wss://gate.example/api/v1/gates/v1.test-route/presence';
const response = () => Response.json({ credential, socketUrl, expiresAt: new Date(Date.now() + 30000).toISOString() });

test('sends credentials only in the first WebSocket message and activity without input data', async () => {
  const sockets = [], statuses = [], requests = [];
  const client = createPresenceClient({
    request: async (url, options) => { requests.push({ url, options }); return response(); },
    openSocket: url => { const socket = { url, readyState: 1, sent: [], send(value) { this.sent.push(value); }, close() {} }; sockets.push(socket); return socket; },
    report: state => statuses.push(state)
  });
  client.start();
  await tick();
  assert.equal(requests[0].url, '/trafficgate/presence');
  assert.equal(requests[0].options.method, 'POST');
  assert.equal(sockets[0].url.includes(credential), false);
  sockets[0].onopen();
  assert.deepEqual(JSON.parse(sockets[0].sent[0]), { type: 'AUTH', credential });
  client.activity();
  assert.equal(sockets[0].sent.length, 1);
  sockets[0].onmessage({ data: '{"type":"READY"}' });
  client.activity();
  client.activity();
  assert.deepEqual(JSON.parse(sockets[0].sent[1]), { type: 'ACTIVITY' });
  assert.equal(sockets[0].sent.length, 2);
  assert.equal(statuses.at(-1), 'connected');
  client.stop();
});

test('reconnects with a newly issued credential and stops cleanly', async () => {
  const sockets = [], timers = [];
  let calls = 0;
  const client = createPresenceClient({
    request: async () => { calls++; return response(); },
    openSocket: url => { const socket = { url, readyState: 1, send() {}, close() {} }; sockets.push(socket); return socket; },
    schedule: fn => { timers.push(fn); return timers.length; }, cancel: () => {}, random: () => 0
  });
  client.start(); await tick();
  sockets[0].onopen();
  sockets[0].onclose();
  assert.equal(timers.length, 1);
  timers[0](); await tick();
  assert.equal(calls, 2);
  assert.equal(sockets.length, 2);
  client.stop();
  sockets[1].onclose();
  assert.equal(timers.length, 1);
});

test('disabled presence and untrusted socket URLs do not open a connection', async () => {
  let opened = 0, scheduled = 0;
  const disabled = createPresenceClient({ request: async () => new Response(null, { status: 204 }),
    openSocket: () => { opened++; }, schedule: () => { scheduled++; } });
  disabled.start(); await tick();
  assert.equal(opened, 0);
  assert.equal(scheduled, 0);
  const bad = createPresenceClient({ request: async () => Response.json({ credential, socketUrl: 'ws://attacker.example/steal',
    expiresAt: new Date(Date.now() + 30000).toISOString() }), openSocket: () => { opened++; }, schedule: () => { scheduled++; return 1; } });
  bad.start(); await tick();
  assert.equal(opened, 0);
  assert.equal(scheduled, 1);
  bad.stop();
});
