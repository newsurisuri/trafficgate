import test from 'node:test';
import assert from 'node:assert/strict';
import { createWaitingSocket } from './waiting-socket.mjs';

const entryId = '12345678-1234-4234-8234-123456789abc';

class FakeWebSocket {
  static instances = [];
  constructor(url) { this.url = url; this.readyState = 0; FakeWebSocket.instances.push(this); }
  open() { this.readyState = 1; this.onopen?.({}); }
  message(data) { this.onmessage?.({ data: JSON.stringify(data) }); }
  close(code = 1000) { this.readyState = 3; this.onclose?.({ code }); }
}

const flush = () => new Promise(resolve => setTimeout(resolve, 0));

test('connects with WebSocket and automatically claims a reserved event', async () => {
  FakeWebSocket.instances = [];
  const statuses = [], admissions = [], requests = [];
  const client = createWaitingSocket({ routeToken: 'v1.example', csrfToken: () => 'csrf',
    pageUrl: 'https://gate.test/wait', WebSocketImpl: FakeWebSocket,
    fetchImpl: async (url, options) => { requests.push({ url, options }); return { ok: true,
      json: async () => ({ success: true, data: { code: 'A'.repeat(43), exchangeUntil: '2030-01-01T00:00:00Z' } }) }; },
    onStatus: status => statuses.push(status), onAdmitted: admission => admissions.push(admission) });
  client.start();
  const socket = FakeWebSocket.instances[0];
  assert.equal(socket.url, 'wss://gate.test/api/v1/gates/v1.example/ws');
  socket.open();
  socket.message({ type: 'QUEUE_STATUS', data: { entryId, status: 'WAITING', position: 1, peopleAhead: 0 } });
  socket.message({ type: 'QUEUE_STATUS', data: { entryId, status: 'RESERVED' } });
  await flush();
  assert.equal(statuses.length, 2);
  assert.equal(requests.length, 1);
  assert.equal(requests[0].options.headers['Idempotency-Key'], `auto-${entryId}`);
  assert.equal(admissions.length, 1);
  client.stop();
});

test('reconnects after a temporary disconnect and stops on policy rejection', async () => {
  FakeWebSocket.instances = [];
  const timers = [];
  const errors = [];
  const client = createWaitingSocket({ routeToken: 'v1.example', csrfToken: () => 'csrf',
    pageUrl: 'https://gate.test/wait', WebSocketImpl: FakeWebSocket,
    fetchImpl: async () => { throw new Error('unused'); }, onStatus: () => {}, onAdmitted: () => {},
    onError: error => errors.push(error), schedule: callback => { timers.push(callback); return timers.length; }, cancel: () => {} });
  client.start();
  FakeWebSocket.instances[0].open();
  FakeWebSocket.instances[0].close(1006);
  assert.equal(timers.length, 1);
  timers.shift()();
  assert.equal(FakeWebSocket.instances.length, 2);
  FakeWebSocket.instances[1].open();
  FakeWebSocket.instances[1].close(1008);
  assert.equal(timers.length, 0);
  assert.equal(errors.length, 1);
  client.stop();
});

test('capacity closures back off across short-lived opens and reset only after a real status', () => {
  FakeWebSocket.instances = [];
  const timers = [];
  const client = createWaitingSocket({ routeToken: 'v1.example', csrfToken: () => 'csrf',
    pageUrl: 'https://gate.test/wait', WebSocketImpl: FakeWebSocket, fetchImpl: async () => {},
    onStatus: () => {}, onAdmitted: () => {}, random: () => 0.5,
    schedule: (callback, delay) => { timers.push({ callback, delay }); return timers.length; }, cancel: () => {} });
  client.start();
  FakeWebSocket.instances[0].open();
  FakeWebSocket.instances[0].close(1013);
  assert.equal(timers[0].delay, 10_000);
  timers.shift().callback();
  FakeWebSocket.instances[1].open();
  FakeWebSocket.instances[1].close(1013);
  assert.equal(timers[0].delay, 20_000);
  timers.shift().callback();
  const third = FakeWebSocket.instances[2]; third.open();
  third.message({ type: 'QUEUE_STATUS', data: { entryId, status: 'WAITING', position: 1, peopleAhead: 0 } });
  third.close(1006);
  assert.equal(timers[0].delay, 250);
  client.stop();
});

test('unavailable or malformed events never trigger an admission', async () => {
  FakeWebSocket.instances = [];
  let requests = 0, unavailable = 0;
  const client = createWaitingSocket({ routeToken: 'v1.example', csrfToken: () => 'csrf',
    pageUrl: 'https://gate.test/wait', WebSocketImpl: FakeWebSocket,
    fetchImpl: async () => { requests++; }, onStatus: () => {}, onAdmitted: () => {}, onUnavailable: () => unavailable++ });
  client.start();
  const socket = FakeWebSocket.instances[0]; socket.open();
  socket.message({ type: 'UNAVAILABLE' });
  socket.message({ type: 'QUEUE_STATUS', data: { entryId: '../bad', status: 'RESERVED' } });
  await flush();
  assert.equal(unavailable, 1);
  assert.equal(requests, 0);
  client.stop();
});

test('a claim response received during an outage waits for a fresh reservation event', async () => {
  FakeWebSocket.instances = [];
  let resolveFirst, calls = 0, admitted = 0;
  const client = createWaitingSocket({ routeToken: 'v1.example', csrfToken: () => 'csrf',
    pageUrl: 'https://gate.test/wait', WebSocketImpl: FakeWebSocket,
    fetchImpl: async () => {
      calls++;
      if (calls === 1) return new Promise(resolve => { resolveFirst = resolve; });
      return { ok: true, json: async () => ({ success: true, data: { code: 'A'.repeat(43), exchangeUntil: '2030-01-01T00:00:00Z' } }) };
    }, onStatus: () => {}, onAdmitted: () => admitted++ });
  client.start();
  const socket = FakeWebSocket.instances[0]; socket.open();
  socket.message({ type: 'QUEUE_STATUS', data: { entryId, status: 'RESERVED' } });
  await flush();
  socket.message({ type: 'UNAVAILABLE' });
  resolveFirst({ ok: true, json: async () => ({ success: true, data: { code: 'A'.repeat(43), exchangeUntil: '2030-01-01T00:00:00Z' } }) });
  await flush();
  assert.equal(admitted, 0);
  socket.message({ type: 'QUEUE_STATUS', data: { entryId, status: 'RESERVED' } });
  await flush();
  assert.equal(calls, 2);
  assert.equal(admitted, 1);
  client.stop();
});
