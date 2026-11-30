import test from 'node:test';
import assert from 'node:assert/strict';
import { createAutoClaim } from './auto-claim.mjs';

const entryId = '12345678-1234-4234-8234-123456789abc';
const result = { code: 'A'.repeat(43), exchangeUntil: '2030-01-01T00:00:00Z' };

test('does not call claim while the visitor is waiting', async () => {
  let calls = 0;
  const claim = createAutoClaim({ routeToken: 'v1.example', csrfToken: () => 'csrf',
    fetchImpl: async () => { calls++; }, onAdmitted: () => {} });
  assert.equal(await claim({ entryId, status: 'WAITING' }), false);
  assert.equal(calls, 0);
});

test('automatically claims once when duplicate reserved notifications arrive', async () => {
  const requests = [];
  const admissions = [];
  const claim = createAutoClaim({ routeToken: 'v1.example', csrfToken: () => 'csrf',
    fetchImpl: async (url, options) => {
      requests.push({ url, options });
      return { ok: true, json: async () => ({ success: true, data: result }) };
    },
    onAdmitted: async (value) => admissions.push(value)
  });
  assert.deepEqual(await Promise.all([claim({ entryId, status: 'RESERVED' }), claim({ entryId, status: 'RESERVED' })]), [true, true]);
  assert.equal(await claim({ entryId, status: 'RESERVED' }), true);
  assert.equal(requests.length, 1);
  assert.equal(requests[0].url, `/api/v1/gates/v1.example/admissions/${entryId}/claim`);
  assert.equal(requests[0].options.headers['Idempotency-Key'], `auto-${entryId}`);
  assert.equal(requests[0].options.headers['X-XSRF-TOKEN'], 'csrf');
  assert.equal(requests[0].options.credentials, 'same-origin');
  assert.equal(requests[0].options.mode, 'same-origin');
  assert.equal(requests[0].options.redirect, 'error');
  assert.equal(requests[0].options.cache, 'no-store');
  assert.deepEqual(admissions, [result]);
});

test('a failed response can be retried with the same idempotency key', async () => {
  const keys = [];
  let calls = 0;
  const claim = createAutoClaim({ routeToken: 'v1.example', csrfToken: () => 'csrf',
    fetchImpl: async (_url, options) => {
      keys.push(options.headers['Idempotency-Key']);
      if (++calls === 1) throw new Error('synthetic network failure');
      return { ok: true, json: async () => ({ success: true, data: result }) };
    }, onAdmitted: () => {}, retryDelay: async () => {} });
  assert.equal(await claim({ entryId, status: 'RESERVED' }), true);
  assert.deepEqual(keys, [`auto-${entryId}`, `auto-${entryId}`]);
});

test('invalid identifiers or server errors do not call the admission handler', async () => {
  let admitted = 0;
  const claim = createAutoClaim({ routeToken: 'v1.example', csrfToken: () => 'csrf',
    fetchImpl: async () => ({ ok: false, status: 503 }), onAdmitted: () => admitted++, retryDelay: async () => {} });
  await assert.rejects(claim({ entryId: '../../other', status: 'RESERVED' }), /invalid admission/);
  await assert.rejects(claim({ entryId, status: 'RESERVED' }), /503/);
  assert.equal(admitted, 0);
  assert.throws(() => createAutoClaim({ routeToken: '../malicious', csrfToken: () => 'csrf', onAdmitted: () => {} }), /invalid route/);
});

test('closing the component prevents an in-flight claim from triggering navigation', async () => {
  const controller = new AbortController();
  let complete;
  let admitted = 0;
  const claim = createAutoClaim({ routeToken: 'v1.example', csrfToken: () => 'csrf', signal: controller.signal,
    fetchImpl: async () => new Promise(resolve => { complete = resolve; }), onAdmitted: () => admitted++ });
  const pending = claim({ entryId, status: 'RESERVED' });
  await Promise.resolve();
  controller.abort();
  complete({ ok: true, json: async () => ({ success: true, data: result }) });
  await assert.rejects(pending, /cancelled/);
  assert.equal(admitted, 0);
});

test('a new client instance uses the same retry key after a refresh', async () => {
  const keys = [];
  const options = { routeToken: 'v1.example', csrfToken: () => 'csrf',
    fetchImpl: async (_url, request) => {
      keys.push(request.headers['Idempotency-Key']);
      return { ok: true, json: async () => ({ success: true, data: result }) };
    }, onAdmitted: () => {} };
  await createAutoClaim(options)({ entryId, status: 'RESERVED' });
  await createAutoClaim(options)({ entryId, status: 'RESERVED' });
  assert.deepEqual(keys, [`auto-${entryId}`, `auto-${entryId}`]);
});

test('does not pass a malformed admission code to the destination handler', async () => {
  let admitted = 0;
  const claim = createAutoClaim({ routeToken: 'v1.example', csrfToken: () => 'csrf',
    fetchImpl: async () => ({ ok: true, json: async () => ({ success: true, data: { ...result, code: '../../bad' } }) }),
    onAdmitted: () => admitted++ });
  await assert.rejects(claim({ entryId, status: 'RESERVED' }), /invalid claim response/);
  assert.equal(admitted, 0);
});

test('a stalled network request is aborted and retried within the configured limit', async () => {
  let calls = 0;
  const claim = createAutoClaim({ routeToken: 'v1.example', csrfToken: () => 'csrf', requestTimeoutMs: 5,
    retryDelay: async () => {}, onAdmitted: () => {}, fetchImpl: async (_url, request) => {
      calls++;
      return new Promise((_resolve, reject) => request.signal.addEventListener('abort', () => reject(new Error('aborted'))));
    } });
  await assert.rejects(claim({ entryId, status: 'RESERVED' }), /automatic claim failed/);
  assert.equal(calls, 3);
});

test('a stalled claim response body retries with the same idempotency key', async () => {
  const keys = [];
  let admitted = 0;
  const claim = createAutoClaim({ routeToken: 'v1.example', csrfToken: () => 'csrf', requestTimeoutMs: 5,
    retryDelay: async () => {}, onAdmitted: () => { admitted++; }, fetchImpl: async (_url, request) => {
      keys.push(request.headers['Idempotency-Key']);
      if (keys.length === 1) return { ok: true, json: () => new Promise((_, reject) => {
        request.signal.addEventListener('abort', () => reject(new Error('aborted')), { once: true });
      }) };
      return { ok: true, json: async () => ({ success: true, data: result }) };
    } });
  assert.equal(await claim({ entryId, status: 'RESERVED' }), true);
  assert.deepEqual(keys, [`auto-${entryId}`, `auto-${entryId}`]);
  assert.equal(admitted, 1);
});

test('a conflicting claim is not silently retried with a new key', async () => {
  let calls = 0;
  const claim = createAutoClaim({ routeToken: 'v1.example', csrfToken: () => 'csrf',
    fetchImpl: async () => { calls++; return { ok: false, status: 409 }; },
    retryDelay: async () => {}, onAdmitted: () => {} });
  await assert.rejects(claim({ entryId, status: 'RESERVED' }), /409/);
  assert.equal(calls, 1);
});

test('a stalled CSRF provider times out and a late token cannot start another claim', async () => {
  let tokens = 0, fetches = 0, admitted = 0, release;
  const claim = createAutoClaim({ routeToken: 'v1.example', requestTimeoutMs: 10,
    csrfToken: () => ++tokens === 1 ? new Promise(resolve => { release = resolve; }) : 'csrf',
    retryDelay: async () => {}, onAdmitted: () => { admitted++; },
    fetchImpl: async () => { fetches++; return { ok: true, json: async () => ({ success: true, data: result }) }; } });
  const pending = Promise.all(Array.from({ length: 8 }, () => claim({ entryId, status: 'RESERVED' })));
  let watchdog;
  const outcome = await Promise.race([pending.then(() => 'finished'), new Promise(resolve => { watchdog = setTimeout(() => resolve('stalled'), 500); })]);
  clearTimeout(watchdog);
  assert.equal(outcome, 'finished');
  assert.equal(tokens, 2); assert.equal(fetches, 1); assert.equal(admitted, 1);
  release('late-token');
  await new Promise(resolve => setTimeout(resolve, 0));
  assert.equal(fetches, 1); assert.equal(admitted, 1);
});

test('a repeatedly stalled CSRF provider is bounded to three attempts', async () => {
  let tokens = 0, fetches = 0, recovered = false;
  const claim = createAutoClaim({ routeToken: 'v1.example', requestTimeoutMs: 5,
    csrfToken: () => { tokens++; return recovered ? 'csrf' : new Promise(() => {}); }, retryDelay: async () => {},
    fetchImpl: async () => { fetches++; return { ok: true, json: async () => ({ success: true, data: result }) }; }, onAdmitted: () => {} });
  await assert.rejects(claim({ entryId, status: 'RESERVED' }), /automatic claim failed/);
  assert.equal(tokens, 3); assert.equal(fetches, 0);
  recovered = true;
  assert.equal(await claim({ entryId, status: 'RESERVED' }), true);
  assert.equal(tokens, 4); assert.equal(fetches, 1);
});

test('aborting while the CSRF provider is pending ends the claim without a request', async () => {
  const controller = new AbortController();
  let release, fetched = 0, started;
  const ready = new Promise(resolve => { started = resolve; });
  const claim = createAutoClaim({ routeToken: 'v1.example', signal: controller.signal,
    csrfToken: () => new Promise(resolve => { release = resolve; started(); }),
    fetchImpl: async () => { fetched++; }, onAdmitted: () => {} });
  const pending = claim({ entryId, status: 'RESERVED' });
  await ready;
  controller.abort();
  let watchdog;
  const outcome = await Promise.race([pending.then(() => 'fulfilled', () => 'cancelled'), new Promise(resolve => { watchdog = setTimeout(() => resolve('stalled'), 500); })]);
  clearTimeout(watchdog);
  assert.equal(outcome, 'cancelled');
  release('late-token');
  await new Promise(resolve => setTimeout(resolve, 0));
  assert.equal(fetched, 0);
});
