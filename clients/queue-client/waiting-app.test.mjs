import test from 'node:test';
import assert from 'node:assert/strict';
import { startWaiting } from '../../src/main/resources/static/waiting/waiting-app.mjs';

const entryId = '12345678-1234-4234-8234-123456789abc';
const data = value => ({ ok: true, status: 200, json: async () => ({ success: true, data: value }) });
const missing = { ok: false, status: 404 };

test('bootstraps and registers then renders status and redirects only to the configured destination', async () => {
  const requests = [], views = [], redirects = [];
  let socket;
  const fetchImpl = async (url, options) => {
    requests.push({ url, options });
    if (url.endsWith('/visitor')) return data({ csrfToken: 'csrf', landingUrl: 'https://freetour.test/trafficgate/landing' });
    if (url.endsWith('/entries/me')) return missing;
    if (url.endsWith('/entries')) return data({ entryId });
    throw new Error('unexpected request');
  };
  await startWaiting({ routeToken: 'v1.test', fetchImpl, pageUrl: 'https://gate.test/waiting/?route=v1.test',
    render: state => views.push(state), navigate: url => redirects.push(url),
    makeSocket: options => { socket = options; return { start() {}, stop() {} }; } });
  assert.equal(requests.length, 3);
  assert.equal(requests[2].options.headers['X-XSRF-TOKEN'], 'csrf');
  socket.onStatus({ entryId, status: 'WAITING', position: 7, peopleAhead: 6, estimatedWaitSeconds: null });
  assert.equal(views.at(-1).position, 7);
  assert.equal(views.at(-1).peopleAhead, 6);
  await socket.onAdmitted({ code: 'A'.repeat(43), exchangeUntil: new Date(Date.now() + 10000).toISOString() });
  assert.deepEqual(redirects, [`https://freetour.test/trafficgate/landing?code=${'A'.repeat(43)}`]);
});

test('refresh uses the existing queue entry and invalid destinations never start a socket', async () => {
  let posts = 0, started = 0;
  const fetchImpl = async (url) => url.endsWith('/visitor')
    ? data({ csrfToken: 'csrf', landingUrl: 'https://freetour.test/trafficgate/landing' })
    : url.endsWith('/entries/me') ? data({ entryId, status: 'WAITING' }) : (posts++, data({ entryId }));
  const config = { routeToken: 'v1.test', fetchImpl, pageUrl: 'https://gate.test/waiting/', render: () => {}, navigate: () => {},
    makeSocket: () => ({ start() { started++; }, stop() {} }) };
  await startWaiting(config);
  assert.equal(posts, 0);
  assert.equal(started, 1);
  const views = [];
  await startWaiting({ ...config, fetchImpl: async () => data({ csrfToken: 'csrf', landingUrl: 'javascript:alert(1)' }), render: s => views.push(s) });
  assert.equal(started, 1);
  assert.equal(views.at(-1).kind, 'error');
});

test('a full queue gives a specific message and does not pretend to reserve a place', async () => {
  const views = [];
  let sockets = 0;
  const fetchImpl = async url => url.endsWith('/visitor')
    ? data({ csrfToken: 'csrf', landingUrl: 'https://freetour.test/trafficgate/landing' })
    : url.endsWith('/entries/me') ? missing
    : { ok: false, status: 409, json: async () => ({ success: false, details: 'QUEUE_FULL' }) };
  await startWaiting({ routeToken: 'v1.test', fetchImpl, pageUrl: 'https://gate.test/waiting/',
    render: state => views.push(state), navigate: () => {}, makeSocket: () => { sockets++; } });
  assert.equal(views.at(-1).kind, 'full');
  assert.match(views.at(-1).message, /가득/);
  assert.equal(sockets, 0);
});

test('transient failures retry with delay and do not claim a queue position before registration', async () => {
  const views = [], waits = [], requests = [];
  let statusCalls = 0, registerCalls = 0, started = 0;
  const fetchImpl = async (url, options) => {
    requests.push({ url, options });
    if (url.endsWith('/visitor')) return data({ csrfToken: 'csrf', landingUrl: 'https://freetour.test/trafficgate/landing' });
    if (url.endsWith('/entries/me')) return ++statusCalls === 1 ? { ok: false, status: 503 } : missing;
    if (url.endsWith('/entries')) return ++registerCalls === 1 ? { ok: false, status: 429, headers: new Headers({ 'Retry-After': '12' }) } : data({ entryId });
  };
  await startWaiting({ routeToken: 'v1.test', fetchImpl, pageUrl: 'https://gate.test/waiting/',
    render: state => views.push(state), navigate: () => {}, sleep: async ms => { waits.push(ms); }, random: () => 0.5,
    makeSocket: () => ({ start() { started++; }, stop() {} }) });
  assert.equal(started, 1);
  assert.equal(statusCalls, 2);
  assert.equal(registerCalls, 2);
  assert.equal(waits.length, 2);
  assert.ok(waits[0] > 0);
  assert.ok(waits[1] > 12_000, 'jitter is added after the Retry-After boundary');
  assert.ok(views.some(view => view.kind === 'pending' && /아직/.test(view.message)));
  const posts = requests.filter(r => r.url.endsWith('/entries'));
  assert.equal(posts[0].options.headers['X-XSRF-TOKEN'], posts[1].options.headers['X-XSRF-TOKEN']);
});

test('a 503 during registration retains same-origin credentials and CSRF token on retry', async () => {
  const posts = [], views = [], waits = [];
  let started = 0;
  await startWaiting({ routeToken: 'v1.test', pageUrl: 'https://gate.test/waiting/',
    render: state => views.push(state), navigate: () => {}, sleep: async ms => { waits.push(ms); }, random: () => 0.5,
    fetchImpl: async (url, options) => {
      if (url.endsWith('/visitor')) return data({ csrfToken: 'csrf', landingUrl: 'https://freetour.test/trafficgate/landing' });
      if (url.endsWith('/entries/me')) return missing;
      posts.push(options);
      return posts.length === 1 ? { ok: false, status: 503 } : data({ entryId });
    }, makeSocket: () => ({ start() { started++; }, stop() {} }) });
  assert.equal(posts.length, 2);
  assert.equal(posts[0].credentials, 'same-origin'); assert.equal(posts[1].credentials, 'same-origin');
  assert.equal(posts[0].headers['X-XSRF-TOKEN'], posts[1].headers['X-XSRF-TOKEN']);
  assert.deepEqual(waits, [1000]);
  assert.ok(views.some(view => view.kind === 'pending'));
  assert.equal(started, 1);
});

test('closing the page cancels a pending retry without starting a socket', async () => {
  const abort = new AbortController();
  const views = [];
  let requests = 0, started = 0;
  const pending = startWaiting({ routeToken: 'v1.test', pageUrl: 'https://gate.test/waiting/',
    signal: abort.signal, render: state => views.push(state), navigate: () => {},
    fetchImpl: async () => { requests++; return { ok: false, status: 503 }; },
    makeSocket: () => { started++; }, sleep: (_ms, signal) => new Promise((resolve, reject) => signal.addEventListener('abort', () => reject(new Error('cancelled')), { once: true }) ) });
  await new Promise(resolve => setTimeout(resolve, 0));
  abort.abort();
  await pending;
  assert.equal(requests, 1);
  assert.equal(started, 0);
  assert.notEqual(views.at(-1).kind, 'error');
});

test('closing the page while a registration response is being decoded does not open a socket', async () => {
  const abort = new AbortController();
  let complete, started = 0;
  const pending = startWaiting({ routeToken: 'v1.test', pageUrl: 'https://gate.test/waiting/',
    signal: abort.signal, render: () => {}, navigate: () => {},
    fetchImpl: async url => url.endsWith('/visitor') ? data({ csrfToken: 'csrf', landingUrl: 'https://freetour.test/trafficgate/landing' })
      : url.endsWith('/entries/me') ? missing : { ok: true, status: 200, json: () => new Promise(resolve => { complete = resolve; }) },
    makeSocket: () => { started++; } });
  await new Promise(resolve => setTimeout(resolve, 0));
  abort.abort();
  complete({ success: true, data: { entryId } });
  await pending;
  assert.equal(started, 0);
});

test('a stalled bootstrap request times out and retries', async () => {
  let visitorCalls = 0, started = 0, waits = 0;
  await startWaiting({ routeToken: 'v1.test', pageUrl: 'https://gate.test/waiting/', requestTimeoutMs: 5,
    render: () => {}, navigate: () => {}, sleep: async () => { waits++; },
    fetchImpl: async (url, options) => {
      if (url.endsWith('/visitor')) {
        if (++visitorCalls === 1) return new Promise((_, reject) => options.signal.addEventListener('abort', () => reject(new Error('timeout')), { once: true }));
        return data({ csrfToken: 'csrf', landingUrl: 'https://freetour.test/trafficgate/landing' });
      }
      return url.endsWith('/entries/me') ? missing : data({ entryId });
    }, makeSocket: () => ({ start() { started++; }, stop() {} }) });
  assert.equal(visitorCalls, 2);
  assert.equal(waits, 1);
  assert.equal(started, 1);
});

for (const stage of ['visitor', 'entries/me', 'entries']) {
  test(`a stalled ${stage} response body times out and retries`, async () => {
    let attempts = 0, started = 0, waits = 0;
    const aborted = new AbortController();
    const task = startWaiting({ routeToken: 'v1.test', pageUrl: 'https://gate.test/waiting/', requestTimeoutMs: 10,
      signal: aborted.signal, render: () => {}, navigate: () => {}, sleep: async () => { waits++; },
      fetchImpl: async (url, options) => {
        const selected = url.endsWith(`/${stage}`);
        if (selected && ++attempts === 1) return { ok: true, status: 200, json: () => new Promise((_, reject) => {
          options.signal.addEventListener('abort', () => reject(new Error('body timeout')), { once: true });
        }) };
        if (url.endsWith('/visitor')) return data({ csrfToken: 'csrf', landingUrl: 'https://freetour.test/trafficgate/landing' });
        if (url.endsWith('/entries/me')) return stage === 'entries/me' ? data({ entryId, status: 'WAITING' }) : missing;
        return data({ entryId });
      }, makeSocket: () => ({ start() { started++; }, stop() {} }) });
    let watchdog;
    const outcome = await Promise.race([task.then(() => 'finished'), new Promise(resolve => { watchdog = setTimeout(() => resolve('stalled'), 500); })]);
    clearTimeout(watchdog);
    aborted.abort();
    assert.equal(outcome, 'finished');
    assert.equal(attempts, 2);
    assert.equal(waits, 1);
    assert.equal(started, 1);
  });
}

test('a registration body network failure retries, while malformed JSON stops', async () => {
  for (const failure of [new TypeError('network body failure'), new SyntaxError('invalid JSON')]) {
    let attempts = 0, started = 0, waits = 0;
    const views = [];
    await startWaiting({ routeToken: 'v1.test', pageUrl: 'https://gate.test/waiting/',
      render: state => views.push(state), navigate: () => {}, sleep: async () => { waits++; },
      fetchImpl: async url => {
        if (url.endsWith('/visitor')) return data({ csrfToken: 'csrf', landingUrl: 'https://freetour.test/trafficgate/landing' });
        if (url.endsWith('/entries/me')) return missing;
        if (++attempts === 1) return { ok: true, status: 200, json: async () => { throw failure; } };
        return data({ entryId });
      }, makeSocket: () => ({ start() { started++; }, stop() {} }) });
    if (failure instanceof TypeError) {
      assert.equal(attempts, 2); assert.equal(waits, 1); assert.equal(started, 1);
    } else {
      assert.equal(attempts, 1); assert.equal(waits, 0); assert.equal(started, 0);
      assert.equal(views.at(-1).kind, 'error');
    }
  }
});

test('closing the page aborts an unfinished response body without retrying', async () => {
  const abort = new AbortController(), views = [];
  let bodyStarted, attempts = 0, started = 0;
  const bodyReady = new Promise(resolve => { bodyStarted = resolve; });
  const task = startWaiting({ routeToken: 'v1.test', pageUrl: 'https://gate.test/waiting/', signal: abort.signal,
    render: state => views.push(state), navigate: () => {}, sleep: async () => { throw new Error('unexpected retry'); },
    fetchImpl: async (_url, options) => {
      attempts++;
      return { ok: true, status: 200, json: () => new Promise((_, reject) => {
        options.signal.addEventListener('abort', () => reject(new Error('aborted')), { once: true }); bodyStarted();
      }) };
    }, makeSocket: () => ({ start() { started++; }, stop() {} }) });
  await bodyReady;
  abort.abort();
  await task;
  assert.equal(attempts, 1); assert.equal(started, 0); assert.notEqual(views.at(-1).kind, 'error');
});
