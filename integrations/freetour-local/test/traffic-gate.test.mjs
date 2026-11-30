import test from 'node:test';
import assert from 'node:assert/strict';
import { handleTrafficGate } from '../lib/traffic-gate.mjs';

const env = {
  TRAFFICGATE_GATE_ORIGIN: 'http://127.0.0.1:8091',
  TRAFFICGATE_ALLOW_INSECURE_LOCAL: 'true',
  TRAFFICGATE_ROUTE_TOKEN: 'v1.test-route',
  TRAFFICGATE_SERVICE_ID: 'freetour',
  TRAFFICGATE_KEY_ID: 'test-key',
  TRAFFICGATE_SERVICE_SECRET: 'synthetic-service-secret-for-test-only-123456',
  TRAFFICGATE_SESSION_KEY: 'AQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQE='
};
const code = 'A'.repeat(43);
const admissionId = '12345678-1234-4234-8234-123456789abc';
const expiration = new Date(Date.now() + 60_000).toISOString();

function gate(result = { admissionId, activeUntil: expiration }) {
  const calls = [];
  return { calls, fetch: async (url, options) => {
    calls.push({ url: String(url), options });
    return Response.json({ success: true, data: result });
  } };
}

async function landing(fetchImpl) {
  return handleTrafficGate(new Request(`http://localhost:5173/trafficgate/landing?code=${code}`), env, fetchImpl);
}

test('direct access to protected HTML and API requires an admission session', async () => {
  for (const path of ['/', '/planner', '/planner.html', '/day3.html', '/api/nps/park?code=grca']) {
    const response = await handleTrafficGate(new Request(`http://localhost:5173${path}`), env, gate().fetch);
    assert.equal(response.status, 401, path);
  }
  assert.equal(await handleTrafficGate(new Request('http://localhost:5173/styles.css'), env, gate().fetch), null);
  for (const path of ['/trafficgate-exit.mjs', '/trafficgate-presence.mjs', '/trafficgate-ended.html', '/trafficgate-ended']) {
    assert.equal(await handleTrafficGate(new Request(`http://localhost:5173${path}`), env, gate().fetch), null);
  }
});

test('presence credentials require a same-origin active session and remain out of URLs', async () => {
  const initial = await landing(gate().fetch);
  const cookie = initial.headers.get('Set-Cookie').split(';')[0];
  const request = (origin, session = cookie) => new Request('http://localhost:5173/trafficgate/presence', {
    method: 'POST', headers: { Cookie: session, Origin: origin }
  });
  const enabled = { ...env, TRAFFICGATE_PRESENCE_ENABLED: 'true' };
  assert.equal((await handleTrafficGate(request('https://attacker.test'), enabled, gate().fetch)).status, 403);
  assert.equal((await handleTrafficGate(request('http://localhost:5173', ''), enabled, gate().fetch)).status, 401);
  assert.equal((await handleTrafficGate(request('http://localhost:5173'), env, gate().fetch)).status, 204);
  const mock = gate({ credential: 'abc.DEF', expiresAt: new Date(Date.now() + 30000).toISOString() });
  const issued = await handleTrafficGate(request('http://localhost:5173'), enabled, mock.fetch);
  assert.equal(issued.status, 200);
  assert.equal(issued.headers.get('Cache-Control'), 'no-store');
  const payload = await issued.json();
  assert.equal(payload.socketUrl, 'ws://127.0.0.1:8091/api/v1/gates/v1.test-route/presence');
  assert.equal(payload.socketUrl.includes(payload.credential), false);
  assert.match(mock.calls[0].url, /\/presence-credential$/);
});

test('landing exchanges the code server-to-server and redirects without the code', async () => {
  const mock = gate();
  const response = await landing(mock.fetch);
  assert.equal(response.status, 303);
  assert.equal(response.headers.get('Location'), '/planner.html');
  assert.equal(response.headers.get('Referrer-Policy'), 'no-referrer');
  assert.equal(response.headers.get('Cache-Control'), 'no-store');
  const cookie = response.headers.get('Set-Cookie');
  assert.match(cookie, /^__Host-freetour-gate=/);
  assert.match(cookie, /HttpOnly/);
  assert.match(cookie, /Secure/);
  assert.equal(cookie.includes(env.TRAFFICGATE_SERVICE_SECRET), false);
  assert.equal(cookie.includes(code), false);
  assert.equal(mock.calls[0].url, 'http://127.0.0.1:8091/api/v1/gates/v1.test-route/target/codes/exchange');
  assert.equal(mock.calls[0].options.headers.Authorization, `Bearer ${env.TRAFFICGATE_SERVICE_SECRET}`);
  assert.match(mock.calls[0].options.headers['Idempotency-Key'], /^exchange-[0-9a-f]{64}$/);
  const again = gate();
  await landing(again.fetch);
  assert.equal(again.calls[0].options.headers['Idempotency-Key'], mock.calls[0].options.headers['Idempotency-Key']);
});

test('a valid session is reverified before protected content and forged sessions are rejected', async () => {
  const mock = gate();
  const response = await landing(mock.fetch);
  const cookie = response.headers.get('Set-Cookie').split(';')[0];
  const allowed = await handleTrafficGate(new Request('http://localhost:5173/planner.html', { headers: { Cookie: cookie } }), env, mock.fetch);
  assert.equal(allowed, null);
  assert.match(mock.calls[1].url, new RegExp(`/target/admissions/${admissionId}/verify$`));
  const forged = cookie.slice(0, -1) + (cookie.endsWith('A') ? 'B' : 'A');
  const denied = await handleTrafficGate(new Request('http://localhost:5173/planner.html', { headers: { Cookie: forged } }), env, mock.fetch);
  assert.equal(denied.status, 401);
  assert.equal(mock.calls.length, 2);
});

test('changing the configured route token rejects sessions signed for the old token', async () => {
  const original = gate();
  const response = await landing(original.fetch);
  const cookie = response.headers.get('Set-Cookie').split(';')[0];
  const replacement = gate();
  const rejected = await handleTrafficGate(new Request('http://localhost:5173/planner.html', { headers: { Cookie: cookie } }),
    { ...env, TRAFFICGATE_ROUTE_TOKEN: 'v1.renewed-route' }, replacement.fetch);
  assert.equal(rejected.status, 401);
  assert.equal(replacement.calls.length, 0);
  assert.equal(await handleTrafficGate(new Request('http://localhost:5173/planner.html', { headers: { Cookie: cookie } }), env, original.fetch), null);
});

test('explicit route transition verifies the old session using only the current route', async () => {
  const initial = await landing(gate().fetch);
  const cookie = initial.headers.get('Set-Cookie').split(';')[0];
  const transition = { ...env, TRAFFICGATE_ROUTE_TOKEN: 'v1.renewed-route',
    TRAFFICGATE_PREVIOUS_ROUTE_TOKEN: env.TRAFFICGATE_ROUTE_TOKEN };
  const mock = gate();
  assert.equal(await handleTrafficGate(new Request('http://localhost:5173/planner.html', { headers: { Cookie: cookie } }), transition, mock.fetch), null);
  assert.equal(mock.calls.length, 1);
  assert.equal(mock.calls[0].url, `http://127.0.0.1:8091/api/v1/gates/v1.renewed-route/target/admissions/${admissionId}/verify`);
  const forged = cookie.slice(0, -1) + (cookie.endsWith('A') ? 'B' : 'A');
  const denied = await handleTrafficGate(new Request('http://localhost:5173/planner.html', { headers: { Cookie: forged } }), transition, mock.fetch);
  assert.equal(denied.status, 401);
  assert.equal(mock.calls.length, 1);
  const offline = await handleTrafficGate(new Request('http://localhost:5173/planner.html', { headers: { Cookie: cookie } }),
    transition, async () => { throw new Error('unavailable'); });
  assert.equal(offline.status, 503);
  for (const previous of ['invalid route', 'x'.repeat(1025)]) {
    const invalid = await handleTrafficGate(new Request('http://localhost:5173/planner.html', { headers: { Cookie: cookie } }),
      { ...transition, TRAFFICGATE_PREVIOUS_ROUTE_TOKEN: previous }, gate().fetch);
    assert.equal(invalid.status, 503);
  }
});

test('transition checks the current target before presence and release, and fails closed', async () => {
  const initial = await landing(gate().fetch);
  const cookie = initial.headers.get('Set-Cookie').split(';')[0];
  const transition = { ...env, TRAFFICGATE_ROUTE_TOKEN: 'v1.renewed-route',
    TRAFFICGATE_PREVIOUS_ROUTE_TOKEN: env.TRAFFICGATE_ROUTE_TOKEN, TRAFFICGATE_PRESENCE_ENABLED: 'true' };
  for (const path of ['/trafficgate/presence', '/trafficgate/release']) {
    const request = () => new Request(`http://localhost:5173${path}`, { method: 'POST',
      headers: { Cookie: cookie, Origin: 'http://localhost:5173' } });
    for (const [response, expected] of [[new Response(null, { status: 403 }), 403],
      [Response.json({ success: true, data: { admissionId, activeUntil: new Date(Date.now() + 10_000).toISOString() } }), 503]]) {
      const calls = [];
      const denied = await handleTrafficGate(request(), transition, async url => { calls.push(String(url)); return response; });
      assert.equal(denied.status, expected);
      assert.equal(calls.length, 1);
      assert.match(calls[0], /\/verify$/);
      assert.equal(denied.headers.get('Set-Cookie'), null);
    }
    const calls = [];
    const allowed = await handleTrafficGate(request(), transition, async url => {
      calls.push(String(url));
      const data = String(url).endsWith('/verify') ? { admissionId, activeUntil: expiration } :
        { credential: 'abc.DEF', expiresAt: new Date(Date.now() + 30_000).toISOString() };
      return Response.json({ success: true, data });
    });
    assert.equal(allowed.status, path.endsWith('presence') ? 200 : 204);
    assert.equal(calls.length, 2);
    assert.match(calls[0], /\/verify$/);
    assert.ok(calls.every(url => url.includes('/gates/v1.renewed-route/')));
    if (path.endsWith('presence')) assert.match((await allowed.json()).socketUrl, /\/gates\/v1\.renewed-route\/presence$/);
    else assert.match(allowed.headers.get('Set-Cookie'), /Max-Age=0/);
  }
});

test('staged rollout accepts both session generations in either direction', async () => {
  const oldNode = { ...env, TRAFFICGATE_ALTERNATE_ROUTE_TOKEN: 'v1.renewed-route' };
  const newNode = { ...env, TRAFFICGATE_ROUTE_TOKEN: 'v1.renewed-route',
    TRAFFICGATE_ALTERNATE_ROUTE_TOKEN: env.TRAFFICGATE_ROUTE_TOKEN };
  const makeSession = async config => (await handleTrafficGate(
    new Request(`http://localhost:5173/trafficgate/landing?code=${code}`), config, gate().fetch))
    .headers.get('Set-Cookie').split(';')[0];
  const oldCookie = await makeSession(oldNode), newCookie = await makeSession(newNode);
  for (const [config, cookie] of [[newNode, oldCookie], [oldNode, newCookie]]) {
    const mock = gate();
    assert.equal(await handleTrafficGate(new Request('http://localhost:5173/planner.html', { headers: { Cookie: cookie } }), config, mock.fetch), null);
    assert.ok(mock.calls[0].url.includes(`/gates/${config.TRAFFICGATE_ROUTE_TOKEN}/`));
  }
  const unprepared = await handleTrafficGate(new Request('http://localhost:5173/planner.html', { headers: { Cookie: newCookie } }), env, gate().fetch);
  assert.equal(unprepared.status, 401);
  const retired = await handleTrafficGate(new Request('http://localhost:5173/planner.html', { headers: { Cookie: oldCookie } }),
    { ...env, TRAFFICGATE_ROUTE_TOKEN: 'v1.renewed-route' }, gate().fetch);
  assert.equal(retired.status, 401);
});

test('alternate route configuration keeps the previous alias and rejects conflicting settings', async () => {
  const initial = await landing(gate().fetch);
  const cookie = initial.headers.get('Set-Cookie').split(';')[0];
  const request = () => new Request('http://localhost:5173/planner.html', { headers: { Cookie: cookie } });
  const transition = { ...env, TRAFFICGATE_ROUTE_TOKEN: 'v1.renewed-route', TRAFFICGATE_ALTERNATE_ROUTE_TOKEN: env.TRAFFICGATE_ROUTE_TOKEN };
  assert.equal(await handleTrafficGate(request(), transition, gate().fetch), null);
  assert.equal(await handleTrafficGate(request(), { ...transition, TRAFFICGATE_PREVIOUS_ROUTE_TOKEN: env.TRAFFICGATE_ROUTE_TOKEN }, gate().fetch), null);
  for (const invalid of [
    { ...transition, TRAFFICGATE_PREVIOUS_ROUTE_TOKEN: 'v1.other' },
    { ...transition, TRAFFICGATE_ALTERNATE_ROUTE_TOKEN: 'bad token' },
    { ...transition, TRAFFICGATE_ALTERNATE_ROUTE_TOKEN: 'x'.repeat(1025) }
  ]) {
    const mock = gate();
    assert.equal((await handleTrafficGate(request(), invalid, mock.fetch)).status, 503);
    assert.equal(mock.calls.length, 0);
  }
});

test('gate failure, expired admission and insecure nonlocal origin fail closed', async () => {
  const response = await landing(gate().fetch);
  const cookie = response.headers.get('Set-Cookie').split(';')[0];
  for (const [status, expected] of [[403, 403], [503, 503], [429, 503], [401, 503]]) {
    const failure = await handleTrafficGate(new Request('http://localhost:5173/planner.html', { headers: { Cookie: cookie } }), env,
      async () => new Response(null, { status }));
    assert.equal(failure.status, expected);
  }
  const timeout = await handleTrafficGate(new Request('http://localhost:5173/planner.html', { headers: { Cookie: cookie } }), env,
    async () => { throw new Error('unavailable'); });
  assert.equal(timeout.status, 503);
  const unsafe = await handleTrafficGate(new Request(`http://localhost:5173/trafficgate/landing?code=${code}`),
    { ...env, TRAFFICGATE_GATE_ORIGIN: 'http://example.test' }, gate().fetch);
  assert.equal(unsafe.status, 503);
});

test('release requires a same-origin POST and clears the cookie only after gate release', async () => {
  const mock = gate();
  const initial = await landing(mock.fetch);
  const cookie = initial.headers.get('Set-Cookie').split(';')[0];
  const foreign = await handleTrafficGate(new Request('http://localhost:5173/trafficgate/release', { method: 'POST',
    headers: { Cookie: cookie, Origin: 'https://attacker.test' } }), env, mock.fetch);
  assert.equal(foreign.status, 403);
  const released = await handleTrafficGate(new Request('http://localhost:5173/trafficgate/release', { method: 'POST',
    headers: { Cookie: cookie, Origin: 'http://localhost:5173' } }), env, mock.fetch);
  assert.equal(released.status, 204);
  assert.match(released.headers.get('Set-Cookie'), /Max-Age=0/);
  assert.match(mock.calls.at(-1).url, new RegExp(`/target/admissions/${admissionId}/release$`));
});

test('a failed release retains the session cookie for a later retry', async () => {
  const initial = await landing(gate().fetch);
  const cookie = initial.headers.get('Set-Cookie').split(';')[0];
  const response = await handleTrafficGate(new Request('http://localhost:5173/trafficgate/release', {
    method: 'POST', headers: { Cookie: cookie, Origin: 'http://localhost:5173' }
  }), env, async () => new Response(null, { status: 503 }));
  assert.equal(response.status, 503);
  assert.equal(response.headers.get('Set-Cookie'), null);
});

test('duplicate cookies and encoded or malformed protected paths cannot bypass checking', async () => {
  const initial = await landing(gate().fetch);
  const cookie = initial.headers.get('Set-Cookie').split(';')[0];
  const duplicated = await handleTrafficGate(new Request('http://localhost:5173/planner.html', { headers: { Cookie: `${cookie}; ${cookie}` } }), env, gate().fetch);
  assert.equal(duplicated.status, 401);
  const encoded = await handleTrafficGate(new Request('http://localhost:5173/planner%2ehtml'), env, gate().fetch);
  assert.equal(encoded.status, 400);
});
