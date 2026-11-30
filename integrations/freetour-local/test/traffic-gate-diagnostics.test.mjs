import test from 'node:test';
import assert from 'node:assert/strict';
import { createHmac } from 'node:crypto';
import { handleTrafficGate } from '../lib/traffic-gate.mjs';

const secret = 'C'.repeat(43);
const nonce = 'N'.repeat(43);
const env = {
  TRAFFICGATE_GATE_ORIGIN: 'http://127.0.0.1:8091', TRAFFICGATE_ALLOW_INSECURE_LOCAL: 'true',
  TRAFFICGATE_ROUTE_TOKEN: 'v1.current-route', TRAFFICGATE_ALTERNATE_ROUTE_TOKEN: 'v1.other-route',
  TRAFFICGATE_SERVICE_ID: 'freetour', TRAFFICGATE_KEY_ID: 'test-key',
  TRAFFICGATE_SERVICE_SECRET: 'synthetic-service-secret-for-test-only-123456',
  TRAFFICGATE_SESSION_KEY: 'AQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQE=',
  TRAFFICGATE_DIAGNOSTIC_SECRET: secret, TRAFFICGATE_INSTANCE_ID: 'instance-a'
};
const endpoint = 'http://127.0.0.1:8787/trafficgate/internal/diagnostics';
const request = (auth, method = 'GET', url = endpoint) => new Request(url, {
  method, headers: { ...(auth ? { Authorization: auth } : {}), 'X-TrafficGate-Diagnostic-Nonce': nonce }
});
const fingerprint = (label, value) => createHmac('sha256', secret).update(`${label}\0`).update(value).digest('base64url');

test('diagnostics are disabled by default and require a valid separate bearer secret', async () => {
  assert.equal((await handleTrafficGate(request(`Bearer ${secret}`), { ...env, TRAFFICGATE_DIAGNOSTIC_SECRET: '' })).status, 404);
  for (const auth of [undefined, `Bearer ${'D'.repeat(43)}`, `Bearer ${secret}, Bearer ${secret}`]) {
    const result = await handleTrafficGate(request(auth), env);
    assert.equal(result.status, 401);
    assert.match(result.headers.get('cache-control'), /no-store/);
  }
  assert.equal((await handleTrafficGate(request(`Bearer ${secret}`, 'POST'), env)).status, 405);
  assert.equal((await handleTrafficGate(request(`Bearer ${secret}`, 'GET', endpoint + '?token=wrong'), env)).status, 400);
  assert.equal((await handleTrafficGate(new Request(endpoint, { headers: { Authorization: `Bearer ${secret}` } }), env)).status, 400);
  assert.equal((await handleTrafficGate(request(`Bearer ${secret}`, 'GET', 'http://example.test/trafficgate/internal/diagnostics'), env)).status, 403);
  assert.equal((await handleTrafficGate(request(`Bearer ${secret}`), { ...env, TRAFFICGATE_DIAGNOSTIC_SECRET: 'weak' })).status, 503);
  assert.equal((await handleTrafficGate(request(`Bearer ${secret}`), { ...env, TRAFFICGATE_INSTANCE_ID: 'bad id' })).status, 503);
  assert.equal((await handleTrafficGate(request(`Bearer ${secret}`), { ...env, TRAFFICGATE_INSTANCE_ID: secret })).status, 503);
  const sessionAsSecret = Buffer.from(env.TRAFFICGATE_SESSION_KEY, 'base64').toString('base64url');
  assert.equal((await handleTrafficGate(request(`Bearer ${sessionAsSecret}`), { ...env, TRAFFICGATE_DIAGNOSTIC_SECRET: sessionAsSecret })).status, 503);
  assert.equal((await handleTrafficGate(request(`Bearer ${env.TRAFFICGATE_SERVICE_SECRET}`), { ...env, TRAFFICGATE_DIAGNOSTIC_SECRET: env.TRAFFICGATE_SERVICE_SECRET })).status, 503);
});

test('authenticated diagnostics return keyed fingerprints rather than tokens or keys', async () => {
  const result = await handleTrafficGate(request(`Bearer ${secret}`), env);
  assert.equal(result.status, 200);
  assert.equal(result.headers.get('cache-control'), 'no-store');
  assert.equal(result.headers.get('access-control-allow-origin'), null);
  const text = await result.text();
  for (const value of [secret, env.TRAFFICGATE_ROUTE_TOKEN, env.TRAFFICGATE_ALTERNATE_ROUTE_TOKEN,
    env.TRAFFICGATE_SESSION_KEY, env.TRAFFICGATE_SERVICE_SECRET]) assert.equal(text.includes(value), false);
  const data = JSON.parse(text);
  const payload = { version: 1, nonce, instanceId: 'instance-a',
    current: fingerprint('route', env.TRAFFICGATE_ROUTE_TOKEN), alternate: fingerprint('route', env.TRAFFICGATE_ALTERNATE_ROUTE_TOKEN),
    sessionKey: fingerprint('session', Buffer.from(env.TRAFFICGATE_SESSION_KEY, 'base64')),
    gateOrigin: fingerprint('origin', env.TRAFFICGATE_GATE_ORIGIN) };
  assert.deepEqual(data, { ...payload, proof: fingerprint('response', JSON.stringify(payload)) });
  const retired = await handleTrafficGate(request(`Bearer ${secret}`), { ...env, TRAFFICGATE_ALTERNATE_ROUTE_TOKEN: '' });
  assert.equal((await retired.json()).alternate, null);
});
