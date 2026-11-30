import test from 'node:test';
import assert from 'node:assert/strict';
import { handleTrafficGate } from '../lib/traffic-gate.mjs';
import { inspectRollout } from '../scripts/check-route-rollout.mjs';

const env = {
  TRAFFICGATE_DIAGNOSTIC_SECRET: 'C'.repeat(43), TRAFFICGATE_DIAGNOSTIC_URLS: 'http://127.0.0.1:8101,http://127.0.0.1:8102',
  TRAFFICGATE_EXPECTED_INSTANCE_IDS: 'node-1,node-2',
  TRAFFICGATE_GATE_ORIGIN: 'http://127.0.0.1:8091', TRAFFICGATE_ALLOW_INSECURE_LOCAL: 'true',
  TRAFFICGATE_ROUTE_TOKEN: 'v1.current-route', TRAFFICGATE_ALTERNATE_ROUTE_TOKEN: 'v1.other-route',
  TRAFFICGATE_SERVICE_ID: 'freetour', TRAFFICGATE_KEY_ID: 'test-key',
  TRAFFICGATE_SERVICE_SECRET: 'synthetic-service-secret-for-test-only-123456',
  TRAFFICGATE_SESSION_KEY: 'AQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQE='
};
function workers(configs) {
  return async (url, options) => {
    const index = new URL(url).port === '8101' ? 0 : 1;
    return handleTrafficGate(new Request(url, options), { ...env, TRAFFICGATE_INSTANCE_ID: `node-${index + 1}`, ...configs[index] });
  };
}

test('all independently identified workers must match the expected route and signing settings', async () => {
  const ready = await inspectRollout(env, workers([{}, {}]));
  assert.equal(ready.configurationMatches, true);
  assert.equal(ready.credentialMode, 'shared');
  assert.deepEqual(ready.instances.map(node => node.instanceId), ['node-1', 'node-2']);
  assert.ok(ready.instances.every(node => Object.values(node.checks).every(Boolean)));
  const mixed = await inspectRollout(env, workers([{}, { TRAFFICGATE_ROUTE_TOKEN: 'v1.not-current' }]));
  assert.equal(mixed.configurationMatches, false);
  assert.equal(mixed.instances[0].checks.current, true);
  assert.equal(mixed.instances[1].checks.current, false);
  assert.equal(JSON.stringify(mixed).includes(env.TRAFFICGATE_ROUTE_TOKEN), false);
  assert.equal(JSON.stringify(mixed).includes(env.TRAFFICGATE_DIAGNOSTIC_SECRET), false);
});

test('the supplied inventory binds each URL to its expected instance', async () => {
  const swapped = await inspectRollout({ ...env, TRAFFICGATE_EXPECTED_INSTANCE_IDS: 'node-2,node-1' }, workers([{}, {}]));
  assert.equal(swapped.configurationMatches, false);
  assert.ok(swapped.instances.every(node => node.status === 'mismatch' && node.checks.identity === false));
  let contacted = false;
  for (const ids of ['', 'node-1', 'node-1,node-2,node-3', 'node-1,node-1', 'node-1,bad id']) {
    await assert.rejects(() => inspectRollout({ ...env, TRAFFICGATE_EXPECTED_INSTANCE_IDS: ids }, async () => { contacted = true; }));
    assert.equal(contacted, false);
  }
});

test('per-instance secrets verify each node independently and reject swapped credentials', async () => {
  const secretA = 'C'.repeat(43), secretB = 'D'.repeat(43);
  const config = { ...env, TRAFFICGATE_DIAGNOSTIC_SECRET: '', TRAFFICGATE_DIAGNOSTIC_SECRETS: `${secretA},${secretB}` };
  const actual = workers([{}, { TRAFFICGATE_DIAGNOSTIC_SECRET: secretB }]);
  const ready = await inspectRollout(config, actual);
  assert.equal(ready.configurationMatches, true);
  assert.equal(ready.credentialMode, 'per_instance');
  assert.ok(ready.instances.every(node => node.checks.identity));
  const swapped = await inspectRollout({ ...config, TRAFFICGATE_DIAGNOSTIC_SECRETS: `${secretB},${secretA}` }, actual);
  assert.equal(swapped.configurationMatches, false);
  assert.ok(swapped.instances.every(node => node.status !== 'match'));
  for (const value of [secretA, secretB]) assert.equal(JSON.stringify(ready).includes(value), false);
  let contacted = false;
  for (const changes of [
    { TRAFFICGATE_DIAGNOSTIC_SECRETS: secretA },
    { TRAFFICGATE_DIAGNOSTIC_SECRETS: `${secretA},${secretA}` },
    { TRAFFICGATE_DIAGNOSTIC_SECRETS: `${secretA},weak` },
    { TRAFFICGATE_DIAGNOSTIC_SECRET: secretA }
  ]) {
    await assert.rejects(() => inspectRollout({ ...config, ...changes }, async () => { contacted = true; }));
    assert.equal(contacted, false);
  }
});

test('instance identifiers cannot expose diagnostic secrets in reports', async () => {
  const hidden = env.TRAFFICGATE_DIAGNOSTIC_SECRET;
  let contacted = false;
  await assert.rejects(() => inspectRollout({ ...env, TRAFFICGATE_EXPECTED_INSTANCE_IDS: `node-1,${hidden}` }, async () => { contacted = true; }));
  assert.equal(contacted, false);
  const result = await inspectRollout(env, workers([{}, { TRAFFICGATE_INSTANCE_ID: hidden }]));
  assert.equal(result.configurationMatches, false);
  assert.equal(JSON.stringify(result).includes(hidden), false);
  const otherSecret = 'D'.repeat(43);
  const separate = { ...env, TRAFFICGATE_DIAGNOSTIC_SECRET: '', TRAFFICGATE_DIAGNOSTIC_SECRETS: `${hidden},${otherSecret}` };
  const remoteLeak = await inspectRollout(separate, workers([
    { TRAFFICGATE_INSTANCE_ID: otherSecret }, { TRAFFICGATE_DIAGNOSTIC_SECRET: otherSecret }
  ]));
  assert.equal(remoteLeak.instances[0].status, 'invalid_response');
  assert.equal(JSON.stringify(remoteLeak).includes(otherSecret), false);
});

test('duplicate worker identities, key mismatches and unreachable workers cannot report success', async () => {
  const duplicate = await inspectRollout(env, workers([{}, { TRAFFICGATE_INSTANCE_ID: 'node-1' }]));
  assert.equal(duplicate.configurationMatches, false);
  assert.equal(duplicate.instances[0].status, 'duplicate');
  assert.equal(duplicate.instances[1].status, 'duplicate');
  const wrongKey = await inspectRollout(env, workers([{}, { TRAFFICGATE_SESSION_KEY: 'AgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgI=' }]));
  assert.equal(wrongKey.configurationMatches, false);
  assert.equal(wrongKey.instances[1].checks.sessionKey, false);
  const wrongGate = await inspectRollout(env, workers([{}, { TRAFFICGATE_GATE_ORIGIN: 'http://127.0.0.1:8092' }]));
  assert.equal(wrongGate.configurationMatches, false);
  assert.equal(wrongGate.instances[1].checks.gateOrigin, false);
  const unavailable = await inspectRollout(env, async () => { throw new Error('private details'); });
  assert.equal(unavailable.configurationMatches, false);
  assert.ok(unavailable.instances.every(node => node.status === 'unavailable'));
  assert.equal(JSON.stringify(unavailable).includes('private details'), false);
});

test('replayed, tampered, redirected and malformed replies cannot report success', async () => {
  let saved;
  const capture = workers([{}, {}]);
  const first = await inspectRollout(env, async (url, options) => {
    const response = await capture(url, options);
    saved = await response.clone().text();
    return response;
  });
  assert.equal(first.configurationMatches, true);
  const replay = await inspectRollout(env, async () => new Response(saved, { headers: { 'Content-Type': 'application/json' } }));
  assert.equal(replay.configurationMatches, false);
  assert.ok(replay.instances.every(node => node.status === 'invalid_response'));
  const tampered = await inspectRollout(env, async (url, options) => {
    const body = await (await capture(url, options)).json(); body.instanceId = 'tampered';
    return Response.json(body);
  });
  assert.equal(tampered.configurationMatches, false);
  const redirect = await inspectRollout(env, async () => new Response(null, { status: 302, headers: { Location: 'https://attacker.test/' } }));
  assert.equal(redirect.configurationMatches, false);
  const oversized = await inspectRollout(env, async () => new Response('x'.repeat(5000), { headers: { 'Content-Type': 'application/json' } }));
  assert.equal(oversized.configurationMatches, false);
});

test('invalid configuration is rejected before any diagnostic network request', async () => {
  for (const changes of [
    { TRAFFICGATE_DIAGNOSTIC_URLS: 'http://example.test' },
    { TRAFFICGATE_DIAGNOSTIC_URLS: 'http://127.0.0.1:8101,http://127.0.0.1:8101' },
    { TRAFFICGATE_DIAGNOSTIC_URLS: 'https://user:password@example.test' },
    { TRAFFICGATE_DIAGNOSTIC_SECRET: 'weak' },
    { TRAFFICGATE_DIAGNOSTIC_SECRET: Buffer.from(env.TRAFFICGATE_SESSION_KEY, 'base64').toString('base64url') },
    { TRAFFICGATE_DIAGNOSTIC_SECRET: env.TRAFFICGATE_SERVICE_SECRET },
    { TRAFFICGATE_PREVIOUS_ROUTE_TOKEN: 'v1.conflicting' }
  ]) {
    let contacted = false;
    await assert.rejects(() => inspectRollout({ ...env, ...changes }, async () => { contacted = true; }));
    assert.equal(contacted, false);
  }
});
