import test from 'node:test';
import assert from 'node:assert/strict';
import { observeLocalCutover } from '../scripts/observe-local-cutover.mjs';

const env = {
  TRAFFICGATE_GATE_ORIGIN: 'http://127.0.0.1:8091', TRAFFICGATE_ALLOW_INSECURE_LOCAL: 'true',
  TRAFFICGATE_ROUTE_TOKEN: 'v1.current-route', TRAFFICGATE_ALTERNATE_ROUTE_TOKEN: 'v1.old-route',
  TRAFFICGATE_SESSION_KEY: 'AQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQE=',
  TRAFFICGATE_DIAGNOSTIC_URLS: 'http://127.0.0.1:8102', TRAFFICGATE_EXPECTED_INSTANCE_IDS: 'new',
  TRAFFICGATE_DIAGNOSTIC_SECRETS: 'D'.repeat(43), TRAFFICGATE_DIAGNOSTIC_SECRET: '',
  TRAFFICGATE_LOCAL_PROXY_CONTROL_PORT: '8103', TRAFFICGATE_LOCAL_PROXY_CONTROL_SECRET: 'P'.repeat(43),
  TRAFFICGATE_LOCAL_PROXY_PROCESS_ID: '12345678-1234-4234-8234-123456789abc', TRAFFICGATE_LOCAL_PROXY_REVISION: '2',
  TRAFFICGATE_CUTOVER_DRAINED_NODE_IDS: 'old', TRAFFICGATE_CUTOVER_TARGET_ID: 'shop',
  TRAFFICGATE_CUTOVER_ROUTE_ID: '12345678-1234-4234-8234-123456789def', TRAFFICGATE_CUTOVER_ADMIN_TOKEN: 'A'.repeat(43)
};
const proxyStatus = () => ({ processId: env.TRAFFICGATE_LOCAL_PROXY_PROCESS_ID, revision: 2, nodes: [
  { id: 'old', port: 8101, enabled: false, inFlight: 0, uncertain: 0, state: 'drained' },
  { id: 'new', port: 8102, enabled: true, inFlight: 1, uncertain: 0, state: 'accepting' }
] });
const diagnostics = () => ({ configurationMatches: true, credentialMode: 'per_instance', instances: [
  { index: 1, expectedInstanceId: 'new', instanceId: 'new', status: 'match',
    checks: { identity: true, current: true, alternate: true, sessionKey: true, gateOrigin: true } }
] });
function fixture({ statuses = [proxyStatus(), proxyStatus(), proxyStatus()], diagnosticResults = [diagnostics(), diagnostics()], gateFailure = '' } = {}) {
  const calls = { control: 0, diagnostic: 0, gate: [] };
  const deps = {
    control: async () => ({ ok: true, status: statuses[Math.min(calls.control++, statuses.length - 1)] }),
    diagnostics: async () => diagnosticResults[Math.min(calls.diagnostic++, diagnosticResults.length - 1)],
    fetch: async (url, options) => {
      calls.gate.push({ url: String(url), method: options.method, body: options.body, headers: options.headers });
      if (String(url).endsWith('/route-inspection')) {
        if (gateFailure === 'route') return new Response(null, { status: 404 });
        return Response.json({ success: true, data: { matches: true } });
      }
      if (gateFailure === 'baseline' && String(url).includes('?')) return new Response(null, { status: 409 });
      return Response.json({ success: true, data: { targetId: 'shop', observedAt: new Date().toISOString(), currentEpoch: 4,
        currentSequence: 12, baselineReady: true, activeCount: 1, missingDeadlineCount: 0, latestActiveUntil: new Date(Date.now() + 60_000).toISOString() } });
    }
  };
  return { calls, deps };
}

test('capture observes matching workers, a drained proxy and a Gate-validated baseline without authorizing removal', async () => {
  const { calls, deps } = fixture();
  const result = await observeLocalCutover(env, deps);
  assert.equal(result.observationComplete, true);
  assert.equal(result.removalAuthorized, false);
  assert.equal(result.baseline.epoch, 4);
  assert.equal(result.baseline.sequence, 12);
  assert.equal(result.baseline.activeCount, 1);
  assert.match(result.baselineReceipt, /^[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+$/);
  assert.equal(calls.control, 3);
  assert.equal(calls.diagnostic, 2);
  assert.equal(calls.gate.filter(call => call.method === 'POST').length, 2);
  assert.ok(calls.gate.filter(call => call.method === 'POST').every(call => call.headers.Origin === env.TRAFFICGATE_GATE_ORIGIN &&
    JSON.parse(call.body).routeToken === env.TRAFFICGATE_ROUTE_TOKEN && !call.url.includes(env.TRAFFICGATE_ROUTE_TOKEN)));
  for (const value of [env.TRAFFICGATE_CUTOVER_ADMIN_TOKEN, env.TRAFFICGATE_LOCAL_PROXY_CONTROL_SECRET,
    env.TRAFFICGATE_DIAGNOSTIC_SECRETS, env.TRAFFICGATE_ROUTE_TOKEN, env.TRAFFICGATE_SESSION_KEY])
    assert.equal(JSON.stringify(result).includes(value), false);
});

test('recheck keeps the supplied baseline instead of including later registrations', async () => {
  const captured = await observeLocalCutover(env, fixture().deps);
  const { calls, deps } = fixture();
  const result = await observeLocalCutover({ ...env, TRAFFICGATE_CUTOVER_BASELINE_RECEIPT: captured.baselineReceipt }, deps);
  assert.equal(result.observationComplete, true);
  assert.equal(result.baseline.sequence, 12);
  assert.ok(calls.gate.filter(call => call.method === 'GET').every(call => call.url.includes('baselineSequence=12')));
});

test('a receipt cannot be changed or reused for different proxy, route or worker settings', async () => {
  const captured = await observeLocalCutover(env, fixture().deps);
  const receipt = captured.baselineReceipt;
  for (const changes of [
    { TRAFFICGATE_CUTOVER_BASELINE_RECEIPT: receipt.slice(0, -1) + (receipt.endsWith('A') ? 'B' : 'A') },
    { TRAFFICGATE_CUTOVER_BASELINE_RECEIPT: receipt, TRAFFICGATE_LOCAL_PROXY_REVISION: '3' },
    { TRAFFICGATE_CUTOVER_BASELINE_RECEIPT: receipt, TRAFFICGATE_ROUTE_TOKEN: 'v1.another-route' },
    { TRAFFICGATE_CUTOVER_BASELINE_RECEIPT: receipt, TRAFFICGATE_DIAGNOSTIC_URLS: 'http://127.0.0.1:8105' }
  ]) {
    const f = fixture();
    await assert.rejects(() => observeLocalCutover({ ...env, ...changes }, f.deps));
    assert.deepEqual(f.calls, { control: 0, diagnostic: 0, gate: [] });
  }
});

test('changed proxy revision, incomplete inventory, wrong upstream port and uncertainty fail closed', async () => {
  const changed = proxyStatus(); changed.revision++;
  const changedFixture = fixture({ statuses: [proxyStatus(), proxyStatus(), changed] });
  const result = await observeLocalCutover(env, changedFixture.deps);
  assert.equal(result.observationComplete, false);
  assert.equal(result.removalAuthorized, false);
  assert.equal(result.phase, 'proxy_final');
  assert.equal(result.baseline, undefined);
  for (const mutate of [
    status => { status.nodes[0].state = 'uncertain'; status.nodes[0].uncertain = 1; },
    status => { status.nodes[1].port = 8199; },
    status => { status.nodes.push({ id: 'unlisted', port: 8104, enabled: true, inFlight: 0, uncertain: 0, state: 'accepting' }); }
  ]) {
    const status = proxyStatus(); mutate(status);
    const f = fixture({ statuses: [status] });
    const rejected = await observeLocalCutover(env, f.deps);
    assert.equal(rejected.observationComplete, false);
    assert.equal(rejected.phase, 'proxy_initial');
    assert.equal(f.calls.gate.length, 0);
  }
});

test('route rejection, changed diagnostics and stale Gate baseline never return an observation', async () => {
  const route = fixture({ gateFailure: 'route' });
  assert.equal((await observeLocalCutover(env, route.deps)).phase, 'route_initial');
  const changed = diagnostics(); changed.configurationMatches = false;
  const later = fixture({ diagnosticResults: [diagnostics(), changed] });
  assert.equal((await observeLocalCutover(env, later.deps)).phase, 'diagnostic_final');
  const stale = fixture({ gateFailure: 'baseline' });
  const result = await observeLocalCutover(env, stale.deps);
  assert.equal(result.phase, 'gate_baseline');
  assert.equal(result.baseline, undefined);
  assert.equal(result.removalAuthorized, false);
});

test('Gate baseline must be ready, current, correctly scoped and internally consistent', async () => {
  for (const changes of [
    { targetId: 'other' }, { baselineReady: false }, { currentEpoch: 0 },
    { activeCount: 0, missingDeadlineCount: 1 }, { activeCount: 0, latestActiveUntil: new Date().toISOString() },
    { observedAt: new Date(Date.now() - 60_000).toISOString() }
  ]) {
    const f = fixture();
    const originalFetch = f.deps.fetch;
    f.deps.fetch = async (url, options) => {
      const response = await originalFetch(url, options);
      if (String(url).endsWith('/route-inspection')) return response;
      const body = await response.json();
      return Response.json({ ...body, data: { ...body.data, ...changes } });
    };
    const result = await observeLocalCutover(env, f.deps);
    assert.equal(result.phase, 'gate_baseline');
    assert.equal(result.observationComplete, false);
    assert.equal(result.baseline, undefined);
  }
});

test('invalid inventory, transport, credentials and partial baselines are rejected before network access', async () => {
  for (const changes of [
    { TRAFFICGATE_CUTOVER_ADMIN_TOKEN: env.TRAFFICGATE_LOCAL_PROXY_CONTROL_SECRET },
    { TRAFFICGATE_LOCAL_PROXY_CONTROL_SECRET: env.TRAFFICGATE_DIAGNOSTIC_SECRETS },
    { TRAFFICGATE_DIAGNOSTIC_URLS: 'https://untrusted.example' },
    { TRAFFICGATE_EXPECTED_INSTANCE_IDS: 'old' },
    { TRAFFICGATE_CUTOVER_BASELINE_RECEIPT: 'forged.value' },
    { TRAFFICGATE_CUTOVER_ROUTE_ID: 'invalid' },
    { TRAFFICGATE_GATE_ORIGIN: 'http://example.test' }
  ]) {
    const f = fixture();
    await assert.rejects(() => observeLocalCutover({ ...env, ...changes }, f.deps));
    assert.deepEqual(f.calls, { control: 0, diagnostic: 0, gate: [] });
  }
});
