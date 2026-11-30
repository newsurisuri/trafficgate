import test from 'node:test';
import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { once } from 'node:events';
import { createLocalRolloutProxy } from '../scripts/local-rollout-proxy.mjs';
import { runLocalControl } from '../scripts/local-rollout-control.mjs';

test('dot-segment node IDs are rejected before they can be normalized in a URL', async () => {
  const secret = 'Z'.repeat(43), processId = '00000000-0000-4000-8000-000000000000';
  for (const id of ['.', '..']) {
    assert.throws(() => createLocalRolloutProxy({ trafficPort: 0, controlPort: 0, secret,
      nodes: [{ id, port: 1, enabled: true }] }));
    await assert.rejects(() => runLocalControl(['drain', processId, '0', id], {
      TRAFFICGATE_LOCAL_PROXY_CONTROL_PORT: '1', TRAFFICGATE_LOCAL_PROXY_CONTROL_SECRET: secret
    }));
  }
});

test('later caller mutations cannot silently change an existing proxy configuration', { timeout: 10_000 }, async t => {
  const secret = 'Z'.repeat(43);
  const config = { trafficPort: 0, controlPort: 0, secret, nodes: [{ id: 'old', port: 1, enabled: true }] };
  const proxy = createLocalRolloutProxy(config);
  config.secret = 'Y'.repeat(43); config.nodes[0].id = 'changed'; config.nodes[0].enabled = false;
  await proxy.start(); t.after(() => proxy.close());
  const env = { TRAFFICGATE_LOCAL_PROXY_CONTROL_PORT: String(proxy.controlPort), TRAFFICGATE_LOCAL_PROXY_CONTROL_SECRET: secret };
  const result = await runLocalControl(['status'], env);
  assert.equal(result.ok, true);
  assert.equal(result.status.nodes[0].id, 'old');
  assert.equal(result.status.nodes[0].enabled, true);
});

test('control requires the original proxy process and does not treat an accepting node as drained', { timeout: 10_000 }, async t => {
  const secret = 'Z'.repeat(43);
  const events = [];
  const proxy = createLocalRolloutProxy({ trafficPort: 0, controlPort: 0, secret,
    nodes: [{ id: 'old', port: 1, enabled: true }, { id: 'new', port: 2, enabled: true }] }, { audit: event => events.push(event) });
  await proxy.start(); t.after(() => proxy.close());
  const env = { TRAFFICGATE_LOCAL_PROXY_CONTROL_PORT: String(proxy.controlPort), TRAFFICGATE_LOCAL_PROXY_CONTROL_SECRET: secret };
  const initial = await runLocalControl(['status'], env);
  assert.equal(initial.ok, true);
  assert.equal(initial.status.processId, proxy.processId);
  assert.equal(initial.status.nodes[0].port, 1);
  assert.equal(initial.status.nodes[1].port, 2);
  const before = await runLocalControl(['check', proxy.processId, '0', 'old'], env);
  assert.equal(before.drained, false);
  const wrongId = '00000000-0000-4000-8000-000000000000';
  const rejected = await runLocalControl(['drain', wrongId, '0', 'old'], env);
  assert.equal(rejected.ok, false);
  assert.equal(rejected.statusCode, 409);
  assert.equal((await runLocalControl(['status'], env)).status.nodes[0].enabled, true);
  const drained = await runLocalControl(['drain', proxy.processId, '0', 'old'], env);
  assert.equal(drained.ok, true);
  assert.equal(drained.status.revision, 1);
  assert.deepEqual(events, [{ event: 'node_route_changed', action: 'drain', nodeId: 'old', processId: proxy.processId, revision: 1 }]);
  assert.equal(JSON.stringify(events).includes(secret), false);
  assert.equal((await runLocalControl(['check', proxy.processId, '1', 'old'], env)).drained, true);
  assert.equal((await runLocalControl(['check', proxy.processId, '0', 'old'], env)).drained, false);
  assert.equal((await runLocalControl(['enable', proxy.processId, '0', 'old'], env)).statusCode, 409);
  const stale = await runLocalControl(['check', wrongId, '1', 'old'], env);
  assert.equal(stale.processMatches, false);
  assert.equal(stale.drained, false);
  assert.equal((await runLocalControl(['check', proxy.processId, '1', 'missing'], env)).drained, false);
  const child = spawn(process.execPath, ['scripts/local-rollout-control.mjs', 'check', proxy.processId, '1', 'old'],
    { env: { ...process.env, ...env }, stdio: ['ignore', 'pipe', 'pipe'] });
  let output = '', errors = '';
  child.stdout.on('data', data => { output += data; }); child.stderr.on('data', data => { errors += data; });
  const [exitCode] = await once(child, 'close');
  assert.equal(exitCode, 0);
  assert.equal(JSON.parse(output).drained, true);
  assert.equal(output.includes(secret), false);
  assert.equal(errors.includes(secret), false);
  assert.equal((await runLocalControl(['enable', proxy.processId, '1', 'old'], env)).status.revision, 2);
  assert.equal((await runLocalControl(['drain', proxy.processId, '2', 'old'], env)).status.revision, 3);
  const olderObservation = await runLocalControl(['check', proxy.processId, '1', 'old'], env);
  assert.equal(olderObservation.revisionMatches, false);
  assert.equal(olderObservation.drained, false);
  assert.equal((await runLocalControl(['check', proxy.processId, '3', 'old'], env)).drained, true);
});

test('a restarted proxy cannot satisfy a previous process observation', { timeout: 10_000 }, async t => {
  const secret = 'Z'.repeat(43), nodes = [{ id: 'old', port: 1, enabled: true }, { id: 'new', port: 2, enabled: true }];
  const first = createLocalRolloutProxy({ trafficPort: 0, controlPort: 0, secret, nodes });
  await first.start(); t.after(() => first.close());
  const port = first.controlPort, original = first.processId;
  const env = { TRAFFICGATE_LOCAL_PROXY_CONTROL_PORT: String(port), TRAFFICGATE_LOCAL_PROXY_CONTROL_SECRET: secret };
  assert.equal((await runLocalControl(['drain', original, '0', 'old'], env)).ok, true);
  assert.equal((await runLocalControl(['check', original, '1', 'old'], env)).drained, true);
  await first.close();
  const replacement = createLocalRolloutProxy({ trafficPort: 0, controlPort: port, secret, nodes });
  await replacement.start(); t.after(() => replacement.close());
  assert.notEqual(replacement.processId, original);
  let stale;
  for (let i = 0; i < 20; i++) {
    stale = await runLocalControl(['check', original, '1', 'old'], env);
    if (stale.ok) break;
    await new Promise(resolve => setTimeout(resolve, 20));
  }
  assert.equal(stale.ok, true);
  assert.equal(stale.processMatches, false);
  assert.equal(stale.drained, false);
  const staleDrain = await runLocalControl(['drain', original, '1', 'old'], env);
  assert.equal(staleDrain.ok, false);
  assert.equal(staleDrain.statusCode, 409);
});
