// Two real local Workers and the operator CLI. Credentials here are synthetic.
import test from 'node:test';
import assert from 'node:assert/strict';
import net from 'node:net';
import { spawn } from 'node:child_process';
import { once } from 'node:events';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';

async function freePort() {
  const probe = net.createServer(); probe.listen(0, '127.0.0.1'); await once(probe, 'listening');
  const port = probe.address().port;
  await new Promise(resolve => probe.close(resolve));
  return port;
}
async function runCli(env) {
  const child = spawn(process.execPath, ['scripts/check-route-rollout.mjs'], { env: { ...process.env, ...env }, stdio: ['ignore', 'pipe', 'pipe'] });
  let stdout = '', stderr = '';
  child.stdout.on('data', data => { stdout += data; }); child.stderr.on('data', data => { stderr += data; });
  const [code] = await once(child, 'close');
  return { code, stdout, stderr };
}
async function startWorker(t, port, workerEnv, state) {
  const args = ['--import', './scripts/sites-env.mjs', './node_modules/wrangler/bin/wrangler.js', 'dev',
    '--config', 'dist/server/wrangler.json', '--local', '--persist-to', state,
    '--ip', '127.0.0.1', '--port', String(port), '--inspector-port', '0'];
  for (const [key, value] of Object.entries(workerEnv)) args.push('--var', `${key}:${value}`);
  const child = spawn(process.execPath, args, { stdio: 'ignore' });
  t.after(async () => { if (child.exitCode === null && child.signalCode === null) { const done = once(child, 'exit'); child.kill('SIGTERM'); await done; } });
  for (let i = 0; i < 120; i++) {
    if (child.exitCode !== null) throw new Error('test Worker exited');
    try { if ((await fetch(`http://127.0.0.1:${port}/styles.css`)).ok) return child; } catch { /* starting */ }
    await new Promise(resolve => setTimeout(resolve, 250));
  }
  throw new Error('test Worker did not start');
}

test('the operator CLI verifies two real Workers and fails on mixed rollout settings', { timeout: 60_000 }, async t => {
  const state = await mkdtemp(join(tmpdir(), 'trafficgate-diagnostic-test-'));
  t.after(() => rm(state, { recursive: true, force: true }));
  const first = await freePort(); let second = await freePort();
  while (second === first) second = await freePort();
  const values = {
    TRAFFICGATE_GATE_ORIGIN: 'http://127.0.0.1:8091', TRAFFICGATE_ALLOW_INSECURE_LOCAL: 'true',
    TRAFFICGATE_ROUTE_TOKEN: 'v1.current-route', TRAFFICGATE_ALTERNATE_ROUTE_TOKEN: 'v1.other-route',
    TRAFFICGATE_SERVICE_ID: 'freetour', TRAFFICGATE_KEY_ID: 'test-key',
    TRAFFICGATE_SERVICE_SECRET: 'synthetic-service-secret-for-test-only-123456',
    TRAFFICGATE_SESSION_KEY: 'AQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQE=',
    TRAFFICGATE_DIAGNOSTIC_SECRET: 'C'.repeat(43)
  };
  const secondSecret = 'D'.repeat(43);
  await startWorker(t, first, { ...values, TRAFFICGATE_INSTANCE_ID: 'worker-one' }, join(state, 'one'));
  const mixedWorker = await startWorker(t, second, { ...values, TRAFFICGATE_DIAGNOSTIC_SECRET: secondSecret,
    TRAFFICGATE_ROUTE_TOKEN: 'v1.not-current', TRAFFICGATE_INSTANCE_ID: 'worker-two' }, join(state, 'two'));
  const urls = `http://127.0.0.1:${first},http://127.0.0.1:${second}`;
  const cliEnv = { ...values, TRAFFICGATE_DIAGNOSTIC_SECRET: '',
    TRAFFICGATE_DIAGNOSTIC_SECRETS: `${values.TRAFFICGATE_DIAGNOSTIC_SECRET},${secondSecret}`,
    TRAFFICGATE_EXPECTED_INSTANCE_IDS: 'worker-one,worker-two', TRAFFICGATE_DIAGNOSTIC_URLS: urls };
  assert.equal((await fetch(`http://127.0.0.1:${first}/trafficgate/internal/diagnostics`)).status, 401);
  const mixed = await runCli(cliEnv);
  assert.equal(mixed.code, 1);
  const mixedReport = JSON.parse(mixed.stdout);
  assert.equal(mixedReport.instances[0].checks.current, true);
  assert.equal(mixedReport.instances[1].checks.current, false);
  const stopped = once(mixedWorker, 'exit'); mixedWorker.kill('SIGTERM'); await stopped;
  await startWorker(t, second, { ...values, TRAFFICGATE_DIAGNOSTIC_SECRET: secondSecret, TRAFFICGATE_INSTANCE_ID: 'worker-two' }, join(state, 'two'));
  const ready = await runCli(cliEnv);
  assert.equal(ready.code, 0);
  assert.equal(ready.stderr, '');
  const report = JSON.parse(ready.stdout);
  assert.equal(report.configurationMatches, true);
  assert.equal(report.credentialMode, 'per_instance');
  assert.ok(report.instances.every(item => item.checks.identity));
  assert.deepEqual(report.instances.map(item => item.instanceId), ['worker-one', 'worker-two']);
  for (const value of [values.TRAFFICGATE_DIAGNOSTIC_SECRET, values.TRAFFICGATE_ROUTE_TOKEN,
    values.TRAFFICGATE_ALTERNATE_ROUTE_TOKEN, values.TRAFFICGATE_SESSION_KEY, values.TRAFFICGATE_SERVICE_SECRET, secondSecret])
    assert.equal(ready.stdout.includes(value), false);
  const wrongIds = await runCli({ ...cliEnv, TRAFFICGATE_EXPECTED_INSTANCE_IDS: 'worker-two,worker-one' });
  assert.equal(wrongIds.code, 1);
  assert.ok(JSON.parse(wrongIds.stdout).instances.every(item => item.checks.identity === false));
  const wrongSecrets = await runCli({ ...cliEnv, TRAFFICGATE_DIAGNOSTIC_SECRETS: `${secondSecret},${values.TRAFFICGATE_DIAGNOSTIC_SECRET}` });
  assert.equal(wrongSecrets.code, 1);
  const missingId = await runCli({ ...cliEnv, TRAFFICGATE_EXPECTED_INSTANCE_IDS: 'worker-one' });
  assert.equal(missingId.code, 2);
  const mismatch = await runCli({ ...cliEnv, TRAFFICGATE_ALTERNATE_ROUTE_TOKEN: '' });
  assert.equal(mismatch.code, 1);
  const mismatchReport = JSON.parse(mismatch.stdout);
  assert.equal(mismatchReport.configurationMatches, false);
  assert.ok(mismatchReport.instances.every(item => !item.checks.alternate));
});
