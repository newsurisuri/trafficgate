// Run after building: exercises the actual deployable assets and local Worker.
import test from 'node:test';
import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { once } from 'node:events';
import { mkdtemp, readFile, rm } from 'node:fs/promises';
import net from 'node:net';
import os from 'node:os';
import path from 'node:path';

const notices = [
  ['shadcn-tailwind-4.13.0.LICENSE.md', 'vendor/shadcn-tailwind-4.13.0.LICENSE.md', 'Copyright (c) 2023 shadcn'],
  ['sites-vite-plugin.LICENSE', 'scripts/vite/sites-vite-plugin.LICENSE', 'Copyright (c) 2026 OpenAI'],
];
const assetPrefix = '/_next/static/third-party-licenses/';

test('built Worker distributes the original notices as public static assets', { timeout: 60_000 }, async t => {
  const expected = new Map();
  for (const [name, source, copyright] of notices) {
    const original = await readFile(source, 'utf8');
    assert.match(original, /MIT License/);
    assert.ok(original.includes(copyright));
    assert.ok(original.includes('The above copyright notice and this permission notice'));
    assert.equal(await readFile(path.join('dist/client', assetPrefix, name), 'utf8'), original);
    expected.set(name, original);
  }
  const probe = net.createServer();
  probe.listen(0, '127.0.0.1');
  await once(probe, 'listening');
  const port = probe.address().port;
  await new Promise(resolve => probe.close(resolve));
  const directory = await mkdtemp(path.join(os.tmpdir(), 'trafficgate-notices-'));
  const args = ['--import', './scripts/sites-env.mjs', './node_modules/wrangler/bin/wrangler.js', 'dev',
    '--config', 'dist/server/wrangler.json', '--local', '--persist-to', directory,
    '--ip', '127.0.0.1', '--port', String(port), '--inspector-port', '0'];
  for (const value of [
    'TRAFFICGATE_GATE_ORIGIN:http://127.0.0.1:1', 'TRAFFICGATE_ALLOW_INSECURE_LOCAL:true',
    'TRAFFICGATE_ROUTE_TOKEN:v1.test-route', 'TRAFFICGATE_SERVICE_ID:freetour', 'TRAFFICGATE_KEY_ID:test-key',
    'TRAFFICGATE_SERVICE_SECRET:synthetic-service-secret-for-test-only-123456',
    'TRAFFICGATE_SESSION_KEY:AQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQE=',
  ]) args.push('--var', value);
  const worker = spawn(process.execPath, args, { stdio: ['ignore', 'ignore', 'ignore'] });
  t.after(async () => {
    if (worker.exitCode === null && worker.signalCode === null) {
      const exited = once(worker, 'exit');
      worker.kill('SIGTERM');
      const timer = setTimeout(() => worker.kill('SIGKILL'), 5000);
      try { await exited; } finally { clearTimeout(timer); }
    }
    await rm(directory, { recursive: true, force: true });
  });
  const origin = `http://127.0.0.1:${port}`;
  let ready = false;
  for (let attempt = 0; attempt < 120; attempt++) {
    if (worker.exitCode !== null || worker.signalCode !== null) throw new Error('Worker exited before starting');
    try {
      if ((await fetch(origin + '/styles.css')).status === 200) { ready = true; break; }
    } catch { /* Worker is starting. */ }
    await new Promise(resolve => setTimeout(resolve, 250));
  }
  assert.ok(ready, 'Worker did not start');
  for (const [name] of notices) {
    const response = await fetch(origin + assetPrefix + name);
    assert.equal(response.status, 200, name);
    assert.equal(await response.text(), expected.get(name));
  }
  assert.equal((await fetch(origin + '/planner.html')).status, 401);
});
