// Runs against the built local Worker and a synthetic Gate; no external service is used.
import test from 'node:test';
import assert from 'node:assert/strict';
import http from 'node:http';
import net from 'node:net';
import { spawn } from 'node:child_process';
import { once } from 'node:events';
import { mkdtemp, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import path from 'node:path';

test('built Worker protects static pages and API, exchanges, verifies and releases', { timeout: 60_000 }, async t => {
  const admissionId = '12345678-1234-4234-8234-123456789abc';
  const activeUntil = new Date(Date.now() + 120_000).toISOString();
  const calls = [];
  let active = true;
  const gate = http.createServer(async (req, res) => {
    const chunks = [];
    for await (const chunk of req) chunks.push(chunk);
    calls.push({ url: req.url, headers: req.headers, body: Buffer.concat(chunks).toString() });
    res.setHeader('Content-Type', 'application/json');
    if (req.headers.authorization !== 'Bearer synthetic-service-secret-for-test-only-123456') {
      res.writeHead(401).end('{}'); return;
    }
    if (req.url.endsWith('/verify') && !active) { res.writeHead(403).end('{}'); return; }
    if (req.url.endsWith('/release')) active = false;
    const data = req.url.endsWith('/release') ? null : req.url.endsWith('/presence-credential')
      ? { credential: 'abc.DEF', expiresAt: new Date(Date.now() + 30000).toISOString() } : { admissionId, activeUntil };
    res.end(JSON.stringify({ success: true, data }));
  });
  gate.listen(0, '127.0.0.1');
  await once(gate, 'listening');
  t.after(() => gate.close());
  const portProbe = net.createServer();
  portProbe.listen(0, '127.0.0.1');
  await once(portProbe, 'listening');
  const port = portProbe.address().port;
  await new Promise(resolve => portProbe.close(resolve));
  const values = {
    TRAFFICGATE_GATE_ORIGIN: `http://127.0.0.1:${gate.address().port}`,
    TRAFFICGATE_ALLOW_INSECURE_LOCAL: 'true', TRAFFICGATE_ROUTE_TOKEN: 'v1.test-route',
    TRAFFICGATE_PRESENCE_ENABLED: 'true',
    TRAFFICGATE_SERVICE_ID: 'freetour', TRAFFICGATE_KEY_ID: 'test-key',
    TRAFFICGATE_SERVICE_SECRET: 'synthetic-service-secret-for-test-only-123456',
    TRAFFICGATE_SESSION_KEY: 'AQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQE='
  };
  const directory = await mkdtemp(path.join(tmpdir(), 'trafficgate-worker-env-'));
  t.after(() => rm(directory, { recursive: true, force: true }));
  const envFile = path.join(directory, '.env');
  await writeFile(envFile, Object.entries(values).map(([key, value]) => `${key}=${value}`).join('\n') + '\n', { mode: 0o600 });
  const args = ['--import', './scripts/sites-env.mjs', './node_modules/wrangler/bin/wrangler.js', 'dev',
    '--config', 'dist/server/wrangler.json', '--local', '--persist-to', '.wrangler/test-state',
    '--env-file', envFile, '--ip', '127.0.0.1', '--port', String(port), '--inspector-port', '0'];
  const worker = spawn(process.execPath, args, { stdio: ['ignore', 'pipe', 'pipe'] });
  let output = '';
  worker.stdout.on('data', data => { output += data; });
  worker.stderr.on('data', data => { output += data; });
  t.after(async () => { worker.kill('SIGTERM'); if (worker.exitCode === null) await once(worker, 'exit'); });
  const origin = `http://127.0.0.1:${port}`;
  let ready = false;
  for (let i = 0; i < 120; i++) {
    if (worker.exitCode !== null) throw new Error(`Worker exited: ${output}`);
    try { await fetch(`${origin}/styles.css`); ready = true; break; } catch { await new Promise(resolve => setTimeout(resolve, 250)); }
  }
  assert.ok(ready, `Worker did not start: ${output}`);
  for (const path of ['/planner.html', '/day3.html', '/api/nps/park?code=grca']) {
    assert.equal((await fetch(origin + path)).status, 401, path);
  }
  const landing = await fetch(`${origin}/trafficgate/landing?code=${'A'.repeat(43)}`, { redirect: 'manual' });
  if (landing.status !== 303) await new Promise(resolve => setTimeout(resolve, 200));
  assert.equal(landing.status, 303, `Gate calls: ${calls.length}; Worker output: ${output.slice(-3000)}`);
  assert.equal(landing.headers.get('location'), '/planner.html');
  const cookie = landing.headers.get('set-cookie').split(';')[0];
  const presence = await fetch(`${origin}/trafficgate/presence`, { method: 'POST', headers: { Cookie: cookie, Origin: origin } });
  assert.equal(presence.status, 200);
  assert.match(presence.headers.get('cache-control'), /no-store/);
  const presenceData = await presence.json();
  assert.match(presenceData.socketUrl, /\/presence$/);
  assert.equal(presenceData.socketUrl.includes(presenceData.credential), false);
  const planner = await fetch(`${origin}/planner.html`, { headers: { Cookie: cookie } });
  assert.equal(planner.status, 200);
  assert.match(planner.headers.get('cache-control'), /no-store/);
  const plannerHtml = await planner.text();
  assert.match(plannerHtml, /id="gate-exit"[^>]*disabled/);
  assert.match(plannerHtml, /trafficgate-exit\.mjs/);
  const day3 = await fetch(`${origin}/day3.html`, { headers: { Cookie: cookie } });
  assert.equal(day3.status, 200);
  const day3Html = await day3.text();
  assert.match(day3Html, /id="gate-exit"[^>]*disabled/);
  assert.match(day3Html, /trafficgate-exit\.mjs/);
  const api = await fetch(`${origin}/api/nps/park?code=grca`, { headers: { Cookie: cookie } });
  assert.equal(api.status, 200);
  assert.match(api.headers.get('cache-control'), /no-store/);
  const release = await fetch(`${origin}/trafficgate/release`, { method: 'POST', headers: { Cookie: cookie, Origin: origin } });
  assert.equal(release.status, 204);
  assert.equal((await fetch(`${origin}/planner.html`, { headers: { Cookie: cookie } })).status, 403);
  const ended = await fetch(`${origin}/trafficgate-ended.html`);
  assert.equal(ended.status, 200);
  assert.match(await ended.text(), /이용이 종료되었습니다/);
  assert.equal((await fetch(`${origin}/trafficgate-exit.mjs`)).status, 200);
  assert.equal((await fetch(`${origin}/trafficgate-presence.mjs`)).status, 200);
  assert.equal(calls.filter(c => c.url.endsWith('/codes/exchange')).length, 1);
  // The asset runtime may redirect canonical HTML paths, producing extra checks.
  assert.ok(calls.filter(c => c.url.endsWith('/verify')).length >= 4);
  assert.equal(JSON.parse(calls[0].body).code, 'A'.repeat(43));
});
