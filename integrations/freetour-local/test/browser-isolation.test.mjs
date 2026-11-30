import test from 'node:test';
import assert from 'node:assert/strict';
import { isolationError } from './browser-isolation.mjs';

const base = {
  TRAFFICGATE_BROWSER_TESTS: 'true',
  TRAFFICGATE_ISOLATED_BROWSER_TESTS: 'true',
  TRAFFICGATE_ISOLATION_ATTESTATION: 'internal-container-v1',
  TRAFFICGATE_CHROME_BIN: '/usr/bin/chromium',
  HOME: '/home/tgtest',
  PWD: '/work/integrations/freetour-local',
};
const exists = path => ['/.dockerenv'].includes(path);
const readFile = path => path === '/proc/self/mountinfo' ? '1 0 0:1 / / rw - overlay overlay rw\n' : '0::/docker/test';

test('browser stays disabled by default on a host', () => {
  assert.equal(isolationError({ platform: 'darwin', env: {} }), null);
});

test('invalid browser opt-in is rejected', () => {
  assert.match(isolationError({ platform: 'linux', env: { TRAFFICGATE_BROWSER_TESTS: 'yes' } }), /exactly true/);
});

test('macOS cannot enable browser even with an explicit opt-in and browser path', () => {
  assert.match(isolationError({ platform: 'darwin', env: base }), /Linux isolation/);
});

test('opt-in without isolation attestation fails closed', () => {
  const env = { ...base };
  delete env.TRAFFICGATE_ISOLATION_ATTESTATION;
  assert.match(isolationError({ platform: 'linux', env }), /attestation/);
});

test('relative browser paths fail closed', () => {
  assert.match(isolationError({ platform: 'linux', env: { ...base, TRAFFICGATE_CHROME_BIN: 'chromium' } }), /absolute/);
});

test('an attested Linux container with no forbidden mounts can run', () => {
  assert.equal(isolationError({ platform: 'linux', env: base, exists, readFile }), null);
});

test('mounted user home, Docker socket, and GUI sockets fail closed', () => {
  for (const forbidden of ['/Users', '/var/run/docker.sock', '/tmp/.X11-unix/X0']) {
    assert.match(isolationError({ platform: 'linux', env: base, exists: path => path === '/.dockerenv' || path === forbidden, readFile }), /host mounts or sockets/);
  }
});

test('host mounts in mountinfo fail closed', () => {
  assert.match(isolationError({ platform: 'linux', env: base, exists, readFile: () => '1 0 0:1 / /Users/me rw - virtiofs host rw' }), /host home, GUI, or user-session mounts/);
});

test('container or working-directory uncertainty fails closed', () => {
  assert.match(isolationError({ platform: 'linux', env: base, exists: () => false, readFile }), /container runtime/);
  assert.match(isolationError({ platform: 'linux', env: { ...base, PWD: '/Users/me' }, exists, readFile }), /isolated \/work/);
});
