// Operator-side check. Supply secrets through the environment, not command arguments.
import { pathToFileURL } from 'node:url';
import { diagnosticFingerprints, safeDiagnosticInstanceId, validDiagnosticSecret, validInstanceId, verifyDiagnosticProof } from '../lib/traffic-gate-diagnostics.mjs';

const routePattern = /^[A-Za-z0-9._-]{1,1024}$/;
const fingerprintPattern = /^[A-Za-z0-9_-]{43}$/;
const base64url = bytes => btoa(String.fromCharCode(...bytes)).replace(/\+/g, '-').replace(/\//g, '_').replace(/=+$/, '');

function origin(value, allowLocal) {
  if (typeof value !== 'string' || value.length > 2048) throw new Error('invalid configuration');
  const url = new URL(value);
  if (url.username || url.password || url.pathname !== '/' || url.search || url.hash ||
      !(url.protocol === 'https:' || (url.protocol === 'http:' && allowLocal && ['localhost', '127.0.0.1', '[::1]'].includes(url.hostname))))
    throw new Error('invalid configuration');
  return url.origin;
}
function readConfig(env) {
  if (typeof env.TRAFFICGATE_DIAGNOSTIC_URLS !== 'string' || env.TRAFFICGATE_DIAGNOSTIC_URLS.length > 32768 ||
      typeof env.TRAFFICGATE_EXPECTED_INSTANCE_IDS !== 'string' || env.TRAFFICGATE_EXPECTED_INSTANCE_IDS.length > 1039)
    throw new Error('invalid configuration');
  const allowLocal = env.TRAFFICGATE_ALLOW_INSECURE_LOCAL === 'true';
  const urls = env.TRAFFICGATE_DIAGNOSTIC_URLS.split(',').map(item => origin(item.trim(), allowLocal));
  if (!urls.length || urls.length > 16 || new Set(urls).size !== urls.length) throw new Error('invalid configuration');
  const instanceIds = env.TRAFFICGATE_EXPECTED_INSTANCE_IDS.split(',').map(item => item.trim());
  if (instanceIds.length !== urls.length || instanceIds.some(id => !validInstanceId(id)) || new Set(instanceIds).size !== instanceIds.length)
    throw new Error('invalid configuration');
  const sharedSecret = env.TRAFFICGATE_DIAGNOSTIC_SECRET ?? '';
  const secretList = env.TRAFFICGATE_DIAGNOSTIC_SECRETS ?? '';
  if (typeof sharedSecret !== 'string' || typeof secretList !== 'string' || secretList.length > 2063 || (sharedSecret && secretList))
    throw new Error('invalid configuration');
  const credentialMode = secretList ? 'per_instance' : 'shared';
  const secrets = secretList ? secretList.split(',').map(item => item.trim()) : urls.map(() => sharedSecret);
  if (secrets.length !== urls.length || secrets.some(secret => !validDiagnosticSecret(secret)) ||
      (secretList && new Set(secrets).size !== secrets.length)) throw new Error('invalid configuration');
  const route = env.TRAFFICGATE_ROUTE_TOKEN;
  const previous = env.TRAFFICGATE_PREVIOUS_ROUTE_TOKEN || '';
  const alternateRoute = env.TRAFFICGATE_ALTERNATE_ROUTE_TOKEN || previous;
  if (typeof route !== 'string' || !routePattern.test(route) ||
      (alternateRoute && (typeof alternateRoute !== 'string' || !routePattern.test(alternateRoute))) ||
      (previous && previous !== alternateRoute)) throw new Error('invalid configuration');
  const rawKey = env.TRAFFICGATE_SESSION_KEY;
  if (typeof rawKey !== 'string' || rawKey.length > 128) throw new Error('invalid configuration');
  const key = Uint8Array.from(atob(rawKey), c => c.charCodeAt(0));
  if (key.length !== 32 || secrets.some(secret => secret === base64url(key) || secret === env.TRAFFICGATE_SERVICE_SECRET))
    throw new Error('invalid configuration');
  const protectedValues = [...secrets, base64url(key), rawKey, env.TRAFFICGATE_SERVICE_SECRET, route, alternateRoute];
  if (instanceIds.some(id => !safeDiagnosticInstanceId(id, protectedValues))) throw new Error('invalid configuration');
  return { secrets, urls, instanceIds, protectedValues, credentialMode, expected: { route, alternateRoute, key, origin: origin(env.TRAFFICGATE_GATE_ORIGIN, allowLocal) } };
}

async function readLimitedJson(response) {
  if (!response.ok || response.redirected || !/^application\/json(?:\s*;|$)/i.test(response.headers.get('Content-Type') || '') || !response.body)
    throw new Error('invalid response');
  const reader = response.body.getReader(), chunks = [];
  let length = 0;
  try {
    while (true) {
      const { value, done } = await reader.read();
      if (done) break;
      length += value.length;
      if (length > 4096) { await reader.cancel(); throw new Error('invalid response'); }
      chunks.push(value);
    }
  } finally { reader.releaseLock(); }
  const bytes = new Uint8Array(length); let offset = 0;
  for (const chunk of chunks) { bytes.set(chunk, offset); offset += chunk.length; }
  return JSON.parse(new TextDecoder().decode(bytes));
}

async function inspectOne(url, index, expectedInstanceId, secret, expected, protectedValues, fetchImpl) {
  const nonce = base64url(crypto.getRandomValues(new Uint8Array(32)));
  let response;
  try {
    response = await fetchImpl(`${url}/trafficgate/internal/diagnostics`, { method: 'GET', redirect: 'error', credentials: 'omit',
      cache: 'no-store', signal: AbortSignal.timeout(3000), headers: { Authorization: `Bearer ${secret}`,
        'X-TrafficGate-Diagnostic-Nonce': nonce, 'Cache-Control': 'no-store', Accept: 'application/json' } });
  } catch { return { index, expectedInstanceId, status: 'unavailable' }; }
  try {
    const body = await readLimitedJson(response);
    if (!body || typeof body !== 'object' || Array.isArray(body) || Object.keys(body).length !== 8 || body.version !== 1 || body.nonce !== nonce ||
        !safeDiagnosticInstanceId(body.instanceId, protectedValues) || typeof body.current !== 'string' || !fingerprintPattern.test(body.current) ||
        (body.alternate !== null && (typeof body.alternate !== 'string' || !fingerprintPattern.test(body.alternate))) ||
        typeof body.sessionKey !== 'string' || !fingerprintPattern.test(body.sessionKey) ||
        typeof body.gateOrigin !== 'string' || !fingerprintPattern.test(body.gateOrigin)) throw new Error('invalid response');
    const payload = { version: 1, nonce, instanceId: body.instanceId, current: body.current, alternate: body.alternate,
      sessionKey: body.sessionKey, gateOrigin: body.gateOrigin };
    if (!(await verifyDiagnosticProof(secret, payload, body.proof))) throw new Error('invalid response');
    const checks = { identity: body.instanceId === expectedInstanceId, current: body.current === expected.current, alternate: body.alternate === expected.alternate,
      sessionKey: body.sessionKey === expected.sessionKey, gateOrigin: body.gateOrigin === expected.gateOrigin };
    return { index, expectedInstanceId, instanceId: body.instanceId, status: Object.values(checks).every(Boolean) ? 'match' : 'mismatch', checks };
  } catch { return { index, expectedInstanceId, status: 'invalid_response' }; }
}

export async function inspectRollout(env, fetchImpl = globalThis.fetch) {
  const { secrets, urls, instanceIds, protectedValues, credentialMode, expected } = readConfig(env);
  const expectedPrints = await Promise.all(secrets.map(secret => diagnosticFingerprints(secret, expected)));
  const instances = await Promise.all(urls.map((url, index) => inspectOne(url, index + 1, instanceIds[index], secrets[index], expectedPrints[index], protectedValues, fetchImpl)));
  const counts = new Map();
  for (const node of instances) if (node.instanceId) counts.set(node.instanceId, (counts.get(node.instanceId) || 0) + 1);
  for (const node of instances) if (node.instanceId && counts.get(node.instanceId) > 1) node.status = 'duplicate';
  return { configurationMatches: instances.every(node => node.status === 'match'), credentialMode, instances };
}

// Exposes only the validated address/identity mapping to other local operator tools.
export function rolloutInventory(env) {
  const { urls, instanceIds, credentialMode } = readConfig(env);
  return { urls: [...urls], instanceIds: [...instanceIds], credentialMode };
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  try {
    const result = await inspectRollout(process.env);
    process.stdout.write(`${JSON.stringify(result, null, 2)}\n`);
    if (!result.configurationMatches) process.exitCode = 1;
  } catch {
    process.stderr.write('진단 설정이 올바르지 않습니다. 필수 환경 변수와 서버 주소를 확인하세요.\n');
    process.exitCode = 2;
  }
}
