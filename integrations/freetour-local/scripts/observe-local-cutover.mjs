// Read-only local observation. It never changes routing or authorizes token removal.
import { createHmac, timingSafeEqual } from 'node:crypto';
import { pathToFileURL } from 'node:url';
import { rolloutInventory, inspectRollout } from './check-route-rollout.mjs';
import { runLocalControl } from './local-rollout-control.mjs';
import { safeDiagnosticInstanceId } from '../lib/traffic-gate-diagnostics.mjs';

const uuid = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/;
const targetPattern = /^[A-Za-z0-9._~-]{1,128}$/;
const tokenPattern = /^[A-Za-z0-9_-]{43}$/;
const numberPattern = /^(0|[1-9][0-9]{0,15})$/;
const safeInteger = value => typeof value === 'string' && numberPattern.test(value) && Number.isSafeInteger(Number(value));
const safeNode = (id, protectedValues) => id !== '.' && id !== '..' && safeDiagnosticInstanceId(id, protectedValues);
const mac = (key, label, value) => createHmac('sha256', key).update(`${label}\0`).update(value).digest();
const encoded = bytes => Buffer.from(bytes).toString('base64url');
const failed = phase => ({ observationComplete: false, removalAuthorized: false, phase });

function localOrigin(value) {
  if (typeof value !== 'string' || value.length > 2048) throw new Error('invalid configuration');
  const url = new URL(value);
  if (url.protocol !== 'http:' || url.hostname !== '127.0.0.1' || url.username || url.password || url.pathname !== '/' || url.search || url.hash)
    throw new Error('invalid configuration');
  return url.origin;
}
function readConfig(input) {
  const env = { ...input }, inventory = rolloutInventory(env);
  if (inventory.credentialMode !== 'per_instance') throw new Error('invalid configuration');
  const gateOrigin = localOrigin(env.TRAFFICGATE_GATE_ORIGIN), gatePort = Number(new URL(gateOrigin).port || '80');
  const controlPort = env.TRAFFICGATE_LOCAL_PROXY_CONTROL_PORT, controlSecret = env.TRAFFICGATE_LOCAL_PROXY_CONTROL_SECRET;
  const adminToken = env.TRAFFICGATE_CUTOVER_ADMIN_TOKEN, targetId = env.TRAFFICGATE_CUTOVER_TARGET_ID;
  const routeId = env.TRAFFICGATE_CUTOVER_ROUTE_ID, processId = env.TRAFFICGATE_LOCAL_PROXY_PROCESS_ID, revision = env.TRAFFICGATE_LOCAL_PROXY_REVISION;
  if (typeof controlPort !== 'string' || !/^[0-9]{1,5}$/.test(controlPort) || Number(controlPort) < 1 || Number(controlPort) > 65535 ||
      Number(controlPort) === gatePort || typeof controlSecret !== 'string' || !/^[A-Za-z0-9_-]{43,128}$/.test(controlSecret) ||
      typeof adminToken !== 'string' || !tokenPattern.test(adminToken) || typeof targetId !== 'string' || !targetPattern.test(targetId) ||
      targetId === '.' || targetId === '..' || typeof routeId !== 'string' || !uuid.test(routeId) ||
      typeof processId !== 'string' || !uuid.test(processId) || !safeInteger(revision)) throw new Error('invalid configuration');
  const urls = inventory.urls.map(value => {
    const canonical = localOrigin(value), port = Number(new URL(canonical).port || '80');
    if (port === gatePort || port === Number(controlPort)) throw new Error('invalid configuration');
    return { origin: canonical, port };
  });
  const diagSecrets = env.TRAFFICGATE_DIAGNOSTIC_SECRETS.split(',').map(value => value.trim());
  const sessionKey = Buffer.from(env.TRAFFICGATE_SESSION_KEY, 'base64').toString('base64url');
  const protectedValues = [controlSecret, adminToken, ...diagSecrets, sessionKey, env.TRAFFICGATE_SESSION_KEY,
    env.TRAFFICGATE_ROUTE_TOKEN, env.TRAFFICGATE_ALTERNATE_ROUTE_TOKEN, env.TRAFFICGATE_PREVIOUS_ROUTE_TOKEN, env.TRAFFICGATE_SERVICE_SECRET];
  if (new Set([controlSecret, adminToken, ...diagSecrets]).size !== diagSecrets.length + 2 ||
      [controlSecret, adminToken].some(secret => secret === sessionKey || secret === env.TRAFFICGATE_SERVICE_SECRET) ||
      protectedValues.some(value => typeof value === 'string' && value.length >= 8 && targetId.includes(value)) ||
      typeof env.TRAFFICGATE_CUTOVER_DRAINED_NODE_IDS !== 'string' || env.TRAFFICGATE_CUTOVER_DRAINED_NODE_IDS.length > 1039)
    throw new Error('invalid configuration');
  const oldIds = env.TRAFFICGATE_CUTOVER_DRAINED_NODE_IDS.split(',').map(value => value.trim());
  if (!oldIds.length || oldIds.length + inventory.instanceIds.length > 16 || new Set(oldIds).size !== oldIds.length ||
      [...oldIds, ...inventory.instanceIds].some(id => !safeNode(id, protectedValues)) ||
      oldIds.some(id => inventory.instanceIds.includes(id))) throw new Error('invalid configuration');
  const bindingData = { gateOrigin, targetId, routeId, processId, revision: Number(revision), controlPort: Number(controlPort),
    current: env.TRAFFICGATE_ROUTE_TOKEN, alternate: env.TRAFFICGATE_ALTERNATE_ROUTE_TOKEN || env.TRAFFICGATE_PREVIOUS_ROUTE_TOKEN || '',
    sessionKey, adminToken, diagSecrets, urls: urls.map(value => value.origin), activeIds: inventory.instanceIds, oldIds: [...oldIds].sort() };
  const binding = encoded(mac(controlSecret, 'trafficgate-cutover-binding-v1', JSON.stringify(bindingData)));
  return { env, inventory, urls, gateOrigin, gatePort, controlPort: Number(controlPort), controlSecret, adminToken, targetId, routeId,
    processId, revision: Number(revision), oldIds, protectedValues, binding };
}
function receiptFor(config, baseline) {
  const payload = { v: 1, processId: config.processId, revision: config.revision, binding: config.binding,
    epoch: baseline.epoch, sequence: baseline.sequence, capturedAt: baseline.capturedAt };
  const body = encoded(Buffer.from(JSON.stringify(payload)));
  return `${body}.${encoded(mac(config.controlSecret, 'trafficgate-cutover-receipt-v1', body))}`;
}
function readReceipt(config, receipt) {
  if (typeof receipt !== 'string' || receipt.length > 2048) throw new Error('invalid receipt');
  const parts = receipt.split('.');
  if (parts.length !== 2 || !/^[A-Za-z0-9_-]+$/.test(parts[0]) || !/^[A-Za-z0-9_-]{43}$/.test(parts[1])) throw new Error('invalid receipt');
  const body = Buffer.from(parts[0], 'base64url'), signature = Buffer.from(parts[1], 'base64url');
  const expected = mac(config.controlSecret, 'trafficgate-cutover-receipt-v1', parts[0]);
  if (encoded(body) !== parts[0] || encoded(signature) !== parts[1] || signature.length !== expected.length || !timingSafeEqual(signature, expected))
    throw new Error('invalid receipt');
  const value = JSON.parse(body.toString('utf8'));
  if (!value || Object.keys(value).length !== 7 || value.v !== 1 || value.processId !== config.processId || value.revision !== config.revision ||
      value.binding !== config.binding || !Number.isSafeInteger(value.epoch) || value.epoch < 1 || !Number.isSafeInteger(value.sequence) || value.sequence < 0 ||
      typeof value.capturedAt !== 'string' || !Number.isFinite(Date.parse(value.capturedAt)) || Date.parse(value.capturedAt) > Date.now() + 30_000)
    throw new Error('invalid receipt');
  return { epoch: value.epoch, sequence: value.sequence, capturedAt: value.capturedAt };
}
function validProxy(config, status) {
  if (!status || status.processId !== config.processId || status.revision !== config.revision || !Array.isArray(status.nodes) ||
      status.nodes.length !== config.oldIds.length + config.inventory.instanceIds.length) return false;
  const ids = new Set(), ports = new Set();
  for (const node of status.nodes) {
    if (!node || !safeNode(node.id, config.protectedValues) || ids.has(node.id) || !Number.isInteger(node.port) || node.port < 1 || node.port > 65535 ||
        ports.has(node.port) || node.port === config.gatePort || node.port === config.controlPort || typeof node.enabled !== 'boolean' ||
        !Number.isSafeInteger(node.inFlight) || node.inFlight < 0 || !Number.isSafeInteger(node.uncertain) || node.uncertain !== 0) return false;
    ids.add(node.id); ports.add(node.port);
    if (config.oldIds.includes(node.id)) {
      if (node.enabled || node.inFlight !== 0 || node.state !== 'drained') return false;
    } else {
      const index = config.inventory.instanceIds.indexOf(node.id);
      if (index < 0 || !node.enabled || node.state !== 'accepting' || node.port !== config.urls[index].port) return false;
    }
  }
  return config.oldIds.every(id => ids.has(id)) && config.inventory.instanceIds.every(id => ids.has(id));
}
function validDiagnostics(config, report) {
  return report?.configurationMatches === true && report.credentialMode === 'per_instance' && Array.isArray(report.instances) &&
    report.instances.length === config.inventory.instanceIds.length && report.instances.every((item, index) =>
      item?.index === index + 1 && item.expectedInstanceId === config.inventory.instanceIds[index] && item.instanceId === item.expectedInstanceId &&
      item.status === 'match' && ['identity', 'current', 'alternate', 'sessionKey', 'gateOrigin'].every(key => item.checks?.[key] === true));
}
async function jsonBody(response) {
  if (!response.ok || response.redirected || !response.body || !/^application\/json(?:\s*;|$)/i.test(response.headers.get('Content-Type') || ''))
    throw new Error('invalid response');
  const reader = response.body.getReader(), chunks = []; let length = 0;
  try {
    while (true) {
      const { value, done } = await reader.read(); if (done) break;
      length += value.length; if (length > 4096) { await reader.cancel(); throw new Error('invalid response'); }
      chunks.push(value);
    }
  } finally { reader.releaseLock(); }
  const body = JSON.parse(Buffer.concat(chunks.map(value => Buffer.from(value))).toString('utf8'));
  if (!body || body.success !== true || !body.data || typeof body.data !== 'object') throw new Error('invalid response');
  return body.data;
}
async function gateRequest(config, fetchImpl, path, body) {
  const headers = { Authorization: `Bearer ${config.adminToken}`, Accept: 'application/json', 'Cache-Control': 'no-store' };
  if (body !== undefined) { headers.Origin = config.gateOrigin; headers['Content-Type'] = 'application/json'; }
  const response = await fetchImpl(`${config.gateOrigin}/api/v1/admin/targets/${encodeURIComponent(config.targetId)}/${path}`,
    { method: body === undefined ? 'GET' : 'POST', ...(body === undefined ? {} : { body: JSON.stringify(body) }), headers,
      credentials: 'omit', redirect: 'error', cache: 'no-store', signal: AbortSignal.timeout(3000) });
  return jsonBody(response);
}
function gateStatus(config, value) {
  const observed = typeof value?.observedAt === 'string' ? Date.parse(value.observedAt) : NaN;
  const latest = value?.latestActiveUntil === null ? null : typeof value?.latestActiveUntil === 'string' ? Date.parse(value.latestActiveUntil) : NaN;
  return value?.targetId === config.targetId && Number.isFinite(observed) && Math.abs(Date.now() - observed) <= 30_000 &&
    value.baselineReady === true && Number.isSafeInteger(value.currentEpoch) && value.currentEpoch >= 1 &&
    Number.isSafeInteger(value.currentSequence) && value.currentSequence >= 0 && Number.isSafeInteger(value.activeCount) && value.activeCount >= 0 &&
    Number.isSafeInteger(value.missingDeadlineCount) && value.missingDeadlineCount >= 0 && value.missingDeadlineCount <= value.activeCount &&
    (latest === null ? value.activeCount === value.missingDeadlineCount : Number.isFinite(latest) && value.activeCount > value.missingDeadlineCount);
}

export async function observeLocalCutover(input, dependencies = {}) {
  const config = readConfig(input);
  const providedReceipt = config.env.TRAFFICGATE_CUTOVER_BASELINE_RECEIPT;
  const previous = providedReceipt ? readReceipt(config, providedReceipt) : null;
  const control = dependencies.control || runLocalControl, diagnostics = dependencies.diagnostics || inspectRollout, fetchImpl = dependencies.fetch || globalThis.fetch;
  const checkProxy = async () => { try { const result = await control(['status'], config.env); return result?.ok === true && validProxy(config, result.status); } catch { return false; } };
  const checkDiagnostics = async () => { try { return validDiagnostics(config, await diagnostics(config.env)); } catch { return false; } };
  const checkRoute = async () => { try { return (await gateRequest(config, fetchImpl, 'route-inspection',
    { routeId: config.routeId, routeToken: config.env.TRAFFICGATE_ROUTE_TOKEN })).matches === true; } catch { return false; } };
  if (!(await checkProxy())) return failed('proxy_initial');
  if (!(await checkDiagnostics())) return failed('diagnostic_initial');
  if (!(await checkProxy())) return failed('proxy_middle');
  if (!(await checkRoute())) return failed('route_initial');
  let baseline = previous, first, last;
  try {
    const queryFor = value => `session-deadlines?${new URLSearchParams({ routeId: config.routeId,
      baselineEpoch: String(value.epoch), baselineSequence: String(value.sequence) })}`;
    first = await gateRequest(config, fetchImpl, baseline ? queryFor(baseline) : 'session-deadlines');
    if (!gateStatus(config, first)) return failed('gate_baseline');
    if (!baseline) baseline = { epoch: first.currentEpoch, sequence: first.currentSequence, capturedAt: first.observedAt };
    if (first.currentEpoch !== baseline.epoch || first.currentSequence < baseline.sequence) return failed('gate_baseline');
    last = await gateRequest(config, fetchImpl, queryFor(baseline));
    if (!gateStatus(config, last) || last.currentEpoch !== baseline.epoch || last.currentSequence < baseline.sequence ||
        Date.parse(last.observedAt) < Date.parse(first.observedAt)) return failed('gate_baseline');
  } catch { return failed('gate_baseline'); }
  if (!(await checkDiagnostics())) return failed('diagnostic_final');
  if (!(await checkRoute())) return failed('route_final');
  if (!(await checkProxy())) return failed('proxy_final');
  return { observationComplete: true, removalAuthorized: false, mode: previous ? 'recheck' : 'capture',
    proxy: { processId: config.processId, revision: config.revision },
    baseline: { ...baseline, checkedAt: last.observedAt, activeCount: last.activeCount,
      missingDeadlineCount: last.missingDeadlineCount, latestActiveUntil: last.latestActiveUntil },
    ...(previous ? {} : { baselineReceipt: receiptFor(config, baseline) }) };
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  try {
    const result = await observeLocalCutover(process.env);
    process.stdout.write(`${JSON.stringify(result, null, 2)}\n`);
    if (!result.observationComplete) process.exitCode = 1;
  } catch {
    process.stderr.write('로컬 전환 관측 설정 또는 기준 값이 올바르지 않습니다.\n');
    process.exitCode = 2;
  }
}
