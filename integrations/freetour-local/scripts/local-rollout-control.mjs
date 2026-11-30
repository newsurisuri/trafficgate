// Loopback-only operator tool. The control secret is read from the environment.
import { pathToFileURL } from 'node:url';

const identifier = /^[A-Za-z0-9._-]{1,64}$/;
const validNodeId = value => typeof value === 'string' && identifier.test(value) && value !== '.' && value !== '..';
const processPattern = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/;
const secretPattern = /^[A-Za-z0-9_-]{43,128}$/;

function readConfig(args, env) {
  const rawPort = env.TRAFFICGATE_LOCAL_PROXY_CONTROL_PORT, secret = env.TRAFFICGATE_LOCAL_PROXY_CONTROL_SECRET;
  if (typeof rawPort !== 'string' || !/^[0-9]{1,5}$/.test(rawPort) || Number(rawPort) < 1 || Number(rawPort) > 65535 ||
      typeof secret !== 'string' || !secretPattern.test(secret) || !Array.isArray(args)) throw new Error('invalid configuration');
  const [command, processId, rawRevision, ...ids] = args;
  if (command === 'status') {
    if (args.length !== 1) throw new Error('invalid configuration');
  } else if (['check', 'drain', 'enable'].includes(command)) {
    if (typeof processId !== 'string' || !processPattern.test(processId) || typeof rawRevision !== 'string' ||
        !/^(0|[1-9][0-9]{0,15})$/.test(rawRevision) || !Number.isSafeInteger(Number(rawRevision)) || !ids.length || ids.length > 16 ||
        ((command === 'drain' || command === 'enable') && ids.length !== 1) || new Set(ids).size !== ids.length ||
        ids.some(id => !validNodeId(id) || id.includes(secret))) throw new Error('invalid configuration');
  } else throw new Error('invalid configuration');
  return { command, processId, revision: command === 'status' ? null : Number(rawRevision), ids, secret, origin: `http://127.0.0.1:${Number(rawPort)}` };
}
async function readStatus(response, secret) {
  if (!response.body || !/^application\/json(?:\s*;|$)/i.test(response.headers.get('Content-Type') || '')) throw new Error('invalid response');
  const reader = response.body.getReader(), chunks = []; let length = 0;
  try {
    while (true) {
      const { value, done } = await reader.read(); if (done) break;
      length += value.length;
      if (length > 4096) { await reader.cancel(); throw new Error('invalid response'); }
      chunks.push(value);
    }
  } finally { reader.releaseLock(); }
  const bytes = new Uint8Array(length); let offset = 0;
  for (const chunk of chunks) { bytes.set(chunk, offset); offset += chunk.length; }
  const body = JSON.parse(new TextDecoder().decode(bytes));
  if (!body || typeof body !== 'object' || typeof body.processId !== 'string' || !processPattern.test(body.processId) ||
      !Number.isSafeInteger(body.revision) || body.revision < 0 ||
      !Array.isArray(body.nodes) || body.nodes.length < 1 || body.nodes.length > 16) throw new Error('invalid response');
  const seen = new Set(), ports = new Set();
  const nodes = body.nodes.map(node => {
    if (!node || !validNodeId(node.id) || node.id.includes(secret) || seen.has(node.id) ||
        !Number.isInteger(node.port) || node.port < 1 || node.port > 65535 || ports.has(node.port) ||
        typeof node.enabled !== 'boolean' || !Number.isSafeInteger(node.inFlight) || node.inFlight < 0 ||
        !Number.isSafeInteger(node.uncertain) || node.uncertain < 0) throw new Error('invalid response');
    const state = node.uncertain ? 'uncertain' : node.enabled ? 'accepting' : node.inFlight ? 'draining' : 'drained';
    if (node.state !== state) throw new Error('invalid response');
    seen.add(node.id); ports.add(node.port);
    return { id: node.id, port: node.port, enabled: node.enabled, inFlight: node.inFlight, uncertain: node.uncertain, state };
  });
  return { processId: body.processId, revision: body.revision, nodes };
}

export async function runLocalControl(args, env, fetchImpl = globalThis.fetch) {
  const { command, processId, revision, ids, secret, origin } = readConfig(args, env);
  const write = command === 'drain' || command === 'enable';
  const path = write ? `/v1/nodes/${encodeURIComponent(ids[0])}/${command}` : '/v1/status';
  let response;
  try {
    response = await fetchImpl(origin + path, { method: write ? 'POST' : 'GET', redirect: 'error', credentials: 'omit', cache: 'no-store',
      signal: AbortSignal.timeout(3000), headers: { Authorization: `Bearer ${secret}`,
        ...(write ? { 'X-TrafficGate-Proxy-Process': processId, 'X-TrafficGate-Proxy-Revision': String(revision) } : {}) } });
  } catch { return { ok: false, error: 'unavailable' }; }
  if (!response.ok || response.redirected) return { ok: false, statusCode: response.status };
  try {
    const status = await readStatus(response, secret);
    if (write && (status.processId !== processId || ![revision, revision + 1].includes(status.revision) ||
        status.nodes.find(node => node.id === ids[0])?.enabled !== (command === 'enable'))) return { ok: false, error: 'invalid_response' };
    if (command !== 'check') return { ok: true, status };
    const processMatches = status.processId === processId;
    const revisionMatches = status.revision === revision;
    const selected = ids.map(id => status.nodes.find(node => node.id === id) || { id, state: 'missing' });
    return { ok: true, processMatches, revisionMatches,
      drained: processMatches && revisionMatches && selected.every(node => node.state === 'drained'), nodes: selected };
  } catch { return { ok: false, error: 'invalid_response' }; }
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  try {
    const result = await runLocalControl(process.argv.slice(2), process.env);
    process.stdout.write(`${JSON.stringify(result, null, 2)}\n`);
    if (!result.ok || (process.argv[2] === 'check' && !result.drained)) process.exitCode = 1;
  } catch {
    process.stderr.write('로컬 프록시 제어 설정 또는 인자가 올바르지 않습니다.\n');
    process.exitCode = 2;
  }
}
