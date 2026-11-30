// Loopback-only rollout experiment, not a production reverse proxy.
import http from 'node:http';
import { randomUUID, timingSafeEqual } from 'node:crypto';
import { pathToFileURL } from 'node:url';

const identifier = /^[A-Za-z0-9._-]{1,64}$/;
const validNodeId = value => typeof value === 'string' && identifier.test(value) && value !== '.' && value !== '..';
const secretPattern = /^[A-Za-z0-9_-]{43,128}$/;
const portValid = (port, ephemeral = false) => Number.isInteger(port) && port >= (ephemeral ? 0 : 1) && port <= 65535;
const hopHeaders = new Set(['connection', 'keep-alive', 'proxy-authenticate', 'proxy-authorization', 'te', 'trailer', 'transfer-encoding', 'upgrade']);

function headersWithoutHop(headers) {
  const connection = typeof headers.connection === 'string' ? headers.connection.split(',').map(value => value.trim().toLowerCase()) : [];
  const removed = new Set([...hopHeaders, ...connection]);
  return Object.fromEntries(Object.entries(headers).filter(([name]) => !removed.has(name.toLowerCase()) &&
    name.toLowerCase() !== 'forwarded' && !name.toLowerCase().startsWith('x-forwarded-')));
}
function authorized(header, secret) {
  if (typeof header !== 'string' || !/^Bearer [A-Za-z0-9_-]{43,128}$/.test(header)) return false;
  const candidate = Buffer.from(header.slice(7)), expected = Buffer.from(secret);
  return candidate.length === expected.length && timingSafeEqual(candidate, expected);
}
function localRequest(req, port) {
  return req.socket.remoteAddress === '127.0.0.1' && req.headers.host === `127.0.0.1:${port}`;
}
function reply(res, code, data) {
  res.writeHead(code, { 'Content-Type': 'application/json', 'Cache-Control': 'no-store', 'Referrer-Policy': 'no-referrer' });
  res.end(JSON.stringify(data));
}
function validate(config) {
  if (!config || !portValid(config.trafficPort, true) || !portValid(config.controlPort, true) ||
      (config.trafficPort !== 0 && config.trafficPort === config.controlPort) ||
      typeof config.secret !== 'string' || !secretPattern.test(config.secret) ||
      !Array.isArray(config.nodes) || config.nodes.length < 1 || config.nodes.length > 16) throw new Error('invalid configuration');
  const ids = new Set(), ports = new Set();
  const nodes = config.nodes.map(value => {
    if (!value || Object.keys(value).sort().join(',') !== 'enabled,id,port' || !validNodeId(value.id) ||
        value.id.includes(config.secret) || !portValid(value.port) || typeof value.enabled !== 'boolean' || ids.has(value.id) || ports.has(value.port) ||
        value.port === config.trafficPort || value.port === config.controlPort) throw new Error('invalid configuration');
    ids.add(value.id); ports.add(value.port);
    return { id: value.id, port: value.port, enabled: value.enabled, inFlight: 0, uncertain: 0 };
  });
  if (!nodes.some(node => node.enabled)) throw new Error('invalid configuration');
  return nodes;
}

export function createLocalRolloutProxy(config, { audit = () => {} } = {}) {
  const nodes = validate(config), processId = randomUUID();
  const controlSecret = config.secret, trafficPort = config.trafficPort, controlPort = config.controlPort;
  let next = 0, revision = 0;
  const status = () => ({ processId, revision, nodes: nodes.map(node => ({ id: node.id, port: node.port, enabled: node.enabled,
    inFlight: node.inFlight, uncertain: node.uncertain,
    state: node.uncertain ? 'uncertain' : node.enabled ? 'accepting' : node.inFlight ? 'draining' : 'drained' })) });

  const traffic = http.createServer((req, res) => {
    if (!localRequest(req, traffic.address().port) || !req.url?.startsWith('/') || req.url.startsWith('//') || req.url.includes('\\')) {
      req.resume(); reply(res, 400, { error: 'invalid request' }); return;
    }
    const active = nodes.filter(node => node.enabled);
    if (!active.length) { req.resume(); reply(res, 503, { error: 'unavailable' }); return; }
    const node = active[next % active.length]; next = (next + 1) % nodes.length; node.inFlight++;
    let settled = false, requestFinished = false, responseFinished = false;
    const finish = uncertain => {
      if (settled) return;
      settled = true; node.inFlight--;
      if (uncertain) node.uncertain = Math.min(Number.MAX_SAFE_INTEGER, node.uncertain + 1);
    };
    const headers = headersWithoutHop(req.headers); headers.host = req.headers.host;
    let upstream;
    try { upstream = http.request({ hostname: '127.0.0.1', port: node.port, method: req.method, path: req.url, headers }, incoming => {
      incoming.on('end', () => { responseFinished = true; });
      incoming.on('aborted', () => { res.destroy(); finish(true); });
      incoming.on('error', () => { res.destroy(); finish(true); });
      res.writeHead(incoming.statusCode || 502, headersWithoutHop(incoming.headers));
      incoming.pipe(res);
    }); } catch { req.resume(); finish(true); reply(res, 502, { error: 'unavailable' }); return; }
    upstream.on('finish', () => { requestFinished = true; });
    upstream.on('error', () => {
      if (!res.destroyed) { if (!res.headersSent) res.writeHead(502, { 'Cache-Control': 'no-store' }); res.end(); }
      finish(true);
    });
    req.on('aborted', () => { upstream.destroy(); res.destroy(); finish(true); });
    res.on('finish', () => finish(!requestFinished || !responseFinished));
    res.on('close', () => {
      if (!settled) { const uncertain = !requestFinished || !responseFinished; if (uncertain) upstream.destroy(); finish(uncertain); }
    });
    req.pipe(upstream);
  });
  const rejectUpgrade = (_req, socket) => { socket.end('HTTP/1.1 426 Upgrade Required\r\nConnection: close\r\nContent-Length: 0\r\n\r\n'); };
  traffic.on('upgrade', rejectUpgrade);
  traffic.on('connect', rejectUpgrade);

  const control = http.createServer((req, res) => {
    if (!localRequest(req, control.address().port) || Object.hasOwn(req.headers, 'forwarded') || Object.keys(req.headers).some(key => key.startsWith('x-forwarded-'))) {
      req.resume(); reply(res, 403, { error: 'forbidden' }); return;
    }
    if (req.headersDistinct.authorization?.length !== 1 || !authorized(req.headers.authorization, controlSecret)) {
      req.resume(); reply(res, 401, { error: 'unauthorized' }); return;
    }
    if (Object.hasOwn(req.headers, 'origin') && req.headers.origin !== `http://127.0.0.1:${control.address().port}`) { req.resume(); reply(res, 403, { error: 'forbidden' }); return; }
    if (req.headers['transfer-encoding'] || (req.headers['content-length'] && req.headers['content-length'] !== '0')) {
      req.resume(); reply(res, 413, { error: 'body not accepted' }); return;
    }
    if (req.method === 'GET' && req.url === '/v1/status') { reply(res, 200, status()); return; }
    const match = req.method === 'POST' && /^\/v1\/nodes\/([A-Za-z0-9._-]{1,64})\/(drain|enable)$/.exec(req.url || '');
    if (!match) { reply(res, 404, { error: 'not found' }); return; }
    if (req.headersDistinct['x-trafficgate-proxy-process']?.length !== 1 || req.headers['x-trafficgate-proxy-process'] !== processId) {
      reply(res, 409, { error: 'process changed' }); return;
    }
    if (req.headersDistinct['x-trafficgate-proxy-revision']?.length !== 1 || req.headers['x-trafficgate-proxy-revision'] !== String(revision)) {
      reply(res, 409, { error: 'routing changed' }); return;
    }
    const node = nodes.find(item => item.id === match[1]);
    if (!node) { reply(res, 404, { error: 'not found' }); return; }
    if (match[2] === 'drain' && node.enabled && nodes.filter(item => item.enabled).length === 1) {
      reply(res, 409, { error: 'last enabled node' }); return;
    }
    const enabled = match[2] === 'enable';
    if (node.enabled !== enabled) {
      if (revision >= Number.MAX_SAFE_INTEGER) { reply(res, 503, { error: 'revision exhausted' }); return; }
      node.enabled = enabled; revision++;
      try { audit({ event: 'node_route_changed', action: match[2], nodeId: node.id, processId, revision }); } catch { /* audit destination is best effort */ }
    }
    reply(res, 200, status());
  });
  control.on('upgrade', rejectUpgrade);
  control.on('connect', rejectUpgrade);
  const listen = (server, port) => new Promise((resolve, reject) => {
    server.once('error', reject); server.listen(port, '127.0.0.1', () => { server.removeListener('error', reject); resolve(); });
  });
  const close = server => new Promise(resolve => {
    if (!server.listening) { resolve(); return; }
    server.close(() => resolve()); server.closeAllConnections();
  });
  return {
    get trafficPort() { return traffic.address()?.port; }, get controlPort() { return control.address()?.port; }, processId,
    async start() { await listen(traffic, trafficPort); try { await listen(control, controlPort); } catch (error) { await close(traffic); throw error; } },
    async close() { await Promise.all([close(traffic), close(control)]); }
  };
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  try {
    const trafficPort = Number(process.env.TRAFFICGATE_LOCAL_PROXY_PORT), controlPort = Number(process.env.TRAFFICGATE_LOCAL_PROXY_CONTROL_PORT);
    if (!portValid(trafficPort) || !portValid(controlPort)) throw new Error('invalid configuration');
    const proxy = createLocalRolloutProxy({ trafficPort, controlPort, secret: process.env.TRAFFICGATE_LOCAL_PROXY_CONTROL_SECRET,
      nodes: JSON.parse(process.env.TRAFFICGATE_LOCAL_PROXY_NODES || '') },
    { audit: event => process.stderr.write(`${JSON.stringify(event)}\n`) });
    await proxy.start();
    process.stdout.write(`${JSON.stringify({ processId: proxy.processId, trafficPort: proxy.trafficPort, controlPort: proxy.controlPort })}\n`);
    for (const signal of ['SIGINT', 'SIGTERM']) process.once(signal, async () => { await proxy.close(); process.exitCode = 0; });
  } catch { process.stderr.write('로컬 프록시 설정 또는 시작에 실패했습니다.\n'); process.exitCode = 2; }
}
