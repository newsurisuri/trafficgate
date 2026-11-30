// Server-side adapter. Never expose the service credentials to the browser.
import { authenticateDiagnostic, diagnosticFingerprints, diagnosticProof, safeDiagnosticInstanceId, validDiagnosticNonce, validDiagnosticSecret, validInstanceId } from './traffic-gate-diagnostics.mjs';
const COOKIE = '__Host-freetour-gate';
const publicAssets = new Set(['/styles.css', '/day3.css', '/app.js', '/day3.mjs',
  '/hotel-recommendations.mjs', '/visit-check.mjs', '/flight-core.mjs', '/plan-data.mjs',
  '/discovery-data.mjs', '/trip-research.mjs', '/time-core.mjs', '/favicon.svg', '/example.json',
  '/trafficgate-exit.mjs', '/trafficgate-presence.mjs', '/trafficgate-ended.html', '/trafficgate-ended']);
const uuid = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;
const encoder = new TextEncoder();
const decoder = new TextDecoder();
export function isPublicAsset(path) { return publicAssets.has(path) || path.startsWith('/_next/static/'); }
const base64url = bytes => btoa(String.fromCharCode(...new Uint8Array(bytes))).replace(/\+/g, '-').replace(/\//g, '_').replace(/=+$/, '');
function decode(value) {
  if (!/^[A-Za-z0-9_-]+$/.test(value)) throw new Error('invalid encoding');
  const bytes = Uint8Array.from(atob(value.replace(/-/g, '+').replace(/_/g, '/') + '='.repeat((4 - value.length % 4) % 4)), c => c.charCodeAt(0));
  if (base64url(bytes) !== value) throw new Error('non-canonical encoding');
  return bytes;
}
function config(env) {
  const origin = new URL(env.TRAFFICGATE_GATE_ORIGIN);
  if (origin.username || origin.password || origin.pathname !== '/' || origin.search || origin.hash ||
      !(origin.protocol === 'https:' || (origin.protocol === 'http:' && env.TRAFFICGATE_ALLOW_INSECURE_LOCAL === 'true' &&
        ['localhost', '127.0.0.1', '[::1]'].includes(origin.hostname)))) throw new Error('invalid gate origin');
  const route = env.TRAFFICGATE_ROUTE_TOKEN;
  const previousRoute = env.TRAFFICGATE_PREVIOUS_ROUTE_TOKEN || '';
  const alternateRoute = env.TRAFFICGATE_ALTERNATE_ROUTE_TOKEN || previousRoute;
  const service = env.TRAFFICGATE_SERVICE_ID;
  const keyId = env.TRAFFICGATE_KEY_ID;
  const secret = env.TRAFFICGATE_SERVICE_SECRET;
  if (!/^[A-Za-z0-9._-]{1,1024}$/.test(route || '') ||
      (alternateRoute && (typeof alternateRoute !== 'string' || !/^[A-Za-z0-9._-]{1,1024}$/.test(alternateRoute))) ||
      (previousRoute && previousRoute !== alternateRoute) ||
      !/^[A-Za-z0-9._~-]{1,128}$/.test(service || '') ||
      !/^[A-Za-z0-9._~-]{1,128}$/.test(keyId || '') || !/^[A-Za-z0-9._~-]{32,256}$/.test(secret || '')) throw new Error('invalid configuration');
  const key = Uint8Array.from(atob(env.TRAFFICGATE_SESSION_KEY || ''), c => c.charCodeAt(0));
  if (key.length !== 32) throw new Error('invalid signing key');
  return { origin: origin.origin, route, alternateRoute, service, keyId, secret, key };
}
function reply(status) {
  return new Response(status === 503 ? 'Traffic Gate unavailable' : 'Access denied', { status, headers: { 'Cache-Control': 'no-store', 'Referrer-Policy': 'no-referrer' } });
}
async function signingKey(c) {
  return crypto.subtle.importKey('raw', c.key, { name: 'HMAC', hash: 'SHA-256' }, false, ['sign', 'verify']);
}
function validAdmission(data) {
  return data && typeof data.admissionId === 'string' && uuid.test(data.admissionId) &&
    typeof data.activeUntil === 'string' && Number.isFinite(Date.parse(data.activeUntil)) && Date.parse(data.activeUntil) > Date.now();
}
async function createSession(c, admission) {
  const payload = base64url(encoder.encode(JSON.stringify({ v: 1, route: c.route, ...admission })));
  const sig = await crypto.subtle.sign('HMAC', await signingKey(c), encoder.encode(payload));
  return `${payload}.${base64url(sig)}`;
}
async function readSession(request, c) {
  const matches = (request.headers.get('Cookie') || '').split(';').map(x => x.trim()).filter(x => x.startsWith(`${COOKIE}=`));
  if (matches.length !== 1) return null;
  try {
    const parts = matches[0].slice(COOKIE.length + 1).split('.');
    if (parts.length !== 2 || parts[0].length > 4096 || !(await crypto.subtle.verify('HMAC', await signingKey(c), decode(parts[1]), encoder.encode(parts[0])))) return null;
    const payload = JSON.parse(decoder.decode(decode(parts[0])));
    return payload.v === 1 && (payload.route === c.route || (c.alternateRoute && payload.route === c.alternateRoute)) && validAdmission(payload) ? payload : null;
  } catch { return null; }
}
async function gateCall(c, path, fetchImpl, body, idempotencyKey) {
  const headers = { Authorization: `Bearer ${c.secret}`, 'X-TrafficGate-Service': c.service, 'X-TrafficGate-Key-Id': c.keyId };
  if (body !== undefined) {
    headers['Content-Type'] = 'application/json';
    headers['Idempotency-Key'] = idempotencyKey;
    headers['Content-Length'] = String(encoder.encode(body).length);
  }
  try {
    const response = await fetchImpl(`${c.origin}/api/v1/gates/${c.route}/target/${path}`, {
      method: 'POST', headers, ...(body !== undefined ? { body } : {}), redirect: 'manual', signal: AbortSignal.timeout(3000)
    });
    if (!response.ok) return { status: response.status === 403 ? 403 : 503 };
    const json = await response.json();
    return json.success === true ? { status: 200, data: json.data } : { status: 503 };
  } catch { return { status: 503 }; }
}
function cookie(value, maxAge) {
  return `${COOKIE}=${value}; Path=/; Secure; HttpOnly; SameSite=Lax; Max-Age=${maxAge}`;
}

export async function handleTrafficGate(request, env, fetchImpl = globalThis.fetch) {
  const url = new URL(request.url);
  const path = url.pathname;
  if (path.includes('%') || path.includes('\\') || path.includes('//')) return reply(400);
  if (isPublicAsset(path)) return null;
  if (path === '/trafficgate/internal/diagnostics') {
    const secret = env.TRAFFICGATE_DIAGNOSTIC_SECRET;
    if (!secret) return reply(404);
    if (!validDiagnosticSecret(secret)) return reply(503);
    if (request.method !== 'GET') return reply(405);
    if (url.search) return reply(400);
    if (!(url.protocol === 'https:' || (url.protocol === 'http:' && env.TRAFFICGATE_ALLOW_INSECURE_LOCAL === 'true' &&
        ['localhost', '127.0.0.1', '[::1]'].includes(url.hostname)))) return reply(403);
    try {
      if (!(await authenticateDiagnostic(secret, request.headers.get('Authorization')))) return reply(401);
      const nonce = request.headers.get('X-TrafficGate-Diagnostic-Nonce');
      if (!validDiagnosticNonce(nonce)) return reply(400);
      if (!validInstanceId(env.TRAFFICGATE_INSTANCE_ID)) return reply(503);
      const current = config(env);
      if (secret === current.secret || secret === base64url(current.key)) return reply(503);
      if (!safeDiagnosticInstanceId(env.TRAFFICGATE_INSTANCE_ID, [secret, current.secret, base64url(current.key), current.route, current.alternateRoute])) return reply(503);
      const fingerprints = await diagnosticFingerprints(secret, current);
      const payload = { version: 1, nonce, instanceId: env.TRAFFICGATE_INSTANCE_ID, ...fingerprints };
      return Response.json({ ...payload, proof: await diagnosticProof(secret, payload) },
        { headers: { 'Cache-Control': 'no-store', 'Referrer-Policy': 'no-referrer', 'Vary': 'Authorization, X-TrafficGate-Diagnostic-Nonce' } });
    } catch { return reply(503); }
  }
  let c;
  try { c = config(env); } catch { return reply(503); }
  if (path === '/trafficgate/landing') {
    if (request.method !== 'GET') return reply(405);
    const codes = url.searchParams.getAll('code');
    if (codes.length !== 1 || !/^[A-Za-z0-9_-]{43}$/.test(codes[0])) return reply(400);
    const digest = await crypto.subtle.digest('SHA-256', encoder.encode(codes[0]));
    const idempotency = 'exchange-' + Array.from(new Uint8Array(digest), b => b.toString(16).padStart(2, '0')).join('');
    const result = await gateCall(c, 'codes/exchange', fetchImpl, JSON.stringify({ code: codes[0] }), idempotency);
    if (result.status !== 200) return reply(result.status);
    if (!validAdmission(result.data)) return reply(503);
    const maxAge = Math.floor((Date.parse(result.data.activeUntil) - Date.now()) / 1000);
    if (maxAge <= 0) return reply(403);
    const session = await createSession(c, { admissionId: result.data.admissionId, activeUntil: result.data.activeUntil });
    return new Response(null, { status: 303, headers: { Location: '/planner.html', 'Set-Cookie': cookie(session, maxAge),
      'Cache-Control': 'no-store', 'Referrer-Policy': 'no-referrer' } });
  }
  if ((path === '/trafficgate/release' || path === '/trafficgate/presence') &&
      (request.method !== 'POST' || request.headers.get('Origin') !== url.origin)) return reply(403);
  const session = await readSession(request, c);
  if (!session) return reply(401);
  let verification;
  if (session.route !== c.route || (path !== '/trafficgate/presence' && path !== '/trafficgate/release')) {
    verification = await gateCall(c, `admissions/${session.admissionId}/verify`, fetchImpl);
    if (verification.status !== 200) return reply(verification.status);
    if (!validAdmission(verification.data) || verification.data.admissionId !== session.admissionId ||
        Date.parse(verification.data.activeUntil) !== Date.parse(session.activeUntil)) return reply(503);
  }
  if (path === '/trafficgate/presence') {
    if (env.TRAFFICGATE_PRESENCE_ENABLED !== 'true') return new Response(null, { status: 204, headers: { 'Cache-Control': 'no-store' } });
    const result = await gateCall(c, `admissions/${session.admissionId}/presence-credential`, fetchImpl);
    if (result.status !== 200) return reply(result.status);
    const credential = result.data?.credential, expiresAt = Date.parse(result.data?.expiresAt);
    if (typeof credential !== 'string' || credential.length > 4096 || !/^[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+$/.test(credential) ||
        !Number.isFinite(expiresAt) || expiresAt <= Date.now() || expiresAt > Date.parse(session.activeUntil)) return reply(503);
    const socketOrigin = c.origin.replace(/^http/, 'ws');
    return Response.json({ credential, expiresAt: result.data.expiresAt,
      socketUrl: `${socketOrigin}/api/v1/gates/${c.route}/presence` },
      { headers: { 'Cache-Control': 'no-store', 'Referrer-Policy': 'no-referrer' } });
  }
  if (path === '/trafficgate/release') {
    const result = await gateCall(c, `admissions/${session.admissionId}/release`, fetchImpl);
    if (result.status !== 200) return reply(result.status);
    return new Response(null, { status: 204, headers: { 'Set-Cookie': cookie('', 0), 'Cache-Control': 'no-store' } });
  }
  return null;
}
