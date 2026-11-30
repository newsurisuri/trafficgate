// Shared by the server-only adapter and the operator's local verification tool.
const encoder = new TextEncoder();
const encoded = value => typeof value === 'string' ? encoder.encode(value) : value;
const toBase64url = bytes => btoa(String.fromCharCode(...new Uint8Array(bytes))).replace(/\+/g, '-').replace(/\//g, '_').replace(/=+$/, '');
const importKey = secret => crypto.subtle.importKey('raw', encoder.encode(secret), { name: 'HMAC', hash: 'SHA-256' }, false, ['sign', 'verify']);

export const validDiagnosticSecret = secret => typeof secret === 'string' && /^[A-Za-z0-9_-]{43,128}$/.test(secret);
export const validInstanceId = id => typeof id === 'string' && /^[A-Za-z0-9._-]{1,64}$/.test(id);
export const validDiagnosticNonce = nonce => typeof nonce === 'string' && /^[A-Za-z0-9_-]{43}$/.test(nonce);
export const safeDiagnosticInstanceId = (id, protectedValues) => validInstanceId(id) &&
  protectedValues.every(value => typeof value !== 'string' || value.length < 8 || !id.includes(value));

function messageFor(label, value) {
  const prefix = encoder.encode(`${label}\0`), data = encoded(value);
  const message = new Uint8Array(prefix.length + data.length);
  message.set(prefix); message.set(data, prefix.length);
  return message;
}
async function fingerprint(key, label, value) {
  return toBase64url(await crypto.subtle.sign('HMAC', key, messageFor(label, value)));
}

export async function authenticateDiagnostic(secret, authorization) {
  if (!validDiagnosticSecret(secret) || typeof authorization !== 'string' || !/^Bearer [A-Za-z0-9_-]{43,128}$/.test(authorization)) return false;
  const expectedKey = await importKey(secret), candidateKey = await importKey(authorization.slice(7));
  const challenge = encoder.encode('trafficgate-diagnostic-auth-v1');
  const signature = await crypto.subtle.sign('HMAC', expectedKey, challenge);
  return crypto.subtle.verify('HMAC', candidateKey, signature, challenge);
}

export async function diagnosticFingerprints(secret, config) {
  const key = await importKey(secret);
  return { current: await fingerprint(key, 'route', config.route),
    alternate: config.alternateRoute ? await fingerprint(key, 'route', config.alternateRoute) : null,
    sessionKey: await fingerprint(key, 'session', config.key), gateOrigin: await fingerprint(key, 'origin', config.origin) };
}

export async function diagnosticProof(secret, payload) {
  const key = await importKey(secret);
  return fingerprint(key, 'response', JSON.stringify(payload));
}

export async function verifyDiagnosticProof(secret, payload, proof) {
  if (typeof proof !== 'string' || !/^[A-Za-z0-9_-]{43}$/.test(proof)) return false;
  try {
    const bytes = Uint8Array.from(atob(proof.replace(/-/g, '+').replace(/_/g, '/') + '='), c => c.charCodeAt(0));
    if (bytes.length !== 32 || toBase64url(bytes) !== proof) return false;
    return crypto.subtle.verify('HMAC', await importKey(secret), bytes, messageFor('response', JSON.stringify(payload)));
  } catch { return false; }
}
