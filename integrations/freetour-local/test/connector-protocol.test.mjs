import test from 'node:test';
import assert from 'node:assert/strict';
import {
  driverMessageSchema, grantSchema, invocationSchema, sessionOptionsSchema
} from '../scripts/connector-preview/protocol.mjs';

test('connector invocation accepts argument objects and rejects unapproved envelope fields', () => {
  const invocation = { connectorId: 'sample-connector', actionName: 'read', arguments: { filter: 'example', limit: 2 } };
  assert.deepEqual(invocationSchema.parse(invocation), invocation);
  assert.equal(invocationSchema.safeParse({ ...invocation, accountId: 'unexpected' }).success, false);
  assert.equal(invocationSchema.safeParse({ ...invocation, connectorId: 'invalid/name' }).success, false);
  assert.equal(invocationSchema.safeParse({ ...invocation, arguments: [] }).success, false);
});

test('connector grants require read-only access and session limits remain bounded', () => {
  assert.equal(grantSchema.safeParse({ connectorId: 'sample', actionName: 'read', readOnly: true }).success, true);
  assert.equal(grantSchema.safeParse({ connectorId: 'sample', actionName: 'read', readOnly: false }).success, false);
  assert.deepEqual(sessionOptionsSchema.parse({}), { timeoutMs: 120000, maxConcurrent: 64 });
  assert.equal(sessionOptionsSchema.safeParse({ timeoutMs: 2 ** 31 }).success, false);
  assert.equal(sessionOptionsSchema.safeParse({ maxConcurrent: 0 }).success, false);
});

test('driver protocol accepts valid responses and rejects extra fields', () => {
  const message = { jsonrpc: '2.0', id: 'a64f9330-14de-483d-935a-ed976bc6ee21', result: { ok: true } };
  assert.deepEqual(driverMessageSchema.parse(message), message);
  assert.equal(driverMessageSchema.safeParse({ ...message, extra: true }).success, false);
  assert.equal(driverMessageSchema.safeParse({ jsonrpc: '2.0', method: 'stop' }).success, true);
  assert.equal(driverMessageSchema.safeParse({ ...message, id: 'invalid' }).success, false);
});
