import test from 'node:test';
import assert from 'node:assert/strict';
import { createExitController } from '../public/trafficgate-exit.mjs';

test('ends the admission through a same-origin POST before navigating', async () => {
  const calls = [], messages = [], locations = [];
  const controller = createExitController({
    request: async (url, options) => { calls.push({ url, options }); return { status: 204 }; },
    report: message => messages.push(message),
    navigate: location => locations.push(location)
  });
  await controller.exit();
  assert.equal(calls.length, 1);
  assert.equal(calls[0].url, '/trafficgate/release');
  assert.equal(calls[0].options.method, 'POST');
  assert.equal(calls[0].options.credentials, 'same-origin');
  assert.equal(calls[0].options.redirect, 'error');
  assert.deepEqual(locations, ['/trafficgate-ended.html']);
});

test('failed or lost responses stay on the page and can be retried', async () => {
  const messages = [], locations = [];
  let attempt = 0;
  const controller = createExitController({
    request: async () => { if (++attempt === 1) throw new Error('network'); return { status: 204 }; },
    report: message => messages.push(message),
    navigate: location => locations.push(location)
  });
  await controller.exit();
  assert.equal(locations.length, 0);
  assert.match(messages.at(-1), /다시 시도/);
  await controller.exit();
  assert.equal(attempt, 2);
  assert.deepEqual(locations, ['/trafficgate-ended.html']);
});

test('does not issue duplicate releases or navigate after a rejected release', async () => {
  const locations = [];
  let resolve, calls = 0;
  const controller = createExitController({
    request: () => { calls++; return new Promise(done => { resolve = done; }); },
    report: () => {},
    navigate: location => locations.push(location)
  });
  const first = controller.exit();
  await controller.exit();
  assert.equal(calls, 1);
  resolve({ status: 503 });
  await first;
  assert.deepEqual(locations, []);
});
