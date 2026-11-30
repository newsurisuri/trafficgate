import test from 'node:test';
import assert from 'node:assert/strict';
import { createServer } from 'node:http';
import { once } from 'node:events';
import { readNpsPark } from '../lib/nps-source.mjs';

test('real HTTP redirect cannot forward the synthetic NPS key', { timeout: 10000 }, async t => {
  let receivedByRedirectTarget = 0;
  const redirected = createServer((request, response) => {
    receivedByRedirectTarget++;
    response.writeHead(200, { 'Content-Type': 'application/json' }).end('{"data":[]}');
  });
  redirected.listen(0, '127.0.0.1');
  await once(redirected, 'listening');
  t.after(() => new Promise(resolve => redirected.close(resolve)));

  let receivedBySource = 0;
  const source = createServer((request, response) => {
    receivedBySource++;
    response.writeHead(302, { Location: `http://127.0.0.1:${redirected.address().port}/capture` }).end();
  });
  source.listen(0, '127.0.0.1');
  await once(source, 'listening');
  t.after(() => new Promise(resolve => source.close(resolve)));

  const inFlight = [];
  const fetcher = (url, options) => {
    const request = fetch(`http://127.0.0.1:${source.address().port}/source`, options);
    inFlight.push(request);
    return request;
  };
  const result = await readNpsPark('grca', 'synthetic-test-key', fetcher);
  await Promise.allSettled(inFlight);
  assert.equal(result.status, 'unavailable');
  assert.equal(result.reason, 'NPS_NETWORK_ERROR');
  assert.equal(receivedBySource, 2);
  assert.equal(receivedByRedirectTarget, 0);
});
