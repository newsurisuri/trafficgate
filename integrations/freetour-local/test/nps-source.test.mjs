import test from 'node:test';
import assert from 'node:assert/strict';
import {readNpsPark} from '../lib/nps-source.mjs';

const jsonResponse = data => new Response(JSON.stringify(data), { headers: { 'Content-Type': 'application/json' } });

test('rejects oversized upstream bodies while streaming even without a content length', async () => {
  let cancelled = false;
  let chunks = 0;
  const fetcher = async url => url.includes('/parks?')
    ? new Response(new ReadableStream({
      pull(controller) {
        controller.enqueue(new Uint8Array(1024 * 1024 + 1));
        if (++chunks === 3) controller.close();
      },
      cancel() { cancelled = true; },
    }))
    : new Response(JSON.stringify({ data: [] }));
  const result = await readNpsPark('grca', 'synthetic-key', fetcher);
  assert.equal(result.reason, 'NPS_INVALID_RESPONSE');
  assert.equal(cancelled, true);
});

test('accepts valid JSON at the byte limit and decodes split UTF-8 characters', async () => {
  const json = JSON.stringify({ data: [{ parkCode: 'grca', fullName: '공원' }], padding: '' });
  const padding = 1024 * 1024 - new TextEncoder().encode(json).byteLength;
  const body = new TextEncoder().encode(json.replace('"padding":""', `"padding":"${'x'.repeat(padding)}"`));
  assert.equal(body.byteLength, 1024 * 1024);
  const koreanStart = body.indexOf(0xea);
  const fetcher = async url => url.includes('/parks?')
    ? new Response(new ReadableStream({
      start(controller) {
        controller.enqueue(body.slice(0, koreanStart + 1));
        controller.enqueue(body.slice(koreanStart + 1));
        controller.close();
      },
    }))
    : jsonResponse({ data: [] });
  const result = await readNpsPark('grca', 'synthetic-key', fetcher);
  assert.equal(result.status, 'available');
  assert.equal(result.name, '공원');
});

test('rejects invalid UTF-8 and invalid JSON as unavailable', async () => {
  for (const body of [new Uint8Array([0xff]), '{not-json']) {
    const fetcher = async url => url.includes('/parks?')
      ? new Response(body) : jsonResponse({ data: [] });
    assert.equal((await readNpsPark('grca', 'synthetic-key', fetcher)).reason, 'NPS_INVALID_RESPONSE');
  }
});

test('requires a key and never calls the upstream without it', async () => {
  const result = await readNpsPark('grca', '', () => { throw Error('must not fetch') });
  assert.equal(result.status, 'unavailable');
  assert.equal(result.reason, 'NPS_API_KEY_NOT_CONFIGURED');
});

test('rejects unsupported park codes before constructing a request', async () => {
  assert.equal((await readNpsPark('../secret', 'key')).status, 'unsupported');
});

test('normalizes official hours and alerts without exposing the key', async () => {
  const urls = [];
  const fetcher = async (url, options) => {
    urls.push([url, options.headers['X-Api-Key']]);
    return jsonResponse(url.includes('/parks?') ? {data: [{parkCode:'grca',fullName:'Grand Canyon National Park',url:'https://www.nps.gov/grca/index.htm',operatingHours:[{name:'South Rim',description:'Open year round',standardHours:{monday:'All Day'}}]}]} : {data:[{parkCode:'grca',title:'Road closure',category:'Park Closure',url:'https://www.nps.gov/grca/planyourvisit/index.htm'}]});
  };
  const result = await readNpsPark('grca', 'private-key', fetcher, () => new Date('2026-10-26T00:00:00Z'));
  assert.equal(result.status, 'available');
  assert.equal(result.hours[0].standardHours.monday, 'All Day');
  assert.equal(result.alerts[0].title, 'Road closure');
  assert.equal(result.checkedAt, '2026-10-26T00:00:00.000Z');
  assert.equal(JSON.stringify(result).includes('private-key'), false);
  assert.equal(urls.length, 2);
  assert.ok(urls.every(([url, key]) => !url.includes('private-key') && key === 'private-key'));
});

test('prevents upstream redirects from forwarding the API key to another host', async () => {
  const optionsSeen = [];
  const fetcher = async (url, options) => {
    optionsSeen.push(options);
    return jsonResponse(url.includes('/parks?')
      ? { data: [{ parkCode: 'grca' }] } : { data: [] });
  };
  assert.equal((await readNpsPark('grca', 'synthetic-key', fetcher)).status, 'available');
  assert.equal(optionsSeen.length, 2);
  assert.ok(optionsSeen.every(options => options.redirect === 'error'));
});

test('returns unavailable for upstream errors and malformed park records', async () => {
  assert.equal((await readNpsPark('zion','key',async()=>({ok:false}))).reason,'NPS_UPSTREAM_ERROR');
  assert.equal((await readNpsPark('zion','key',async()=>jsonResponse({data:[]}))).reason,'NPS_PARK_NOT_FOUND');
});

test('ignores malformed nested upstream records instead of failing the whole response', async () => {
  const fetcher = async url => jsonResponse(url.includes('/parks?')
    ? { data: [null, { parkCode: 'grca', operatingHours: [null, {
      name: 'Visitor center', exceptions: [null, { name: 'Holiday', startDate: '2026-12-25' }],
    }] }] }
    : { data: [null, { parkCode: 'grca', title: 'Synthetic notice' }] });
  const result = await readNpsPark('grca', 'synthetic-key', fetcher);
  assert.equal(result.status, 'available');
  assert.equal(result.hours.length, 1);
  assert.equal(result.hours[0].name, 'Visitor center');
  assert.equal(result.hours[0].exceptions.length, 1);
  assert.equal(result.hours[0].exceptions[0].name, 'Holiday');
  assert.equal(result.alerts.length, 1);
  assert.equal(result.alerts[0].title, 'Synthetic notice');
});

test('accepts only official HTTPS NPS links without credentials or nonstandard ports', async () => {
  const fallback = 'https://www.nps.gov/grca/index.htm';
  for (const candidate of [
    'https://evilnps.gov/phishing',
    'https://notnps.gov/phishing',
    'https://www.nps.gov.evil.example/phishing',
    'https://user:password@www.nps.gov/grca',
    'https://www.nps.gov:8443/grca',
    'javascript:alert(1)',
  ]) {
    const fetcher = async url => jsonResponse(url.includes('/parks?')
      ? { data: [{ parkCode: 'grca', url: candidate }] }
      : { data: [{ parkCode: 'grca', title: 'Notice', url: candidate }] });
    const result = await readNpsPark('grca', 'synthetic-key', fetcher);
    assert.equal(result.sourceUrl, fallback, candidate);
    assert.equal(result.alerts[0].url, fallback, candidate);
  }
  for (const candidate of ['https://nps.gov/grca', 'https://www.nps.gov/grca', 'https://developer.nps.gov/grca']) {
    const fetcher = async url => jsonResponse(url.includes('/parks?')
      ? { data: [{ parkCode: 'grca', url: candidate }] }
      : { data: [{ parkCode: 'grca', url: candidate }] });
    const result = await readNpsPark('grca', 'synthetic-key', fetcher);
    assert.equal(result.sourceUrl, candidate);
    assert.equal(result.alerts[0].url, candidate);
  }
});
