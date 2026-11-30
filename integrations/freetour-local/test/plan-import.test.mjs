import test from 'node:test';
import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import { MAX_PLAN_FILE_BYTES, parsePlanFile, readPlanFile } from '../public/plan-data.mjs';

const defaults = {title:'기본', expenses:[], lodgingQuotes:[], routeChecks:{}, costs:{}};
const valid = () => ({title:'합성 계획',startDate:'2030-06-01',costs:{flight:123},days:[{items:[{title:'장소',start:'09:00',end:'10:00',type:'activity'}]}]});
const parse = data => parsePlanFile(JSON.stringify(data), defaults, () => 'synthetic-id');

test('accepts current and older exports, preserving additional fields and filling missing ids', async () => {
  const example = JSON.parse(await readFile(new URL('../public/example.json', import.meta.url), 'utf8'));
  const current = {...valid(), expenses:example.expenses, lodgingQuotes:[{id:'q',hotel:'hotel',checkIn:'2030-06-01',checkOut:'2030-06-02',checkedAt:'2030-01-01',krw:100}], routeChecks:{route:{checkedAt:'2030-01-01',minutes:30}}, extra:{note:'유지'}};
  const result = parse(current);
  assert.equal(result.days[0].id, 'synthetic-id');
  assert.equal(result.days[0].items[0].id, 'synthetic-id');
  assert.deepEqual(result.expenses, current.expenses);
  assert.deepEqual(result.lodgingQuotes, current.lodgingQuotes);
  assert.deepEqual(result.extra, current.extra);
  const legacy = parse({...valid(), days:[{items:[{title:'이전 일정'}]}]});
  assert.equal(legacy.days[0].items[0].start, '');
  assert.equal(legacy.days[0].items[0].end, '');
});

test('rejects malformed date and nested structures before returning a candidate', () => {
  const cases = [
    {...valid(),startDate:'2030-02-30'}, {...valid(),costs:null}, {...valid(),days:[null]},
    {...valid(),days:[{items:null}]}, {...valid(),days:[{items:[{start:3}]}]},
    {...valid(),days:[{items:[{type:'constructor'}]}]}, {...valid(),expenses:[null]},
    {...valid(),lodgingQuotes:[{checkedAt:null}]}, {...valid(),routeChecks:{x:{checkedAt:3}}},
    {...valid(),unplacedPlaces:'wrong'}, {...valid(),days:Array.from({length:367},()=>({items:[]}))},
    {...valid(),days:[{items:Array.from({length:5001},()=>({}))}]},
  ];
  for (const data of cases) assert.throws(() => parse(data));
  let nested = {}; for (let i=0; i<13; i++) nested = {nested};
  assert.throws(() => parse({...valid(),nested}));
  assert.throws(() => parsePlanFile('{', defaults));
  assert.throws(() => parsePlanFile('{"__proto__":{}}', defaults));
});

test('checks byte size before reading a file, including the limit boundary', async () => {
  let reads = 0;
  const file = size => ({size, text:async () => { reads++; return JSON.stringify(valid()); }});
  await assert.rejects(readPlanFile(file(MAX_PLAN_FILE_BYTES + 1), defaults));
  assert.equal(reads, 0);
  assert.equal((await readPlanFile(file(MAX_PLAN_FILE_BYTES), defaults)).title, '합성 계획');
  assert.equal(reads, 1);
});
