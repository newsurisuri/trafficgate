import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import {createDestinationPlan,itineraryRows,itineraryCsv,expenseTotals,expenseCsv} from '../public/plan-data.mjs';

test('destination plan uses selected place and duration without inventing visit times',()=>{
  const plan=createDestinationPlan({destination:'제주도',startDate:'2026-11-03',tripDays:5,arrivalTime:'14:00',departureTime:'10:00',mustSee:'성산일출봉, 협재'});
  assert.equal(plan.days.length,5);
  assert.equal(plan.days[0].items[0].start,'14:00');
  assert.equal(plan.days[4].items.at(-1).start,'10:00');
  assert.deepEqual(plan.unplacedPlaces,['성산일출봉','협재']);
  assert.equal(plan.days[1].items[0].start,'');
  assert.equal(itineraryRows(plan).at(-1).date,'2026-11-07');
});

test('synthetic example expenses reconcile to category totals',()=>{
  const example=JSON.parse(fs.readFileSync(new URL('../public/example.json',import.meta.url),'utf8'));
  const totals=expenseTotals(example.expenses);
  assert.equal(totals.total,2640000);
  assert.deepEqual(totals.categories,example.costs);
  assert.equal(example.days.length,3);
  assert.equal(example.days[0].items.filter(x=>x.flight?.number==='SAMPLE101').length,1);
  assert.match(example.note,/가상/);
});

test('CSV headers follow source workbook and text cannot start a spreadsheet formula',()=>{
  const plan=createDestinationPlan({destination:'제주',startDate:'2026-11-03',tripDays:2});
  plan.days[0].items[0].title='=HYPERLINK("bad")';
  assert.match(itineraryCsv(plan),/^\ufeff"날짜","출발시간","도착시간","예상 소요시간","내용","비고"/);
  assert.match(itineraryCsv(plan),/"'=HYPERLINK\(""bad""\)"/);
  assert.match(expenseCsv([{category:'flight',date:'2026-11-03',title:'항공권',krw:123000}]),/"항공·기차 소계","","123000"/);
});
