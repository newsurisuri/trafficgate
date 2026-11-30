import test from 'node:test';
import assert from 'node:assert/strict';
import {routeCheckKey,selectedLodgingTotal,validLodgingQuote} from '../public/trip-research.mjs';
import {itineraryRows} from '../public/plan-data.mjs';

test('route confirmation is scoped to date and course and appears in itinerary',()=>{
  assert.notEqual(routeCheckKey('2026-10-29','프랑스:파리','city','A','B'),routeCheckKey('2026-10-30','프랑스:파리','city','A','B'));
  const rows=itineraryRows({startDate:'2026-10-29',days:[{items:[{title:'A → B',type:'transport',start:'',end:'',durationMinutes:35,note:'Google 지도 사용자 확인 예상 35분'}]}]});
  assert.equal(rows[0].duration,'0시간 35분');
});

test('only selected lodging quotes contribute to budget and invalid stays are rejected',()=>{
  const a={hotel:'호텔 A',checkIn:'2026-10-29',checkOut:'2026-10-30',krw:120000,selected:true};
  const b={hotel:'호텔 B',checkIn:'2026-10-29',checkOut:'2026-10-30',krw:150000,selected:false};
  assert.equal(selectedLodgingTotal([a,b]),120000);
  assert.equal(validLodgingQuote(a),true);
  assert.equal(validLodgingQuote({...a,checkOut:a.checkIn}),false);
});
