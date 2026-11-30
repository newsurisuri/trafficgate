import test from 'node:test';
import assert from 'node:assert/strict';
import {searchCities,cityById,courseFor,coursesFor,placeObjects,estimatedLeg} from '../public/discovery-data.mjs';
test('Korean full text search finds matching country and city aliases',()=>{
  assert.equal(searchCities('일본 교토')[0].id,'일본:교토');
  assert.equal(searchCities('미국 엘에이')[0].id,'미국:로스앤젤레스');
  assert.ok(searchCities('프랑스').some(c=>c.name==='파리'));
});
test('curated course has mapped ordered places and leg estimates',()=>{
  const city=cityById('대한민국:서울'),course=courseFor(city);
  assert.deepEqual(course.places.map(p=>p.name),['경복궁','북촌한옥마을','인사동']);
  assert.ok(course.places.every(p=>Number.isFinite(p.lat)&&Number.isFinite(p.lon)));
  assert.ok(estimatedLeg(course.places[0],course.places[1]).minutes>0);
});

test('Paris includes Versailles as a separate sourced day trip',()=>{
  const paris=cityById('프랑스:파리');
  assert.ok(placeObjects(paris).some(p=>p.name==='베르사유 궁전'));
  const cityTrip=courseFor(paris),dayTrip=courseFor(paris,'versailles');
  assert.ok(!cityTrip.places.some(p=>p.name==='베르사유 궁전'));
  assert.ok(placeObjects(paris).length>=25);
  assert.equal(coursesFor(paris).length,6);
  assert.ok(coursesFor(paris).every(c=>c.places.length>=2&&c.places.every(Boolean)&&c.source?.url));
  assert.deepEqual(dayTrip.places.map(p=>p.name),['에펠탑','베르사유 궁전','베르사유 정원']);
  assert.equal(dayTrip.legNotes[0].mode,'RER C + 도보');
  assert.match(dayTrip.source.url,/chateauversailles\.fr/);
});
