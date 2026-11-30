import test from 'node:test';
import assert from 'node:assert/strict';
import {calculateScenario,localInstants,latestDeparture,zonedParts} from '../public/time-core.mjs';

test('2030-04-29 Navajo time is one hour ahead of Ken Tours Arizona time',()=>{
  const navajo=localInstants('2030-04-29','13:30','America/Denver');
  assert.equal(navajo.length,1);
  assert.deepEqual(zonedParts(navajo[0],'America/Phoenix'),{date:'2030-04-29',time:'12:30'});
});
test('the same written departure time changes check-in margin by one hour',()=>{
  const input={date:'2030-04-29',departureTime:'13:30',driveMinutes:130,stopMinutes:30,deadlineTime:'16:00',deadlineZone:'America/Phoenix',bufferMinutes:0};
  const arizona=calculateScenario({...input,departureZone:'America/Phoenix'});
  const navajo=calculateScenario({...input,departureZone:'America/Denver'});
  assert.deepEqual([arizona.status,arizona.arrival.time,arizona.margin],['conflict','16:10',-10]);
  assert.deepEqual([navajo.status,navajo.arrival.time,navajo.margin],['possible','15:10',50]);
});
test('skipping the optional stop restores check-in margin on Arizona time',()=>{
  const result=calculateScenario({date:'2030-04-29',departureTime:'13:30',departureZone:'America/Phoenix',driveMinutes:130,stopMinutes:0,deadlineTime:'16:00',deadlineZone:'America/Phoenix'});
  assert.equal(result.margin,20);
});
test('photo-time example requires an earlier departure',()=>{
  const departure=latestDeparture({date:'2030-04-29',bookingTime:'11:30',checkinMinutes:30,departureZone:'America/Phoenix',deadlineZone:'America/Phoenix',driveMinutes:130,stopMinutes:30});
  assert.deepEqual(departure,{date:'2030-04-29',time:'08:20'});
});
test('spring skipped local hour is not treated as a valid booking time',()=>{
  assert.equal(localInstants('2023-03-12','02:30','America/Denver').length,0);
});
