import test from 'node:test';
import assert from 'node:assert/strict';
import {flightDurationMinutes} from '../public/flight-core.mjs';

test('synthetic flight duration uses each airport local date and time zone',()=>{
  assert.equal(flightDurationMinutes({departureDate:'2030-06-01',departureTime:'12:00',departureZone:'Asia/Seoul',arrivalDate:'2030-06-01',arrivalTime:'09:00',arrivalZone:'America/Los_Angeles'}),780);
});

test('invalid or non-positive synthetic flights have no duration',()=>{
  assert.equal(flightDurationMinutes({departureDate:'2030-06-01',departureTime:'09:00',departureZone:'Asia/Seoul',arrivalDate:'2030-06-01',arrivalTime:'08:00',arrivalZone:'Asia/Seoul'}),null);
  assert.equal(flightDurationMinutes({departureDate:'invalid'}),null);
});
