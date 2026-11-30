import test from 'node:test';
import assert from 'node:assert/strict';
import {evaluateVisit,trustedSourceUrl} from '../public/visit-check.mjs';
const date='2030-04-29';
const base={reservation:true,start:'16:30',end:'17:30',visitCheck:{bookingStatus:'confirmed',bookingTime:'16:30',operatorName:"Ken's Tours",operatorZone:'America/Phoenix',checkinMinutes:'30',departureTime:'13:30',departureZone:'America/Phoenix',travelMinutes:'130',stopMinutes:'30',bufferMinutes:'0',sourceUrl:'https://lowerantelope.com/terms-of-service/',sourceCheckedAt:'2026-10-26'}};
const texts=(item)=>evaluateVisit({date,item});
test('synthetic route with optional stop misses check-in by 10 minutes',()=>{
 const result=texts(base);
 assert.ok(result.some(x=>x.level==='conflict'&&x.text.includes('10분 부족')));
});
test('dropping optional stop restores 20 minutes',()=>{
 const result=texts({...base,visitCheck:{...base.visitCheck,stopMinutes:'0'}});
 assert.ok(result.some(x=>x.level==='possible'&&x.text.includes('20분 여유')));
});
test('unknown operator time zone stays unknown rather than passing',()=>{
 const result=texts({...base,visitCheck:{...base.visitCheck,operatorZone:''}});
 assert.ok(result.some(x=>x.level==='unknown'&&x.text.includes('시간대')));
 assert.ok(!result.some(x=>x.level==='possible'&&x.text.includes('체크인')));
});
test('recommendation is advisory and distinct from availability',()=>{
 const result=texts({...base,visitCheck:{...base.visitCheck,recommendedStart:'10:00',recommendedEnd:'13:00',recommendationPurpose:'빛·사진'}});
 assert.ok(result.some(x=>x.level==='info'&&x.text.includes('추천 범위')&&x.text.includes('밖')));
});
test('opening hours use the schedule time zone before comparison',()=>{
 const item={...base,start:'14:30',end:'15:30',visitCheck:{...base.visitCheck,openTime:'15:00',closeTime:'18:00',scheduleZone:'America/Denver'}};
 const result=texts(item);
 assert.ok(result.some(x=>x.level==='conflict'&&x.text.includes('운영시간 밖')));
});
test('unsafe source URL is not presented as evidence',()=>{
 assert.equal(trustedSourceUrl('javascript:alert(1)'),'');
 assert.equal(trustedSourceUrl('http://example.com/'),'');
 assert.equal(trustedSourceUrl('https://official.example@attacker.example/'),'');
 assert.equal(trustedSourceUrl('https://user:password@example.com/'),'');
 assert.equal(trustedSourceUrl('https://example.com:8443/path'),'https://example.com:8443/path');
 const result=texts({...base,visitCheck:{...base.visitCheck,sourceUrl:'javascript:alert(1)'}});
 assert.ok(result.some(x=>x.level==='unknown'&&x.text.includes('출처')));
});
test('missing source never produces a green feasible finding',()=>{
 const result=texts({...base,visitCheck:{...base.visitCheck,sourceUrl:''}});
 assert.ok(result.some(x=>x.level==='unknown'&&x.text.includes('10분 부족')));
 assert.ok(!result.some(x=>x.level==='possible'));
});
test('confirmed booking is compared with itinerary start across time zones',()=>{
 const result=texts({...base,visitCheck:{...base.visitCheck,scheduleZone:'America/Denver'}});
 assert.ok(result.some(x=>x.level==='conflict'&&x.text.includes('60분')));
});
