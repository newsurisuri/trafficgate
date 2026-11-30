const formatterCache = new Map();
function formatter(zone) {
  if (!formatterCache.has(zone)) formatterCache.set(zone, new Intl.DateTimeFormat('en-GB', {
    timeZone: zone, year: 'numeric', month: '2-digit', day: '2-digit',
    hour: '2-digit', minute: '2-digit', hourCycle: 'h23'
  }));
  return formatterCache.get(zone);
}
export function zonedParts(instant, zone) {
  const parts = Object.fromEntries(formatter(zone).formatToParts(new Date(instant)).map(p => [p.type, p.value]));
  return {date: `${parts.year}-${parts.month}-${parts.day}`, time: `${parts.hour}:${parts.minute}`};
}
export function localInstants(date, time, zone) {
  if (!/^\d{4}-\d{2}-\d{2}$/.test(date) || !/^\d{2}:\d{2}$/.test(time)) throw new Error('날짜나 시간 형식이 올바르지 않습니다.');
  const localUTC = Date.parse(`${date}T${time}:00Z`);
  if (!Number.isFinite(localUTC)) throw new Error('날짜나 시간 형식이 올바르지 않습니다.');
  const matches = [];
  for (let offset = -12 * 60; offset <= 14 * 60; offset += 15) {
    const candidate = localUTC - offset * 60000;
    const parts = zonedParts(candidate, zone);
    if (parts.date === date && parts.time === time) matches.push(candidate);
  }
  return [...new Set(matches)].sort((a,b) => a-b);
}
export function minutesBetween(a,b) {return Math.round((b-a)/60000)}
export function calculateScenario({date,departureTime,departureZone,driveMinutes,stopMinutes,deadlineTime,deadlineZone,bufferMinutes=0}) {
  const departures = localInstants(date,departureTime,departureZone);
  const deadlines = localInstants(date,deadlineTime,deadlineZone);
  if (departures.length !== 1 || deadlines.length !== 1) return {status:'unknown', reason: departures.length === 0 || deadlines.length === 0 ? '서머타임 전환으로 존재하지 않는 현지 시각입니다.' : '서머타임 전환으로 두 번 나타나는 현지 시각입니다.'};
  const arrival = departures[0] + (driveMinutes+stopMinutes)*60000;
  const margin = minutesBetween(arrival,deadlines[0])-bufferMinutes;
  return {status: margin < 0 ? 'conflict' : 'possible', arrival: zonedParts(arrival,deadlineZone), margin, deadline: zonedParts(deadlines[0],deadlineZone)};
}
export function latestDeparture({date,bookingTime,checkinMinutes,departureZone,deadlineZone,driveMinutes,stopMinutes,bufferMinutes=0}) {
  const bookings=localInstants(date,bookingTime,deadlineZone);
  if(bookings.length!==1)return null;
  const instant=bookings[0]-(checkinMinutes+driveMinutes+stopMinutes+bufferMinutes)*60000;
  return zonedParts(instant,departureZone);
}
