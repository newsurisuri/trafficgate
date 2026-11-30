import {localInstants, zonedParts} from './time-core.mjs';

function validMinutes(value) {
  if (value === '' || value === null || value === undefined) return null;
  const n = Number(value);
  return Number.isInteger(n) && n >= 0 && n <= 1440 ? n : null;
}
export function trustedSourceUrl(value) {
  try { const url = new URL(value); return url.protocol === 'https:' && !url.username && !url.password ? url.href : ''; }
  catch { return ''; }
}
export function evaluateVisit({date,item}) {
  if (!item?.reservation) return [];
  const c = item.visitCheck || {};
  if (!['bookingTime','operatorZone','sourceUrl','departureTime','travelMinutes','openTime','recommendedStart'].some(k => c[k])) return [{level:'unknown',text:'시간 검증 정보가 없습니다. 예약처의 시각·시간대·출처를 입력하세요.'}];
  const findings = [];
  const push = (level, text) => findings.push({level,text});
  const source = trustedSourceUrl(c.sourceUrl);
  if (!source) push('unknown','운영사 안내 출처가 없습니다. 예약·추천 시간의 근거를 확인하세요.');
  else if (!c.sourceCheckedAt) push('unknown','운영사 안내를 확인한 날짜가 없습니다. 최신 정보인지 직접 확인하세요.');
  if (!c.operatorZone) push('unknown','운영사가 예약에 쓰는 시간대가 미확인입니다.');
  if (!c.bookingTime) push('unknown','예약 시작 시각이 입력되지 않았습니다.');
  if (c.bookingStatus === 'confirmed') push('info','예약 완료로 표시했습니다. 실제 확인서의 시각·시간대를 다시 대조하세요.');

  if (c.bookingTime && c.operatorZone) {
    try {
      const bookings = localInstants(date,c.bookingTime,c.operatorZone);
      if (bookings.length !== 1) push('unknown','예약 시각이 서머타임 전환 시각과 겹치거나 존재하지 않습니다. 운영사에 확인하세요.');
      else {
        if (c.bookingStatus === 'confirmed') {
          if (!c.scheduleZone) push('unknown','일정표 시각의 시간대가 없어 확정 예약과 일치하는지 비교할 수 없습니다.');
          else {
            const scheduled = localInstants(date,item.start,c.scheduleZone);
            if (scheduled.length !== 1) push('unknown','일정표 시작 시각의 서머타임 적용을 확인해야 합니다.');
            else {
              const difference = Math.round((scheduled[0]-bookings[0])/60000);
              if (difference !== 0) push('conflict',`일정표 시작이 확정 예약 시각과 ${Math.abs(difference)}분 다릅니다. 일정표를 조정하세요.`);
            }
          }
        }
        const checkin = validMinutes(c.checkinMinutes);
        const travel = validMinutes(c.travelMinutes);
        const stop = validMinutes(c.stopMinutes) ?? 0;
        const buffer = validMinutes(c.bufferMinutes) ?? 0;
        if (!c.departureTime || !c.departureZone || checkin === null || travel === null) {
          push('unknown','출발 시각·시간대, 이동시간, 체크인 선행 시간이 모두 있어야 도착 여유를 계산할 수 있습니다.');
        } else {
          const starts = localInstants(date,c.departureTime,c.departureZone);
          if (starts.length !== 1) push('unknown','출발 시각의 서머타임 적용이 불명확합니다.');
          else {
            const arrival = starts[0] + (travel+stop)*60000;
            const deadline = bookings[0] - checkin*60000;
            const margin = Math.round((deadline-arrival)/60000)-buffer;
            const at = zonedParts(arrival,c.operatorZone);
            push(!source || !c.sourceCheckedAt ? 'unknown' : margin < 0 ? 'conflict' : 'possible',
              `사용자 입력값 기준 · 운영사 시간 ${at.time} 예상 도착. 체크인 마감까지 ${margin < 0 ? `${Math.abs(margin)}분 부족` : `${margin}분 여유`} (${buffer}분 안전 여유 반영).`);
          }
        }
      }
    } catch { push('unknown','입력한 날짜나 시간대를 해석할 수 없습니다.'); }
  }
  if (c.openTime || c.closeTime) {
    if (!c.openTime || !c.closeTime || !c.operatorZone || !c.scheduleZone) push('unknown','운영시간 또는 일정표·운영사 시간대가 불완전합니다.');
    else if (c.openTime >= c.closeTime) push('unknown','자정을 넘기는 운영시간은 아직 자동 판정하지 않습니다.');
    else {
      try {
        const starts=localInstants(date,item.start,c.scheduleZone);
        const ends=localInstants(date,item.end,c.scheduleZone);
        if(starts.length!==1||ends.length!==1) push('unknown','일정 시각의 서머타임 적용을 확인해야 합니다.');
        else {
          const start=zonedParts(starts[0],c.operatorZone), end=zonedParts(ends[0],c.operatorZone);
          if(start.date!==date||end.date!==date||start.time<c.openTime||end.time>c.closeTime) push('conflict','운영사 시간으로 바꾸면 일정이 입력한 운영시간 밖에 있습니다. 예외 운영을 확인하세요.');
          else push(!source || !c.sourceCheckedAt ? 'unknown' : 'possible','사용자 입력값 기준 · 정기 운영시간 안에 일정이 있습니다. 해당 여행 날짜의 예외 운영은 별도 확인하세요.');
        }
      } catch {push('unknown','일정표의 시간대를 해석할 수 없습니다.')}
    }
  }
  if (c.recommendedStart || c.recommendedEnd) {
    if (!c.recommendedStart || !c.recommendedEnd || !c.recommendationPurpose) push('unknown','추천 시간의 범위 또는 이유가 불완전합니다.');
    else if (!source || !c.operatorZone) push('unknown','추천 시간의 출처와 운영사 시간대를 확인해야 합니다.');
    else if (c.bookingTime) push('info',
      `예약 시각이 ${c.recommendationPurpose} 추천 범위 ${c.recommendedStart}–${c.recommendedEnd}${c.bookingTime >= c.recommendedStart && c.bookingTime <= c.recommendedEnd ? ' 안에 있습니다.' : ' 밖에 있습니다. 이동 가능성과 예약 재고를 함께 비교하세요.'}`);
  }
  return findings;
}
