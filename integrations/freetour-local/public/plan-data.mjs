const newId=()=>globalThis.crypto?.randomUUID?.()||`${Date.now()}-${Math.random()}`;
const row=(title,type,note='',start='',end='',reservation=false)=>({id:newId(),title,type,note,start,end,reservation});

export const MAX_PLAN_FILE_BYTES = 2 * 1024 * 1024;
const record = value => value !== null && typeof value === 'object' && !Array.isArray(value);
const invalidPlan = () => { throw new Error('여행 계획 파일의 형식 또는 크기를 확인하세요.'); };

// Bound even unrecognized fields: older exports can contain data this version does not use.
function checkStructure(root) {
  const pending = [[root, 0]];
  let nodes = 0;
  while (pending.length) {
    const [value, depth] = pending.pop();
    if (++nodes > 30000 || depth > 12) invalidPlan();
    if (typeof value === 'string' && value.length > 20000) invalidPlan();
    if (typeof value === 'number' && !Number.isFinite(value)) invalidPlan();
    if (value && typeof value === 'object') {
      const entries = Object.entries(value);
      if (entries.length > 5000) invalidPlan();
      for (const [key, child] of entries) {
        if (key.length > 1000 || key === '__proto__' || key === 'constructor' || key === 'prototype') invalidPlan();
        pending.push([child, depth + 1]);
      }
    }
  }
}

function optionalStrings(value, fields) {
  for (const key of fields) if (value[key] != null && typeof value[key] !== 'string') invalidPlan();
}
function optionalNumbers(value, fields) {
  for (const key of fields) if (value[key] != null &&
    !((typeof value[key] === 'number' || typeof value[key] === 'string') && Number.isFinite(Number(value[key])))) invalidPlan();
}

export function parsePlanFile(text, defaults, makeId = newId) {
  let data;
  try { data = JSON.parse(text); } catch { invalidPlan(); }
  checkStructure(data);
  if (!record(data) || !record(data.costs) || !Array.isArray(data.days) || !data.days.length || data.days.length > 366) invalidPlan();
  if (typeof data.startDate !== 'string' || !/^\d{4}-\d{2}-\d{2}$/.test(data.startDate)) invalidPlan();
  const parsedDate = new Date(`${data.startDate}T00:00:00Z`);
  if (!Number.isFinite(parsedDate.getTime()) || parsedDate.toISOString().slice(0, 10) !== data.startDate || Number(data.startDate.slice(0, 4)) > 9998) invalidPlan();
  optionalStrings(data, ['title','destination','region','transport','arrivalTime','departureTime','mustSee','lodgingCandidates','selectedCityId','sampleKind']);
  optionalNumbers(data, ['travelers','tripDays']);
  optionalNumbers(data.costs, ['flight','stay','fuel','tickets','car','foodOther']);
  if (data.unplacedPlaces != null && (!Array.isArray(data.unplacedPlaces) || data.unplacedPlaces.some(value => typeof value !== 'string'))) invalidPlan();
  let itemCount = 0;
  const days = data.days.map(day => {
    if (!record(day) || !Array.isArray(day.items) || (itemCount += day.items.length) > 5000) invalidPlan();
    optionalStrings(day, ['id']);
    const items = day.items.map(item => {
      if (!record(item)) invalidPlan();
      optionalStrings(item, ['id','title','type','start','end','place','origin','destination','note','bookingUrl']);
      if (item.type != null && !['activity','transport','flight','stay','meal'].includes(item.type)) invalidPlan();
      optionalNumbers(item, ['durationMinutes','lat','lon']);
      if (item.flight != null && !record(item.flight)) invalidPlan();
      if (item.visitCheck != null && !record(item.visitCheck)) invalidPlan();
      if (item.flight) optionalStrings(item.flight, ['number','departureAirport','departureDate','departureTime','departureZone','arrivalAirport','arrivalDate','arrivalTime','arrivalZone']);
      if (item.visitCheck) optionalStrings(item.visitCheck, ['bookingStatus','bookingTime','operatorName','operatorZone','departureTime','departureZone','scheduleZone','openTime','closeTime','recommendedStart','recommendedEnd','recommendationPurpose','sourceUrl','sourceCheckedAt']);
      return {...item, id:item.id || makeId(), title:item.title || '', start:item.start || '', end:item.end || ''};
    });
    return {...day, id:day.id || makeId(), items};
  });
  if (data.expenses != null) {
    if (!Array.isArray(data.expenses)) invalidPlan();
    for (const expense of data.expenses) {
      if (!record(expense)) invalidPlan();
      optionalStrings(expense, ['id','date','category','title','currency','note']);
      optionalNumbers(expense, ['krw','foreignAmount']);
    }
  }
  if (data.lodgingQuotes != null) {
    if (!Array.isArray(data.lodgingQuotes)) invalidPlan();
    for (const quote of data.lodgingQuotes) {
      if (!record(quote) || typeof quote.checkedAt !== 'string') invalidPlan();
      optionalStrings(quote, ['id','hotel','checkIn','checkOut','sourceUrl']);
      optionalNumbers(quote, ['krw']);
    }
  }
  if (data.routeChecks != null) {
    if (!record(data.routeChecks)) invalidPlan();
    for (const check of Object.values(data.routeChecks)) {
      if (!record(check) || typeof check.checkedAt !== 'string') invalidPlan();
      optionalNumbers(check, ['minutes']);
    }
  }
  return {...defaults, ...data, title:data.title ?? defaults.title, days};
}

export async function readPlanFile(file, defaults, makeId) {
  if (!file || !Number.isSafeInteger(file.size) || file.size < 1 || file.size > MAX_PLAN_FILE_BYTES) invalidPlan();
  return parsePlanFile(await file.text(), defaults, makeId);
}

export function createDestinationPlan({destination,startDate,tripDays,arrivalTime='',departureTime='',mustSee='',lodgingCandidates=''}){
  const name=String(destination||'').trim();
  const count=Number(tripDays);
  if(!name)throw new Error('먼저 여행지를 입력하세요.');
  if(!/^\d{4}-\d{2}-\d{2}$/.test(startDate)||Number.isNaN(Date.parse(`${startDate}T00:00:00Z`)))throw new Error('현지 여행 시작 날짜를 입력하세요.');
  if(!Number.isInteger(count)||count<2||count>30)throw new Error('여행 일수는 2일부터 30일까지 입력하세요.');
  const days=Array.from({length:count},(_,index)=>{
    const items=[];
    if(index===0){
      items.push(row('여행지 도착·입국/이동','transport','항공·기차의 출발지와 도착지 현지 시각을 각각 확인하세요.',arrivalTime));
      items.push(row('첫날 식사 장소 조사','meal','도착 시각·숙소 이동을 고려해 후보를 정하세요.'));
    }else if(index===count-1){
      items.push(row('숙소 체크아웃','stay','체크아웃 마감과 짐 보관을 확인하세요.'));
      items.push(row('공항·역 이동','transport','실제 교통편·수속 여유를 확인하세요.'));
      items.push(row('귀국·다음 이동편 출발','transport','항공·기차의 출발지와 도착지 현지 시각을 각각 확인하세요.',departureTime,'',true));
    }else{
      items.push(row('관광지 후보·입장시간 조사','activity','가고 싶은 장소와 운영시간·예약 필요 여부를 확인하세요.','', '',true));
      items.push(row('관광지 간 이동 경로 조사','transport','출발지·도착지·실제 이동시간·환승을 입력하세요.'));
      items.push(row('식사 장소 조사','meal','영업시간과 앞뒤 이동시간을 확인하세요.'));
    }
    if(index<count-1)items.push(row('숙박 장소 확인','stay',lodgingCandidates.trim()?`사용자 후보: ${lodgingCandidates.trim()}`:'숙소 위치·체크인·체크아웃·추가 요금을 확인하세요.','', '',true));
    return {id:newId(),items};
  });
  return {title:`${name} ${count}일 여행 계획`,destination:name,startDate,days,tripDays:count,template:true,sample:false,recommendation:false,unplacedPlaces:mustSee.split(/[,，\n]/).map(v=>v.trim()).filter(Boolean)};
}

export function itineraryRows(state){
  return state.days.flatMap((day,index)=>{
    const date=new Date(Date.parse(`${state.startDate}T00:00:00Z`)+index*86400000).toISOString().slice(0,10);
    return day.items.map(item=>{
      let duration='';
      if(item.start&&item.end){const [h1,m1]=item.start.split(':').map(Number),[h2,m2]=item.end.split(':').map(Number);const minutes=(h2*60+m2)-(h1*60+m1);if(minutes>0)duration=`${Math.floor(minutes/60)}시간 ${minutes%60}분`}
      if(!duration&&Number(item.durationMinutes)>0)duration=`${Math.floor(item.durationMinutes/60)}시간 ${item.durationMinutes%60}분`;
      const notes=[item.note||'',item.flight?`${item.flight.departureAirport} ${item.flight.departureDate} ${item.flight.departureTime} ${item.flight.departureZone} → ${item.flight.arrivalAirport} ${item.flight.arrivalDate} ${item.flight.arrivalTime} ${item.flight.arrivalZone}`:'',item.reservation?'예약·입장 확인 필요':''].filter(Boolean).join(' / ');
      return {date,start:item.start||'',end:item.end||'',duration,title:item.title||'',note:notes};
    });
  });
}

export const expenseCategories={flight:'항공·기차',stay:'숙박',fuel:'주유·현지 교통',tickets:'관광·입장료',car:'렌터카',foodOther:'식비·기타'};
export function expenseTotals(expenses){
  const totals=Object.fromEntries(Object.keys(expenseCategories).map(key=>[key,0]));
  for(const expense of expenses||[])if(Object.hasOwn(totals,expense.category))totals[expense.category]+=Number(expense.krw)||0;
  return {categories:totals,total:Object.values(totals).reduce((a,b)=>a+b,0)};
}

function csvCell(value){
  let str=String(value??'');
  if(/^[\s]*[=+\-@]/.test(str))str=`'${str}`;
  return `"${str.replaceAll('"','""')}"`;
}
export function csvText(rows){return '\ufeff'+rows.map(row=>row.map(csvCell).join(',')).join('\r\n')+'\r\n'}
export function itineraryCsv(state){return csvText([['날짜','출발시간','도착시간','예상 소요시간','내용','비고'],...itineraryRows(state).map(r=>[r.date,r.start,r.end,r.duration,r.title,r.note])])}
export function expenseCsv(expenses){
  const rows=[['날짜','구분','항목','금액(KRW)','현지 금액','통화','비고']];
  const totals=expenseTotals(expenses);
  for(const [key,label] of Object.entries(expenseCategories)){
    for(const e of (expenses||[]).filter(e=>e.category===key))rows.push([e.date||'',label,e.title||'',Number(e.krw)||0,e.foreignAmount??'',e.currency||'',e.note||'']);
    rows.push(['',label+' 소계','',totals.categories[key],'','','']);
  }
  rows.push(['','총 합계','',totals.total,'','','']);
  return csvText(rows);
}
