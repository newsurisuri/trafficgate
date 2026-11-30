// Curated starter catalog. Coordinates locate places; hours and ticket inventory are not verified.
export const destinations = [
  {country:'대한민국',aliases:'한국 코리아',cities:[
    {name:'서울',aliases:'서울특별시',lat:37.5665,lon:126.9780,places:[['경복궁',37.5796,126.9770,'궁궐·역사'],['북촌한옥마을',37.5826,126.9830,'동네 산책'],['인사동',37.5740,126.9856,'문화 거리'],['남산서울타워',37.5512,126.9882,'전망']]},
    {name:'부산',aliases:'부산광역시',lat:35.1796,lon:129.0756,places:[['해운대해수욕장',35.1587,129.1604,'해변'],['감천문화마을',35.0974,129.0106,'마을 산책'],['광안리해수욕장',35.1532,129.1187,'해변'],['자갈치시장',35.0967,129.0306,'시장']]},
    {name:'제주',aliases:'제주시 제주도',lat:33.4996,lon:126.5312,places:[['한라산국립공원',33.3617,126.5292,'자연'],['성산일출봉',33.4581,126.9426,'자연'],['협재해수욕장',33.3933,126.2398,'해변'],['동문재래시장',33.5124,126.5280,'시장']]}
  ]},
  {country:'일본',aliases:'재팬',cities:[
    {name:'도쿄',aliases:'동경 토쿄',lat:35.6762,lon:139.6503,places:[['센소지',35.7148,139.7967,'사찰'],['도쿄 스카이트리',35.7101,139.8107,'전망'],['메이지 신궁',35.6764,139.6993,'신사'],['시부야 스크램블 교차로',35.6595,139.7005,'도심']]},
    {name:'교토',aliases:'쿄토',lat:35.0116,lon:135.7681,places:[['기요미즈데라',34.9949,135.7850,'사찰'],['기온',35.0030,135.7786,'거리'],['후시미이나리 신사',34.9671,135.7727,'신사'],['아라시야마 대나무숲',35.0169,135.6713,'자연']]},
    {name:'오사카',aliases:'오오사카',lat:34.6937,lon:135.5023,places:[['오사카성',34.6873,135.5262,'성'],['도톤보리',34.6687,135.5019,'거리'],['우메다 스카이 빌딩',34.7053,135.4901,'전망'],['시텐노지',34.6532,135.5166,'사찰']]}
  ]},
  {country:'미국',aliases:'미합중국 아메리카 USA United States',cities:[
    {name:'로스앤젤레스',aliases:'LA 엘에이 로스엔젤레스',lat:34.0522,lon:-118.2437,places:[['그리피스 천문대',34.1184,-118.3004,'전망'],['게티 센터',34.0775,-118.4740,'미술관'],['산타모니카 피어',34.0094,-118.4973,'해변'],['할리우드 사인 전망 지역',34.1341,-118.3215,'전망']]},
    {name:'뉴욕',aliases:'뉴욕시 NYC',lat:40.7128,lon:-74.0060,places:[['센트럴 파크',40.7829,-73.9654,'공원'],['메트로폴리탄 미술관',40.7794,-73.9632,'미술관'],['타임스 스퀘어',40.7580,-73.9855,'도심'],['자유의 여신상',40.6892,-74.0445,'랜드마크']]},
    {name:'샌프란시스코',aliases:'SF 샌프란',lat:37.7749,lon:-122.4194,places:[['금문교',37.8199,-122.4783,'랜드마크'],['피셔맨스 워프',37.8080,-122.4177,'항구'],['롬바드 스트리트',37.8021,-122.4187,'거리'],['알카트라즈섬',37.8267,-122.4230,'역사']]}
  ]},
  {country:'프랑스',aliases:'France',cities:[{name:'파리',aliases:'Paris',lat:48.8566,lon:2.3522,places:[['에펠탑',48.8584,2.2945,'랜드마크'],['루브르 박물관',48.8606,2.3376,'박물관'],['노트르담 대성당',48.8530,2.3499,'성당'],['몽마르트르',48.8867,2.3406,'동네 산책'],['베르사유 궁전',48.8049,2.1204,'궁전·근교'],['베르사유 정원',48.8095,2.1138,'정원·근교'],
      ['튈르리 정원',48.8635,2.3270,'정원'],['콩코르드 광장',48.8656,2.3212,'광장'],['오르세 미술관',48.8599,2.3266,'미술관'],['오랑주리 미술관',48.8638,2.3226,'미술관'],['생트샤펠',48.8554,2.3450,'성당'],['콩시에르주리',48.8556,2.3457,'역사'],['개선문',48.8738,2.2950,'랜드마크'],['샹젤리제 거리',48.8698,2.3078,'거리'],['사크레쾨르 대성당',48.8867,2.3431,'성당'],['오페라 가르니에',48.8719,2.3316,'공연장'],['그랑팔레',48.8661,2.3124,'전시관'],['뤽상부르 공원',48.8462,2.3372,'공원'],['팡테옹',48.8462,2.3460,'역사'],['보주 광장',48.8556,2.3655,'광장'],['카르나발레 박물관',48.8576,2.3624,'박물관'],['알렉상드르 3세 다리',48.8637,2.3136,'랜드마크'],['앵발리드',48.8566,2.3126,'역사'],['페르 라셰즈 묘지',48.8614,2.3933,'역사'],['테르트르 광장',48.8864,2.3407,'광장'],['물랭 루주',48.8841,2.3322,'공연장']]}]},
  {country:'이탈리아',aliases:'Italy',cities:[{name:'로마',aliases:'Roma Rome',lat:41.9028,lon:12.4964,places:[['콜로세움',41.8902,12.4922,'역사'],['포로 로마노',41.8925,12.4853,'역사'],['트레비 분수',41.9009,12.4833,'랜드마크'],['판테온',41.8986,12.4769,'역사']]},{name:'피렌체',aliases:'플로렌스 Florence',lat:43.7696,lon:11.2558,places:[['산타 마리아 델 피오레 대성당',43.7731,11.2560,'성당'],['우피치 미술관',43.7687,11.2550,'미술관'],['베키오 다리',43.7680,11.2531,'랜드마크'],['미켈란젤로 광장',43.7629,11.2650,'전망']]}]},
  {country:'스페인',aliases:'Spain',cities:[{name:'바르셀로나',aliases:'Barcelona',lat:41.3874,lon:2.1686,places:[['사그라다 파밀리아',41.4036,2.1744,'성당'],['구엘 공원',41.4145,2.1527,'공원'],['카사 바트요',41.3916,2.1649,'건축'],['고딕 지구',41.3839,2.1763,'동네 산책']]}]},
  {country:'영국',aliases:'잉글랜드 United Kingdom UK',cities:[{name:'런던',aliases:'London',lat:51.5072,lon:-0.1276,places:[['대영박물관',51.5194,-0.1270,'박물관'],['버킹엄 궁전',51.5014,-0.1419,'궁전'],['런던 타워',51.5081,-0.0759,'역사'],['타워 브리지',51.5055,-0.0754,'랜드마크']]}]},
  {country:'태국',aliases:'Thailand',cities:[{name:'방콕',aliases:'Bangkok',lat:13.7563,lon:100.5018,places:[['왕궁',13.7500,100.4913,'궁전'],['왓 포',13.7465,100.4927,'사찰'],['왓 아룬',13.7437,100.4889,'사찰'],['짜뚜짝 시장',13.7999,100.5500,'시장']]}]},
  {country:'베트남',aliases:'Vietnam',cities:[{name:'하노이',aliases:'Hanoi',lat:21.0278,lon:105.8342,places:[['호안끼엠 호수',21.0287,105.8521,'호수'],['문묘',21.0293,105.8359,'역사'],['하노이 구시가지',21.0340,105.8510,'동네 산책'],['호찌민 묘소',21.0367,105.8347,'역사']]},{name:'다낭',aliases:'Danang Da Nang',lat:16.0544,lon:108.2022,places:[['미케 해변',16.0619,108.2468,'해변'],['한 시장',16.0686,108.2227,'시장'],['오행산',15.9965,108.2630,'자연'],['용다리',16.0610,108.2275,'랜드마크']]}]},
  {country:'싱가포르',aliases:'Singapore',cities:[{name:'싱가포르',aliases:'Singapore City',lat:1.3521,lon:103.8198,places:[['가든스 바이 더 베이',1.2816,103.8636,'정원'],['마리나 베이 샌즈',1.2834,103.8607,'랜드마크'],['머라이언 공원',1.2868,103.8545,'공원'],['차이나타운',1.2838,103.8443,'동네 산책']]}]},
  {country:'호주',aliases:'오스트레일리아 Australia',cities:[{name:'시드니',aliases:'Sydney',lat:-33.8688,lon:151.2093,places:[['시드니 오페라 하우스',-33.8568,151.2153,'랜드마크'],['하버 브리지',-33.8523,151.2108,'랜드마크'],['왕립 식물원',-33.8642,151.2166,'정원'],['본다이 비치',-33.8915,151.2767,'해변']]}]},
  {country:'대만',aliases:'타이완 Taiwan',cities:[{name:'타이베이',aliases:'Taipei',lat:25.0330,lon:121.5654,places:[['타이베이 101',25.0339,121.5645,'전망'],['국립고궁박물원',25.1024,121.5485,'박물관'],['용산사',25.0372,121.4999,'사찰'],['스린 야시장',25.0880,121.5245,'시장']]}]}
];
export const allCities=destinations.flatMap(d=>d.cities.map(city=>({...city,country:d.country,countryAliases:d.aliases,id:`${d.country}:${city.name}`})));
const normalize=s=>String(s||'').toLocaleLowerCase('ko-KR').replace(/\s+/g,'');
export function searchCities(query, country='') {const terms=String(query||'').trim().toLocaleLowerCase('ko-KR').split(/\s+/).filter(Boolean);return allCities.filter(c=>!country||c.country===country).filter(c=>{const hay=normalize(`${c.country} ${c.countryAliases} ${c.name} ${c.aliases}`);return terms.every(t=>hay.includes(normalize(t)))}).slice(0,20)}
export function cityById(id){return allCities.find(c=>c.id===id)}
export function placeObjects(city){return (city?.places||[]).map(([name,lat,lon,kind])=>({name,lat,lon,kind,cityId:city.id}))}
export function suggestedCourse(city, count=3){return placeObjects(city).slice(0,count)}
export const courseSources={
 '대한민국:서울':{url:'https://korean.visitseoul.net/mvp/%EC%84%9C%EC%9A%B8%EC%A0%84%ED%86%B5%EC%BD%94%EC%8A%A4_/34902',label:'서울관광재단 전통문화 체험 코스',order:['경복궁','북촌한옥마을','인사동']},
 '일본:도쿄':{url:'https://www.gotokyo.org/en/story/walks-and-tours/asakusa/index.html',label:'GO TOKYO 아사쿠사 공식 도보 코스',order:['센소지','도쿄 스카이트리']},
 '일본:오사카':{url:'https://osaka-info.jp/en/special/dc/course/1292/',label:'오사카 관광 공식 추천 일정',order:['오사카성','도톤보리']},
 '프랑스:파리':{url:'https://parisjetaime.com/eng/article/some-ideas-for-a-first-weekend-in-paris-a506',label:'Paris je t’aime 첫 방문 코스',order:['루브르 박물관','에펠탑']}
};
export function coursesFor(city){
  const places=placeObjects(city),source=courseSources[city?.id];
  const byName=name=>places.find(p=>p.name===name);
  const main={id:'city',title:city?.id==='프랑스:파리'?'첫 방문 핵심 코스':'시내 핵심 코스',places:source?source.order.map(byName).filter(Boolean):suggestedCourse(city),source:source||null};
  if(city?.id!=='프랑스:파리')return [main];
  const course=(id,title,names,url,label)=>({id,title,places:names.map(byName),source:{url,label}});
  return [
    course('city','첫 방문 핵심 코스',['루브르 박물관','튈르리 정원','콩코르드 광장'],'https://parisjetaime.com/eng/article/some-ideas-for-a-first-weekend-in-paris-a506','Paris je t’aime 첫 방문 코스'),
    course('island','시테섬 역사 코스',['노트르담 대성당','생트샤펠','콩시에르주리'],'https://parisjetaime.com/eng/article/50-top-sights-and-attractions-in-a-weekend-a1012','Paris je t’aime 시테섬 명소 안내'),
    course('art','미술관 산책 코스',['오르세 미술관','오랑주리 미술관','루브르 박물관'],'https://parisjetaime.com/eng/article/Paris-10-must-sees-a992','Paris je t’aime 주요 미술관 안내'),
    course('montmartre','몽마르트르 산책 코스',['물랭 루주','테르트르 광장','사크레쾨르 대성당'],'https://parisjetaime.com/eng/article/some-ideas-for-a-first-weekend-in-paris-a506','Paris je t’aime 몽마르트르 안내'),
    course('latin','라탱 지구 산책 코스',['뤽상부르 공원','팡테옹','노트르담 대성당'],'https://parisjetaime.com/eng/article/timeless-paris-a897','Paris je t’aime 라탱 지구 산책'),
    {id:'versailles',title:'베르사유 당일 코스',advice:'궁전은 일반적으로 월요일 휴관입니다. 방문 날짜의 개관·입장 예약을 공식 사이트에서 확인하세요.',places:['에펠탑','베르사유 궁전','베르사유 정원'].map(byName),source:{url:'https://en.chateauversailles.fr/plan-your-visit/practical-information',label:'베르사유 궁전 공식 방문 안내'},legNotes:[{mode:'RER C + 도보',time:'열차 시간 확인',detail:'Versailles Château–Rive Gauche역에서 궁전까지 도보 약 10분',verified:true},null]}
  ];
}
export function courseFor(city,id='city'){const courses=coursesFor(city);return courses.find(c=>c.id===id)||courses[0]}

export function distanceKm(a,b){const rad=Math.PI/180, dLat=(b.lat-a.lat)*rad,dLon=(b.lon-a.lon)*rad;const h=Math.sin(dLat/2)**2+Math.cos(a.lat*rad)*Math.cos(b.lat*rad)*Math.sin(dLon/2)**2;return 6371*2*Math.atan2(Math.sqrt(h),Math.sqrt(1-h))}
export function estimatedLeg(a,b){const km=distanceKm(a,b);return km<=2.5?{mode:'도보',minutes:Math.max(5,Math.ceil(km/4.5*60/5)*5),km}:{mode:'대중교통',minutes:Math.max(15,Math.ceil((km/18*60+10)/5)*5),km}}
