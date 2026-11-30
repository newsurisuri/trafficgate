// Named examples are linked to the Paris tourism office. Prices and availability are never inferred.
export const parisHotels = [
  {name:'Hôtel Elixir',area:'루브르·시테섬',reason:'루브르와 노트르담을 함께 방문하는 일정의 중심부',source:'https://parisjetaime.com/eng/accommodation/hotel-elixir-p3110'},
  {name:'Hôtel Académie Saint-Germain',area:'생제르맹',reason:'루브르·오르세와 좌안 산책을 묶는 일정',source:'https://parisjetaime.com/eng/accommodation/hotel-academie-saint-germain-p206'},
  {name:'Hôtel Regina Louvre',area:'루브르·튈르리',reason:'루브르와 튈르리 정원 가까운 숙소를 찾는 일정',source:'https://parisjetaime.com/eng/accommodation/hotel-regina-p191'}
];
export function hotelSearchUrl(city){return `https://www.google.com/travel/hotels?q=${encodeURIComponent(city+' 호텔')}`}
