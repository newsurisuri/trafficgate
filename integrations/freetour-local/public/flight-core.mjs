import {localInstants} from './time-core.mjs';

export function flightDurationMinutes(flight){
  try{
    const departure=localInstants(flight.departureDate,flight.departureTime,flight.departureZone);
    const arrival=localInstants(flight.arrivalDate,flight.arrivalTime,flight.arrivalZone);
    if(departure.length!==1||arrival.length!==1||arrival[0]<=departure[0])return null;
    return Math.round((arrival[0]-departure[0])/60000);
  }catch{return null}
}

export function flightSummary(flight){
  if(!flight)return '';
  const duration=flightDurationMinutes(flight);
  return `${flight.departureAirport||'출발지'} ${flight.departureDate} ${flight.departureTime} (${flight.departureZone}) → ${flight.arrivalAirport||'도착지'} ${flight.arrivalDate} ${flight.arrivalTime} (${flight.arrivalZone})${duration===null?' · 비행시간 미확인':` · 비행시간 ${Math.floor(duration/60)}시간 ${duration%60}분`}`;
}
