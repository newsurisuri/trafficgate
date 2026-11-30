export function routeCheckKey(date, cityId, courseId, from, to) {
  return [date, cityId, courseId, from, to].join('|');
}

export function selectedLodgingTotal(quotes) {
  return (quotes || []).filter(q => q.selected).reduce((total, q) => total + (Number(q.krw) || 0), 0);
}

export function validLodgingQuote(q) {
  return Boolean(q.hotel?.trim() && /^\d{4}-\d{2}-\d{2}$/.test(q.checkIn) &&
    /^\d{4}-\d{2}-\d{2}$/.test(q.checkOut) && q.checkOut > q.checkIn &&
    Number.isFinite(Number(q.krw)) && Number(q.krw) >= 0);
}
