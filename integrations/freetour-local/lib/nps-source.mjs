const PARKS = Object.freeze({
  grca: "그랜드캐니언 국립공원",
  brca: "브라이스캐니언 국립공원",
  zion: "자이언 국립공원",
});

export const supportedParkCodes = Object.keys(PARKS);
const MAX_RESPONSE_BYTES = 1024 * 1024;

async function readBoundedJson(response) {
  if (!response.body) throw new Error("missing response body");
  const reader = response.body.getReader();
  const decoder = new TextDecoder("utf-8", { fatal: true });
  let size = 0;
  let contents = "";
  try {
    while (true) {
      const { done, value } = await reader.read();
      if (done) break;
      size += value.byteLength;
      if (size > MAX_RESPONSE_BYTES) throw new Error("response body too large");
      contents += decoder.decode(value, { stream: true });
    }
    return JSON.parse(contents + decoder.decode());
  } catch (error) {
    void reader.cancel().catch(() => {});
    throw error;
  } finally {
    reader.releaseLock();
  }
}

function text(value) {
  return typeof value === "string" ? value.trim().slice(0, 1000) : "";
}

function isRecord(value) {
  return value !== null && typeof value === "object" && !Array.isArray(value);
}

function safeUrl(value, fallback) {
  try {
    const url = new URL(value);
    const officialHost = url.hostname === "nps.gov" || url.hostname.endsWith(".nps.gov");
    return url.protocol === "https:" && officialHost && !url.username && !url.password && !url.port
      ? url.href : fallback;
  } catch {
    return fallback;
  }
}

export async function readNpsPark(parkCode, apiKey, fetcher = fetch, now = () => new Date()) {
  if (!Object.hasOwn(PARKS, parkCode)) return { status: "unsupported", parkCode };
  if (!apiKey) return { status: "unavailable", reason: "NPS_API_KEY_NOT_CONFIGURED", parkCode };

  const base = `https://www.nps.gov/${parkCode}/index.htm`;
  const query = new URLSearchParams({ parkCode, limit: "50" });
  let responses;
  try {
    responses = await Promise.all(["parks", "alerts"].map((resource) =>
      fetcher(`https://developer.nps.gov/api/v1/${resource}?${query}`, {
        headers: { "X-Api-Key": apiKey, Accept: "application/json" },
        redirect: "error",
        signal: AbortSignal.timeout(8000),
      })
    ));
  } catch {
    return { status: "unavailable", reason: "NPS_NETWORK_ERROR", parkCode };
  }
  if (responses.some((response) => !response.ok)) {
    return { status: "unavailable", reason: "NPS_UPSTREAM_ERROR", parkCode };
  }
  let parkData, alertData;
  try {
    [parkData, alertData] = await Promise.all(responses.map(readBoundedJson));
  } catch {
    return { status: "unavailable", reason: "NPS_INVALID_RESPONSE", parkCode };
  }
  const park = Array.isArray(parkData?.data)
    ? parkData.data.slice(0, 50).find((entry) => isRecord(entry) && entry.parkCode === parkCode) : null;
  if (!park) return { status: "unavailable", reason: "NPS_PARK_NOT_FOUND", parkCode };

  return {
    status: "available",
    parkCode,
    name: text(park.fullName) || PARKS[parkCode],
    checkedAt: now().toISOString(),
    sourceUrl: safeUrl(park.url, base),
    hours: Array.isArray(park.operatingHours) ? park.operatingHours.slice(0, 8).filter(isRecord).map((entry) => ({
      name: text(entry.name),
      description: text(entry.description),
      standardHours: entry.standardHours && typeof entry.standardHours === "object" ?
        Object.fromEntries(Object.entries(entry.standardHours).filter(([day, value]) =>
          /^[a-z]+$/.test(day) && typeof value === "string"
        ).map(([day, value]) => [day, text(value)])) : {},
      exceptions: Array.isArray(entry.exceptions) ? entry.exceptions.slice(0, 30).filter(isRecord).map((exception) => ({
        name: text(exception.name),
        startDate: text(exception.startDate),
        endDate: text(exception.endDate),
      })) : [],
    })) : [],
    alerts: Array.isArray(alertData?.data) ? alertData.data.slice(0, 50).filter((alert) =>
      isRecord(alert) && (Array.isArray(alert.parkCode) ? alert.parkCode.includes(parkCode) : alert.parkCode === parkCode)
    ).slice(0, 20).map((alert) => ({
      title: text(alert.title),
      category: text(alert.category),
      description: text(alert.description),
      url: safeUrl(alert.url, base),
    })) : [],
    notice: "공원 단위 안내입니다. 시설별 입장 가능 시간, 해당 날짜의 예외, 예약 재고와 이동 시간은 별도 확인이 필요합니다.",
  };
}
