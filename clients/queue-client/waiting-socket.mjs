import { createAutoClaim } from './auto-claim.mjs';

/** 인증된 대기 WebSocket을 재연결하고 예약 알림을 자동 수락한다. */
export function createWaitingSocket({ routeToken, csrfToken, onStatus, onAdmitted,
  onUnavailable = () => {}, onError = () => {}, onConnection = () => {}, pageUrl = globalThis.location?.href,
  WebSocketImpl = globalThis.WebSocket, fetchImpl = globalThis.fetch,
  schedule = (callback, delay) => setTimeout(callback, delay), cancel = clearTimeout, random = Math.random }) {
  if (typeof routeToken !== 'string' || !/^[A-Za-z0-9._-]{1,1024}$/.test(routeToken)) throw new TypeError('invalid route');
  if ([csrfToken, onStatus, onAdmitted, onUnavailable, onError, onConnection, WebSocketImpl, fetchImpl, schedule, cancel, random]
      .some(value => typeof value !== 'function')) throw new TypeError('invalid client configuration');
  const page = new URL(pageUrl);
  if (page.protocol !== 'https:' && !(page.protocol === 'http:' && ['localhost', '127.0.0.1', '[::1]'].includes(page.hostname))) {
    throw new TypeError('secure page required');
  }
  const url = new URL(`/api/v1/gates/${routeToken}/ws`, page.origin);
  url.protocol = page.protocol === 'https:' ? 'wss:' : 'ws:';
  const abort = new AbortController();
  let socket, reconnectTimer, claimTimer, latest, stopped = false, started = false, backoff = 250;
  const report = error => { try { onError(error); } catch { /* 사용자 콜백은 연결 관리를 중단하지 않는다. */ } };
  const clear = timer => { if (timer !== undefined) cancel(timer); };
  const claim = createAutoClaim({ routeToken, csrfToken, fetchImpl, signal: abort.signal,
    onAdmitted: async (result, entryId) => {
      if (stopped || latest?.status !== 'RESERVED' || latest.entryId.toLowerCase() !== entryId) {
        throw new Error('reservation status changed');
      }
      await onAdmitted(result);
    } });

  async function accept(status) {
    try {
      await claim(status);
    } catch (error) {
      if (stopped) return;
      report(error);
      const terminal = Number.isInteger(error?.status) && error.status >= 400 && error.status < 500 && error.status !== 429;
      if (!terminal && latest?.status === 'RESERVED' && latest.entryId === status.entryId && socket?.readyState === 1) {
        clear(claimTimer);
        claimTimer = schedule(() => { claimTimer = undefined; void accept(status); }, 1000);
      }
    }
  }
  function connect() {
    if (stopped) return;
    let current;
    try { current = new WebSocketImpl(url.href); }
    catch { report(new Error('waiting connection unavailable')); reconnect(); return; }
    socket = current;
    current.onmessage = event => {
      if (stopped || socket !== current || typeof event.data !== 'string' || event.data.length > 4096) return;
      let message;
      try { message = JSON.parse(event.data); } catch { report(new Error('invalid waiting event')); return; }
      if (message?.type === 'UNAVAILABLE') {
        latest = undefined; clear(claimTimer); claimTimer = undefined;
        try { onUnavailable(); } catch { report(new Error('waiting callback failed')); }
        return;
      }
      const data = message?.data;
      if (message?.type !== 'QUEUE_STATUS' || !data || !['WAITING', 'RESERVED'].includes(data.status) ||
          typeof data.entryId !== 'string' || !/^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i.test(data.entryId)) {
        latest = undefined; clear(claimTimer); claimTimer = undefined;
        report(new Error('invalid waiting event')); return;
      }
      latest = Object.freeze({ entryId: data.entryId, status: data.status,
        position: data.position ?? null, peopleAhead: data.peopleAhead ?? null,
        estimatedWaitSeconds: data.estimatedWaitSeconds ?? null });
      backoff = 250;
      clear(claimTimer); claimTimer = undefined;
      try { onStatus(latest); } catch { report(new Error('waiting callback failed')); }
      if (latest.status === 'RESERVED') void accept(latest);
    };
    current.onclose = event => {
      if (socket !== current || stopped) return;
      latest = undefined; clear(claimTimer); claimTimer = undefined;
      if (event.code === 1008) { stopped = true; abort.abort(); report(new Error('waiting connection rejected')); return; }
      if (event.code === 1013) backoff = Math.max(backoff, 10_000);
      try { onConnection('reconnecting'); } catch { report(new Error('waiting callback failed')); }
      reconnect();
    };
    current.onerror = () => { /* onclose에서 재연결한다. */ };
  }
  function reconnect() {
    if (stopped || reconnectTimer !== undefined) return;
    const spread = Math.max(0, Math.min(1, Number(random()) || 0));
    const delay = Math.min(30_000, Math.round(backoff * (0.75 + spread * 0.5)));
    backoff = Math.min(backoff * 2, 30_000);
    reconnectTimer = schedule(() => { reconnectTimer = undefined; connect(); }, delay);
  }
  return {
    start() { if (!started && !stopped) { started = true; connect(); } },
    stop() {
      if (stopped) return;
      stopped = true; abort.abort(); clear(reconnectTimer); clear(claimTimer);
      if (socket && socket.readyState < 2) socket.close();
    }
  };
}
