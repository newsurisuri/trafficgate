/** React·Vue 등에서도 사용할 수 있는 프레임워크 독립 연결 클라이언트. */
export function createPresenceClient({ request, openSocket, report = () => {}, schedule = setTimeout,
  cancel = clearTimeout, now = Date.now, random = Math.random }) {
  let stopped = false, started = false, socket = null, timer = null, ready = false, attempts = 0, lastActivity = 0;

  function retry() {
    if (stopped || timer !== null) return;
    ready = false;
    report('reconnecting');
    const delay = Math.min(30000, 1000 * (2 ** Math.min(attempts++, 5)));
    timer = schedule(() => { timer = null; connect(); }, delay + Math.floor(random() * 500));
  }

  async function connect() {
    try {
      const response = await request('/trafficgate/presence', {
        method: 'POST', credentials: 'same-origin', cache: 'no-store', redirect: 'error',
        signal: AbortSignal.timeout(5000)
      });
      if (stopped) return;
      if (response.status === 204) { report('disabled'); return; }
      if (response.status !== 200) throw new Error('presence unavailable');
      const data = await response.json();
      if (stopped) return;
      const url = new URL(data.socketUrl);
      const local = ['localhost', '127.0.0.1', '[::1]'].includes(url.hostname);
      if (!(url.protocol === 'wss:' || (url.protocol === 'ws:' && local)) || url.username || url.password || url.search || url.hash ||
          !/^\/api\/v1\/gates\/[A-Za-z0-9._-]{1,1024}\/presence$/.test(url.pathname) ||
          typeof data.credential !== 'string' || data.credential.length > 4096 ||
          !/^[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+$/.test(data.credential) || Date.parse(data.expiresAt) <= now() ||
          !Number.isFinite(Date.parse(data.expiresAt))) throw new Error('invalid presence response');
      let credential = data.credential;
      const current = openSocket(url.toString());
      socket = current;
      current.onopen = () => {
        if (stopped || socket !== current) { current.close(); return; }
        try { current.send(JSON.stringify({ type: 'AUTH', credential })); }
        catch { current.close(); }
        credential = null;
      };
      current.onmessage = event => {
        try {
          const message = JSON.parse(event.data);
          if (message?.type !== 'READY' || Object.keys(message).length !== 1) { current.close(); return; }
          ready = true; attempts = 0; report('connected');
        } catch { current.close(); }
      };
      current.onerror = () => { current.close(); };
      current.onclose = () => { if (socket === current) { socket = null; retry(); } };
    } catch { retry(); }
  }

  return {
    start() { if (!started && !stopped) { started = true; report('connecting'); connect(); } },
    activity() {
      const time = now();
      if (!stopped && ready && socket?.readyState === 1 && time - lastActivity >= 10000) {
        lastActivity = time;
        try { socket.send('{"type":"ACTIVITY"}'); } catch { socket.close(); }
      }
    },
    stop() {
      stopped = true; ready = false;
      if (timer !== null) { cancel(timer); timer = null; }
      if (socket) { const current = socket; socket = null; current.close(); }
    }
  };
}

if (typeof document !== 'undefined') {
  const status = document.querySelector('#gate-presence-status');
  let client;
  function start() {
    client = createPresenceClient({
      request: (...args) => fetch(...args),
      openSocket: url => new WebSocket(url),
      report: state => {
        if (status) status.textContent = ({ connecting: '연결 확인 중', connected: '연결 확인됨',
          reconnecting: '연결 확인 중', disabled: '' })[state] ?? '';
      }
    });
    client.start();
  }
  document.addEventListener('pointerdown', () => client?.activity(), { passive: true });
  document.addEventListener('keydown', () => client?.activity());
  window.addEventListener('pagehide', () => client?.stop());
  window.addEventListener('pageshow', event => { if (event.persisted) start(); });
  start();
}
