function destination(value, pageUrl) {
    if (typeof value !== 'string') throw new Error('destination unavailable');
    const url = new URL(value);
    const page = new URL(pageUrl);
    const loopback = host => ['localhost', '127.0.0.1', '[::1]'].includes(host);
    if (url.username || url.password || url.search || url.hash || !url.pathname ||
        !(url.protocol === 'https:' || (url.protocol === 'http:' && page.protocol === 'http:' && loopback(url.hostname) && loopback(page.hostname)))) {
        throw new Error('invalid destination');
    }
    return url;
}

function delay(ms, signal) {
    return new Promise((resolve, reject) => {
        if (signal.aborted) {
            reject(new Error('cancelled'));
            return;
        }
        const finish = () => {
            signal.removeEventListener('abort', abort);
            resolve();
        };
        const timer = setTimeout(finish, ms);
        const abort = () => {
            clearTimeout(timer);
            signal.removeEventListener('abort', abort);
            reject(new Error('cancelled'));
        };
        signal.addEventListener('abort', abort, {once: true});
    });
}

function retryAfter(response) {
    const value = response?.headers?.get('Retry-After');
    if (!value) return 0;
    const seconds = /^\d+$/.test(value) ? Number(value) : (Date.parse(value) - Date.now()) / 1000;
    return Number.isFinite(seconds) && seconds > 0 ? Math.min(seconds * 1000, 3_600_000) : 0;
}

/** 대기 등록은 쿠키에 결합되며, 새로고침 시 기존 항목을 먼저 확인한다. */
export async function startWaiting({
                                       routeToken,
                                       fetchImpl,
                                       pageUrl,
                                       makeSocket,
                                       render,
                                       navigate,
                                       signal = new AbortController().signal,
                                       sleep = delay,
                                       random = Math.random,
                                       requestTimeoutMs = 5000
                                   }) {
    let socket;
    try {
        if (!/^[A-Za-z0-9._-]{1,1024}$/.test(routeToken || '') || !Number.isInteger(requestTimeoutMs) || requestTimeoutMs < 1 || requestTimeoutMs > 30000) throw new Error('invalid route');
        const base = `/api/v1/gates/${routeToken}`;

        async function request(url, options, needsJson = () => false) {
            let backoff = 1000;
            while (true) {
                if (signal.aborted) throw new Error('cancelled');
                let response;
                const attempt = new AbortController();
                const abort = () => attempt.abort();
                const timer = setTimeout(abort, requestTimeoutMs);
                signal.addEventListener('abort', abort, {once: true});
                try {
                    response = await fetchImpl(url, {...options, signal: attempt.signal});
                    if (response && response.status !== 429 && response.status < 500) {
                        const body = needsJson(response) ? await response.json() : undefined;
                        if (signal.aborted) throw new Error('cancelled');
                        return {response, body};
                    }
                } catch (error) {
                    if (signal.aborted) throw new Error('cancelled');
                    if (response && !attempt.signal.aborted && !(error instanceof TypeError)) throw error;
                } finally {
                    clearTimeout(timer);
                    signal.removeEventListener('abort', abort);
                }
                if (signal.aborted) throw new Error('cancelled');
                render({kind: 'pending', message: '대기열 연결을 다시 시도하고 있습니다. 아직 등록되지 않은 방문자는 등록이 완료된 뒤 순번을 받습니다.'});
                const spread = Math.max(0, Math.min(1, Number(random()) || 0));
                const jitter = 0.8 + spread * 0.4;
                const minimum = response?.status === 429 ? 10_000 : 0;
                const retryDelay = retryAfter(response);
                const extra = retryDelay > 0 ? Math.ceil(Math.min(10_000, Math.max(1000, retryDelay * 0.2)) * spread) : 0;
                const wait = Math.max(Math.round(backoff * jitter), minimum, retryDelay) + extra;
                await sleep(wait, signal);
                backoff = Math.min(backoff * 2, 30_000);
            }
        }

        render({kind: 'loading', message: '대기 정보를 확인하고 있습니다.'});
        const {response: visitorResponse, body: visitor} = await request(`${base}/visitor`,
            {credentials: 'same-origin', cache: 'no-store', redirect: 'error'}, response => response.ok);
        if (!visitorResponse.ok) throw new Error('visitor unavailable');
        if (visitor.success !== true || typeof visitor.data?.csrfToken !== 'string' || !visitor.data.csrfToken) throw new Error('invalid visitor');
        const csrf = visitor.data.csrfToken;
        const landing = destination(visitor.data.landingUrl, pageUrl);
        const {response: current, body: previous} = await request(`${base}/entries/me`,
            {credentials: 'same-origin', cache: 'no-store', redirect: 'error'}, response => response.ok);
        if (current.status === 404) {
            const {response: registration, body: registrationBody} = await request(`${base}/entries`, {
                method: 'POST', credentials: 'same-origin', mode: 'same-origin',
                redirect: 'error', cache: 'no-store', headers: {'X-XSRF-TOKEN': csrf}
            }, response => response.ok || response.status === 409);
            if (registration.status === 409) {
                if (registrationBody?.details === 'QUEUE_FULL') {
                    render({kind: 'full', message: '대기 인원이 가득 찼습니다. 아직 순번이 부여되지 않았습니다. 잠시 후 다시 시도해 주세요.'});
                    return;
                }
            }
            if (!registration.ok || !registrationBody?.success) throw new Error('registration unavailable');
        } else {
            if (!current.ok) throw new Error('queue unavailable');
            if (!previous.success || !['WAITING', 'RESERVED'].includes(previous.data?.status)) {
                render({kind: 'error', message: '이미 입장했거나 대기 상태를 확인할 수 없습니다.'});
                return;
            }
        }
        if (signal.aborted) throw new Error('cancelled');
        socket = makeSocket({
            routeToken, csrfToken: () => csrf, pageUrl, fetchImpl,
            onStatus: status => render({kind: status.status === 'RESERVED' ? 'entering' : 'waiting', ...status}),
            onAdmitted: async result => {
                const expires = Date.parse(result.exchangeUntil);
                if (!/^[A-Za-z0-9_-]{43}$/.test(result.code) || !Number.isFinite(expires) || expires <= Date.now()) throw new Error('admission expired');
                const url = new URL(landing.href);
                url.searchParams.set('code', result.code);
                render({kind: 'entering', message: '입장 순서가 되어 이동하고 있습니다.'});
                navigate(url.href);
            },
            onUnavailable: () => render({kind: 'reconnecting', message: '대기 정보를 다시 확인하고 있습니다.'}),
            onConnection: state => {
                if (state === 'reconnecting') render({kind: 'reconnecting', message: '연결이 끊겨 다시 연결하고 있습니다.'});
            },
            onError: () => render({kind: 'error', message: '대기 정보를 확인하지 못했습니다. 잠시 후 다시 시도해 주세요.'})
        });
        render({kind: 'loading', message: '대기열에 연결하고 있습니다.'});
        socket.start();
        return socket;
    } catch {
        socket?.stop();
        if (!signal.aborted) render({kind: 'error', message: '대기열에 연결할 수 없습니다. 잠시 후 다시 시도해 주세요.'});
    }
}
