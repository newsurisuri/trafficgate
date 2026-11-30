function waitForToken(value, signal) {
  return new Promise((resolve, reject) => {
    if (signal.aborted) { reject(new Error('automatic claim interrupted')); return; }
    const abort = () => { signal.removeEventListener('abort', abort); reject(new Error('automatic claim interrupted')); };
    signal.addEventListener('abort', abort, { once: true });
    Promise.resolve(value).then(token => { signal.removeEventListener('abort', abort); resolve(token); },
      error => { signal.removeEventListener('abort', abort); reject(error); });
  });
}

/**
 * RESERVED 상태 이벤트를 받아 방문자 조작 없이 입장 코드를 요청한다.
 * 호출자는 이벤트를 인증된 대기 연결에서 전달하고 결과를 안전한 대상 연동에 넘겨야 한다.
 */
export function createAutoClaim({ routeToken, csrfToken, onAdmitted,
  fetchImpl = globalThis.fetch, retryDelay = () => new Promise(resolve => setTimeout(resolve, 1000)),
  requestTimeoutMs = 3000, signal }) {
  if (typeof routeToken !== 'string' || !/^[A-Za-z0-9._-]{1,1024}$/.test(routeToken)) {
    throw new TypeError('invalid route');
  }
  if ([csrfToken, onAdmitted, fetchImpl, retryDelay].some(value => typeof value !== 'function')) {
    throw new TypeError('invalid client configuration');
  }
  if (!Number.isInteger(requestTimeoutMs) || requestTimeoutMs < 1 || requestTimeoutMs > 15000) {
    throw new TypeError('invalid request timeout');
  }
  if (signal != null && (typeof signal.addEventListener !== 'function' || typeof signal.removeEventListener !== 'function')) {
    throw new TypeError('invalid abort signal');
  }

  const attempts = new Map();
  return async function handleStatus(status) {
    if (signal?.aborted) throw new Error('automatic claim cancelled');
    if (!status || status.status !== 'RESERVED') return false;
    if (typeof status.entryId !== 'string' ||
        !/^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i.test(status.entryId)) {
      throw new TypeError('invalid admission');
    }
    const id = status.entryId.toLowerCase();
    if (attempts.has(id)) return attempts.get(id);

    const current = (async () => {
      for (let attempt = 0; attempt < 3; attempt++) {
        if (signal?.aborted) throw new Error('automatic claim cancelled');
        let response;
        let body;
        const controller = new AbortController();
        const cancel = () => controller.abort();
        const timer = setTimeout(cancel, requestTimeoutMs);
        signal?.addEventListener('abort', cancel, { once: true });
        try {
          const value = csrfToken();
          const csrf = value && typeof value.then === 'function' ? await waitForToken(value, controller.signal) : await value;
          if (controller.signal.aborted) throw new Error('automatic claim interrupted');
          if (typeof csrf !== 'string' || csrf.length === 0 || csrf.length > 256) {
            throw new TypeError('invalid CSRF token');
          }
          response = await fetchImpl(`/api/v1/gates/${routeToken}/admissions/${id}/claim`, {
            method: 'POST', credentials: 'same-origin', mode: 'same-origin', redirect: 'error',
            cache: 'no-store', signal: controller.signal,
            headers: { 'X-XSRF-TOKEN': csrf, 'Idempotency-Key': `auto-${id}` }
          });
          if (response.ok) body = await response.json();
        } catch (error) {
          if (signal?.aborted) throw new Error('automatic claim cancelled');
          if (error instanceof TypeError && error.message === 'invalid CSRF token') throw error;
          if (attempt === 2) throw new Error('automatic claim failed');
          await retryDelay();
          continue;
        } finally {
          clearTimeout(timer);
          signal?.removeEventListener('abort', cancel);
        }
        if (!response.ok) {
          if ((response.status === 429 || response.status >= 500) && attempt < 2) {
            await retryDelay();
            continue;
          }
          const error = new Error(`automatic claim failed (${response.status})`);
          error.status = response.status;
          throw error;
        }
        if (!body?.success || typeof body.data?.code !== 'string' || !/^[A-Za-z0-9_-]{43}$/.test(body.data.code) ||
            typeof body.data.exchangeUntil !== 'string' || !Number.isFinite(Date.parse(body.data.exchangeUntil))) {
          throw new Error('invalid claim response');
        }
        if (signal?.aborted) throw new Error('automatic claim cancelled');
        await onAdmitted({ code: body.data.code, exchangeUntil: body.data.exchangeUntil }, id);
        return true;
      }
      throw new Error('automatic claim failed');
    })();
    attempts.set(id, current);
    try {
      return await current;
    } catch (error) {
      attempts.delete(id);
      throw error;
    }
  };
}
