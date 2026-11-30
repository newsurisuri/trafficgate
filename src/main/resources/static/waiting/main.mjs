import {createWaitingSocket} from './waiting-socket.mjs';
import {startWaiting} from './waiting-app.mjs';

const elements = Object.fromEntries(['title', 'message', 'position', 'ahead', 'estimate', 'retry', 'notice'].map(id => [id, document.getElementById(id)]));
let socket;
let startup;
let starting = false;

function render(state) {
    elements.title.textContent = state.kind === 'entering' ? '곧 입장합니다' : state.kind === 'full' ? '대기열이 가득 찼습니다' : state.kind === 'error' ? '연결을 확인해 주세요' : '잠시만 기다려 주세요';
    elements.message.textContent = state.message || (state.kind === 'waiting' ? '현재 순서대로 입장을 안내하고 있습니다.' : '대기 정보를 확인하고 있습니다.');
    elements.position.textContent = Number.isSafeInteger(state.position) && state.position > 0 ? String(state.position) : '—';
    elements.ahead.textContent = Number.isSafeInteger(state.peopleAhead) && state.peopleAhead >= 0 ? String(state.peopleAhead) : '—';
    const seconds = state.estimatedWaitSeconds;
    elements.estimate.textContent = Number.isSafeInteger(seconds) && seconds >= 0 ? (seconds < 60 ? `약 ${seconds}초` : `약 ${Math.ceil(seconds / 60)}분`) : '추정 불가';
    elements.retry.hidden = state.kind !== 'error' && state.kind !== 'full';
    elements.notice.textContent = state.kind === 'full' ? '대기 자리가 생기면 다시 시도해 주세요. 현재는 대기열에 등록되지 않았습니다.'
        : state.kind === 'pending' ? '등록이 끝나지 않은 신규 방문자는 아직 순번이 없습니다. 기존 대기 내역은 연결 후 다시 확인합니다.'
            : Number.isSafeInteger(state.estimatedWaitSeconds) && state.estimatedWaitSeconds >= 0
                ? '예상 시간은 현재 정원과 이용 종료 예정 시각, 최근 승격 간격을 반영한 참고값입니다. 조기 종료, 실제 이용 연장, 동시 입장 및 연결 상태에 따라 달라질 수 있으며 보장되지 않습니다. 새로고침이나 재접속 후에도 같은 방문자 대기 내역을 다시 확인합니다.'
                : '정원·이용 종료 시각 또는 최근 승격 관측이 충분하지 않아 예상 시간을 표시하지 않습니다. 실제 대기 시간은 입장 간격, 조기 종료 및 연결 상태에 따라 달라지며 보장되지 않습니다.';
}

async function begin() {
    if (starting) return;
    starting = true;
    startup?.abort();
    startup = new AbortController();
    socket?.stop();
    const page = new URL(location.href);
    const routes = page.searchParams.getAll('route');
    let routeToken = routes.length === 1 ? routes[0] : '';
    if (!routeToken && page.pathname !== '/waiting/' && page.pathname !== '/waiting/index.html') {
        const alias = page.pathname.slice(1);
        try {
            const response = await fetch(`/api/v1/public-routes/${encodeURIComponent(alias)}`, {
                credentials: 'same-origin',
                cache: 'no-store'
            });
            const result = await response.json();
            if (!response.ok || result?.success !== true || typeof result.data !== 'string') throw new Error('route unavailable');
            routeToken = result.data;
        } catch {
            render({kind: 'error', message: '대기 주소를 확인할 수 없습니다. 관리자에게 주소를 확인해 주세요.'});
            starting = false;
            return;
        }
    }
    socket = await startWaiting({
        routeToken, fetchImpl: fetch, pageUrl: location.href,
        makeSocket: createWaitingSocket, render, navigate: url => location.replace(url), signal: startup.signal
    });
    starting = false;
}

elements.retry.addEventListener('click', begin);
window.addEventListener('pagehide', () => {
    startup?.abort();
    socket?.stop();
});
window.addEventListener('pageshow', event => {
    if (event.persisted) void begin();
});
void begin();
