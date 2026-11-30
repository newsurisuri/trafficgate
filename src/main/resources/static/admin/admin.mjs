const $ = id => document.getElementById(id);
let token = '';
let clockCards = new Map();
let targetPageIndex = 0, targetCursors = [null], targetNextCursor = null, pageTransition = false;
let targetPrefix = '';
let queueController = null;
let healthMonitorNextCheck = 0;
let recoveryPolicyEpoch = 0, recoveryPolicy = null, recoveryPolicyPosting = false;
let gateInstancesEpoch = 0, gateInventoryEpoch = 0, waitingIngressEpoch = 0;
let gateConfigEpoch = 0, gateAuditEpoch = 0, gateConfig = null, gateConfigBaseline = '', gateConfigBusy = false,
    gateConfigMustReload = false;
let gateAuditPage = 0, gateAuditCursors = [null], gateAuditNext = null, gateAuditLoading = false;
let targetDrafts = new Map(), serviceIdDrafts = new Map();
let sessionBaselines = new Map();
let clockTimer = null, clockController = null, clockEpoch = 0, clockFailures = 0, clockNotBefore = 0, viewEpoch = 0;
let clockLeader = false, clockRelease = null, clockClaimEpoch = -1, clockLeaderTimer = null, clockUncoordinated = false;
let clockLeaseCompletion = null, clockWaitEpoch = -1;
let clockStorageUnavailable = false;
const CLOCK_LOCK_NAME = 'trafficgate.admin.clock-status.v1';
const CLOCK_BACKOFF_KEY = 'trafficgate.admin.clock-status.retry-until.v1';
const status = message => {
    $('status').textContent = message;
};

async function api(path, options = {}) {
    const response = await fetch(`/api/v1/admin${path}`, {
        ...options, credentials: 'omit', mode: 'same-origin', cache: 'no-store', redirect: 'error',
        headers: {Authorization: `Bearer ${token}`, ...(options.body ? {'Content-Type': 'application/json'} : {})}
    });
    if (!response.ok) {
        const error = new Error(response.status === 409 ? '설정이 변경되었거나 이미 등록된 대상입니다. 새로고침해 주세요.' : `요청을 처리하지 못했습니다. (${response.status})`);
        error.status = response.status;
        throw error;
    }
    const body = await response.json();
    if (!body.success) throw new Error('요청을 처리하지 못했습니다.');
    return body.data;
}

function input(name, value, type = 'text') {
    const element = document.createElement('input');
    element.name = name;
    element.value = value ?? '';
    element.type = type;
    element.required = true;
    if (type === 'number') {
        element.min = '1';
        element.max = name === 'useSeconds' ? '86400' : '100000';
    }
    return element;
}

function field(label, element, wide = false) {
    const wrapper = document.createElement('label');
    wrapper.textContent = label;
    wrapper.append(element);
    if (wide) wrapper.className = 'wide';
    return wrapper;
}

function limitSwitch(enabled, maximum) {
    const wrapper = document.createElement('label');
    wrapper.className = 'check';
    const checkbox = document.createElement('input');
    checkbox.type = 'checkbox';
    checkbox.name = 'waitingLimitEnabled';
    checkbox.checked = enabled;
    const sync = () => {
        maximum.disabled = !checkbox.checked;
    };
    checkbox.addEventListener('change', sync);
    sync();
    wrapper.append(checkbox, document.createTextNode('대기 인원 상한 사용'));
    return {wrapper, checkbox};
}

function presenceSwitch(enabled, grace) {
    const wrapper = document.createElement('label');
    wrapper.className = 'check';
    const checkbox = document.createElement('input');
    checkbox.type = 'checkbox';
    checkbox.name = 'presenceDisconnectEnabled';
    checkbox.checked = enabled;
    const sync = () => {
        grace.disabled = !checkbox.checked;
    };
    checkbox.addEventListener('change', sync);
    sync();
    wrapper.append(checkbox, document.createTextNode('연결 중단 후 자동 종료'));
    return {wrapper, checkbox};
}

function showSecret(issued) {
    $('secret-output').textContent = `서비스 ID: ${issued.serviceId}\n키 ID: ${issued.keyId}\n서비스 키: ${issued.serviceSecret}`;
    $('secret-section').hidden = false;
}

function renderClockStatus(element, value, changed = false) {
    const age = value.clockCheckAgeMillis;
    if (!Number.isSafeInteger(age)) element.textContent = '조회 시점 · 시각 점검 간격을 확인할 수 없습니다.';
    else {
        element.textContent = `조회 시점 · DB 기준 시각 점검 간격 ${(age / 1000).toFixed(1)}초`;
        if (age < -1000) element.textContent += ' · DB 시각이 마지막 확인보다 이전입니다. 시각을 확인하세요.';
        else if (age >= 12000 && value.state !== 'TIME_BLOCKED') element.textContent += ' · 시각 점검 지연, 확인이 필요합니다.';
        if (value.state === 'TIME_BLOCKED') element.textContent += ' · 시각 차단 상태입니다.';
    }
    if (changed) element.textContent += ' 대상 상태가 변경되었습니다. 목록을 새로고침해 주세요.';
}

function renderHealth(element, target, value) {
    const protection = target.recoveryRecheckRequired === true ? '적용됨' : target.recoveryRecheckRequired === false ? '미설정' : '확인 불가';
    element.textContent = `상태: ${value.state} · ${value.healthy ? '연결 준비됨' : '작업자 확인 필요'} · 설정 버전 ${target.configVersion} · 직접 복구 제한: ${protection} · 최근 연결 입장 ${target.connectedAdmissions}명 / 연결 ${target.connectedConnections}개 (목록 조회 시점)`;
}

async function loadQueueStatuses(cards, view, requestedToken) {
    const controller = new AbortController();
    queueController = controller;
    const timeout = setTimeout(() => controller.abort(), 10000);
    try {
        const parameters = [...cards.keys()].map(targetId => `targetId=${encodeURIComponent(targetId)}`).join('&');
        const values = await api(`/queue-status?${parameters}`, {signal: controller.signal});
        if (view !== viewEpoch || token !== requestedToken || !token) return;
        if (!Array.isArray(values)) throw new Error('invalid queue status');
        const statuses = new Map(values.map(value => [value.targetId, value]));
        for (const [targetId, items] of cards) for (const item of items) {
            const value = statuses.get(targetId);
            if (!value || ![value.waiting, value.reserved, value.active].every(n => Number.isSafeInteger(n) && n >= 0)) {
                item.element.textContent = '대기열 인원을 확인할 수 없습니다. 목록을 새로고침해 주세요.';
            } else {
                item.element.textContent = `대기 ${value.waiting}명 · 예약 ${value.reserved}명 · 입장 ${value.active}명 / 정원 ${item.capacity}명 (대기열 조회 시점)`;
            }
        }
    } catch {
        if (view !== viewEpoch || token !== requestedToken || !token) return;
        for (const items of cards.values()) for (const item of items) item.element.textContent = '대기열 인원을 불러오지 못했습니다. 목록을 새로고침해 주세요.';
    } finally {
        clearTimeout(timeout);
        if (queueController === controller) queueController = null;
    }
}

function stopClockPoll() {
    clockEpoch++;
    clearTimeout(clockTimer);
    clockTimer = null;
    clearTimeout(clockLeaderTimer);
    clockLeaderTimer = null;
    if (clockController) clockController.abort();
    clockController = null;
    clockLeader = false;
    if (clockRelease) clockRelease();
    clockRelease = null;
}

function clockNotice(message) {
    const notices = [];
    if (clockUncoordinated) notices.push('탭 간 조정 미지원');
    if (clockStorageUnavailable) notices.push('탭 간 재시도 대기 공유 불가');
    return [...notices, message].join(' · ');
}

function sharedClockDelay() {
    try {
        const until = Number(localStorage.getItem(CLOCK_BACKOFF_KEY));
        const now = Date.now();
        if (Number.isFinite(until) && until - now > 60000) localStorage.setItem(CLOCK_BACKOFF_KEY, String(now + 60000));
        clockStorageUnavailable = false;
        return Number.isFinite(until) ? Math.max(0, Math.min(60000, until - now)) : 0;
    } catch {
        clockStorageUnavailable = true;
        return 0;
    }
}

function saveSharedClockDelay(delay) {
    try {
        localStorage.setItem(CLOCK_BACKOFF_KEY, String(Date.now() + delay));
        clockStorageUnavailable = false;
    } catch {
        clockStorageUnavailable = true;
    }
}

function canPollClock() {
    return Boolean(token) && $('clock-auto-refresh').checked && !document.hidden && clockCards.size > 0;
}

function beginClockPolling() {
    if (!canPollClock() || clockLeader || clockClaimEpoch === clockEpoch) return;
    const epoch = clockEpoch;
    if (clockLeaseCompletion) {
        if (clockWaitEpoch !== epoch) {
            clockWaitEpoch = epoch;
            clockLeaseCompletion.then(() => {
                if (clockWaitEpoch === epoch) clockWaitEpoch = -1;
                if (epoch === clockEpoch) beginClockPolling();
            });
        }
        return;
    }
    if (!navigator.locks || typeof navigator.locks.request !== 'function') {
        clockUncoordinated = true;
        clockLeader = true;
        showClockPending();
        scheduleClockPoll(0);
        return;
    }
    clockClaimEpoch = epoch;
    const completion = Promise.resolve().then(() => navigator.locks.request(CLOCK_LOCK_NAME, {ifAvailable: true}, async lock => {
        if (epoch !== clockEpoch || !canPollClock()) return;
        if (!lock) {
            $('clock-auto-status').textContent = '다른 탭에서 자동 확인 중입니다. 이 탭의 상태는 자동 갱신되지 않습니다.';
            return;
        }
        clockUncoordinated = false;
        clockLeader = true;
        const held = new Promise(resolve => {
            clockRelease = resolve;
        });
        showClockPending();
        scheduleClockPoll(0);
        await held;
    })).catch(() => {
        if (epoch !== clockEpoch || !canPollClock()) return;
        clockUncoordinated = true;
        clockLeader = true;
        showClockPending();
        scheduleClockPoll(0);
    }).finally(() => {
        if (clockLeaseCompletion === completion) clockLeaseCompletion = null;
        if (clockClaimEpoch === epoch) clockClaimEpoch = -1;
        if (epoch === clockEpoch && !clockLeader && canPollClock()) clockLeaderTimer = setTimeout(beginClockPolling, 5000);
    });
    clockLeaseCompletion = completion;
}

function scheduleClockPoll(delay = 5000) {
    if (!canPollClock() || !clockLeader || clockController) return;
    clearTimeout(clockTimer);
    const epoch = clockEpoch;
    const wait = Math.max(delay, Math.ceil(clockNotBefore - performance.now()), sharedClockDelay(), 0);
    clockTimer = setTimeout(() => pollClockStatus(epoch), wait);
}

async function pollClockStatus(epoch) {
    if (epoch !== clockEpoch || !canPollClock() || !clockLeader) return;
    const controller = new AbortController();
    clockController = controller;
    const timeout = setTimeout(() => controller.abort(), 10000);
    let delay = 5000;
    try {
        const parameters = [...clockCards.keys()].map(targetId => `targetId=${encodeURIComponent(targetId)}`).join('&');
        const values = await api(`/clock-status?${parameters}`, {signal: controller.signal});
        if (epoch !== clockEpoch || !token || !$('clock-auto-refresh').checked || document.hidden) return;
        if (!Array.isArray(values)) throw new Error('시각 상태를 확인할 수 없습니다.');
        const statuses = new Map(values.map(value => [value.targetId, value]));
        for (const [targetId, cards] of clockCards) for (const card of cards) {
            const value = statuses.get(targetId);
            if (!value) {
                card.stale = true;
                card.health.textContent = '대상 상태를 자동 확인할 수 없습니다. 목록을 새로고침해 주세요.';
                card.clockCheck.textContent = '자동 확인에서 대상을 찾지 못했습니다. 목록을 새로고침해 주세요.';
                card.clockRecovery.querySelectorAll('button').forEach(button => {
                    button.disabled = true;
                });
                continue;
            }
            const changed = value.state !== card.target.state || (value.clockIncidentId ?? null) !== (card.target.clockIncidentId ?? null);
            if (changed) card.stale = true;
            if (card.stale) card.clockRecovery.querySelectorAll('button').forEach(button => {
                button.disabled = true;
            });
            renderHealth(card.health, card.target, value);
            renderClockStatus(card.clockCheck, value, card.stale);
        }
        clockFailures = 0;
        clockNotBefore = 0;
        $('clock-auto-status').textContent = clockNotice('시각 상태 자동 확인 중 · 마지막 조회 성공 (설정과 연결 인원은 목록 새로고침 시 갱신)');
    } catch (error) {
        if (epoch !== clockEpoch) return;
        if (error.status === 401 || error.status === 403) {
            $('clock-auto-refresh').checked = false;
            stopClockPoll();
            $('clock-auto-status').textContent = '관리자 인증을 확인할 수 없어 자동 확인을 중지했습니다.';
            return;
        }
        clockFailures++;
        delay = error.status === 429 ? 60000 : Math.min(60000, 5000 * 2 ** Math.min(clockFailures, 4));
        clockNotBefore = performance.now() + delay;
        saveSharedClockDelay(delay);
        $('clock-auto-status').textContent = clockNotice(`자동 확인에 실패했습니다. 표시된 정보가 오래되었을 수 있습니다. ${delay / 1000}초 후 재시도합니다.`);
    } finally {
        clearTimeout(timeout);
        if (clockController === controller) clockController = null;
        if (epoch === clockEpoch) scheduleClockPoll(delay);
    }
}

async function loadHealthMonitor(view, requestedToken, force = false) {
    if (!force && performance.now() < healthMonitorNextCheck) return;
    healthMonitorNextCheck = performance.now() + 5000;
    const element = $('health-monitor-status');
    try {
        const result = await api('/health-monitor');
        if (view !== viewEpoch || !token || token !== requestedToken) return;
        if (!result.available || !result.metrics) {
            element.textContent = '이 Gate에서는 단일 테넌트 집계를 표시할 수 없습니다.';
            return;
        }
        const value = result.metrics;
        const state = !value.enabled ? '사용 안 함' : value.scheduled ? '자동 실행 설정됨' : '실행 대기 또는 중지';
        const seconds = milliseconds => (milliseconds / 1000).toFixed(1);
        const saturation = !value.scheduled ? '자동 확인 중 아님' : value.saturated ? `현재 포화 ${seconds(value.currentSaturationMillis)}초` : '현재 여유 있음';
        const lastCheck = value.lastDispatchAt ? new Date(value.lastDispatchAt).toLocaleString('ko-KR') : '기록 없음';
        element.textContent = `${state} · 마지막 자동 조회 시작 ${lastCheck} · 작업 ${value.pending}/${value.capacity}개 (실행 ${value.runningTasks}개, 최대 ${value.peakPending}개) · 완료 ${value.completed}건 / 확인 실패 ${value.failed}건 / 조회 실패 ${value.dispatchFailures}건 · ${saturation} · 누적 포화 ${value.saturationEvents}회, ${seconds(value.saturationMillis)}초`;
    } catch {
        if (view === viewEpoch && token && token === requestedToken) element.textContent = '건강 확인 작업자 정보를 불러오지 못했습니다.';
    }
}

async function loadGateInstances() {
    if (!token) return;
    const epoch = ++gateInstancesEpoch, requestedToken = token;
    $('gate-instances-status').textContent = 'Gate 보고를 확인하는 중입니다.';
    $('gate-instances').replaceChildren();
    try {
        const result = await api('/gate-instances');
        if (epoch !== gateInstancesEpoch || token !== requestedToken || !token) return;
        if (!result || typeof result.truncated !== 'boolean' || !Array.isArray(result.instances) || result.instances.length > 50)
            throw new Error('invalid instance report');
        $('gate-instances-status').textContent = result.instances.length
            ? `조회 시점 · 보고 ${result.instances.length}개${result.truncated ? ' · 50개만 표시되어 나머지는 확인되지 않습니다.' : ''}`
            : '보고된 Gate가 없습니다. 보고 설정과 연결 상태를 확인해 주세요.';
        const date = value => value && Number.isFinite(Date.parse(value)) ? new Date(value).toLocaleString('ko-KR') : '기록 없음';
        for (const item of result.instances) {
            if (!item || typeof item.instanceId !== 'string' || typeof item.applicationVersion !== 'string' ||
                typeof item.recoveryProtocol !== 'string' || typeof item.recent !== 'boolean' ||
                typeof item.preserveEnabled !== 'boolean' || typeof item.workerConfigured !== 'boolean' ||
                (item.waitingLeasesEnabled != null && typeof item.waitingLeasesEnabled !== 'boolean')) throw new Error('invalid instance');
            const card = document.createElement('article');
            card.className = 'target gate-instance';
            const title = document.createElement('h3');
            title.textContent = `Gate ${item.instanceId}`;
            const observation = document.createElement('p');
            observation.textContent = `${item.recent ? '30초 이내 보고됨' : '최근 보고 확인 불가'} · 배포 식별자 ${item.deploymentSlot ?? '미지정'} · 마지막 보고 ${date(item.lastSeenAt)} · 버전 ${item.applicationVersion} · 복구 방식 ${item.recoveryProtocol}`;
            const configuration = document.createElement('p');
            const waitingLeases = item.waitingLeasesEnabled == null ? '알 수 없음' : item.waitingLeasesEnabled ? '켜짐' : '꺼짐';
            configuration.textContent = `자체 보고 설정 · Redis 보존 ${item.preserveEnabled ? '켜짐' : '꺼짐'} · 대기 연결 리스 ${waitingLeases} · 이 테넌트 작업자 대상 ${item.workerConfigured ? '포함' : '미포함'}`;
            const schedule = document.createElement('p');
            schedule.textContent = `작업자 전체 실행 · 시작 ${date(item.workerStartedAt)} · 종료 ${date(item.workerFinishedAt)} (Gate 시각, 작업 성공을 의미하지 않음)`;
            card.append(title, observation, configuration, schedule);
            $('gate-instances').append(card);
        }
    } catch {
        if (epoch !== gateInstancesEpoch || token !== requestedToken || !token) return;
        $('gate-instances').replaceChildren();
        $('gate-instances-status').textContent = 'Gate 보고를 불러오지 못했습니다. 다시 확인해 주세요.';
    }
}

async function loadGateInventory() {
    if (!token) return;
    const epoch = ++gateInventoryEpoch, requestedToken = token;
    $('gate-inventory-status').textContent = '예상 식별자를 비교하는 중입니다.';
    $('gate-inventory').replaceChildren();
    try {
        const result = await api('/gate-inventory');
        if (epoch !== gateInventoryEpoch || token !== requestedToken || !token) return;
        if (!result || typeof result.configured !== 'boolean' || !Array.isArray(result.slots) || result.slots.length > 50)
            throw new Error('invalid gate inventory');
        if (!result.configured) {
            if (result.slots.length !== 0 || result.unexpectedRecentReports != null) throw new Error('invalid gate inventory');
            $('gate-inventory-status').textContent = '예상 식별자 목록이 설정되지 않아 비교할 수 없습니다.';
            return;
        }
        if (!result.slots.length || !Number.isSafeInteger(result.unexpectedRecentReports) || result.unexpectedRecentReports < 0)
            throw new Error('invalid gate inventory');
        const items = document.createDocumentFragment();
        for (const item of result.slots) {
            if (!item || typeof item.slot !== 'string' || !/^[A-Za-z0-9._~-]{1,64}$/.test(item.slot) ||
                ![item.totalReports, item.recentReports, item.recentPreserveDisabled, item.recentWorkerConfigured].every(n => Number.isSafeInteger(n) && n >= 0) ||
                item.recentReports > item.totalReports || item.recentPreserveDisabled > item.recentReports || item.recentWorkerConfigured > item.recentReports)
                throw new Error('invalid gate inventory slot');
            const leaseCountsMissing = item.recentWaitingLeasesDisabled == null && item.recentWaitingLeasesUnknown == null;
            if (!leaseCountsMissing && (![item.recentWaitingLeasesDisabled, item.recentWaitingLeasesUnknown].every(n => Number.isSafeInteger(n) && n >= 0) ||
                item.recentWaitingLeasesDisabled + item.recentWaitingLeasesUnknown > item.recentReports)) throw new Error('invalid lease counts');
            const observation = item.recentReports === 0 ? '최근 보고 없음' : item.recentReports > 1 ? `중복 보고 ${item.recentReports}개` : '최근 보고 1개';
            const leaseSummary = leaseCountsMissing ? '대기 리스 집계 확인 불가' :
                `대기 리스 꺼짐 ${item.recentWaitingLeasesDisabled}개 · 설정 알 수 없음 ${item.recentWaitingLeasesUnknown}개`;
            const line = document.createElement('li');
            line.textContent = `${item.slot} · ${observation} · 보존 설정 꺼짐 ${item.recentPreserveDisabled}개 · ${leaseSummary} · 작업자 대상 포함 ${item.recentWorkerConfigured}개 · 보관된 보고 ${item.totalReports}개`;
            items.append(line);
        }
        $('gate-inventory').replaceChildren(items);
        const source = result.source === 'DATABASE' ? `공유 DB 버전 ${result.configVersion}` : result.source === 'ENVIRONMENT' ? '환경 설정' : '기준 미설정';
        $('gate-inventory-status').textContent = `조회 시점 · ${source} · 예상 식별자 ${result.slots.length}개 · 예상 밖 또는 식별자 없는 최근 보고 ${result.unexpectedRecentReports}개`;
    } catch {
        if (epoch !== gateInventoryEpoch || token !== requestedToken || !token) return;
        $('gate-inventory').replaceChildren();
        $('gate-inventory-status').textContent = '예상 식별자 비교를 확인하지 못했습니다. 다시 확인해 주세요.';
    }
}

async function loadWaitingIngress() {
    if (!token) return;
    const epoch = ++waitingIngressEpoch, requestedToken = token;
    $('waiting-ingress-status').textContent = '진입 키 사용을 확인하는 중입니다.';
    try {
        const result = await api('/waiting-ingress');
        if (epoch !== waitingIngressEpoch || token !== requestedToken || !token) return;
        if (!result || result.available !== true || !result.metrics) throw new Error('invalid ingress observation');
        const value = result.metrics;
        if (typeof value.enabled !== 'boolean' || typeof value.alternateConfigured !== 'boolean' ||
            typeof value.observationId !== 'string' || !/^[0-9a-f-]{36}$/i.test(value.observationId) ||
            !Number.isFinite(Date.parse(value.since)) ||
            ![value.primaryAccepted, value.alternateAccepted].every(n => Number.isSafeInteger(n) && n >= 0)) throw new Error('invalid ingress metrics');
        $('waiting-ingress-status').textContent = value.enabled
            ? `관측 ID ${value.observationId} · 시작 ${new Date(value.since).toLocaleString('ko-KR')} · 보조 키 ${value.alternateConfigured ? '설정됨' : '없음'} · 주 키 통과 ${value.primaryAccepted}건 · 보조 키 통과 ${value.alternateAccepted}건`
            : '현재 Gate에서 대기 진입 검증이 꺼져 있습니다.';
    } catch {
        if (epoch === waitingIngressEpoch && token && token === requestedToken) $('waiting-ingress-status').textContent = '현재 Gate의 진입 키 사용을 확인하지 못했습니다.';
    }
}

function refreshGateReports() {
    loadGateInstances();
    loadGateInventory();
    loadWaitingIngress();
}

$('gate-instances-refresh').addEventListener('click', refreshGateReports);

function gateConfigButtons() {
    const canPromoteEnvironment = gateConfig && gateConfig.source === 'ENVIRONMENT';
    const dirty = $('gate-config-slots').value !== gateConfigBaseline;
    $('gate-config-save').disabled = !gateConfig || gateConfigBusy || gateConfigMustReload ||
        (!dirty && !canPromoteEnvironment);
    $('gate-config-reload').disabled = gateConfigBusy;
    $('gate-config-reset').disabled = !gateConfig || gateConfigBusy || gateConfigMustReload || !dirty;
    document.querySelectorAll('[data-gate-config-restore]').forEach(button => {
        button.disabled = !gateConfig || gateConfigBusy || gateConfigMustReload || gateAuditLoading || dirty;
    });
}

function gateConfigView(value) {
    if (!value || !['DATABASE', 'ENVIRONMENT', 'NONE'].includes(value.source) || !Number.isSafeInteger(value.version) || value.version < 0 ||
        (value.source === 'DATABASE' ? value.version < 1 : value.version !== 0) || !Array.isArray(value.slots) || value.slots.length > 50 ||
        !value.slots.every(slot => typeof slot === 'string' && /^[A-Za-z0-9._~-]{1,64}$/.test(slot)) ||
        new Set(value.slots).size !== value.slots.length || [...value.slots].sort().join('\n') !== value.slots.join('\n')) throw new Error('invalid inventory config');
    return value;
}

function gateConfigDescription(value) {
    return value.source === 'DATABASE' ? `공유 DB 설정 · 버전 ${value.version}` : value.source === 'ENVIRONMENT' ? '이 Gate의 환경 설정 · 공유 목록 미저장' : '예상 목록 미설정';
}

async function loadGateInventoryConfig() {
    if (!token || gateConfigBusy) return;
    const epoch = ++gateConfigEpoch, requestedToken = token, originalText = $('gate-config-slots').value;
    const preserveExisting = gateConfig ? originalText !== gateConfigBaseline : originalText.length > 0;
    gateConfigBusy = true;
    gateConfigButtons();
    $('gate-config-status').textContent = '예상 목록을 확인하는 중입니다.';
    try {
        const value = gateConfigView(await api('/gate-inventory/config'));
        if (epoch !== gateConfigEpoch || token !== requestedToken || !token) return;
        const preserve = preserveExisting || $('gate-config-slots').value !== originalText;
        gateConfig = value;
        gateConfigBaseline = value.slots.join('\n');
        gateConfigMustReload = false;
        if (!preserve) $('gate-config-slots').value = gateConfigBaseline;
        $('gate-config-status').textContent = `${gateConfigDescription(value)}${preserve ? ' · 입력을 유지했습니다. 서버 기준과 비교한 뒤 저장하세요.' : ''}`;
    } catch {
        if (epoch !== gateConfigEpoch || token !== requestedToken || !token) return;
        gateConfig = null;
        gateConfigMustReload = true;
        $('gate-config-status').textContent = '예상 목록을 확인하지 못했습니다. 입력을 유지했으며 다시 확인해야 저장할 수 있습니다.';
    } finally {
        if (epoch === gateConfigEpoch && token === requestedToken && token) {
            gateConfigBusy = false;
            gateConfigButtons();
        }
    }
}

$('gate-config-slots').addEventListener('input', gateConfigButtons);
$('gate-config-reload').addEventListener('click', loadGateInventoryConfig);
$('gate-config-reset').addEventListener('click', () => {
    if (!gateConfig || gateConfigBusy || gateConfigMustReload) return;
    $('gate-config-slots').value = gateConfigBaseline;
    $('gate-config-status').textContent = `${gateConfigDescription(gateConfig)} · 입력을 마지막으로 확인한 기준으로 되돌렸습니다.`;
    gateConfigButtons();
});
$('gate-config-form').addEventListener('submit', async event => {
    event.preventDefault();
    if (!token || !gateConfig || gateConfigBusy || gateConfigMustReload ||
        ($('gate-config-slots').value === gateConfigBaseline && gateConfig.source !== 'ENVIRONMENT')) return;
    const submitted = $('gate-config-slots').value;
    const slots = submitted.split(/[\n,]/).map(value => value.trim()).filter(Boolean);
    if (slots.length > 50 || new Set(slots).size !== slots.length || slots.some(value => !/^[A-Za-z0-9._~-]{1,64}$/.test(value))) {
        $('gate-config-status').textContent = '식별자는 중복 없이 최대 50개이며 영문·숫자·._~-만 사용할 수 있습니다.';
        return;
    }
    const epoch = ++gateConfigEpoch, requestedToken = token, version = gateConfig.version;
    const controller = new AbortController(), timeout = setTimeout(() => controller.abort(), 10000);
    gateConfigBusy = true;
    gateConfigButtons();
    $('gate-config-status').textContent = '예상 목록을 저장하는 중입니다.';
    try {
        const value = gateConfigView(await api('/gate-inventory/config', {
            method: 'PUT', signal: controller.signal,
            body: JSON.stringify({expectedVersion: version, slots})
        }));
        if (epoch !== gateConfigEpoch || token !== requestedToken || !token) return;
        if (value.source !== 'DATABASE' || value.version !== version + 1) throw new Error('invalid inventory save');
        const editedDuringSave = $('gate-config-slots').value !== submitted;
        gateConfig = value;
        gateConfigBaseline = value.slots.join('\n');
        gateConfigMustReload = false;
        if (!editedDuringSave) $('gate-config-slots').value = gateConfigBaseline;
        $('gate-config-status').textContent = `${gateConfigDescription(value)} · 저장했습니다.${editedDuringSave ? ' 저장 중 추가한 입력은 유지되며 아직 저장되지 않았습니다.' : ''}`;
        resetGateAudit('이력이 변경되었습니다. 다시 확인해 주세요.');
        loadGateInventory();
    } catch (error) {
        if (epoch !== gateConfigEpoch || token !== requestedToken || !token) return;
        if (error.status === 400) $('gate-config-status').textContent = '식별자와 버전을 확인해 주세요. 입력은 유지됩니다.';
        else {
            gateConfigMustReload = true;
            resetGateAudit('이력이 변경됐을 수 있습니다. 다시 확인해 주세요.');
            $('gate-config-status').textContent = error.status === 409
                ? '다른 설정이 저장되어 충돌했습니다. 입력을 유지한 채 서버 기준을 다시 확인해 주세요.'
                : '저장 결과를 확인하지 못했습니다. 입력을 유지한 채 서버 기준을 다시 확인해 주세요.';
        }
    } finally {
        clearTimeout(timeout);
        if (epoch === gateConfigEpoch && token === requestedToken && token) {
            gateConfigBusy = false;
            gateConfigButtons();
        }
    }
});

function gateAuditButtons() {
    $('gate-config-audit-button').disabled = gateAuditLoading;
    $('gate-audit-newer').disabled = gateAuditLoading || gateAuditPage === 0;
    $('gate-audit-older').disabled = gateAuditLoading || gateAuditNext === null;
}

function resetGateAudit(message) {
    gateAuditEpoch++;
    gateAuditPage = 0;
    gateAuditCursors = [null];
    gateAuditNext = null;
    gateAuditLoading = false;
    $('gate-config-audit').replaceChildren();
    $('gate-config-audit-status').textContent = message;
    gateAuditButtons();
    gateConfigButtons();
}

async function loadGateAudit(page, cursor) {
    if (!token) return;
    const epoch = ++gateAuditEpoch, requestedToken = token;
    gateAuditLoading = true;
    gateAuditButtons();
    gateConfigButtons();
    $('gate-config-audit-status').textContent = '변경 이력을 확인하는 중입니다.';
    try {
        const query = cursor === null ? '' : `?beforeVersion=${encodeURIComponent(cursor)}`;
        const value = await api(`/gate-inventory/config/audit${query}`);
        if (epoch !== gateAuditEpoch || token !== requestedToken || !token) return;
        if (!value || typeof value.truncated !== 'boolean' || !Array.isArray(value.events) || value.events.length > 20 ||
            (value.truncated ? value.events.length !== 20 || !Number.isSafeInteger(value.nextBeforeVersion) : value.nextBeforeVersion != null))
            throw new Error('invalid inventory audit');
        const fragment = document.createDocumentFragment();
        let previousVersion = cursor;
        for (const item of value.events) {
            if (!item || item.actor !== 'LOCAL_ADMIN' || !Number.isSafeInteger(item.version) || item.version < 1 ||
                !Array.isArray(item.slots) || item.slots.length > 50 || !item.slots.every(slot => typeof slot === 'string' && /^[A-Za-z0-9._~-]{1,64}$/.test(slot)) ||
                new Set(item.slots).size !== item.slots.length || [...item.slots].sort().join('\n') !== item.slots.join('\n') ||
                (previousVersion !== null && item.version >= previousVersion) ||
                typeof item.eventId !== 'string' || !/^[0-9a-f-]{36}$/i.test(item.eventId) || !Number.isFinite(Date.parse(item.occurredAt)))
                throw new Error('invalid inventory audit event');
            previousVersion = item.version;
            const line = document.createElement('li');
            const details = document.createElement('span');
            details.textContent = `버전 ${item.version} · ${new Date(item.occurredAt).toLocaleString('ko-KR')} · 로컬 관리자 공유 키 · ${item.slots.length ? item.slots.join(', ') : '빈 목록'} · 이벤트 ID ${item.eventId} `;
            const restore = document.createElement('button');
            restore.type = 'button';
            restore.className = 'quiet';
            restore.dataset.gateConfigRestore = String(item.version);
            restore.textContent = `버전 ${item.version}을 편집란에 불러오기`;
            restore.addEventListener('click', () => {
                if (!token || !gateConfig || gateConfigBusy || gateConfigMustReload || gateAuditLoading || $('gate-config-slots').value !== gateConfigBaseline) return;
                $('gate-config-slots').value = item.slots.join('\n');
                $('gate-config-status').textContent = $('gate-config-slots').value === gateConfigBaseline
                    ? `버전 ${item.version}의 목록은 현재 기준과 같습니다.` : `버전 ${item.version}을 편집란에 불러왔습니다. 확인 후 저장해야 적용됩니다.`;
                gateConfigButtons();
            });
            line.append(details, restore);
            fragment.append(line);
        }
        if (value.truncated && value.nextBeforeVersion !== previousVersion) throw new Error('invalid inventory audit cursor');
        gateAuditPage = page;
        gateAuditCursors = gateAuditCursors.slice(0, page);
        gateAuditCursors[page] = cursor;
        gateAuditNext = value.nextBeforeVersion ?? null;
        $('gate-config-audit').replaceChildren(fragment);
        $('gate-config-audit-status').textContent = value.events.length ? `이력 ${page + 1}페이지 · ${value.events.length}건 · 개인 식별 정보는 기록하지 않습니다.` : '표시할 변경 이력이 없습니다.';
    } catch {
        if (epoch !== gateAuditEpoch || token !== requestedToken || !token) return;
        gateAuditPage = 0;
        gateAuditCursors = [null];
        gateAuditNext = null;
        $('gate-config-audit').replaceChildren();
        $('gate-config-audit-status').textContent = '변경 이력을 확인하지 못했습니다. 다시 확인해 주세요.';
    } finally {
        if (epoch === gateAuditEpoch && token === requestedToken && token) {
            gateAuditLoading = false;
            gateAuditButtons();
            gateConfigButtons();
        }
    }
}

$('gate-config-audit-button').addEventListener('click', () => loadGateAudit(0, null));
$('gate-audit-newer').addEventListener('click', () => {
    if (!gateAuditLoading && gateAuditPage > 0) loadGateAudit(gateAuditPage - 1, gateAuditCursors[gateAuditPage - 1]);
});
$('gate-audit-older').addEventListener('click', () => {
    if (!gateAuditLoading && gateAuditNext !== null) loadGateAudit(gateAuditPage + 1, gateAuditNext);
});

function recoveryPolicyButtons() {
    const ready = recoveryPolicy && !recoveryPolicy.active && recoveryPolicy.localPreserveEnabled && !recoveryPolicyPosting;
    $('recovery-policy-ack').disabled = !ready;
    $('recovery-policy-activate').disabled = !ready || !$('recovery-policy-ack').checked;
    $('recovery-policy-refresh').disabled = recoveryPolicyPosting;
}

function renderRecoveryPolicy(value) {
    if (!value || typeof value.active !== 'boolean' || typeof value.localPreserveEnabled !== 'boolean' ||
        (value.active && (!value.activatedAt || !Number.isFinite(Date.parse(value.activatedAt))))) throw new Error('invalid recovery policy');
    recoveryPolicy = value;
    const date = text => new Date(text).toLocaleString('ko-KR');
    $('recovery-policy-status').textContent = value.active ? `조회 시점 · 적용됨 · 적용 시각 ${date(value.activatedAt)}` : '조회 시점 · 미적용';
    $('recovery-policy-gate').textContent = `현재 Gate 보존 설정: ${value.localPreserveEnabled ? '켜짐' : '꺼짐'} · 전체 Gate의 버전, 설정 및 작업자 실행 여부는 확인하지 않습니다.`;
    if (!value.active) $('recovery-policy-audit').textContent = '적용 이력 없음';
    else if (!value.audit) $('recovery-policy-audit').textContent = '적용 이력을 찾지 못했습니다. DB 기록을 확인해 주세요.';
    else if (value.audit.actor !== 'LOCAL_ADMIN' || typeof value.audit.eventId !== 'string' ||
        !/^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i.test(value.audit.eventId) ||
        !Number.isFinite(Date.parse(value.audit.occurredAt))) $('recovery-policy-audit').textContent = '적용 이력의 형식을 확인할 수 없습니다.';
    else $('recovery-policy-audit').textContent = `적용 이력 · 로컬 관리자 공유 키 · ${date(value.audit.occurredAt)} · 이벤트 ID ${value.audit.eventId} · 개인 식별 정보는 기록하지 않습니다.`;
    $('recovery-policy-ack').checked = false;
    recoveryPolicyButtons();
}

async function loadRecoveryPolicy() {
    if (!token || recoveryPolicyPosting) return;
    const epoch = ++recoveryPolicyEpoch, requestedToken = token;
    recoveryPolicy = null;
    $('recovery-policy-ack').checked = false;
    recoveryPolicyButtons();
    $('recovery-policy-status').textContent = '보호 상태를 확인하는 중입니다.';
    $('recovery-policy-gate').textContent = '';
    $('recovery-policy-audit').textContent = '';
    try {
        const result = await api('/recovery-policy');
        if (epoch !== recoveryPolicyEpoch || token !== requestedToken || !token) return;
        renderRecoveryPolicy(result);
    } catch {
        if (epoch !== recoveryPolicyEpoch || token !== requestedToken || !token) return;
        recoveryPolicy = null;
        recoveryPolicyButtons();
        $('recovery-policy-status').textContent = '보호 상태를 확인하지 못했습니다. 다시 확인해 주세요.';
    }
}

$('recovery-policy-ack').addEventListener('change', recoveryPolicyButtons);
$('recovery-policy-refresh').addEventListener('click', loadRecoveryPolicy);
$('recovery-policy-activate').addEventListener('click', async () => {
    if (!token || !recoveryPolicy || recoveryPolicy.active || !recoveryPolicy.localPreserveEnabled ||
        !$('recovery-policy-ack').checked || recoveryPolicyPosting) return;
    const epoch = ++recoveryPolicyEpoch, requestedToken = token;
    recoveryPolicyPosting = true;
    recoveryPolicyButtons();
    $('recovery-policy-status').textContent = '복구 보호를 적용하는 중입니다.';
    const controller = new AbortController();
    const timeout = setTimeout(() => controller.abort(), 10000);
    try {
        const result = await api('/recovery-policy', {method: 'POST', signal: controller.signal});
        if (epoch !== recoveryPolicyEpoch || token !== requestedToken || !token) return;
        if (!result || result.active !== true) throw new Error('invalid activation result');
        renderRecoveryPolicy(result);
    } catch (error) {
        if (epoch !== recoveryPolicyEpoch || token !== requestedToken || !token) return;
        recoveryPolicy = null;
        $('recovery-policy-ack').checked = false;
        $('recovery-policy-status').textContent = error.status === 409
            ? '적용이 거부되었습니다. 현재 Gate의 보존 설정과 진행 중인 복구를 확인한 뒤 상태를 다시 확인해 주세요.'
            : '적용 결과를 확인하지 못했습니다. 재시도하기 전에 상태를 다시 확인해 주세요.';
        $('recovery-policy-gate').textContent = '';
        $('recovery-policy-audit').textContent = '';
    } finally {
        clearTimeout(timeout);
        if (epoch === recoveryPolicyEpoch && token === requestedToken && token) {
            recoveryPolicyPosting = false;
            recoveryPolicyButtons();
        }
    }
});

function updatePageButtons() {
    $('target-first').disabled = pageTransition || targetPageIndex === 0;
    $('target-previous').disabled = pageTransition || targetPageIndex === 0;
    $('target-next').disabled = pageTransition || targetNextCursor === null;
    $('target-search-submit').disabled = pageTransition;
    $('target-search-clear').disabled = pageTransition;
}

async function load(requestedIndex = targetPageIndex, requestedCursor = targetCursors[requestedIndex] ?? null, requestedPrefix = targetPrefix, forceHealth = false) {
    const view = ++viewEpoch, requestedToken = token;
    if (queueController) {
        queueController.abort();
        document.querySelectorAll('.queue-status').forEach(element => {
            if (element.textContent === '대기열 인원을 불러오는 중입니다.') element.textContent = '대기열 조회가 중단되었습니다. 목록을 새로고침해 주세요.';
        });
    }
    stopClockPoll();
    try {
        const parameters = new URLSearchParams();
        if (requestedCursor) {
            parameters.set('afterTarget', requestedCursor.targetId);
            parameters.set('afterRoute', requestedCursor.routeId);
        }
        if (requestedPrefix) parameters.set('targetPrefix', requestedPrefix);
        const query = parameters.toString();
        const result = await api(`/target-pages${query ? `?${query}` : ''}`);
        const targets = result.targets;
        if (!Array.isArray(targets) || targets.length > 20 || (result.nextCursor !== null &&
            (!result.nextCursor || typeof result.nextCursor.targetId !== 'string' || typeof result.nextCursor.routeId !== 'string'))) throw new Error('대상 목록을 확인할 수 없습니다.');
        if (view !== viewEpoch || !token || token !== requestedToken) return false;
        await loadHealthMonitor(view, requestedToken, forceHealth);
        if (view !== viewEpoch || !token || token !== requestedToken) return false;
        targetPrefix = requestedPrefix;
        targetPageIndex = requestedIndex;
        targetCursors = targetCursors.slice(0, requestedIndex);
        targetCursors[requestedIndex] = requestedCursor;
        targetNextCursor = result.nextCursor;
        updatePageButtons();
        $('target-scope').textContent = `목록 조회 시점 · ${targetPageIndex + 1}페이지, 활성 경로 ${targets.length}개${targetPrefix ? ` · 검색: ${targetPrefix}` : ''} · 자동 확인은 현재 페이지 대상만 확인합니다.`;
        const container = $('targets');
        container.replaceChildren();
        const queueCards = new Map();
        clockCards = new Map();
        if (!targets.length) {
            container.textContent = targetPageIndex ? '이 페이지에 표시할 활성 경로가 없습니다. 이전 페이지를 확인하세요.'
                : targetPrefix ? '검색 조건에 맞는 활성 경로가 없습니다.' : '등록된 대상이 없습니다.';
            if ($('clock-auto-refresh').checked) $('clock-auto-status').textContent = '현재 페이지에 대상이 없어 자동 확인을 대기합니다.';
            return true;
        }
        for (const target of targets) {
            const card = document.createElement('article');
            card.className = 'target';
            const title = document.createElement('h3');
            title.textContent = target.targetId;
            const health = document.createElement('p');
            renderHealth(health, target, target);
            const queueStatus = document.createElement('p');
            queueStatus.className = 'queue-status';
            queueStatus.textContent = '대기열 인원을 불러오는 중입니다.';
            if (!queueCards.has(target.targetId)) queueCards.set(target.targetId, []);
            queueCards.get(target.targetId).push({element: queueStatus, capacity: target.capacity});
            const clockCheck = document.createElement('p');
            clockCheck.className = 'clock-check-status';
            renderClockStatus(clockCheck, target);
            const clockRecovery = document.createElement('div');
            if (target.state === 'TIME_BLOCKED' && target.clockIncidentId) {
                const notice = document.createElement('p');
                notice.textContent = `시각 확인이 중단되어 입장과 자동 만료가 차단되었습니다. 마지막 확인: ${target.clockCheckedAt ?? '알 수 없음'} · 차단 시각: ${target.clockBlockedAt ?? '알 수 없음'}. 모든 Gate와 DB의 시각을 확인한 뒤 재개하세요. 예약·연결 기한은 보정되며 입장의 이용 종료 시각은 연장되지 않습니다.`;
                const resume = document.createElement('button');
                resume.type = 'button';
                resume.textContent = '시각 확인 후 재개';
                resume.addEventListener('click', async () => {
                    resume.disabled = true;
                    try {
                        await api(`/targets/${encodeURIComponent(target.targetId)}/clock-resume`, {
                            method: 'POST',
                            body: JSON.stringify({incidentId: target.clockIncidentId})
                        });
                        status('시각 복구를 요청했습니다. 작업자가 상태를 확인합니다.');
                        await load();
                    } catch (error) {
                        status(error.message);
                    } finally {
                        resume.disabled = false;
                    }
                });
                clockRecovery.append(notice, resume);
            }
            if (!clockCards.has(target.targetId)) clockCards.set(target.targetId, []);
            clockCards.get(target.targetId).push({target, health, clockCheck, clockRecovery});
            const link = document.createElement('a');
            if (target.waitingUrl) {
                const url = new URL(target.waitingUrl);
                if (url.origin === location.origin) {
                    link.href = url.href;
                    link.textContent = '대기 화면 열기';
                    link.target = '_blank';
                    link.rel = 'noopener noreferrer';
                }
            } else link.textContent = '대기 주소가 만료되었거나 만료 정보가 없습니다.';
            const routeExpiry = document.createElement('p');
            const expiry = new Date(target.expiresAt);
            routeExpiry.textContent = target.expiresAt && Number.isFinite(expiry.getTime()) ? `대기 주소 만료: ${expiry.toLocaleString('ko-KR')}` : '대기 주소 만료 정보가 없습니다.';
            const routeNotice = document.createElement('p');
            routeNotice.textContent = '새 대기 주소를 방문자에게 배포하고 경로 토큰을 대상 서버에 적용해야 합니다. 기존 주소는 원래 만료 시각까지만 유효하며, 대상 서버 설정 변경 시 기존 세션에 영향이 있을 수 있습니다.';
            const renewRoute = document.createElement('button');
            renewRoute.type = 'button';
            renewRoute.className = 'quiet';
            renewRoute.textContent = '대기 주소 재발급';
            renewRoute.addEventListener('click', async () => {
                const initialView = viewEpoch, requestedToken = token;
                let renewed = false;
                renewRoute.disabled = true;
                try {
                    const result = await api(`/targets/${encodeURIComponent(target.targetId)}/routes/renew`, {
                        method: 'POST', body: JSON.stringify({routeId: target.routeId})
                    });
                    if (viewEpoch !== initialView || !token || token !== requestedToken) return;
                    if (typeof result?.extended !== 'boolean' || result?.target?.routeId !== target.routeId) throw new Error('재발급 결과를 확인할 수 없습니다.');
                    renewed = true;
                    if (await load()) status(result.extended
                        ? '대기 주소를 재발급했습니다. 방문자에게 새 주소를 배포하고 대상 서버에 경로 토큰을 적용하세요.'
                        : '현재 유효기간의 대기 주소를 확인했습니다. 대상 서버의 설정을 확인하세요.');
                } catch (error) {
                    if (token === requestedToken && (viewEpoch === initialView || (renewed && viewEpoch === initialView + 1)))
                        status(renewed ? '주소는 재발급됐으나 목록을 갱신하지 못했습니다. 새로고침 후 대상 서버 설정을 확인하세요.' : error.message);
                } finally {
                    renewRoute.disabled = false;
                }
            });
            const sessionDeadline = document.createElement('section');
            const deadlineButton = document.createElement('button');
            deadlineButton.type = 'button';
            deadlineButton.className = 'quiet';
            deadlineButton.textContent = '입장 종료 시각 확인';
            const deadlineResult = document.createElement('p');
            deadlineResult.setAttribute('aria-live', 'polite');
            deadlineResult.textContent = '토큰 전환 후 설정 제거 전, 모든 대상 서버 전환과 기존 요청 처리가 끝났는지 확인하세요.';
            deadlineButton.addEventListener('click', async () => {
                const initialView = viewEpoch, requestedToken = token;
                deadlineButton.disabled = true;
                deadlineResult.textContent = '입장 종료 시각을 불러오는 중입니다.';
                try {
                    const result = await api(`/targets/${encodeURIComponent(target.targetId)}/session-deadlines`);
                    if (viewEpoch !== initialView || !token || token !== requestedToken) return;
                    const observed = new Date(result?.observedAt),
                        latest = result?.latestActiveUntil ? new Date(result.latestActiveUntil) : null;
                    if (result?.targetId !== target.targetId || !result.observedAt || !Number.isFinite(observed.getTime()) ||
                        !Number.isSafeInteger(result.activeCount) || result.activeCount < 0 || !Number.isSafeInteger(result.missingDeadlineCount) ||
                        result.missingDeadlineCount < 0 || result.missingDeadlineCount > result.activeCount ||
                        (latest && !Number.isFinite(latest.getTime())) || (result.activeCount > result.missingDeadlineCount && !latest) ||
                        (result.activeCount === result.missingDeadlineCount && latest)) throw new Error('입장 종료 시각을 확인할 수 없습니다.');
                    const details = result.activeCount === 0 ? '현재 세대에 ACTIVE 입장이 없습니다.' :
                        `현재 세대 ACTIVE ${result.activeCount}명 · 가장 늦은 종료 ${latest ? latest.toLocaleString('ko-KR') : '확인 불가'}${result.missingDeadlineCount ? ` · 종료 시각 누락 ${result.missingDeadlineCount}명` : ''}.`;
                    deadlineResult.textContent = `조회 시점 ${observed.toLocaleString('ko-KR')} · ${details} 토큰별 입장은 구분하지 않으며, 서버 전환·기존 요청 완료 및 시각 상태를 별도로 확인해야 합니다.`;
                } catch (error) {
                    if (viewEpoch === initialView && token === requestedToken) deadlineResult.textContent = error.message;
                } finally {
                    deadlineButton.disabled = false;
                }
            });
            const baselineKey = JSON.stringify([target.targetId, target.routeId]);
            const baselineNotice = document.createElement('p');
            baselineNotice.textContent = '모든 대상 서버를 새 토큰으로 전환하고 이전 설정의 진행 중인 요청과 응답을 완전히 비운 뒤 기준을 설정하세요. 기준으로 안전 여부를 자동 판정하지 않습니다.';
            const baselineButton = document.createElement('button');
            baselineButton.type = 'button';
            baselineButton.className = 'quiet';
            baselineButton.textContent = '입장 확인 기준 설정';
            const cohortButton = document.createElement('button');
            cohortButton.type = 'button';
            cohortButton.className = 'quiet';
            cohortButton.textContent = '기준까지 등록된 입장 확인';
            const cohortResult = document.createElement('p');
            cohortResult.setAttribute('aria-live', 'polite');
            const existingBaseline = sessionBaselines.get(baselineKey);
            cohortButton.disabled = !existingBaseline;
            cohortResult.textContent = existingBaseline ? `기준 설정: ${new Date(existingBaseline.observedAt).toLocaleString('ko-KR')} · 다시 조회해 주세요.` : '설정된 기준이 없습니다.';
            baselineButton.addEventListener('click', async () => {
                const initialView = viewEpoch, requestedToken = token;
                sessionBaselines.delete(baselineKey);
                baselineButton.disabled = true;
                cohortButton.disabled = true;
                cohortResult.textContent = '입장 확인 기준을 조회하고 있습니다.';
                try {
                    const result = await api(`/targets/${encodeURIComponent(target.targetId)}/session-deadlines`);
                    if (viewEpoch !== initialView || !token || token !== requestedToken) return;
                    if (result?.targetId !== target.targetId || !result.baselineReady || !result.observedAt || !Number.isFinite(Date.parse(result.observedAt)) ||
                        !Number.isSafeInteger(result.currentEpoch) || result.currentEpoch < 1 || !Number.isSafeInteger(result.currentSequence) || result.currentSequence < 0)
                        throw new Error('대상 건강 상태와 시각을 확인한 뒤 다시 기준을 설정하세요.');
                    sessionBaselines.set(baselineKey, {
                        epoch: result.currentEpoch,
                        sequence: result.currentSequence,
                        observedAt: result.observedAt
                    });
                    cohortResult.textContent = `기준 설정: ${new Date(result.observedAt).toLocaleString('ko-KR')} · 기준까지 등록된 입장을 조회하세요. 이전 서버와 진행 중인 요청·응답이 모두 종료되었는지 별도로 확인해야 합니다.`;
                } catch (error) {
                    if (viewEpoch === initialView && token === requestedToken) cohortResult.textContent = error.message;
                } finally {
                    baselineButton.disabled = false;
                    cohortButton.disabled = !sessionBaselines.has(baselineKey);
                }
            });
            cohortButton.addEventListener('click', async () => {
                const initialView = viewEpoch, requestedToken = token, baseline = sessionBaselines.get(baselineKey);
                if (!baseline) return;
                baselineButton.disabled = true;
                cohortButton.disabled = true;
                cohortResult.textContent = '기준까지 등록된 입장을 확인하고 있습니다.';
                try {
                    const query = new URLSearchParams({
                        routeId: target.routeId,
                        baselineEpoch: String(baseline.epoch),
                        baselineSequence: String(baseline.sequence)
                    });
                    const result = await api(`/targets/${encodeURIComponent(target.targetId)}/session-deadlines?${query}`);
                    if (viewEpoch !== initialView || !token || token !== requestedToken || sessionBaselines.get(baselineKey) !== baseline) return;
                    const observed = new Date(result?.observedAt),
                        latest = result?.latestActiveUntil ? new Date(result.latestActiveUntil) : null;
                    if (result?.targetId !== target.targetId || result.currentEpoch !== baseline.epoch || !result.baselineReady ||
                        !result.observedAt || !Number.isFinite(observed.getTime()) || !Number.isSafeInteger(result.activeCount) || result.activeCount < 0 ||
                        !Number.isSafeInteger(result.missingDeadlineCount) || result.missingDeadlineCount < 0 || result.missingDeadlineCount > result.activeCount ||
                        (latest && !Number.isFinite(latest.getTime())) || (result.activeCount > result.missingDeadlineCount && !latest) ||
                        (result.activeCount === result.missingDeadlineCount && latest)) throw new Error('기준 입장 현황을 확인할 수 없습니다.');
                    const details = result.activeCount === 0 ? '기준까지 등록된 ACTIVE 입장이 없습니다.' :
                        `기준까지 등록된 ACTIVE ${result.activeCount}명 · 가장 늦은 종료 ${latest ? latest.toLocaleString('ko-KR') : '확인 불가'}${result.missingDeadlineCount ? ` · 종료 시각 누락 ${result.missingDeadlineCount}명` : ''}.`;
                    cohortResult.textContent = `기준 ${new Date(baseline.observedAt).toLocaleString('ko-KR')} · 조회 ${observed.toLocaleString('ko-KR')} · ${details} 토큰별 입장은 구분하지 않으며 기존 서버와 요청·응답 종료를 별도로 확인해야 합니다.`;
                } catch (error) {
                    if (viewEpoch === initialView && token === requestedToken) {
                        if (error.status === 409) {
                            sessionBaselines.delete(baselineKey);
                            cohortResult.textContent = '기준이 유효하지 않거나 대상 건강·시각 상태를 확인할 수 없습니다. 상태를 확인한 뒤 기준을 다시 설정하세요.';
                        } else cohortResult.textContent = error.message;
                    }
                } finally {
                    baselineButton.disabled = false;
                    cohortButton.disabled = !sessionBaselines.has(baselineKey);
                }
            });
            sessionDeadline.append(deadlineButton, deadlineResult, baselineNotice, baselineButton, cohortButton, cohortResult);
            const form = document.createElement('form');
            form.className = 'grid';
            const draftKey = JSON.stringify([target.targetId, target.routeId]);
            const draft = targetDrafts.get(draftKey);
            const capacity = input('capacity', target.capacity, 'number'),
                maxWaiting = input('maxWaiting', target.maxWaiting, 'number'),
                seconds = input('useSeconds', target.useSeconds, 'number'),
                landing = input('landingUrl', target.landingUrl, 'url');
            const limit = limitSwitch(target.waitingLimitEnabled, maxWaiting);
            const grace = input('presenceGraceSeconds', target.presenceGraceSeconds, 'number');
            grace.min = '5';
            grace.max = '3600';
            const presence = presenceSwitch(target.presenceDisconnectEnabled, grace);
            if (draft) {
                capacity.value = draft.capacity;
                maxWaiting.value = draft.maxWaiting;
                seconds.value = draft.useSeconds;
                landing.value = draft.landingUrl;
                grace.value = draft.presenceGraceSeconds;
                limit.checkbox.checked = draft.waitingLimitEnabled;
                presence.checkbox.checked = draft.presenceDisconnectEnabled;
                limit.checkbox.dispatchEvent(new Event('change'));
                presence.checkbox.dispatchEvent(new Event('change'));
            }
            const presenceInfo = document.createElement('p');
            presenceInfo.className = 'wide';
            presenceInfo.textContent = '자동 종료는 새 입장부터 적용됩니다. 대상 페이지의 WebSocket 연결을 먼저 활성화해 주세요.';
            landing.readOnly = Boolean(target.landingUrl);
            const save = document.createElement('button');
            save.type = 'submit';
            save.textContent = '설정 저장';
            save.className = 'wide';
            const draftNotice = document.createElement('p');
            draftNotice.className = 'wide target-draft-notice';
            const discard = document.createElement('button');
            discard.type = 'button';
            discard.className = 'quiet wide';
            discard.textContent = '작성 내용 버리고 최신 설정 보기';
            discard.hidden = !draft;

            function showDraftNotice(value) {
                draftNotice.textContent = !value ? '' : value.baseVersion !== target.configVersion
                    ? '다른 설정 변경이 감지되었습니다. 작성 내용은 유지되며 저장 시 충돌할 수 있습니다.'
                    : '저장하지 않은 설정은 페이지 이동과 목록 새로고침에 유지되며 브라우저 새로고침, 로그아웃 또는 탭 종료 시 사라집니다.';
            }

            showDraftNotice(draft);

            function rememberDraft() {
                const value = {
                    baseVersion: targetDrafts.get(draftKey)?.baseVersion ?? target.configVersion,
                    capacity: capacity.value,
                    maxWaiting: maxWaiting.value,
                    useSeconds: seconds.value,
                    landingUrl: landing.value,
                    waitingLimitEnabled: limit.checkbox.checked,
                    presenceDisconnectEnabled: presence.checkbox.checked,
                    presenceGraceSeconds: grace.value
                };
                targetDrafts.set(draftKey, value);
                discard.hidden = false;
                showDraftNotice(value);
            }

            form.addEventListener('input', rememberDraft);
            form.addEventListener('change', rememberDraft);
            discard.addEventListener('click', async () => {
                targetDrafts.delete(draftKey);
                discard.disabled = true;
                try {
                    await load();
                    status('작성 내용을 버리고 최신 설정을 불러왔습니다.');
                } catch (error) {
                    status(error.message);
                } finally {
                    discard.disabled = false;
                }
            });
            form.append(field('동시 입장 정원 (명)', capacity), limit.wrapper, field('최대 대기 인원 (제한 사용 시)', maxWaiting), field('이용 시간 (초)', seconds),
                presence.wrapper, field('연결 중단 유예 시간 (초)', grace), presenceInfo, field('대상 landing URL (최초 설정 후 고정)', landing, true), draftNotice, save, discard);
            form.addEventListener('submit', async event => {
                event.preventDefault();
                save.disabled = true;
                const submittedDraft = targetDrafts.get(draftKey);
                try {
                    await api(`/targets/${encodeURIComponent(target.targetId)}`, {
                        method: 'PUT', body: JSON.stringify({
                            routeId: target.routeId,
                            expectedVersion: submittedDraft?.baseVersion ?? target.configVersion,
                            capacity: Number(capacity.value),
                            maxWaiting: Number(maxWaiting.value),
                            waitingLimitEnabled: limit.checkbox.checked,
                            useSeconds: Number(seconds.value),
                            landingUrl: landing.value,
                            presenceDisconnectEnabled: presence.checkbox.checked,
                            presenceGraceSeconds: Number(grace.value)
                        })
                    });
                    if (targetDrafts.get(draftKey) === submittedDraft) targetDrafts.delete(draftKey);
                    status('설정을 저장했습니다. 기존 입장자는 이용을 유지하고 새 정원은 다음 승격부터 적용됩니다.');
                    await load();
                } catch (error) {
                    status(error.message);
                } finally {
                    save.disabled = false;
                }
            });
            const keyForm = document.createElement('form');
            keyForm.className = 'grid';
            const serviceId = input('serviceId', 'freetour');
            serviceId.pattern = '[A-Za-z0-9._~-]{1,128}';
            if (serviceIdDrafts.has(draftKey)) serviceId.value = serviceIdDrafts.get(draftKey);
            serviceId.addEventListener('input', () => serviceIdDrafts.set(draftKey, serviceId.value));
            const issue = document.createElement('button');
            issue.type = 'submit';
            issue.className = 'quiet service-key-issue';
            issue.textContent = '서비스 키 추가 발급';
            keyForm.append(field('서비스 ID', serviceId), issue);
            keyForm.addEventListener('submit', async event => {
                event.preventDefault();
                issue.disabled = true;
                try {
                    showSecret(await api(`/targets/${encodeURIComponent(target.targetId)}/service-keys`, {
                        method: 'POST',
                        body: JSON.stringify({routeId: target.routeId, serviceId: serviceId.value})
                    }));
                    status('새 키가 발급되었습니다. 이전 키는 계속 유효합니다.');
                } catch (error) {
                    status(error.message);
                } finally {
                    issue.disabled = false;
                }
            });
            const keySection = document.createElement('div');
            const keyNotice = document.createElement('p');
            keyNotice.textContent = '키를 폐기하면 해당 키를 사용하는 대상 서버의 새 요청이 거부됩니다. 교체 키를 먼저 적용하세요.';
            const showKeys = document.createElement('button');
            showKeys.type = 'button';
            showKeys.className = 'quiet';
            showKeys.textContent = '활성 서비스 키 보기';
            const keyList = document.createElement('div');
            const more = document.createElement('button');
            more.type = 'button';
            more.className = 'quiet';
            more.textContent = '키 더 보기';
            more.hidden = true;
            let nextAfter = null;

            async function fetchKeys(reset) {
                if (reset) {
                    keyList.replaceChildren();
                    nextAfter = null;
                }
                const page = await api(`/targets/${encodeURIComponent(target.targetId)}/service-keys${nextAfter ? `?after=${encodeURIComponent(nextAfter)}` : ''}`);
                for (const key of page.keys) {
                    const row = document.createElement('p');
                    const name = document.createElement('span');
                    name.textContent = `서비스 ID: ${key.serviceId} · 키 ID: ${key.keyId} `;
                    const revoke = document.createElement('button');
                    revoke.type = 'button';
                    revoke.className = 'quiet';
                    revoke.textContent = '이 키 폐기';
                    revoke.addEventListener('click', async () => {
                        if (!window.confirm(`서비스 ${key.serviceId}의 키 ${key.keyId}를 폐기할까요? 이 키를 사용하는 새 요청은 거부됩니다.`)) return;
                        revoke.disabled = true;
                        try {
                            await api(`/targets/${encodeURIComponent(target.targetId)}/service-keys/${encodeURIComponent(key.keyId)}/revoke`, {
                                method: 'POST',
                                body: JSON.stringify({routeId: target.routeId, serviceId: key.serviceId})
                            });
                            row.remove();
                            status('서비스 키를 폐기했습니다. 대상 서버의 설정을 확인하세요.');
                        } catch (error) {
                            status(error.message);
                        } finally {
                            revoke.disabled = false;
                        }
                    });
                    row.append(name, revoke);
                    keyList.append(row);
                }
                nextAfter = page.nextAfter;
                more.hidden = !nextAfter;
                if (!keyList.children.length) keyList.textContent = '활성 서비스 키가 없습니다.';
            }

            showKeys.addEventListener('click', async () => {
                showKeys.disabled = true;
                try {
                    await fetchKeys(true);
                } catch (error) {
                    status(error.message);
                } finally {
                    showKeys.disabled = false;
                }
            });
            more.addEventListener('click', async () => {
                more.disabled = true;
                try {
                    await fetchKeys(false);
                } catch (error) {
                    status(error.message);
                } finally {
                    more.disabled = false;
                }
            });
            keySection.append(keyNotice, showKeys, keyList, more);
            const auditSection = document.createElement('div');
            const showAudit = document.createElement('button');
            showAudit.type = 'button';
            showAudit.className = 'quiet service-key-audit';
            showAudit.textContent = '키 변경 이력 보기';
            const auditList = document.createElement('ol');
            const moreAudit = document.createElement('button');
            moreAudit.type = 'button';
            moreAudit.className = 'quiet';
            moreAudit.textContent = '이력 더 보기';
            moreAudit.hidden = true;
            let nextBefore = null;

            async function fetchAudit(reset) {
                if (reset) {
                    auditList.replaceChildren();
                    nextBefore = null;
                    moreAudit.hidden = true;
                }
                const page = await api(`/targets/${encodeURIComponent(target.targetId)}/service-keys/audit${nextBefore ? `?before=${encodeURIComponent(nextBefore)}` : ''}`);
                for (const event of page.events) {
                    const row = document.createElement('li');
                    const actions = {CREATE: '대상 생성·첫 키 발급', KEY_ISSUE: '키 발급', KEY_REVOKE: '키 폐기'};
                    const when = new Date(event.createdAt).toLocaleString('ko-KR');
                    row.textContent = `${when} · ${actions[event.action] ?? '알 수 없는 작업'} · 서비스 ID: ${event.serviceId ?? '정보 없음'} · 키 ID: ${event.keyId ?? '정보 없음'}`;
                    auditList.append(row);
                }
                nextBefore = page.nextBefore;
                moreAudit.hidden = !nextBefore;
                if (!auditList.children.length) {
                    const row = document.createElement('li');
                    row.textContent = '키 변경 이력이 없습니다.';
                    auditList.append(row);
                }
            }

            async function loadAudit(reset) {
                showAudit.disabled = true;
                moreAudit.disabled = true;
                try {
                    await fetchAudit(reset);
                } catch (error) {
                    status(error.message);
                } finally {
                    showAudit.disabled = false;
                    moreAudit.disabled = false;
                }
            }

            showAudit.addEventListener('click', () => loadAudit(true));
            moreAudit.addEventListener('click', () => loadAudit(false));
            auditSection.append(showAudit, auditList, moreAudit);
            card.append(title, health, queueStatus, clockCheck, clockRecovery, routeExpiry, link, routeNotice, renewRoute, sessionDeadline, form, keyForm, keySection, auditSection);
            container.append(card);
        }
        loadQueueStatuses(queueCards, view, requestedToken);
        return true;
    } finally {
        if (view === viewEpoch) beginClockPolling();
    }
}

$('login-form').addEventListener('submit', async event => {
    event.preventDefault();
    token = $('admin-token').value;
    $('admin-token').value = '';
    try {
        if (!await load()) return;
        $('login').hidden = true;
        $('workspace').hidden = false;
        status('로컬 관리자에 연결되었습니다.');
        loadRecoveryPolicy();
        refreshGateReports();
        loadGateInventoryConfig();
    } catch (error) {
        token = '';
        status(error.message);
    }
});
const createForm = $('create-form');
const createLimit = createForm.elements.waitingLimitEnabled;
const createMaximum = createForm.elements.maxWaiting;
const createPresence = createForm.elements.presenceDisconnectEnabled;
const createGrace = createForm.elements.presenceGraceSeconds;
createLimit.addEventListener('change', () => {
    createMaximum.disabled = !createLimit.checked;
});
createPresence.addEventListener('change', () => {
    createGrace.disabled = !createPresence.checked;
});
$('create-form').addEventListener('submit', async event => {
    event.preventDefault();
    const button = event.currentTarget.querySelector('button');
    button.disabled = true;
    try {
        const form = new FormData(event.currentTarget);
        const created = await api('/targets', {
            method: 'POST', body: JSON.stringify({
                targetId: form.get('targetId'),
                serviceId: form.get('serviceId'),
                capacity: Number(form.get('capacity')),
                maxWaiting: Number(createMaximum.value),
                waitingLimitEnabled: createLimit.checked,
                useSeconds: Number(form.get('useSeconds')),
                landingUrl: form.get('landingUrl'),
                presenceDisconnectEnabled: createPresence.checked,
                presenceGraceSeconds: Number(createGrace.value)
            })
        });
        showSecret(created);
        status('대상을 등록했습니다. 정렬 위치에 따라 다른 페이지에 표시될 수 있습니다. 서비스 키를 안전하게 보관하세요.');
        await load();
    } catch (error) {
        status(error.message);
    } finally {
        button.disabled = false;
    }
});
$('refresh').addEventListener('click', async () => {
    try {
        if (await load(targetPageIndex, targetCursors[targetPageIndex] ?? null, targetPrefix, true)) status('목록을 새로고침했습니다.');
    } catch (error) {
        status(error.message);
    }
});

async function changePage(index, cursor, prefix = targetPrefix, message = '대상 페이지를 변경했습니다.') {
    if (pageTransition) return;
    pageTransition = true;
    updatePageButtons();
    try {
        if (await load(index, cursor, prefix)) status(message);
    } catch (error) {
        status(error.message);
    } finally {
        pageTransition = false;
        updatePageButtons();
    }
}

$('target-search-form').addEventListener('submit', event => {
    event.preventDefault();
    const value = $('target-prefix').value;
    if (value && !/^[A-Za-z0-9._~-]{1,128}$/.test(value)) {
        status('대상 ID 접두어 형식을 확인해 주세요.');
        return;
    }
    changePage(0, null, value, value ? '검색 조건을 적용했습니다.' : '검색을 초기화했습니다.');
});
$('target-search-clear').addEventListener('click', () => {
    $('target-prefix').value = '';
    changePage(0, null, '', '검색을 초기화했습니다.');
});
$('target-previous').addEventListener('click', () => {
    if (targetPageIndex > 0) changePage(targetPageIndex - 1, targetCursors[targetPageIndex - 1]);
});
$('target-first').addEventListener('click', () => {
    if (targetPageIndex > 0) changePage(0, null);
});
$('target-next').addEventListener('click', () => {
    if (targetNextCursor) changePage(targetPageIndex + 1, targetNextCursor);
});
$('clock-auto-refresh').addEventListener('change', () => {
    stopClockPoll();
    if (!$('clock-auto-refresh').checked) $('clock-auto-status').textContent = '자동 확인이 꺼져 있습니다.';
    else if (document.hidden) $('clock-auto-status').textContent = '탭이 숨겨져 자동 확인을 일시 중지했습니다.';
    else if (!clockCards.size) $('clock-auto-status').textContent = '등록된 대상이 없어 자동 확인을 대기합니다.';
    else beginClockPolling();
});

function showClockPending() {
    const seconds = Math.max(0, Math.ceil(Math.max(clockNotBefore - performance.now(), sharedClockDelay()) / 1000));
    $('clock-auto-status').textContent = clockNotice(seconds ? `이전 확인에 실패했습니다. 표시된 정보가 오래되었을 수 있습니다. ${seconds}초 후 재시도합니다.` : '시각 상태를 확인하고 있습니다.');
}

document.addEventListener('visibilitychange', () => {
    if (!$('clock-auto-refresh').checked) return;
    stopClockPoll();
    if (document.hidden) $('clock-auto-status').textContent = '탭이 숨겨져 자동 확인을 일시 중지했습니다.';
    else beginClockPolling();
});
$('clear-secret').addEventListener('click', () => {
    $('secret-output').textContent = '';
    $('secret-section').hidden = true;
});
$('logout').addEventListener('click', () => {
    viewEpoch++;
    gateInstancesEpoch++;
    gateInventoryEpoch++;
    waitingIngressEpoch++;
    gateConfigEpoch++;
    gateAuditEpoch++;
    gateAuditPage = 0;
    gateAuditCursors = [null];
    gateAuditNext = null;
    gateAuditLoading = false;
    gateConfig = null;
    gateConfigBusy = false;
    gateConfigMustReload = false;
    gateConfigBaseline = '';
    $('gate-config-slots').value = '';
    $('gate-config-status').textContent = '';
    $('gate-config-audit-status').textContent = '';
    $('gate-config-audit').replaceChildren();
    gateConfigButtons();
    gateAuditButtons();
    $('waiting-ingress-status').textContent = '';
    $('gate-instances-status').textContent = '';
    $('gate-instances').replaceChildren();
    $('gate-inventory-status').textContent = '';
    $('gate-inventory').replaceChildren();
    recoveryPolicyEpoch++;
    recoveryPolicy = null;
    recoveryPolicyPosting = false;
    $('recovery-policy-ack').checked = false;
    recoveryPolicyButtons();
    $('recovery-policy-status').textContent = '';
    $('recovery-policy-gate').textContent = '';
    $('recovery-policy-audit').textContent = '';
    token = '';
    healthMonitorNextCheck = 0;
    if (queueController) queueController.abort();
    stopClockPoll();
    $('clock-auto-refresh').checked = false;
    clockCards = new Map();
    targetDrafts = new Map();
    serviceIdDrafts = new Map();
    sessionBaselines = new Map();
    targetPageIndex = 0;
    targetCursors = [null];
    targetNextCursor = null;
    targetPrefix = '';
    $('target-prefix').value = '';
    pageTransition = false;
    updatePageButtons();
    $('clock-auto-status').textContent = '자동 확인이 꺼져 있습니다.';
    $('target-scope').textContent = '';
    $('secret-output').textContent = '';
    $('secret-section').hidden = true;
    $('targets').replaceChildren();
    $('health-monitor-status').textContent = '';
    $('workspace').hidden = true;
    $('login').hidden = false;
    status('연결을 해제했습니다.');
});
