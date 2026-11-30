/** 대상 서버의 퇴장 처리가 완료된 경우에만 종료 화면으로 이동한다. */
export function createExitController({ request, navigate, report, setBusy = () => {} }) {
  let pending = false;
  return {
    async exit() {
      if (pending) return;
      pending = true;
      setBusy(true);
      report('이용을 종료하고 있습니다.');
      try {
        const response = await request('/trafficgate/release', {
          method: 'POST', credentials: 'same-origin', cache: 'no-store',
          redirect: 'error', signal: AbortSignal.timeout(5000)
        });
        if (response.status !== 204) throw new Error('release unavailable');
        navigate('/trafficgate-ended.html');
      } catch {
        report('이용 종료를 확인하지 못했습니다. 다시 시도해 주세요.');
      } finally {
        pending = false;
        setBusy(false);
      }
    }
  };
}

if (typeof document !== 'undefined') {
  const button = document.querySelector('#gate-exit');
  const status = document.querySelector('#gate-exit-status');
  if (button && status) {
    const controller = createExitController({
      request: (...args) => fetch(...args),
      navigate: url => window.location.assign(url),
      report: message => { status.textContent = message; },
      setBusy: busy => { button.disabled = busy; }
    });
    button.addEventListener('click', () => controller.exit());
    button.disabled = false;
  }
}
