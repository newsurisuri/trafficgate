# 자동 수락 모듈

`auto-claim.mjs`는 인증된 대기 연결에서 받은 상태가 `RESERVED`일 때 별도의 버튼 없이 claim API를 호출합니다. 중복 이벤트는 같은 모듈 인스턴스에서 한 요청으로 합치고, 여러 탭이나 새로고침 후에도 입장 ID에 기반한 같은 멱등 키를 사용합니다. 일시적인 네트워크 오류, 429 또는 5xx에는 최대 세 번 시도합니다. 요청당 기본 제한 시간은 3초입니다. 코드는 브라우저 저장소나 로그에 기록하지 않고 성공 콜백에만 전달합니다.

```javascript
import { createAutoClaim } from './auto-claim.mjs';

const abort = new AbortController();
const handleStatus = createAutoClaim({
  routeToken,
  csrfToken: () => currentCsrfToken,
  signal: abort.signal,
  onAdmitted: async ({ code, exchangeUntil }) => {
    // 신뢰할 수 있는 대상 연동에서 코드 교환과 이동을 수행한다.
  }
});

// 인증된 WebSocket의 본인 상태 이벤트를 받으면 handleStatus(status)를 호출한다.
// 화면이 정리될 때 abort.abort()로 미완료 콜백을 차단한다.
```

대기 WebSocket 상태를 자동 수락에 연결하는 `waiting-socket.mjs`도 제공됩니다. `createWaitingSocket`에 `routeToken`, `csrfToken`, `onStatus`, `onAdmitted`를 전달하고 `start()`를 호출합니다. 화면 종료 시 `stop()`을 호출하면 연결과 처리 중인 수락을 정리합니다. 일시적 연결 종료에는 재접속하며 정책 위반 종료에는 재접속하지 않습니다.

`UNAVAILABLE`은 해당 연결의 연속된 상태 조회 실패가 시작됐을 때 전달되는 알림이며 주기적인 heartbeat가 아닙니다. 클라이언트는 이전 상태와 자동 수락 재시도를 비우고, 서버가 확인한 새 `QUEUE_STATUS`를 보낼 때까지 기다립니다. 복구 후 기존과 같은 순번도 다시 전달되며, 연결이 끊기면 새 연결에서 상태를 확인합니다.

대상 서버용 코드 교환 API와 로컬 대상 URL 관리가 구현되어 있고 freetour 실험 사본에서 코드 교환을 검증했습니다. 이 모듈의 `onAdmitted`는 자동으로 이동하지 않으므로 자체 화면에서는 검증된 대상 주소를 사용해 이동을 완성해야 합니다. 제공되는 Gate 대기 화면은 등록된 landing URL로 자동 이동합니다. React와 Vue에서는 컴포넌트 생명주기에 맞춰 시작·정지할 수 있습니다. 콜백이 실패하거나 네트워크가 끊기면 같은 멱등 키로 다시 시도합니다. 로컬 전체 흐름은 [실행 안내](../../docs/implementation/local-mvp-guide.md)를 참고하세요.

`node --test clients/queue-client/*.test.mjs`로 모듈을 검증합니다.
