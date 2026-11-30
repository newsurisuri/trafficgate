# 로컬 freetour 전환 통합 관측

로컬 실험에서 프록시의 요청 소진, 실행 중인 Worker의 설정, Gate의 입장 기준을 한 흐름으로 확인한다. [요청 전환 프록시](freetour-local-proxy-drain.md), [인스턴스 설정 진단](freetour-instance-diagnostics.md), [경로 토큰 전환](freetour-route-transition.md)을 먼저 읽는다. 이 도구는 라우팅이나 입장 상태를 변경하지 않는다.

## 준비

Gate와 관리 API, 별도 Worker들, 로컬 프록시를 실행한다. 프록시에서 신규 Worker를 활성화하고 이전 Worker를 소진한 후 `status`의 `processId`와 최신 `revision`을 기록한다. 각 신규 Worker에는 서로 다른 인스턴스 ID와 진단 비밀을 설정한다. 이전 Worker가 다른 경로로 직접 요청을 받지 않는지와 실제 인스턴스 목록은 운영자가 별도로 확인한다.

실험 사본 디렉터리에서 아래 환경 변수를 설정한다. 비밀과 경로 토큰은 신뢰할 수 있는 환경에서 안전하게 공급하며 명령 인자나 로그에 넣지 않는다. 제어 비밀, 관리자 토큰, 각 진단 비밀은 서로 달라야 하고 세션·서비스 키와도 별도로 준비한다.

| 환경 변수 | 값 |
| --- | --- |
| `TRAFFICGATE_GATE_ORIGIN` | Gate의 `http://127.0.0.1:<port>` origin |
| `TRAFFICGATE_ALLOW_INSECURE_LOCAL` | 로컬 HTTP 시험에서 `true` |
| `TRAFFICGATE_ROUTE_TOKEN` | 신규 Worker에 설정한 현재 서명 경로 토큰 |
| `TRAFFICGATE_ALTERNATE_ROUTE_TOKEN` | 전환 중 신규 Worker에 설정한 대체 토큰. 없으면 비운다. 기존 `TRAFFICGATE_PREVIOUS_ROUTE_TOKEN`도 사용할 수 있다. |
| `TRAFFICGATE_SESSION_KEY` | 신규 Worker의 세션 서명 키 |
| `TRAFFICGATE_DIAGNOSTIC_URLS` | 신규 Worker의 직접 origin 목록. 각 주소는 `http://127.0.0.1:<port>`이며 쉼표로 구분한다. |
| `TRAFFICGATE_EXPECTED_INSTANCE_IDS` | 위 주소와 같은 순서의 Worker ID 목록 |
| `TRAFFICGATE_DIAGNOSTIC_SECRETS` | 위 주소와 같은 순서의 서로 다른 진단 비밀 목록. 공통 비밀 `TRAFFICGATE_DIAGNOSTIC_SECRET`은 사용하지 않는다. |
| `TRAFFICGATE_LOCAL_PROXY_CONTROL_PORT` / `TRAFFICGATE_LOCAL_PROXY_CONTROL_SECRET` | 프록시의 제어 포트와 비밀 |
| `TRAFFICGATE_LOCAL_PROXY_PROCESS_ID` / `TRAFFICGATE_LOCAL_PROXY_REVISION` | 확인한 프록시 프로세스 ID와 최신 revision |
| `TRAFFICGATE_CUTOVER_DRAINED_NODE_IDS` | 소진한 이전 프록시 노드 ID 목록 |
| `TRAFFICGATE_CUTOVER_TARGET_ID` / `TRAFFICGATE_CUTOVER_ROUTE_ID` | 관측할 Gate 대상 ID와 경로 UUID |
| `TRAFFICGATE_CUTOVER_ADMIN_TOKEN` | 해당 테넌트의 로컬 관리자 토큰 |

Gate, 프록시 제어 포트와 각 Worker 포트는 서로 달라야 한다. 프록시의 모든 노드는 소진할 이전 노드 목록이나 진단할 신규 Worker 목록 중 하나에 포함되어야 하며 두 목록은 겹칠 수 없다. 두 목록의 합계는 최대 16개다. 신규 Worker ID와 주소의 포트가 프록시 설정과 일치해야 한다.

## 기준 기록과 재확인

`TRAFFICGATE_CUTOVER_BASELINE_RECEIPT`를 비운 상태에서 실행한다.

```sh
node scripts/observe-local-cutover.mjs
```

도구는 프록시 상태를 여러 차례 확인하고, 신규 Worker의 ID와 토큰·서명 키·Gate 설정을 진단한다. Gate에는 현재 경로 토큰의 서명과 만료, 인증된 테넌트, 대상, 경로 ID 및 경로 활성 상태를 확인한다. 이어 대상의 입장 기준을 기록하고 해당 기준 이전 입장의 수와 이용 기한을 조회한다. 응답에 토큰과 키 원문은 출력하지 않는다. 관리자 API 호출의 호출 제한 처리를 위한 Redis 기록은 발생할 수 있다.

완료 시 `observationComplete: true`, `mode: "capture"`, 기준과 `baselineReceipt`가 반환된다. `baseline.activeCount`는 기록된 기준 범위에서 아직 입장 중인 인원이며 `missingDeadlineCount`는 그중 기한이 없는 인원이다. `latestActiveUntil`은 기한이 있는 입장의 가장 늦은 기한이다. `capturedAt`과 `checkedAt`은 각각 기준 기록과 마지막 조회 시각이다. 성공 종료 코드 0은 관측이 완료됐다는 의미이며 입장 인원이 0이라는 의미가 아니다.

기존 입장이 종료된 뒤 같은 환경에서 기록한 `baselineReceipt`를 `TRAFFICGATE_CUTOVER_BASELINE_RECEIPT`로 공급해 다시 실행한다. `mode: "recheck"` 결과는 최초 기준을 계속 사용하므로 이후에 등록된 방문자는 그 기준에 포함하지 않는다. 최초 receipt는 보관해야 하며 재확인 결과가 새 receipt를 발급하지는 않는다. receipt는 서명되지만 암호화되지 않은 운영 기록이므로 안전하게 취급한다. 프록시 프로세스나 revision, 대상·경로, Worker 주소·목록·관련 비밀 또는 설정이 바뀌면 기존 receipt는 거부되므로 새 기준을 기록해야 한다.

어느 단계에서든 확인이 불가능하거나 값이 달라지면 기준 없이 실패 단계와 `observationComplete: false`를 반환하고 종료 코드 1을 사용한다. 설정 또는 receipt가 잘못되면 종료 코드 2다. 어떤 결과에서도 `removalAuthorized`는 `false`다.

## 관측의 한계

이 확인은 분산 잠금이나 설정 변경 승인 절차가 아니다. 각 조회는 별도 요청이므로 마지막 확인 직후에도 다른 관리자가 설정을 바꾸거나 프록시를 교체할 수 있다. 도구는 지정하지 않은 프록시·Worker나 직접 요청, 이전 프록시 프로세스의 요청, 운영체제에 남은 데이터, 응답 이후의 백그라운드 작업 또는 Gate에 직접 연결된 WebSocket을 발견하지 못한다. Worker의 보고는 신뢰할 수 있는 로컬 인스턴스와 개별 비밀을 전제로 하며 독립적인 호스트 증명은 아니다.

현재 토큰은 Gate에서 검증하지만 대체 토큰의 유효성이나 Worker의 서비스 키까지 검증하지 않는다. 관측 시각은 Gate와 실행 호스트 간 차이가 30초 이내여야 한다. 프록시 소진과 입장 기준을 함께 확인해도 이전 설정을 안전하게 제거할 수 있다고 자동 판정하지 않는다. 실제 제거 직전에 운영자가 전체 인스턴스, 직접 접근 차단, 진행 중 작업과 입장 상태 및 변경 경쟁을 확인해야 한다. 운영 환경에 바로 적용하는 도구가 아니다.

## 보안과 시험 범위

Gate 관리자 API는 기존 로컬 관리자 인증 및 Origin 제한을 사용한다. 새 경로 검증은 입력 형식을 확인하고 서명된 경로의 테넌트와 대상을 조회하며, 토큰은 POST 본문으로 전달하고 응답에 포함하지 않는다. 신규 관측 도구는 루프백 주소만 허용하고 리다이렉트, 긴 응답과 시간 초과를 거부한다. receipt는 제어 비밀을 사용한 HMAC으로 기준 및 설정에 묶으며 독립적인 권한 부여 수단이 아니다. 비밀의 생성·보관, 로그 설정과 로컬 호스트 보안은 운영자의 책임이다.

단위 시험은 다른 프록시 revision, 누락된 노드, Worker 포트 불일치, 진단 변경, Gate의 경로 거부, 오래된 기준 및 receipt 변조에서 보수적으로 실패하는지 확인한다. 로컬 연결 시험은 실제 프록시와 Worker를 사용한다. Chrome·Gate·PostgreSQL·Redis 통합 시험은 프록시 전환 뒤 기준을 기록하고 기존 입장 종료 후 동일 기준을 재확인한다.
