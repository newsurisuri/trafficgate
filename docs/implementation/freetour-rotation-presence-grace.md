# 연결 유예 시간과 freetour 키 교체 시험

대상의 연결 중단 자동 종료를 켠 상태에서 Chrome, 로컬 Gate, PostgreSQL·Redis와 별도 freetour Worker를 연결했다. 같은 서비스 ID의 새 키를 발급하고 같은 대상 origin·세션 서명 키·Gate 경로를 유지하며 Worker를 교체한다. 테스트는 브라우저를 `about:blank`로 이동시켜 기존 WebSocket을 **정상 종료**하고, DB의 연결 기록이 사라진 뒤 실제 시간의 경과를 관찰한다. 실제 사용자 데이터나 서비스 키는 사용하지 않는다.

## 확인한 두 경우

- **12초 유예 이내 복구:** 이전 Worker를 중지하고 새 키의 Worker를 시작한 뒤 기존 키를 폐기했다. 브라우저는 기록된 연결 종료 시각으로부터 12초 전에 기존 입장으로 재접속했다. 원래 종료 시각에서 12초가 지난 뒤에도 WebSocket 한 개와 `ACTIVE` 입장이 유지됐고 다음 방문자는 계속 `WAITING`이었다. 이용 만료 시각은 바뀌지 않았다. 사용자가 퇴장하자 다음 방문자는 `RESERVED`가 됐다.
- **5초 유예 초과:** 브라우저 연결 종료 후 이전 Worker를 중지하고 기다렸다. 자동 작업자가 기존 입장을 `EXPIRED`로 처리하고 다음 방문자를 `RESERVED`로 예약했다. 이후 새 키의 Worker를 시작하고 기존 키를 폐기한 뒤 브라우저가 원래 페이지에 접근했지만, 이미 만료된 입장은 403으로 거부됐다.

두 번째 경우의 만료 원인은 연결 종료 후 유예 시간이 지나도록 재연결하지 않은 것이다. 키를 폐기한 것 자체가 입장을 만료시킨 것은 아니다. 만료와 다음 예약은 유예 시간이 되는 정확한 순간이 아니라 작업자가 처리하는 시점에 반영된다. 다음 방문자의 예약은 방문자가 수락하지 않으면 기존 예약 만료 정책을 따른다.

## 실행과 한계

빌드된 로컬 freetour 사본과 의존성, Chrome, PostgreSQL·Redis 및 `.env`를 준비하고 프로젝트 루트에서 실행한다.

```sh
set -a
. ./.env
set +a
TRAFFICGATE_INTEGRATION_TESTS=true TRAFFICGATE_BROWSER_TESTS=true ./gradlew test \
  --tests '*WaitingBrowserIntegrationTest.shortDisconnectDuringKeyRotationKeepsAdmissionAndQueueOrder' \
  --tests '*WaitingBrowserIntegrationTest.disconnectBeyondGraceDuringKeyRotationExpiresAdmissionAndPromotesNext'
```

두 시나리오를 포함한 `WaitingBrowserIntegrationTest` 10건이 모두 통과했다. 이 결과는 각 조건의 로컬 기능 검증이며 운영 환경의 무중단 교체나 정확한 지연 시간을 보장하지 않는다.

시험은 한 브라우저 탭, Gate 한 대 및 루프백 HTTP에서 실행했다. 브라우저를 `about:blank`로 이동시켜 정상 연결 종료를 유도하므로, Gate 강제 종료·네트워크 단절·리스 만료로 발생하는 지연과 다중 탭 또는 다중 Gate 상황을 재현하지 않는다. 별도 자동 작업자는 테스트용 200ms 주기로 실행하고 건강 확인 기한은 120초로 설정했다. 실제 HTTPS, 로드밸런서, 다중 호스트·Gate, 운영 비밀 배포와 지속 부하는 검증하지 않았다. 서버 강제 중단 시에는 연결 리스 만료 후 유예 시간이 적용돼 이 시험보다 회수가 늦을 수 있다.

## 보안 검토

- SC-AUTH·SC-TEST: PASS (시험 범위). 유예 시간 만료 후 기존 브라우저 세션으로 새 Worker에 접근할 수 없고 다음 대기자는 예약된다. 유예 이내 재연결에서는 기존 입장과 만료 시각이 유지된다.
- SC-OPS: 부분 구현. 실제 장애, 운영 TLS·로드밸런서·다중 호스트 및 비밀 배포는 별도 검증이 필요하다.
- SC-INPUT·SC-DB·SC-API·SC-LOG·SC-FILE·SC-SER·SC-CRYPTO·SSRF: N/A. 제품 코드와 데이터베이스 스키마, 인증 및 암호화 구현을 변경하지 않았다.
