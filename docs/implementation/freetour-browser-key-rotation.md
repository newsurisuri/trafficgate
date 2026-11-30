# 브라우저에서 freetour 서비스 키 교체 시험

실제 Chrome, PostgreSQL·Redis를 사용하는 로컬 Gate, 빌드된 freetour 실험 사본의 Worker를 연결한다. 테스트 데이터와 임시 브라우저 프로필만 사용한다. 서비스 키 교체를 자동화하거나 실제 freetour에 배포하지 않는다.

## 확인한 흐름

1. Chrome에서 Gate 대기 화면에 접속한 방문자가 자동 입장한 후 freetour에 도착한다. 대상 페이지 WebSocket 연결이 확인되고 세션 쿠키는 JavaScript의 `document.cookie`에 노출되지 않는다.
2. 관리자 HTTP API에서 같은 서비스 ID의 새 키를 발급한다. 기존 Worker를 중지하고 **같은 대상 origin**에서 새 키와 기존 세션 서명 키·Gate 경로를 가진 Worker를 시작한다. 브라우저가 쿠키를 직접 전달하며, 새로고침 후에도 기존 입장과 시험용 `localStorage` 값이 유지된다.
3. 관리자 API에서 이전 키를 폐기한다. 폐기된 키의 Worker를 다시 실행해 새로고침하면 Chrome에 503이 표시되고 Gate 입장은 유지된다. 이후 새 키의 Worker로 복구하면 같은 브라우저에서 입장과 `localStorage`가 다시 확인된다. 입장 만료 시각은 변경되지 않고 중복 입장도 생성되지 않는다.
4. 같은 브라우저에서 이용 종료를 누르면 입장이 `RELEASED`가 되고, 별도로 자동 승격 작업자를 시작한 뒤 다음 대기자가 `RESERVED`가 된다.

브라우저에 503이 표시된 단계는 폐기된 키를 계속 사용하는 Worker가 요청을 처리하는 상황을 의도적으로 재현한 것이다. 교체할 때는 새 키를 대상 Worker에 먼저 적용하고 확인한 뒤 이전 키를 폐기해야 한다. freetour의 세션 서명 키가 다르면 기존 쿠키는 거부되며, 그 경우의 별도 HTTP Worker 시험은 [freetour 서비스 키 교체](freetour-key-rotation.md)에 기록했다.

## 실행과 한계

빌드된 로컬 freetour 사본과 의존성, Chrome, PostgreSQL·Redis 및 `.env`를 준비하고 프로젝트 루트에서 실행한다. 기본 Chrome 경로가 다르면 `TRAFFICGATE_CHROME_BIN`으로 지정한다.

```sh
set -a
. ./.env
set +a
TRAFFICGATE_INTEGRATION_TESTS=true TRAFFICGATE_BROWSER_TESTS=true \
  ./gradlew test --tests '*WaitingBrowserIntegrationTest.browserKeepsFreetourSessionAcrossServiceKeyRotation'
```

단일 컴퓨터의 루프백 HTTP, Gate 한 대 및 순차적으로 중지·재시작하는 Worker를 사용한다. 중지와 재시작 사이에 공백이 있으므로 무중단 배포 시험이 아니다. Gate와 대상은 같은 `127.0.0.1` 호스트의 다른 포트를 사용한다. 브라우저 쿠키는 포트별로 분리되지 않으므로 이 시험은 서로 다른 호스트 사이의 쿠키 격리를 검증하지 않는다. 이 시험에서는 대상의 연결 중단 자동 종료가 꺼져 있으며, Gate 건강 확인 기한을 테스트 설정으로 연장했다. 자동 종료를 켠 별도 시험은 [연결 유예 시간과 키 교체](freetour-rotation-presence-grace.md)를 참고한다. 실제 HTTPS, 로드밸런서, 다중 호스트·Gate 및 운영 비밀 배포는 별도 검증이 필요하다.

키 교체 시나리오를 포함한 `WaitingBrowserIntegrationTest` 8건이 모두 통과했다.

## 보안 검토

- SC-AUTH·SC-TEST: PASS (로컬 시험 범위). 폐기된 키로 실행하는 Worker는 기존 브라우저 세션의 보호 요청을 거부하고, 새 키의 Worker는 Gate에서 입장을 검증한다. 브라우저의 HttpOnly 세션 쿠키 자동 전달과 JavaScript 비노출을 확인한다.
- SC-OPS: 부분 구현. 이 시험에서는 Worker 중단 없는 배포, 운영 TLS 및 비밀 배포·관리, 연결 중단 자동 종료 활성화 상태를 시험하지 않았다.
- SC-INPUT·SC-DB·SC-API·SC-LOG·SC-FILE·SC-SER·SC-CRYPTO·SSRF: N/A. 제품 코드와 데이터베이스 스키마, 인증 및 암호화 구현을 변경하지 않았다.
