# freetour 서비스 키 교체 시험

PostgreSQL·Redis를 사용하는 실제 로컬 Gate와 빌드된 freetour 실험 사본의 별도 Worker 프로세스로 서비스 키 교체를 검증한다. 실제 서비스 키나 사용자 데이터가 아닌 테스트용 자격과 방문자를 사용한다.

## 확인한 흐름

1. 이전 서비스 키를 사용하는 Worker가 입장 코드를 Gate와 교환해 freetour 세션 쿠키를 발급한다.
2. 같은 서비스 ID로 새 키를 발급하고, 같은 Gate 경로와 같은 `TRAFFICGATE_SESSION_KEY`를 사용하는 별도 Worker를 새 키로 시작한다. 두 Worker 모두 기존 쿠키로 보호 페이지에 접근할 수 있다.
3. 새 서비스 키가 맞더라도 세션 서명 키가 다른 Worker는 기존 쿠키를 401로 거부한다. 서비스 키와 세션 서명 키는 다른 역할이다.
4. 이전 서비스 키를 폐기한 뒤 이전 Worker의 보호 페이지와 퇴장 요청은 503으로 실패 닫힘이다. Gate가 폐기된 서비스 키를 401로 거부하면 freetour는 이를 503으로 변환한다. 새 Worker는 기존 쿠키를 받아 입장을 계속 검증한다. 기존 입장의 만료 시각은 변하지 않는다.
5. 새 Worker에서 같은 입장 코드의 교환 요청을 재시도하면 같은 활성 입장을 유지한다. 감사 이력에는 새 키 발급과 이전 키 폐기가 기록된다.
6. 새 Worker로 퇴장하면 Gate 입장이 종료되고 동일 쿠키의 이후 보호 페이지 요청은 403이 된다.

세션 유지가 필요하면 서비스 키를 교체하면서 freetour의 `TRAFFICGATE_SESSION_KEY`, Gate 경로 토큰 및 서비스 ID를 임의로 변경하지 않는다. 서명 키의 안전한 교체·기존 세션을 허용하는 키 회전 기능은 구현하지 않았다. 서비스 키 유출 등으로 세션 서명 키까지 유출된 경우에는 연속성보다 해당 키의 폐기가 우선이며 기존 세션을 다시 발급해야 한다.

## 실행과 한계

프로젝트에 빌드된 로컬 freetour Worker와 의존성, PostgreSQL·Redis 및 `.env`를 준비한 뒤 프로젝트 루트에서 실행한다.

```sh
set -a
. ./.env
set +a
TRAFFICGATE_INTEGRATION_TESTS=true TRAFFICGATE_FREETOUR_TESTS=true \
  ./gradlew test --tests '*TargetServerApiIntegrationTest.freetourKeepsAdmissionAcrossServiceKeyRotation'
```

한 Gate와 같은 루프백 호스트의 서로 다른 포트에서 실행되는 Worker 세 개를 사용한다. 테스트용 HTTP 클라이언트가 첫 Worker의 세션 쿠키를 다른 Worker 요청에 직접 넣는다. 관리자의 발급·폐기는 이 테스트에서 인증된 테넌트 컨텍스트의 서비스 호출로 수행하며, 관리자 HTTP API와 두 Gate에서의 폐기 전파는 [다중 Gate 서비스 키 교체 시험](multiprocess-key-rotation.md)에서 따로 검증한다.

이 HTTP 클라이언트 시험은 실제 브라우저의 쿠키 전달, 운영 HTTPS·로드밸런서·다중 호스트, 비밀 저장소와 실제 사이트 배포를 검증하지 않는다. 실제 Chrome을 사용한 별도의 로컬 시나리오는 [브라우저 키 교체 시험](freetour-browser-key-rotation.md)을 참고한다. 서로 다른 Worker가 같은 세션 서명 키를 공유하는 설정은 테스트가 명시적으로 제공하며, 새 서비스 키가 대상 서버에 자동 배포되는 기능도 없다. 운영 환경에서는 안전한 비밀 주입과 같은 origin의 배포 전략을 별도로 준비해야 한다.

서비스 키 교체 시험을 포함한 `TargetServerApiIntegrationTest` 13건이 PostgreSQL·Redis 및 로컬 freetour Worker를 사용해 모두 통과했다.

## 보안 검토

- SC-AUTH·SC-TEST: PASS (로컬 시험 범위). 폐기된 키의 Worker는 보호 요청과 퇴장에 실패하고, 새 키와 같은 세션 서명 키를 사용하는 Worker는 기존 입장을 유지한다. 다른 세션 서명 키를 사용하면 기존 쿠키가 거부된다.
- SC-LOG·SC-API: PASS (시험 범위). 합성 서비스 비밀이 landing 응답 헤더에 포함되지 않고 감사 이력에 키 식별자가 기록되는지 확인한다. Worker 프로세스 출력은 테스트에서 버린다.
- SC-OPS: 부분 구현. 운영 비밀 배포·회전, TLS, 실제 브라우저 및 여러 호스트는 별도 검증이 필요하다.
- SC-INPUT·SC-DB·SC-FILE·SC-SER·SC-CRYPTO·SSRF: N/A. 제품 코드와 데이터베이스 스키마를 변경하지 않았다.
