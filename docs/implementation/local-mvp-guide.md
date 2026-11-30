# Traffic Gate 로컬 MVP 실행과 완료 기준

이 문서는 개인 학습용으로 Gate 한 대와 별도 freetour 실험 Worker를 같은 컴퓨터에서 실행한다. 사용자는 Gate에서 대기한 뒤 자동 입장하고, Worker가 Gate에서 입장 상태를 확인한다. 실제 freetour나 운영 환경에는 적용하지 않는다. 프로젝트 루트의 [README](../../README.md)와 [대상 서버 연동](freetour-target-integration.md)에 상세 조건이 있다.

## 1. 준비

- Java 17, Node.js 22.13 이상, npm, Docker Compose, Chrome을 준비한다. 최초 의존성 설치에는 네트워크가 필요하다.
- 예시는 Gate `127.0.0.1:8080`, freetour `127.0.0.1:8787`, PostgreSQL `127.0.0.1:5432`, Redis `127.0.0.1:6379`를 사용한다. 포트 충돌 시 각 주소를 일관되게 변경한다.
- 루트 `.env`에 `TRAFFICGATE_POSTGRES_PASSWORD`를 설정한다. 기존 PostgreSQL 볼륨이 있다면 최초 생성 당시의 비밀번호를 사용해야 한다. 파일은 다른 사람에게 공유하거나 저장소에 추가하지 않는다.
- 다음 명령은 프로젝트 루트에서 실행한다. 기존 볼륨과 데이터는 삭제하지 않는다.

```sh
set -a
. ./.env
set +a
docker compose up -d
docker compose ps

cd integrations/freetour-local
npm ci
npm run build
cd ../..
```

PostgreSQL과 Redis의 상태가 `healthy`인지 확인한다. `npm ci`는 이 사본의 설치된 의존성을 재구성한다. 패키지 설치가 이미 완료되어 있다면 빌드부터 진행해도 된다.

## 2. Gate 실행

처음 한 번만 다음 명령으로 **로컬 시험용** `.env.mvp`를 만든다. 파일이 이미 있으면 덮어쓰지 않고 실패한다. 재시작할 때 새로 생성하지 말고 같은 키를 사용한다. 기존 경로, 대기 쿠키와 미교환 코드는 서명·암호화 키를 바꾸면 사용할 수 없거나 영향을 받을 수 있다.

```sh
(
  umask 077
  set -C
  {
    printf 'TRAFFICGATE_ROUTE_SIGNING_KEY=%s\n' "$(openssl rand -base64 32)"
    printf 'TRAFFICGATE_VISITOR_HMAC_KEY=%s\n' "$(openssl rand -base64 32)"
    printf 'TRAFFICGATE_CODE_ENCRYPTION_KEY=%s\n' "$(openssl rand -base64 32)"
    printf 'TRAFFICGATE_PRESENCE_SIGNING_KEY=%s\n' "$(openssl rand -base64 32)"
    printf 'TRAFFICGATE_LOCAL_ADMIN_KEY=%s\n' "$(openssl rand -base64 32 | tr '+/' '-_' | tr -d '=\n')"
  } > .env.mvp
)
```

이 파일은 Git 무시 대상이다. 파일이 이미 있다면 내용을 확인·보존하고 그대로 사용한다. 기존 시험 데이터를 유지하려면 기존 키도 유지해야 한다. 이후 Gate를 시작할 때마다 같은 터미널에서 다음을 실행한다.

```sh
set -a
. ./.env
. ./.env.mvp
set +a
export TRAFFICGATE_ADMIN_ENABLED=true
export TRAFFICGATE_ADMIN_TENANT=local-learning
export TRAFFICGATE_WORKER_TENANTS=local-learning
export TRAFFICGATE_PUBLIC_ORIGIN=http://127.0.0.1:8080
export TRAFFICGATE_ROUTE_KEY_ID=local-v1
export TRAFFICGATE_ALLOW_LOCAL_DESTINATION=true
export TRAFFICGATE_TARGET_REQUIRE_HTTPS=false
export SERVER_ADDRESS=127.0.0.1
export TRAFFICGATE_ADMIN_TOKEN_HASH="$(printf %s "$TRAFFICGATE_LOCAL_ADMIN_KEY" | shasum -a 256 | cut -d ' ' -f 1)"
./gradlew bootRun
```

이 설정은 HTTP와 단일 관리자 사용을 허용하는 **루프백 시험용**이다. 관리자 키는 `.env.mvp`의 `TRAFFICGATE_LOCAL_ADMIN_KEY` 값이다. 관리자 페이지에 입력하며 다른 사람에게 전달하지 않는다. 위 터미널을 열어 둔다.

## 3. 대상 등록과 Worker 설정

1. 브라우저에서 `http://127.0.0.1:8080/admin/index.html`을 열고 관리자 키를 입력한다.
2. 대상 ID와 서비스 ID에 예를 들어 `freetour`를 입력하고, landing URL을 `http://127.0.0.1:8787/trafficgate/landing`으로 지정한다. 정원은 10명, 이용 시간은 1800초로 설정하고 대기 인원 상한은 끈다. 연결 중단 자동 종료는 켜고 유예 시간은 30초로 설정한다. Worker의 WebSocket 설정을 아래와 같이 활성화해야 하며, 설정 변경은 새 입장부터 적용된다. 같은 ID가 이미 있다면 다른 시험용 ID를 사용한다. landing URL은 최초 설정 후 고정되므로 포트를 먼저 확인한다.
3. 등록 직후 표시되는 **서비스 ID, 키 ID, 서비스 키**를 안전하게 보관한다. 서비스 키는 한 번만 표시된다. 대상 카드의 `대기 화면 열기` 링크에서 `route=` 뒤 경로 토큰을 확인한다. 대기 주소 전체를 브라우저로 전달할 수 있지만 Worker 설정에는 `route` 값만 사용한다.
4. 두 번째 터미널에서 `integrations/freetour-local`로 이동한다. 사본에 `.env.mvp-worker`가 없다면 접근 권한을 소유자만 읽고 쓸 수 있게 만들어 아래 값을 편집기로 입력한다. 이미 있으면 내용을 덮어쓰지 말고 사용하는 대상을 확인한다. 각 값은 한 줄이며 `<...>`를 실제 값으로 바꾼다. 세션 키는 `openssl rand -base64 32`로 별도 생성한다.

```text
TRAFFICGATE_GATE_ORIGIN=http://127.0.0.1:8080
TRAFFICGATE_ALLOW_INSECURE_LOCAL=true
TRAFFICGATE_ROUTE_TOKEN=<위 대기 주소의 route 값>
TRAFFICGATE_SERVICE_ID=<등록 시 표시된 서비스 ID>
TRAFFICGATE_KEY_ID=<등록 시 표시된 키 ID>
TRAFFICGATE_SERVICE_SECRET=<등록 시 표시된 서비스 키>
TRAFFICGATE_SESSION_KEY=<별도로 생성한 32바이트 Base64 키>
TRAFFICGATE_PRESENCE_ENABLED=true
```

`.env.mvp-worker`는 사본의 `.gitignore`에 포함되며 비밀이므로 공유·커밋하지 않는다. 생성할 때는 예를 들어 해당 디렉터리에서 `(umask 077; set -C; : > .env.mvp-worker)`를 실행한다. 이미 파일이 있으면 실패한다. 에디터가 파일 권한을 변경하지 않았는지도 확인한다. Gate와 Worker의 세션 키는 서로 다른 역할이므로 예시에서 생성한 값을 재사용하지 않는다.

5. Worker를 실행한다. 환경 파일의 절대 경로만 명령행에 전달되며 파일의 비밀값은 명령 인자로 넣지 않는다.

```sh
npm run start -- --port 8787 --env-file "$PWD/.env.mvp-worker"
```

Worker를 이 터미널에서 계속 실행한다. 안내하는 `--env-file` 방식은 빌드된 실제 Worker와 별도 모의 Gate를 연결하는 시험으로 확인했다. Worker 설정을 바꾼 뒤에는 재시작한다.

## 4. 브라우저로 확인

관리 화면의 `대기 화면 열기`를 누르면 정원에 빈자리가 있는 방문자는 자동 입장해 freetour 플래너로 이동한다. 주소에 입장 코드가 남지 않아야 하고, 직접 `/planner.html`에 들어간 새 브라우저 프로필은 입장 없이 보호 페이지를 열 수 없어야 한다.

대기를 눈으로 확인하려면 관리 화면에서 정원을 일시적으로 1명으로 바꾸고, 서로 쿠키를 공유하지 않는 두 브라우저 프로필을 사용한다. 첫 방문자가 입장 중일 때 두 번째는 대기 화면에 남아 순번과 앞 인원을 볼 수 있다. 두 번째 화면을 새로고침해도 같은 쿠키를 유지하면 순번을 다시 확인한다. 첫 방문자가 `이용 종료`를 누르면 두 번째가 자동 입장한다. 시험 후 원하면 정원을 10명으로 되돌린다. 같은 프로필의 여러 탭은 같은 방문자 쿠키를 사용하므로 독립된 방문자 시험이 아니다.

예상 대기 시간은 최근 승격 관측이 충분하지 않으면 `계산 중`이다. 로그인 기능이 구현된 실제 대상 서비스는 이 실험에 포함되어 있지 않다. 이용 시간은 대상 서버의 코드 교환부터 흐르므로 향후 로그인 시간도 그 안에 포함된다. 완료 후 두 터미널의 프로세스를 종료할 수 있으며, Docker 볼륨·대상·발급된 키는 자동으로 삭제되지 않는다.

## MVP 완료 기준과 최근 확인

아래는 **로컬 학습용 범위**의 기준이다. 테스트가 통과한 조건과 미확인 범위를 함께 적었다. 테스트 결과는 실행 환경에 따라 달라질 수 있다.

| 기준 | 최근 확인 | 범위와 남은 확인 |
| --- | --- | --- |
| 대상 등록과 정원·이용 시간 설정 | 통과: Chrome 관리자 화면 및 관리자 API | 로컬 단일 관리자만 확인 |
| 새로고침 후 순번 유지, 자동 입장, 보호 페이지, 퇴장과 다음 승격 | 통과: Chrome·Gate·실제 freetour Worker | 루프백 HTTP의 단일 Gate; 별도 호스트 HTTPS는 미검증 |
| 상한을 켜지 않은 101번째 대기자 | 통과: Chrome 시험 | 무제한 트래픽 처리 보장은 아님 |
| 예약·입장 정원, 만료·퇴장 후 승격 | 통과: PostgreSQL·Redis 자동 승격 및 입장 시험 | 작업자 주기에 따른 지연 존재 |
| 입장 10명과 대기 100명 | 통과: 110명을 등록해 10명이 실제 입장하고 100명이 대기한 뒤 한 명의 퇴장과 다음 승격을 확인 | PostgreSQL·Redis와 내부 서비스를 사용하는 단일 Gate 시험; 110개의 실제 브라우저 시험은 아님 |
| 동시 요청과 100개 WebSocket | 통과: 합성 요청과 WebSocket에서 입장 또는 예약 10명, 대기 90명 | 방문자 총 100명 시험이며 두 Spring 컨텍스트가 한 JVM 공유 |
| Gate 두 프로세스의 승격과 Redis 연결 장애 복구 | 통과: 독립 JVM 두 개, 로컬 Redis 연결 차단·복원 | Redis 자체 중지·부분 유실·한쪽만의 네트워크 분리는 해당 시험 범위 밖 |
| 연결 중단 후 자동 종료 | 통과: Chrome 연결 종료와 다음 방문자 승격 | 해당 설정은 새 입장부터 적용; 운영 환경 연결 장애는 별도 확인 |
| 이용 시간과 로그인 시간의 관계 | 통과: 코드 교환 시 시작하고 재검증으로 늘어나지 않는 입장 시험 | 실제 로그인 서버가 없으므로 로그인 과정 자체는 미검증 |
| 로컬 수동 실행 절차 | 2026-11-08: 안내서의 키 생성과 설정으로 Gate를 `bootRun`하고 Worker를 `npm run start -- --env-file`로 실행. 관리자 페이지·공개 자산 HTTP 200, 입장 없는 보호 페이지 HTTP 401 확인 | 임시 시험 키와 대상이 등록되지 않은 가상 경로를 사용했다. 브라우저 제어 호스트가 제공되지 않아 화면에서 대상 등록과 두 방문자의 수동 흐름은 확인하지 못함 |

2026-11-08 재검증에서 브라우저·관리자·자동 승격·복구 시험 21개, 100명 부하·두 프로세스 장애·이용 시간 시험 4개와 입장 10명·대기 100명 시험 1개가 통과했고, 건너뛴 시험은 없었다. 브라우저 클라이언트 단위 시험 31개와 환경 파일을 사용하는 별도 Worker 연결 시험도 통과했다. 100명 합성 등록은 해당 한 번의 실행에서 100건 모두 최초 응답 200이었으나, 요청 제한을 시험용으로 높였고 다른 부하·장애·TLS 조건을 포함하지 않는다. 이는 처리량 보증이나 이전 측정 결과를 대체하는 성능 합격 기준이 아니다.

## 자동 시험 재실행

PostgreSQL·Redis가 실행 중이고 freetour 사본을 빌드한 상태에서 프로젝트 루트에서 실행한다. Chrome이 기본 macOS 경로에 없다면 `TRAFFICGATE_CHROME_BIN`을 설정한다. 통합 시험은 임의의 시험 테넌트와 데이터를 만들고 그 범위를 정리한다. 부하·다중 프로세스 보고서는 `build/reports/trafficgate-load/`의 최신 결과를 덮어쓴다.

```sh
set -a
. ./.env
set +a

node --test clients/queue-client/*.test.mjs
TRAFFICGATE_INTEGRATION_TESTS=true TRAFFICGATE_BROWSER_TESTS=true ./gradlew test \
  --tests '*WaitingBrowserIntegrationTest.refreshRetainsPositionThenAutomaticallyEntersFreetour' \
  --tests '*WaitingBrowserIntegrationTest.localAdminCreatesAndEditsTargetInBrowser' \
  --tests '*WaitingBrowserIntegrationTest.browserCanJoinAsTheOneHundredAndFirstWaitingVisitorByDefault' \
  --tests '*WaitingBrowserIntegrationTest.lastBrowserDisconnectExpiresAdmissionAndPromotesNextVisitor' \
  --tests '*QueueAutoPromotionIntegrationTest' --tests '*QueueRecoveryIntegrationTest' \
  --tests '*LocalAdminApiIntegrationTest.createsUpdatesAndAuditsOnlyAuthenticatedTenantConfiguration' \
  --tests '*LocalAdminApiIntegrationTest.reducingCapacityKeepsReservationsAndBlocksFurtherPromotion'

TRAFFICGATE_INTEGRATION_TESTS=true TRAFFICGATE_LOAD_TESTS=true TRAFFICGATE_MULTIPROCESS_TESTS=true ./gradlew test \
  --tests '*QueueLoadIntegrationTest.measureBurstWebSocketsAndTargetVerificationAcrossTwoGates' \
  --tests '*QueueMultiprocessIntegrationTest.twoProcessesPromoteDuringArrivalsAndRecoverFromRedisDisconnect' \
  --tests '*AdmissionIntegrationTest.admissionTimeStartsAtExchangeAndDoesNotRestartOnLaterVerification' \
  --tests '*AdmissionIntegrationTest.expiredClaimAndCodeCannotActivateAndExpirationReleasesCapacity'

cd integrations/freetour-local
node --test test/*.test.mjs
node --test test/traffic-gate-worker.e2e.mjs
```

통합 시험을 켜면 Gradle은 이전 시험 결과를 재사용하지 않는다. 실행 후 `build/reports/tests/test/`에서 통과·실패·건너뛴 수를 확인한다. 각 명령의 결과 파일은 다음 Gradle 시험 실행으로 대체될 수 있다.

## 다음 작업과 한계

대기 연결이 오래 끊긴 방문자의 순번 자동 만료 정책은 아직 없다. Redis 복구가 시작되면 기존 세대의 대기·예약·입장은 만료되므로 방문자가 다시 등록해야 한다. 현재 Redis 후순위 부분 유실의 즉시 감지, 운영용 관리자 권한, 실제 HTTPS 및 프록시를 거친 공개 환경 시험, 서비스 비밀 자동 관리와 운영 알림은 완성되지 않았다. [다중 프로세스 복구 시험](multiprocess-recovery-load.md)과 [로컬 부하 측정](local-load-baseline.md)을 참고한다.
