# Traffic Gate

여러 방문자의 URL 접근을 대기열로 관리하기 위한 Spring Boot 프로젝트입니다.

Java 기본 패키지와 Gradle 그룹은 `per.surisuri.trafficgate`입니다.

처음 실행할 때는 [Traffic Gate와 freetour 로컬 실행 튜토리얼](docs/tutorials/local-trafficgate-freetour.md)을 따라 데이터베이스 준비부터 관리자 등록, 대기 및 자동 입장까지 확인할 수 있습니다. 기존 검증 결과와 제한은 [로컬 MVP 실행과 완료 기준](docs/implementation/local-mvp-guide.md)에 정리했습니다.

## 요구 사항

- Java 17
- Gradle Wrapper 최초 실행 시 Gradle 배포본 및 의존성을 내려받을 수 있는 환경
- 로컬 PostgreSQL·Redis 실행 시 Docker Compose

## 실행과 테스트

```bash
./gradlew test
```

로컬 PostgreSQL과 Redis를 준비하려면 Docker를 실행한 뒤 `TRAFFICGATE_POSTGRES_PASSWORD` 환경 변수를 설정하고 `docker compose up -d`를 실행합니다. 이 구성은 로컬 개발용이며 두 서비스의 포트는 로컬 호스트에만 공개됩니다.

Gate의 PostgreSQL 연결은 서버 측 잠금 대기 제한을 기본 4초로 설정합니다. 잠금이 오래 지속되면 요청이 실패하거나 재시도될 수 있으며, Gate가 강제 종료된 뒤에도 DB가 그 연결의 잠금 대기를 끝낼 수 있도록 하기 위한 설정입니다. 적용 범위와 장애 시험은 [outbox 반영 중 Gate 종료](docs/implementation/outbox-crash-lock-timeout.md)를 참고하세요.

`.env`에 `TRAFFICGATE_POSTGRES_PASSWORD`를 설정한 경우, 실제 저장소 연동 테스트와 애플리케이션 시작은 다음과 같이 실행합니다. `.env`는 Git에 포함하지 않습니다.

```bash
set -a
. ./.env
set +a
TRAFFICGATE_INTEGRATION_TESTS=true ./gradlew test
./gradlew bootRun
```

통합 테스트는 DB·Redis와 별도 프로세스의 현재 상태에 의존하므로, `TRAFFICGATE_INTEGRATION_TESTS=true`이면 Gradle이 이전 테스트 성공 결과를 재사용하지 않고 요청한 테스트를 다시 실행합니다. freetour Worker를 사용하는 시험은 실행 전에 실험 사본에서 `npm run build`를 수행해야 합니다.

현재 대기·예약·입장·만료 도메인 상태 전이와 PostgreSQL·Redis를 이용하는 내부 대기 등록·FIFO 예약·outbox 반영이 구현되어 있습니다. 내부 입장 서비스는 예약 수락, 코드 교환, 대상 서비스의 입장 확인 및 명시적 퇴장을 처리합니다. 대상별 건강 확인, outbox 자동 반영, 기한이 지난 예약·입장 만료와 Redis 불일치 시 세대별 재초기화도 내부 작업자로 처리합니다. 건강 상태나 Redis 메타데이터를 확인할 수 없거나 동기화가 밀려 있으면 등록, 승격 및 신규 입장을 거부합니다.

작업자는 `TRAFFICGATE_WORKER_TENANTS`에 쉼표로 지정된 테넌트만 처리하며, 기본값은 빈 목록입니다. 예를 들어 `TRAFFICGATE_WORKER_TENANTS=tenant-a,tenant-b`로 설정합니다. 기본 실행 간격은 2초이고 `TRAFFICGATE_WORKER_DELAY_MS`로 변경할 수 있습니다. 테넌트는 순차적으로, 각 테넌트의 서로 다른 대상은 Gate 인스턴스당 기본 2개까지 병렬 처리하며 `TRAFFICGATE_WORKER_PARALLELISM`으로 1~8 범위에서 조정할 수 있습니다. 같은 대상의 작업은 기존 DB 잠금으로 직렬화됩니다. 건강 상태 유효기간은 5초이며 `TRAFFICGATE_HEALTH_VALIDITY_SECONDS`로 설정할 수 있습니다. Redis 연결 timeout은 1초입니다. 복구 시 기존 세대의 대기·예약·입장 기록은 만료되며 기존 순번은 복원되지 않습니다. 테넌트·대상 수와 처리 시간, DB 연결 풀 크기에 따라 실제 주기는 길어질 수 있습니다.

Gate별 상태를 실험적으로 확인하려면 각 Gate에서 `TRAFFICGATE_INSTANCE_REPORT_ENABLED=true`와 `TRAFFICGATE_INSTANCE_REPORT_TENANT=<테넌트>`를 설정합니다. 관리 화면은 명시적으로 보고한 Gate만 보여주므로 전체 인스턴스나 요청 경로를 보장하지 않습니다. 보고 주기·기록 정리·시각과 작업자 상태의 의미는 [Gate 인스턴스 보고 실험](docs/plans/gate-instance-reporting.md)을 확인하세요.

Gate 자체 보고에는 대기 WebSocket 리스 설정도 표시합니다. 구형 보고는 알 수 없음으로 나타나며, 설정이 켜진 보고만으로 모든 연결이 추적된다고 판단하거나 대기자를 자동 만료하지 않습니다.

대기 API와 WebSocket에 프록시가 주입하는 자격을 검사하는 기능은 기본 비활성입니다. 활성화 조건과 네트워크·기존 연결의 한계는 [대기 요청 진입 검증](docs/implementation/waiting-ingress-guard.md)을 참고하세요.

로컬 관리자 화면은 현재 Gate에서 관리자 테넌트의 주·보조 진입 키가 검사에 통과한 누적 건수를 보여줍니다. 프로세스 재시작 시 초기화되고 전체 Gate나 모든 프록시의 전환 완료를 뜻하지 않습니다.

관리자가 정한 Gate 식별자와 보고를 비교하려면 각 보고 Gate에 `TRAFFICGATE_INSTANCE_REPORT_SLOT`을 지정하고 관리자 화면에서 예상 목록을 저장합니다. 공유 목록이 없는 경우에만 관리자 Gate의 `TRAFFICGATE_INSTANCE_REPORT_EXPECTED_SLOTS`를 초기 기준으로 사용합니다. 이는 수동 설정과 자체 보고의 비교이며 실제 배포 경로의 완전성을 검증하지 않습니다.

기한이 임박한 대상은 별도 건강 확인 작업자가 추가로 검사합니다. 기본적으로 Gate당 4개 병렬 작업과 실행·대기 합계 128개 상한을 사용하며, 검증에 실패하거나 포화되면 건강 기한을 연장하지 않습니다. 설정과 검증 한계는 [독립 대상 건강 확인](docs/implementation/independent-health-monitor.md)을 참고하세요.

건강 확인 작업자의 Gate별 점유와 포화 횟수·시간은 프로세스 단위로 집계됩니다. 단일 테넌트 로컬 관리자는 화면에서, 공유 Gate의 운영자는 로그에서 확인할 수 있습니다. 접근 범위와 누적값의 의미는 [건강 확인 작업자 지표](docs/implementation/health-monitor-metrics.md)를 참고하세요.

현재 검사는 Redis 메타데이터와 DB·Redis의 현재 대기 선두를 비교합니다. 후순위 항목의 유실을 즉시 감지하거나 Redis 장애가 시작되는 순간 모든 노드를 차단한다고 보장하지 않습니다. Redis와 DB 사이의 지연, 서비스 재시작 및 부하 조건에서의 차단 시간은 별도로 검증해야 합니다.

작업자는 대상의 Redis 연결 실패나 불일치 등을 관찰하면 보수적으로 해당 대상을 복구 상태로 전환합니다. 일시적인 Redis 연결 실패도 이전 대기열이 만료되는 결과로 이어질 수 있습니다. DB 잠금·트랜잭션 시간 초과와 Spring이 일시적 데이터 접근 오류로 분류한 실패는 Redis 유실로 간주하지 않고 다음 작업에서 다시 시도합니다. 이 분류에는 일부 Redis 시간 초과도 포함될 수 있습니다. 자동 복구가 처리하지 못한 경우에는 건강 상태가 만료되면 등록과 승격이 중단됩니다. 이전 세대 Redis 키와 완료 outbox의 자동 정리 및 운영 알림은 아직 구현되지 않았습니다.

입장 코드를 발급하려면 `TRAFFICGATE_CODE_ENCRYPTION_KEY`에 Base64로 인코딩한 32바이트 비밀키를 설정해야 합니다. 키가 없으면 애플리케이션은 시작하지만 코드 발급은 실패합니다. 여러 Gate는 같은 키를 안전하게 공유해야 하며 코드 재전달 기간 중 키를 임의로 변경하면 재전달할 수 없습니다. 키의 안전한 저장·배포와 회전 기능은 아직 구현되지 않았습니다. 테스트에는 실제 운영 키가 아닌 고정된 테스트 전용 키를 사용합니다.

서비스 인증 정보는 테넌트와 대상에 귀속된 키 식별자·SHA-256 해시로 저장하고 교환·검증·퇴장에 사용합니다. 로컬 관리자에서 키를 추가 발급하고 개별 폐기할 수 있습니다. 서비스 키는 예측하기 어려운 고강도 난수로 발급해야 하며 자동 회전 및 비밀관리 시스템 연동은 아직 없습니다. 공개 claim API는 방문자 쿠키를 검증한 뒤 내부 서비스에 식별자를 전달합니다. 코드 교환 기한은 기본 30초이며 `TRAFFICGATE_EXCHANGE_SECONDS`로 변경할 수 있습니다. 대상 이용 시간은 DB의 대상별 `use_seconds` 기본값 30분을 사용합니다. 이 시간은 대상 서버의 최초 코드 교환 시점부터 계산하므로 **로그인에 걸리는 시간도 포함**되며, 로그인이나 재검증으로 만료 시각이 연장되지 않습니다.

대상 서버는 다음 서버 간 API를 사용합니다. 모든 요청은 `Authorization: Bearer <서비스 키>`, `X-TrafficGate-Service`, `X-TrafficGate-Key-Id` 헤더를 포함해야 합니다. 공개 경로는 테넌트·대상 식별에 사용하며 인증 수단은 아닙니다.

| 요청 | 용도 |
| --- | --- |
| `POST /api/v1/gates/{서명경로}/target/codes/exchange` | JSON `code`와 `Idempotency-Key`로 일회용 코드를 입장 ID·만료 시각으로 교환 |
| `POST /api/v1/gates/{서명경로}/target/admissions/{입장ID}/verify` | 현재 입장 유효성 확인 |
| `POST /api/v1/gates/{서명경로}/target/admissions/{입장ID}/release` | 입장 종료. 같은 종료 요청은 멱등 처리 |

서버 간 API는 기본적으로 HTTPS를 요구하고 프록시 전달 헤더를 신뢰하지 않습니다. `TRAFFICGATE_TARGET_REQUIRE_HTTPS=false`는 로컬 테스트 전용입니다. 코드 교환 JSON은 고정 `Content-Length`가 필요하며 1,024바이트를 넘거나 전송 인코딩을 사용하는 요청은 거부합니다. 대상 서버는 보호 요청마다 verify를 호출하고, 거부·오류·타임아웃 시 접근을 거부해야 합니다. 서명 경로가 만료되거나 폐기되면 서버 간 API도 사용할 수 없습니다.

대상 서버 요청의 Redis 제한은 방문자 요청과 분리되며 기본값은 테넌트당 분당 60,000회, 직접 접속 IP당 분당 6,000회입니다. `TRAFFICGATE_TARGET_RATE_LIMIT_PER_TENANT`와 `TRAFFICGATE_TARGET_RATE_LIMIT_PER_CLIENT`로 조정할 수 있습니다. 이 값은 부하 시험으로 검증된 처리량이 아닙니다. 각 요청에서 키를 검증하고 업무 트랜잭션에서도 키를 재확인하므로 DB 부하 측정이 필요합니다.

서명된 공개 경로를 이용한 방문자 쿠키 발급, 대기 등록 및 현재 순번 조회 API가 추가되었습니다. `GET /api/v1/gates/{서명경로}/visitor`로 방문자 쿠키와 CSRF 토큰을 받은 다음, 같은 출처에서 CSRF 쿠키와 `X-XSRF-TOKEN` 헤더를 포함해 `POST /api/v1/gates/{서명경로}/entries`를 호출합니다. `GET /api/v1/gates/{서명경로}/entries/me`는 현재 상태, 순번과 앞 인원을 반환합니다. 상태가 `RESERVED`이면 같은 쿠키와 CSRF 토큰, `Idempotency-Key` 헤더로 `POST /api/v1/gates/{서명경로}/admissions/{입장ID}/claim`을 호출해 입장 코드를 받을 수 있습니다. 같은 멱등 키의 재시도는 동일한 코드와 기한을 반환합니다. 예상 대기 시간은 같은 대상·세대의 최근 승격 간격을 지수 이동 평균으로 추정합니다. 15분 이내 최소 3건과 최소 10초의 관측 구간이 필요하며, 최근 관측이 오래되었거나 예측이 7일을 넘으면 `null`입니다. 조기 퇴장이나 입장 패턴 변화에 따라 달라질 수 있습니다. DB에 저장되는 방문자 식별자는 쿠키 원문이 아닌 HMAC 값입니다.

공개 경로 API에는 `TRAFFICGATE_PUBLIC_ORIGIN`, `TRAFFICGATE_ROUTE_KEY_ID`, `TRAFFICGATE_ROUTE_SIGNING_KEY`, `TRAFFICGATE_VISITOR_HMAC_KEY` 설정이 필요합니다. 두 키는 각각 별도로 생성한 Base64 인코딩 32바이트 비밀이어야 합니다. 이전 경로 서명 키를 함께 허용하려면 `TRAFFICGATE_PREVIOUS_ROUTE_KEY_ID`와 `TRAFFICGATE_PREVIOUS_ROUTE_SIGNING_KEY`를 설정할 수 있습니다. 공개 경로는 인증 수단이 아니며, 서명을 검증한 뒤 테넌트별 DB에서 활성화 여부도 확인합니다. 쿠키는 Secure·HttpOnly·SameSite=Strict로 발급하므로 브라우저 이용에는 HTTPS가 필요합니다.

Redis 요청 제한은 기본적으로 테넌트당 1분 1,000회, 직접 접속 IP당 1분 100회이며 `TRAFFICGATE_RATE_LIMIT_PER_TENANT`, `TRAFFICGATE_RATE_LIMIT_PER_CLIENT`로 변경합니다. 이미 제한된 IP에서 차단한 요청은 테넌트 전체 할당량을 추가로 소모하지 않습니다. 공개 API의 429 응답은 다시 시도할 수 있는 시점까지의 `Retry-After`를 포함합니다. 프록시가 앞에 있으면 직접 접속 IP가 프록시로 보이므로 사용자별 제한을 위해서는 신뢰할 프록시 설정을 추가로 설계해야 합니다. 방문자 HMAC 키가 바뀌면 기존 쿠키로 기존 대기를 찾을 수 없습니다. 보안 범위와 남은 작업은 [공개 대기 API 보안 영향](docs/implementation/public-queue-api-security.md)에 정리했습니다.

대기 인원 상한은 기본적으로 사용하지 않습니다. 따라서 100명이 기다린다는 이유만으로 다음 방문자를 거절하지 않습니다. 로컬 관리자 화면에서 서버 보호를 위한 상한을 선택적으로 켤 수 있으며, 이때 1~100,000명 중 값을 정합니다. 저장된 초기 숫자 100은 제한을 켜기 전까지 적용되지 않습니다. 기존 대상은 마이그레이션 후 상한이 꺼지고 기존에 저장된 숫자는 보존됩니다.

상한을 켠 경우 `WAITING` 인원만 세며 예약·입장 중인 인원은 포함하지 않습니다. 가득 찬 경우 신규 등록 API는 HTTP 409와 `details: "QUEUE_FULL"`을 반환하며 순번을 부여하지 않습니다. 기존 방문자의 새로고침·재등록은 계속 허용합니다. 상한을 현재 대기 인원보다 낮추어도 기존 대기자를 내보내지 않고, 인원이 상한 미만이 될 때까지 신규 등록을 제한합니다. 동기화가 진행 중일 때는 별도로 일시적인 503이 반환될 수 있습니다.

작업자는 각 실행에서 만료된 예약·입장을 정리하고, 빈 정원이 있으면 FIFO 순서대로 예약과 Redis 반영을 반복합니다. 자동 승격은 기본 활성화되어 있으나 `TRAFFICGATE_AUTO_PROMOTE=false`로 끌 수 있으며, 코드 암호화 키가 없으면 실행하지 않습니다. 작업 주기와 다른 대상의 처리 시간에 따라 퇴장 후 다음 승격까지 지연이 생길 수 있습니다. 자동 승격된 방문자의 클라이언트가 15초 안에 claim하지 않으면 예약이 만료됩니다.

대기 클라이언트는 `/api/v1/gates/{서명경로}/ws`로 WebSocket에 연결할 수 있습니다. Gate는 출처, 공개 경로와 방문자 쿠키를 확인한 뒤 해당 방문자의 대기 상태만 전달합니다. 연결이 끊긴 뒤 같은 쿠키로 재접속하면 현재 상태를 다시 확인합니다. 상태는 기본 1초 간격으로 대상별 일괄 조회하며, 서버는 기본 10초마다 ping을 보내고 30초 동안 pong이 없으면 연결을 닫습니다. 각각 `TRAFFICGATE_WEBSOCKET_UPDATE_MS`, `TRAFFICGATE_WEBSOCKET_PING_SECONDS`, `TRAFFICGATE_WEBSOCKET_PONG_TIMEOUT_SECONDS`로 설정할 수 있습니다. 인스턴스당 연결 상한은 기본 1,000개이며 `TRAFFICGATE_WEBSOCKET_MAX_SESSIONS`로 조정합니다. 연결 포화나 반복 실패 시 클라이언트는 재연결 간격을 최대 30초까지 늘리며, 실제 대기 상태를 받은 뒤에만 간격을 초기화합니다.

WebSocket 상태 조회에서 커밋된 선행 작업의 Redis 반영이 남아 있으면 읽기 트랜잭션을 종료하고 별도 트랜잭션에서 작업을 반영한 뒤 상태를 다시 확인합니다. 상태 조회는 최초 시도를 포함해 최대 3회 시도합니다. Redis 장애나 동기화 실패가 계속될 때는 이전 상태를 정상 응답으로 대신 보내지 않습니다.

[대기 WebSocket 클라이언트](clients/queue-client/waiting-socket.mjs)는 상태를 받아 예약되면 [자동 수락 모듈](clients/queue-client/auto-claim.mjs)을 호출하고 연결이 끊기면 재접속합니다. 두 모듈은 React·Vue를 포함한 브라우저 코드에서 사용할 수 있으며, `/waiting/index.html?route={서명경로}` 대기 화면에서도 사용합니다. 화면은 순번, 앞 인원과 예상 시간을 표시하고 예약을 자동 수락한 뒤 등록된 대상 주소로 이동합니다. 관측이 부족하면 `계산 중`으로 표시합니다. 클라이언트 테스트는 `node --test clients/queue-client/*.test.mjs`로 실행합니다.

자동 수락 모듈의 요청 시간 제한에는 비동기 CSRF 토큰 조회도 포함됩니다. 토큰 제공이 지연되면 같은 입장 ID와 멱등 키로 제한된 횟수만큼 다시 시도하며, 컴포넌트가 종료되면 대기 중인 토큰 결과를 더 이상 사용하지 않습니다.

로컬 freetour 테스트 페이지의 이용 종료 버튼은 대상 서버를 통해 Gate 입장을 종료합니다. 종료가 확인되면 다음 대기자를 승격할 수 있으며, 같은 입장으로 연 다른 탭에도 종료가 적용됩니다.

입장 후 대상 페이지의 WebSocket 연결은 별도 단기 자격과 대상 origin을 확인합니다. 관리자 화면에서 대상별로 연결 중단 자동 종료를 켜면 모든 탭의 연결이 끊긴 뒤 유예 시간이 지나 입장을 만료하고 다음 대기자를 승격합니다. 기본값은 꺼짐이며, 대상 페이지의 WebSocket 연동이 먼저 필요합니다. 설정은 새 입장부터 적용됩니다. 다중 Gate 간 연결 공유 방식과 서버 장애 시 추가 지연은 [대상 페이지 WebSocket 연결](docs/implementation/target-presence-websocket.md)에 정리했습니다.

대기 등록 전 네트워크 오류, 429 또는 5xx 응답이 발생하면 화면은 재시도 간격을 점차 늘리고 임의의 시간차를 두어 다시 연결합니다. 429는 최소 10초를 기다리고, `Retry-After`가 있으면 최대 1시간 범위에서 반영한 후 추가 시간차를 둡니다. 화면은 등록이 완료되기 전 신규 방문자에게 순번을 약속하지 않습니다. 이미 등록된 방문자는 같은 쿠키로 기존 항목을 다시 찾습니다. FIFO는 **서버에 대기 등록이 완료된 순서**를 기준으로 하며, 등록 실패 후 재시도하는 방문자들의 최초 요청 도착 순서는 보장하지 않습니다.

대기 화면의 방문자 정보·기존 순번 확인·신규 등록 요청에는 응답 본문을 읽는 시간까지 기본 5초 제한을 적용합니다. 등록 결과를 받기 전에 연결이 끊겨도 같은 방문자 쿠키로 재시도하므로 이미 등록된 항목이 있으면 그 순번을 다시 확인합니다.

서버가 이미 커밋된 선행 outbox 작업을 조정한 뒤 등록을 다시 시도하는 횟수는 최초 시도를 포함해 기본 6회이며 `TRAFFICGATE_REGISTRATION_MAX_ATTEMPTS`로 1~10회 범위에서 설정할 수 있습니다. 로컬 100명 동시 등록 비교에서 최초 503은 줄었지만 Redis 명령과 응답 지연이 증가했습니다. 실제 운영 조건에 맞는 반복 측정이 필요합니다. [측정 결과](docs/implementation/load-retry-comparison.md)

같은 Gate 인스턴스에서 같은 테넌트·대상의 등록 요청은 DB 트랜잭션 전에 순서대로 진입합니다. 기본 대기 제한은 4초이며 초과하면 재시도할 수 있는 503을 반환합니다. `TRAFFICGATE_REGISTRATION_SERIALIZATION_ENABLED=false`로 끄거나 `TRAFFICGATE_REGISTRATION_SERIALIZATION_WAIT_MS`를 1~30000ms로 지정할 수 있습니다. 인스턴스 간 순서와 정원은 DB의 대상 잠금이 관리합니다. [구현 및 측정 결과](docs/implementation/registration-serialization.md)

대기 화면의 이동 주소는 방문자가 전달한 URL이 아니라 `public_gate_route.landing_url`에 등록된 경로를 사용합니다. 기존 경로의 주소는 기본 `NULL`이므로 설정하기 전에는 화면에서 대기 등록을 시작하지 않습니다. 주소는 기본적으로 쿼리·fragment·사용자 정보가 없는 HTTPS URL이어야 합니다. `TRAFFICGATE_ALLOW_LOCAL_DESTINATION=true`는 루프백 HTTP 주소를 허용하는 로컬 테스트 전용 설정입니다.

## 로컬 관리자 화면

개인 학습용 단일 테넌트 관리 화면은 기본적으로 비활성화되어 있으며, 활성화해도 루프백에서만 사용할 수 있습니다. 역방향 프록시를 통한 사용과 운영 배포용 다중 관리자 계정은 지원하지 않습니다. 같은 테넌트의 대상 등록, 입장 정원·선택적 대기 인원 상한·이용 시간 변경과 서비스 키 발급·폐기를 지원합니다. 키 변경 이력은 대상별 화면에서 조회할 수 있습니다. 이력에는 비밀이나 해시가 없으며, 이전에 식별자를 기록하지 않은 항목은 `정보 없음`으로 표시합니다. 입장 코드를 이미 대기 중인 방문자가 이전 주소에 전달하는 상황을 막기 위해 landing URL은 최초 설정 이후 고정합니다. 새 정원을 기존 이용자에게 소급 적용하지 않으며, 정원보다 이용·예약 인원이 많으면 빈자리가 생길 때까지 추가 승격하지 않습니다. 변경 중 버전 충돌이 나면 목록을 다시 불러와야 합니다.

만료된 대기 주소는 관리자 화면에서 재발급할 수 있습니다. 새 주소의 경로 토큰을 대상 서버에도 적용해야 하며, 대상 서버 구현에 따라 기존 세션이 영향을 받을 수 있습니다. 자세한 절차는 [대기 주소 재발급](docs/implementation/route-renewal.md)을 참고하세요.

관리 목록에는 현재 페이지 대상별 대기·예약·입장 인원을 별도로 조회해 표시합니다. 숫자는 실시간이 아니며 목록 새로고침으로 갱신합니다. 집계 기준과 제한은 [관리자 대기열 현황](docs/implementation/admin-queue-status.md)을 참고하세요.

기존 PostgreSQL·Redis와 Gate 서명 키, 방문자 HMAC 키, 코드 암호화 키를 먼저 설정한 뒤, 로컬 셸에서 다음을 실행합니다. 기존 Gate 키는 재시작해도 같은 값을 유지해야 합니다.

```sh
export TRAFFICGATE_ADMIN_ENABLED=true
export TRAFFICGATE_ADMIN_TENANT=local-learning
export TRAFFICGATE_WORKER_TENANTS=local-learning
export TRAFFICGATE_PUBLIC_ORIGIN=http://127.0.0.1:8080
export TRAFFICGATE_ALLOW_LOCAL_DESTINATION=true
export TRAFFICGATE_TARGET_REQUIRE_HTTPS=false
export SERVER_ADDRESS=127.0.0.1
TRAFFICGATE_LOCAL_ADMIN_KEY=$(openssl rand -base64 32 | tr '+/' '-_' | tr -d '=\n')
export TRAFFICGATE_ADMIN_TOKEN_HASH=$(printf %s "$TRAFFICGATE_LOCAL_ADMIN_KEY" | shasum -a 256 | cut -d ' ' -f 1)
printf '관리자 화면에 입력할 키: %s\n' "$TRAFFICGATE_LOCAL_ADMIN_KEY"
./gradlew bootRun
```

브라우저에서 `http://127.0.0.1:8080/admin/index.html`을 열어 출력된 관리자 키를 입력합니다. 키는 서버 설정에 해시만 전달되며 화면에서는 메모리에만 보관합니다. 대상 등록 시 대상 서버에 설정할 서비스 ID·키 ID·서비스 키가 한 번 표시됩니다. 교체할 때는 새 키를 발급해 대상 서버에 적용하고 동작을 확인한 뒤 활성 키 목록에서 이전 키를 폐기합니다. 폐기하면 해당 키의 새 교환·검증·퇴장 요청이 거부되므로, 마지막 키를 폐기하거나 대상 서버를 미리 변경하지 않으면 접근이 중단됩니다. 기존 입장과 이미 발급된 단기 연결 자격은 별도로 무효화되지 않습니다. 상세 절차와 제한은 [서비스 키 폐기](docs/implementation/service-key-revocation.md)를 참고하세요. 생성한 대상의 테넌트가 `TRAFFICGATE_WORKER_TENANTS`에 포함되지 않으면 자동 승격되지 않습니다. 브라우저에서 복사한 대기 URL과 대상 서버 설정의 route token은 같은 경로여야 합니다.

OpenAPI JSON 문서는 기본적으로 비활성입니다. 로컬 관리자 기능과 함께 `TRAFFICGATE_OPENAPI_ENABLED=true`를 설정하면 `GET /api/v1/admin/openapi`에서 조회할 수 있으며, 기존 관리자 API와 같은 로컬 접속 및 Bearer 인증이 필요합니다. 별도의 Swagger UI는 제공하지 않습니다. 문서는 방문자·대상 서버·관리자 API의 설명과 요청·응답 예시를 포함하며, 경로와 자격 예시는 실제로 사용할 수 없습니다.

운영 환경의 다중 관리자 계정과 권한 관리, 자동 키 회전, OpenAPI 문서, 대기 연결 장기 중단 시 순번 만료는 아직 구현되지 않았습니다. 부하 검증은 로컬 시험까지만 수행했습니다. freetour 연결은 로컬 실험 사본으로 검증했으며 원본 사이트나 운영 환경에는 적용하지 않았습니다.

승인된 기능과 구현 계획은 [설계 문서](docs/designs/traffic-gate.md)와 [엔지니어링 계획](docs/plans/traffic-gate-engineering.md)을 참고하세요. 백엔드 규칙은 엔지니어링 계획에 기록된 사용자의 기준 문서를 따릅니다.

로컬 100명 동시 등록·WebSocket·대상 검증 기준 측정과 실행 방법은 [부하 측정 결과](docs/implementation/local-load-baseline.md)를 참고하세요. 두 Gate 프로세스에서 다수의 대상과 WebSocket을 함께 시험한 결과 및 건강 확인 지연의 한계는 [다중 프로세스 부하 시험](docs/implementation/multiprocess-presence-clock-load.md)에 기록했습니다. 이 결과는 운영 환경의 처리량을 보장하지 않습니다.

40개 테넌트의 건강 확인과 대상 잠금, WebSocket 연결을 함께 측정한 조건과 포화 경고는 [다중 테넌트 부하 시험](docs/implementation/multitenant-health-load.md)을 참고하세요.

기존 대기 연결 100개를 유지하면서 신규 방문자를 지속 유입시킨 시험의 조건과 결과는 [지속 유입 측정 결과](docs/implementation/sustained-load-baseline.md)에 기록했습니다.

서로 다른 Gate 프로세스의 자동 승격과 Redis 연결 장애·복구 시험은 [다중 프로세스 복구 시험](docs/implementation/multiprocess-recovery-load.md)에 정리했습니다. 현재 Redis 복구 시 이전 세대의 대기·예약·입장은 무효화됩니다.

서비스 키 교체와 폐기가 두 Gate에 반영되는 로컬 검증 범위는 [다중 Gate 서비스 키 교체 시험](docs/implementation/multiprocess-key-rotation.md)에 정리했습니다. 폐기 전에 발급된 짧은 WebSocket 자격은 별도로 무효화되지 않습니다.

로컬 freetour Worker의 서비스 키 교체와 기존 입장 세션 유지 조건은 [freetour 서비스 키 교체 시험](docs/implementation/freetour-key-rotation.md)에 정리했습니다.

대기 주소 재발급 후 기존 freetour 입장 세션을 유지하는 방법과 제한은 [freetour 경로 토큰 전환](docs/implementation/freetour-route-transition.md)을 참고하세요.

로컬 freetour 인스턴스별 경로·세션 설정을 비교하는 방법과 보안 조건은 [인스턴스 설정 진단](docs/implementation/freetour-instance-diagnostics.md)을 참고하세요.

로컬 시험에서 대상 서버로 향하는 HTTP 요청 전환과 소진을 관찰하는 방법은 [로컬 요청 전환 프록시](docs/implementation/freetour-local-proxy-drain.md)를 참고하세요.

로컬 프록시 상태, Worker 설정과 Gate의 입장 기준을 함께 관측하고 같은 기준으로 재확인하는 절차는 [로컬 전환 통합 관측](docs/implementation/freetour-local-cutover-observation.md)을 참고하세요. 관측 결과는 설정 제거를 자동으로 승인하지 않습니다.

Chrome에서 대기·자동 입장 후 같은 주소의 freetour Worker 키를 교체하는 검증은 [브라우저 키 교체 시험](docs/implementation/freetour-browser-key-rotation.md)을 참고하세요.

연결 중단 자동 종료를 켠 상태에서 키 교체 중 유예 시간 전후를 확인한 결과는 [연결 유예 시간과 키 교체 시험](docs/implementation/freetour-rotation-presence-grace.md)에 정리했습니다.

Gate 한 대가 강제 종료된 뒤 실제 연결 리스와 유예 시간이 지나는 동안의 재접속·대기 순서는 [Gate 종료와 연결 리스 시험](docs/implementation/gate-crash-presence-lease.md)을 참고하세요.

입장 후 연결 유지와 자리 회수의 로컬 측정 및 확인된 제한은 [WebSocket 연결 부하 측정](docs/implementation/presence-load-baseline.md)을 참고하세요.

DB 시각 확인 간격이 비정상적이면 대상은 자동 만료와 입장을 차단합니다. 로컬 관리자 화면은 활성 경로를 20개씩 페이지로 표시하고 대상 ID 접두어로 검색할 수 있습니다. 시각 상태 자동 확인은 현재 페이지에만 적용되고 기본값은 꺼짐입니다. 지원되는 브라우저에서는 같은 출처의 탭 중 하나가 자동 조회를 담당하고 나머지 탭은 대기 상태를 표시합니다. 관리자의 확인과 재개 절차, 페이지 이동 및 요청 제한은 [DB 시각 이상 차단과 재개](docs/implementation/clock-safety.md)에 정리했습니다.

여러 대상의 시각 확인 지연과 잠금 경합에 대한 로컬 결과는 [다중 대상 시각 감시 로컬 시험](docs/implementation/clock-monitor-load.md)을 참고하세요.

## 라이선스

Traffic Gate 프로젝트는 [BSD 3-Clause License](LICENSE)를 따릅니다. `integrations/freetour-local`에 포함된 제3자 구성 요소에는 해당 파일에 보존된 별도의 라이선스 고지가 적용됩니다.
