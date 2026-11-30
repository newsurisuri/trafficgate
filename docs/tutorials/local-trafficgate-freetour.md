# 튜토리얼: GitHub 체크아웃부터 Traffic Gate 대기열 실행까지

이 튜토리얼은 Traffic Gate와 별도 freetour 실험용 Worker를 한 컴퓨터에서 실행하고, 방문자가 `http://127.0.0.1:8080/freetour`에 접속해 대기·자동 입장·이용 종료를 확인하는 절차입니다. 대상별 짧은 주소를 사용하므로 방문자는 서명 토큰이나 `route=` 값을 다룰 필요가 없습니다. Worker 운영자가 최초 연동을 설정할 때만 내부 경로 토큰을 환경 파일에 넣습니다.

이 구성은 개인 학습용입니다. 루프백 HTTP와 로컬 Docker 서비스를 사용하며 외부 공개나 운영 배포를 다루지 않습니다. `.env`, `.env.mvp`, `.env.mvp-worker`에는 비밀값이 들어가므로 공유하거나 커밋하지 마세요.

## 1. 준비하기

다음 프로그램을 준비합니다.

- Git과 GitHub 저장소 접근 권한
- Docker Desktop과 Docker Compose
- Java 17, Node.js 22.13 이상, npm
- OpenSSL과 `shasum` (macOS 기본 제공)
- Chrome 등 서로 다른 쿠키 프로필을 열 수 있는 브라우저 두 개

최초 실행에는 Gradle, npm 패키지와 Docker 이미지를 다운로드할 수 있도록 네트워크 연결이 필요합니다. 명령은 macOS의 zsh 또는 bash 기준입니다.

## 2. GitHub에서 저장소 체크아웃하기

터미널에서 저장소를 복제하고 프로젝트 폴더로 이동합니다.

```sh
git clone https://github.com/newsurisuri/trafficgate.git
cd trafficgate
git remote -v
```

복제한 저장소가 `newsurisuri/trafficgate`인지 확인합니다. 이미 체크아웃한 저장소가 있다면 해당 폴더에서 `git pull`로 최신 변경을 받은 뒤 루트로 이동합니다.

```sh
cd "$(git rev-parse --show-toplevel)"
java -version
node --version
npm --version
docker compose version
```

Java 버전은 17, Node 버전은 22.13 이상이어야 합니다. 프로젝트 루트는 `gradlew`, `compose.yaml`, `integrations/` 디렉터리가 있는 위치입니다.

이 튜토리얼의 주소와 기본 포트는 아래와 같습니다. 포트가 이미 사용 중이면 먼저 충돌을 해결하세요. 특히 대상의 landing URL은 등록 후 변경할 수 없으므로 포트를 결정한 뒤 대상 등록을 진행합니다.

| 구성 요소 | 로컬 주소 |
| --- | --- |
| Traffic Gate 및 관리자 화면 | `http://127.0.0.1:8080` |
| freetour Worker | `http://127.0.0.1:8787` |
| PostgreSQL | `127.0.0.1:5432` |
| Redis | `127.0.0.1:6379` |

`localhost`와 `127.0.0.1`은 브라우저에서 서로 다른 origin으로 취급됩니다. 이 로컬 학습 설정은 Gate의 로컬 HTTP 허용을 켜서 두 주소를 지원하지만, Gate 코드를 수정하거나 설정을 변경한 뒤에는 실행 중인 Gate를 재시작해야 적용됩니다. `localhost` 또는 `127.0.0.1` 중 하나로 접속하면 됩니다.

## 3. PostgreSQL과 Redis 시작하기

저장소 루트의 `.env`에 PostgreSQL 비밀번호가 필요합니다. `.env`가 아직 없을 때만 다음 명령을 실행합니다. 기존 PostgreSQL 볼륨을 사용하고 있다면 새 비밀번호를 만들지 말고 그 볼륨을 처음 생성할 때 사용한 비밀번호를 `.env`에 입력해야 합니다.

```sh
(
  umask 077
  set -C
  printf 'TRAFFICGATE_POSTGRES_PASSWORD=%s\n' \
    "$(openssl rand -hex 32)" > .env
)
```

`.env`를 준비한 뒤 데이터베이스와 Redis를 시작합니다.

```sh
set -a
. ./.env
set +a
test -n "${TRAFFICGATE_POSTGRES_PASSWORD:-}" \
  && echo 'PostgreSQL 비밀번호 설정 확인' \
  || echo '.env의 TRAFFICGATE_POSTGRES_PASSWORD를 확인하세요'
docker compose up -d postgres redis
docker compose ps
```

`postgres`와 `redis`가 모두 `healthy` 상태가 될 때까지 `docker compose ps`를 확인합니다. Docker 볼륨에는 로컬 DB 데이터가 저장됩니다. 데이터를 지울 수 있으므로 `docker compose down -v`는 사용하지 마세요.

## 4. freetour Worker 빌드하기

같은 프로젝트 루트에서 freetour 실험용 사본을 설치하고 빌드합니다.

```sh
cd integrations/freetour-local
npm ci
npm run build
cd ../..
```

성공하면 프로젝트 루트로 돌아옵니다. 여기의 freetour는 별도 테스트 대상 서버 역할을 하는 로컬 사본이며, 실제 freetour 운영 서비스와 연결되지 않습니다.

## 5. Traffic Gate 실행하기

처음 실행할 때 저장소 루트에 로컬 테스트 키 파일 `.env.mvp`를 만듭니다. 파일이 이미 있으면 이 명령을 실행하지 말고 기존 파일과 키를 유지합니다.

```sh
(
  umask 077
  set -C
  {
    printf 'TRAFFICGATE_ROUTE_SIGNING_KEY=%s\n' \
      "$(openssl rand -base64 32)"
    printf 'TRAFFICGATE_VISITOR_HMAC_KEY=%s\n' \
      "$(openssl rand -base64 32)"
    printf 'TRAFFICGATE_CODE_ENCRYPTION_KEY=%s\n' \
      "$(openssl rand -base64 32)"
    printf 'TRAFFICGATE_PRESENCE_SIGNING_KEY=%s\n' \
      "$(openssl rand -base64 32)"
    printf 'TRAFFICGATE_LOCAL_ADMIN_KEY=%s\n' \
      "$(openssl rand -base64 32 | tr '+/' '-_' | tr -d '=\n')"
  } > .env.mvp
)
```

`.env`와 `.env.mvp`는 비밀 파일입니다. 같은 로컬 데이터를 계속 사용할 때는 파일을 삭제하거나 새 키를 만들지 마세요. 키 변경은 기존 대기 경로·방문자 식별·미교환 입장 코드에 영향을 줍니다.

이 터미널을 **Gate 터미널**로 사용합니다. 저장소 루트에서 다음을 실행하면 Gate가 `127.0.0.1:8080`에서 시작됩니다. 터미널을 계속 열어 둡니다.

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
export TRAFFICGATE_ADMIN_TOKEN_HASH="$(printf %s \
  "$TRAFFICGATE_LOCAL_ADMIN_KEY" | shasum -a 256 | cut -d ' ' -f 1)"
./gradlew bootRun
```

첫 시작은 Gradle 의존성 다운로드로 시간이 걸릴 수 있습니다. 애플리케이션 시작 완료가 로그에 표시되면 브라우저에서 관리자 화면을 엽니다.

Gate가 이미 실행 중인 상태에서 코드를 갱신했다면 Gate 터미널에서 `Ctrl+C`로 종료한 뒤 이 실행 명령을 다시 수행합니다. PostgreSQL과 Redis는 중지하지 않습니다.

```text
http://127.0.0.1:8080/admin/index.html
```

다른 터미널을 하나 열어 관리자 키를 확인합니다. 이 값은 로컬 관리자 화면의 인증용이며 비밀번호처럼 다룹니다.

```sh
cd "$(git rev-parse --show-toplevel)"
set -a
. ./.env.mvp
set +a
printf '%s\n' "$TRAFFICGATE_LOCAL_ADMIN_KEY"
```

관리자 화면에서 키를 입력해 연결합니다. `local-learning`은 이 튜토리얼에서 관리자와 자동 승격 작업자가 함께 사용하는 테넌트 이름입니다.

## 6. 관리자 화면에서 freetour 대상 등록하기

관리자 화면의 **대상 등록** 양식에 아래 값을 넣고 등록합니다.

| 항목 | 값 |
| --- | --- |
| 대상 ID | `freetour` |
| 서비스 ID | `freetour` |
| 대상 landing URL | `http://127.0.0.1:8787/trafficgate/landing` |
| 동시 입장 정원 | `10` |
| 대기 인원 상한 사용 | 끔 |
| 이용 시간 | `1800`초 |
| 연결 중단 후 자동 종료 | 켬 |
| 연결 중단 유예 시간 | `30`초 |

대상 ID `freetour`가 이미 등록되어 있다면 같은 ID를 중복 등록하지 말고 등록된 대상 카드의 설정을 확인하거나, 별도 테스트 ID를 선택하세요. 이 튜토리얼의 나머지 주소와 명령에서 `freetour`를 선택한 ID로 바꿔야 합니다. landing URL은 등록 후 바꿀 수 없으니 Worker 포트가 맞는지 다시 확인합니다.

등록이 끝나면 응답 또는 대상 카드에서 **서비스 ID**, **키 ID**, **서비스 키**를 확보합니다. 서비스 키는 발급 시 한 번만 표시되므로 안전한 로컬 위치에 보관합니다. 놓쳤다면 대상 카드에서 새 키를 발급하고 새 값을 사용합니다.

대기 주소는 대상 카드의 **대기 화면 열기** 링크에 표시됩니다. 이번 구현에서 방문자에게 전달할 주소는 다음과 같습니다.

```text
http://127.0.0.1:8080/freetour
```

브라우저는 이 주소를 유지한 채 대기 화면을 표시하고, 입장 가능해지면 대상의 landing URL로 이동합니다. 방문자는 `/waiting/index.html?route=...` 형태의 주소나 경로 토큰을 복사할 필요가 없습니다. 같은 대상 ID의 유효한 경로가 여러 개로 모호해지면 안전을 위해 별칭 조회가 거부될 수 있으므로, 등록된 대상 ID를 고유하게 유지합니다.

Worker는 자동으로 경로 토큰을 조회하지 않습니다. Worker 설정을 위해서만 Gate의 공개 별칭 조회 API에서 토큰을 한 번 가져와 환경 파일에 저장합니다. 다음 단계에서 이 조회 결과를 화면에 출력하지 않고 파일에 바로 추가합니다.

## 7. freetour Worker 설정하기

새 터미널을 열고 Worker 폴더로 이동합니다. `.env.mvp-worker`가 없을 때만 소유자 전용 파일과 세션 서명 키를 준비합니다. 기존 파일이 있다면 새 키를 만들지 말고 기존 설정을 확인합니다.

```sh
cd "$(git rev-parse --show-toplevel)/integrations/freetour-local"
if [ -e .env.mvp-worker ]; then
  echo '기존 .env.mvp-worker를 유지하고 설정을 확인하세요.'
else
  (umask 077; set -C; : > .env.mvp-worker)
  SESSION_KEY="$(openssl rand -base64 32 | tr -d '\n')"
  echo '새 Worker 세션 키를 만들었습니다.'
fi
```

처음 설정한다면 위에서 `새 Worker 세션 키를 만들었습니다.`가 출력되어야 하며, 이 터미널을 계속 사용합니다. 파일이 이미 있다면 이어지는 초기 파일 작성·키 추가 명령은 건너뛰고 기존 설정을 확인한 뒤 8단계에서 Worker를 실행합니다.

새 파일을 만들었을 때만 편집기를 열고 다음 항목을 넣습니다. `<...>` 값은 관리자 화면에서 확보한 실제 값으로 바꿉니다. **`TRAFFICGATE_ROUTE_TOKEN`과 `TRAFFICGATE_SESSION_KEY`는 여기서 직접 넣지 않습니다.** 두 항목은 아래 명령으로 로컬 파일에 추가합니다.

```sh
nano .env.mvp-worker
```

파일에 기록할 기본 설정은 다음과 같습니다.

```text
TRAFFICGATE_GATE_ORIGIN=http://127.0.0.1:8080
TRAFFICGATE_ALLOW_INSECURE_LOCAL=true
TRAFFICGATE_SERVICE_ID=<관리자 화면의 서비스 ID>
TRAFFICGATE_KEY_ID=<관리자 화면의 키 ID>
TRAFFICGATE_SERVICE_SECRET=<관리자 화면의 서비스 키>
TRAFFICGATE_PRESENCE_ENABLED=true
```

`nano`는 `Ctrl+O`, Enter로 저장하고 `Ctrl+X`로 종료합니다. 서비스 키는 freetour 서버만 사용해야 합니다. 브라우저 코드나 공개 저장소에 넣지 마세요.

다음 명령은 Worker 세션 키와 등록된 `freetour` 대상의 현재 경로 토큰을 각각 API에서 받아 환경 파일에 추가합니다. `curl` 실패, 대상 미등록, 주소 만료 또는 API 오류가 있으면 명령이 중단됩니다. 정상 완료 후 키와 토큰을 화면에 출력하지 않고 메모리 변수에서 지웁니다.

```sh
set -e
test -n "${SESSION_KEY:-}" || {
  echo '새 설정 파일을 만들 때 생성한 SESSION_KEY가 없습니다.' >&2
  echo '기존 설정 파일에는 키를 다시 추가하지 마세요.' >&2
  exit 1
}
ROUTE_TOKEN="$(curl --fail --silent --show-error \
  http://127.0.0.1:8080/api/v1/public-routes/freetour \
  | node -e '
let input = "";
process.stdin.setEncoding("utf8");
process.stdin.on("data", chunk => input += chunk);
process.stdin.on("end", () => {
  const result = JSON.parse(input);
  if (result.success !== true || typeof result.data !== "string") {
    process.exit(1);
  }
  process.stdout.write(result.data);
});
')"
printf '\nTRAFFICGATE_SESSION_KEY=%s\n' "$SESSION_KEY" \
  >> .env.mvp-worker
printf 'TRAFFICGATE_ROUTE_TOKEN=%s\n' "$ROUTE_TOKEN" \
  >> .env.mvp-worker
unset SESSION_KEY ROUTE_TOKEN
```

이 명령은 파일을 새로 만든 직후, Worker를 처음 실행하기 전에 한 번만 사용합니다. 따라서 파일 생성부터 이 명령까지 같은 터미널을 사용해야 `SESSION_KEY`가 유지됩니다. 기존 `.env.mvp-worker`가 있다면 이 초기화 명령을 다시 실행하지 말고 기존 설정을 유지합니다. 나중에 경로 토큰이 갱신되면 기존 설정을 보존한 채 `TRAFFICGATE_ROUTE_TOKEN` 항목만 새 값으로 교체하세요. 파일에 같은 변수 항목을 계속 추가하지 마세요. 서비스 키를 새로 발급했다면 기존 `TRAFFICGATE_SERVICE_SECRET`도 새 키로 바꿉니다.

## 8. Worker 실행하고 대상 주소 열기

Worker 터미널에서 다음 명령을 실행해 `127.0.0.1:8787`에 별도 테스트 대상 서버를 시작합니다.

```sh
npm run start -- --port 8787 --env-file "$PWD/.env.mvp-worker"
```

Worker가 실행 중인 상태에서 다른 브라우저 프로필로 대상 페이지를 직접 열어 봅니다.

```text
http://127.0.0.1:8787/planner.html
```

입장하지 않은 프로필에서는 보호된 플래너가 열리지 않아야 합니다. 이제 방문자에게 안내하는 짧은 대기 주소 `http://127.0.0.1:8080/freetour`를 브라우저에 입력합니다.

정원에 빈자리가 있으면 대기 단계를 거쳐 자동으로 freetour 플래너에 입장합니다. 브라우저 주소창에는 `/freetour`가 유지되는 동안 대기 화면이 보이고, 입장 후 Worker의 `/planner.html`로 이동합니다.

## 9. 두 방문자로 대기와 자동 승격 확인하기

대기 순번과 승격을 보기 쉽도록 관리자 화면에서 `freetour` 대상의 정원을 잠시 `1`로 바꾸고 **설정 저장**을 누릅니다. 이 변경은 이미 입장한 방문자의 이용 상태를 취소하지 않습니다.

1. 프로필 A에서 `http://127.0.0.1:8080/freetour`를 엽니다. 정원이 비어 있으므로 freetour 페이지로 이동합니다.
2. 프로필 B에서 같은 주소를 엽니다. A가 이용 중이므로 B는 대기 화면에 남고 순번을 표시합니다.
3. B에서 새로고침합니다. 같은 브라우저 프로필과 쿠키를 유지하면 대기 순번이 유지됩니다.
4. A의 freetour 페이지에서 **이용 종료**를 누릅니다. 종료 요청 후 빈자리가 생기면 B가 자동으로 승격되어 freetour로 이동합니다.
5. 확인이 끝나면 관리자 화면에서 정원을 `10`으로 돌려놓습니다.

Chrome 시크릿 창 여러 개는 같은 시크릿 세션의 쿠키를 공유할 수 있습니다. 독립된 방문자 두 명은 일반 프로필과 시크릿 프로필을 쓰거나, 서로 다른 Chrome 프로필을 사용하세요. 같은 프로필에서 열린 여러 탭은 별도 방문자가 아닙니다.

이용 종료 버튼을 누르지 않고 모든 대상 페이지를 닫아도, WebSocket 연결이 끊어지고 설정된 유예 시간이 지난 뒤 입장이 종료될 수 있습니다. 같은 입장을 사용하는 다른 탭이 남아 있으면 연결은 계속 활성일 수 있습니다. 컴퓨터 절전, 브라우저 일시 정지, 네트워크 문제에서는 종료 감지와 다음 승격이 늦어질 수 있습니다.

예상 대기 시간은 최근 승격 관측이 충분할 때만 계산됩니다. 최근 15분 내 승격 기록이 3건 이상이고 관측 구간이 10초 이상이어야 하는 조건 등 데이터가 부족하면 `계산 중`이 계속 표시될 수 있습니다. 초기 로컬 시험에서 이 표시만으로 대기열이 멈췄다고 판단하지 마세요.

## 10. 종료와 다음 실행

Gate와 Worker 터미널에서 각각 `Ctrl+C`를 눌러 프로그램을 종료합니다. PostgreSQL과 Redis를 잠시 중지하려면 저장소 루트의 새 터미널에서 실행합니다.

```sh
cd "$(git rev-parse --show-toplevel)"
docker compose stop postgres redis
```

이 명령은 컨테이너만 중지하며 DB 볼륨은 삭제하지 않습니다. 다음 번에는 먼저 DB와 Redis를 시작하고, 기존 비밀 파일을 유지한 뒤 Gate와 Worker를 실행합니다.

```sh
docker compose up -d postgres redis
docker compose ps
```

Gate 터미널에서는 **5단계의 환경 설정과 `./gradlew bootRun`**, Worker 터미널에서는 **8단계의 `npm run start`**를 다시 실행합니다. 키나 대상 설정이 바뀌지 않았다면 대상을 다시 등록할 필요가 없습니다. Worker 코드가 변경되어 새 빌드가 필요하면 4단계도 다시 진행합니다.

## 문제 해결

| 증상 | 확인할 내용 |
| --- | --- |
| PostgreSQL 인증 실패 | `.env` 비밀번호가 기존 Docker 볼륨 생성 당시 비밀번호와 같은지 확인합니다. 볼륨을 삭제해 문제를 해결하지 마세요. |
| Gate가 시작되지 않음 | PostgreSQL과 Redis 상태, 포트 `8080`, `.env`와 `.env.mvp` 항목, Gate 터미널의 환경 설정을 확인합니다. |
| `/freetour`에서 찾을 수 없음 | 관리자 카드의 대상 ID가 정확히 `freetour`인지, 대상의 유효 기간이 남았는지, 같은 ID의 경로가 여러 개로 모호하지 않은지 확인합니다. |
| 대기 연결 실패 또는 API가 404 | Gate가 실행 중인지, 대기 주소의 대상 ID가 등록된 ID와 일치하는지 확인합니다. 기존 만료 토큰 주소 대신 관리자 카드의 현재 대기 주소를 사용합니다. |
| 계속 재연결하고 순번이 `—`로 표시됨 | 관리자 화면에서 대상 상태가 `RUNNING`이고 정상인지 확인합니다. `TIME_BLOCKED`이면 호스트·PostgreSQL·Redis 시각이 맞는지 확인한 뒤 관리자 화면에서 **시각 확인 후 재개**를 누릅니다. 코드를 갱신했다면 Gate 프로세스도 재시작합니다. |
| Worker 설정 단계의 curl 실패 | Gate가 실행 중이고 대상 등록이 완료되었는지 확인합니다. `http://127.0.0.1:8080/api/v1/public-routes/freetour`가 성공해야 합니다. |
| freetour Worker가 시작되지 않음 | 서비스 ID·키 ID·서비스 키·세션 키가 누락되지 않았는지 확인합니다. 서비스 키가 바뀌었다면 새 키로 업데이트하고 Worker를 재시작합니다. |
| 대상 페이지에서 입장 거부 | 대상 서버를 직접 열지 말고 `/freetour`에서 대기 절차를 다시 시작합니다. `.env.mvp-worker`의 경로 토큰과 현재 대상 설정을 확인합니다. |
| 이용 종료 후 다음 승격이 늦음 | Gate와 Worker가 실행 중인지, 모든 프로필 상태와 WebSocket 연결 종료 유예 시간, 작업자 로그를 확인합니다. 절전이나 네트워크 단절 뒤에는 감지가 늦을 수 있습니다. |
| 예상 대기 시간이 계속 계산 중 | 충분한 승격 기록이 쌓이지 않은 초기 상태일 수 있습니다. 이는 대기 순번 표시와 별도로 계산되는 값입니다. |
| Safari 로컬 HTTP에서 연결되지 않음 | 이 루프백 HTTP 설정은 Safari의 Secure 쿠키 정책을 만족하지 못할 수 있습니다. 이 튜토리얼은 쿠키 보안을 낮추지 않으며 Safari용 로컬 HTTPS 구성도 제공하지 않습니다. Chrome의 독립 프로필로 흐름을 확인합니다. |

## 이 튜토리얼에서 확인한 범위

이 절차로 로컬 PostgreSQL·Redis, Traffic Gate 한 프로세스, freetour Worker 한 개를 실행하고, 방문자가 대상 ID 기반 주소에 접속해 대기·새로고침·자동 입장·퇴장을 확인할 수 있습니다. 이 환경은 외부 HTTPS 프록시, 실제 로그인 서비스, 여러 Gate 서버의 운영 구성, 장애 시나리오나 배포 환경 검증을 대신하지 않습니다.

추가 배경과 범위는 [로컬 MVP 실행과 완료 기준](../implementation/local-mvp-guide.md), 대상 서버 연동 설명은 [freetour 대상 연동](../implementation/freetour-target-integration.md)을 참고하세요.
