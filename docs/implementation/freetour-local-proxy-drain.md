# 로컬 freetour 요청 전환과 소진 시험

두 개 이상의 로컬 freetour Worker 앞에 별도의 **루프백 전용 HTTP/1.1 실험 프록시**를 두고 요청 전환을 관찰한다. 이 프록시는 Traffic Gate 자체나 운영용 로드밸런서가 아니다. 프록시가 직접 전달한 HTTP 요청만 집계한다. 설정 진단은 [인스턴스 설정 진단](freetour-instance-diagnostics.md), 입장 집계는 [경로 토큰 전환](freetour-route-transition.md)을 함께 확인한다.

## 시작 전

- 프록시 주소를 landing URL로 하는 **새 로컬 시험 대상**을 등록하고 시험 데이터만 사용한다. 기존 대상의 landing URL은 관리자 설정에서 변경할 수 없으므로 기존 사용자의 주소나 데이터를 변경하지 않는다.
- `127.0.0.1`의 서로 다른 포트에서 freetour Worker를 실행한다. 같은 대상과 세션 서명 키를 사용하고, 각 Worker의 경로 토큰 전환 설정은 먼저 직접 확인한다. 프록시는 설정된 포트의 Worker 신원·건강 상태를 검증하지 않는다.
- 제어 비밀은 진단·서비스·세션 키와 다른 별도의 안전한 난수로 준비한다. 32바이트 이상의 난수를 Base64URL로 인코딩한 비밀을 서버 환경에 주입하며, 명령 인자나 로그에 넣지 않는다.

## 실행과 제어

실험 사본 디렉터리에서 다음 환경 변수를 지정한 후 `node scripts/local-rollout-proxy.mjs`를 실행한다. 포트는 모두 서로 달라야 하고 1~65535 범위여야 한다. 노드 ID는 중복 없이 영문·숫자·`.`·`_`·`-`의 1~64자로 지정하며 `.`과 `..`만으로 된 ID와 비밀을 포함한 ID는 사용할 수 없다. 예시의 Worker 포트는 로컬 시험용이다.

```sh
export TRAFFICGATE_LOCAL_PROXY_PORT=8787
export TRAFFICGATE_LOCAL_PROXY_CONTROL_PORT=8786
export TRAFFICGATE_LOCAL_PROXY_NODES='[{"id":"old","port":8788,"enabled":true},{"id":"new","port":8789,"enabled":false}]'
# 별도로 안전하게 공급: TRAFFICGATE_LOCAL_PROXY_CONTROL_SECRET
node scripts/local-rollout-proxy.mjs
```

방문자 요청은 `http://127.0.0.1:8787`을 사용한다. 제어 도구는 별도의 루프백 포트와 `TRAFFICGATE_LOCAL_PROXY_CONTROL_PORT`, `TRAFFICGATE_LOCAL_PROXY_CONTROL_SECRET`을 환경에서 읽는다. 두 변수에 프록시와 같은 값을 안전하게 공급한 뒤 다음 순서로 사용할 수 있다.

1. `node scripts/local-rollout-control.mjs status`에서 `processId`와 `revision`을 확인한다.
2. 확인한 프로세스 ID와 현재 revision을 사용해 `node scripts/local-rollout-control.mjs enable "$TG_PROXY_PROCESS_ID" "$TG_PROXY_REVISION" new`를 실행한다. 반환된 새 revision을 다시 기록한다.
3. 같은 프로세스 ID와 **갱신된 revision**으로 `node scripts/local-rollout-control.mjs drain "$TG_PROXY_PROCESS_ID" "$TG_PROXY_REVISION" old`를 실행한다. 반환된 revision을 다시 기록한다. 마지막으로 활성 상태인 노드를 중지하려는 요청은 409로 거부한다.
4. `node scripts/local-rollout-control.mjs check "$TG_PROXY_PROCESS_ID" "$TG_PROXY_REVISION" old`로 관측한다. 지정한 프로세스와 revision이 그대로이고 `old`가 `drained`일 때만 `drained: true`, 종료 코드 0이다. 다른 상태·프로세스·revision 또는 알 수 없는 노드는 `drained: false`, 종료 코드 1이다. 여기의 두 셸 변수는 1~3번 출력에서 운영자가 직접 기록하는 값이며 비밀이 아니다.

`drain`은 프록시가 해당 노드에 새 요청을 배정하지 않게 한다. 이미 배정한 요청은 계속 전달한다. 인증된 `status`는 다음 상태와 함께 로컬 상위 포트인 `port`, `enabled`, `inFlight`, `uncertain`을 표시한다.

| 상태 | 의미 |
| --- | --- |
| `accepting` | 프록시가 새 요청을 배정할 수 있다. |
| `draining` | 배정을 중지했지만 프록시가 추적 중인 요청이 남아 있다. |
| `drained` | 배정을 중지했고 이 프로세스가 추적 중인 요청과 불확실한 결과가 모두 없다. |
| `uncertain` | 클라이언트 중단이나 상위 연결 오류 등으로 Worker 측 완료 여부를 확정할 수 없는 요청이 있었다. |

`uncertain`은 이 프로세스가 살아 있는 동안 `enable`이나 `drain`으로 지워지지 않는다. 프록시를 재시작하면 메모리 상태가 사라지고 `processId`가 바뀐다. 이전 `processId`로는 확인이나 제어가 성공하지 않으며, 새 프로세스의 0건을 이전 프로세스의 소진 증거로 사용할 수 없다. 노드 상태가 실제로 바뀔 때마다 `revision`이 증가한다. 프로세스 ID나 revision이 오래된 변경 요청은 409로 거부하며, 상태가 바뀌지 않은 반복 요청은 revision을 늘리지 않는다.

제어 요청이 타임아웃되거나 연결이 끊기면 변경이 적용되었는지 알 수 없다. 같은 프로세스의 `status`를 다시 조회해 실제 상태와 revision을 확인한다. 설정 오류는 종료 코드 2, 제어 실패 또는 소진 확인 실패는 1이다. `status`, `enable`, `drain`의 성공 코드 0은 해당 제어 요청이 처리됐다는 뜻이며 소진 완료를 뜻하지 않는다.

## 관측 범위와 제한

`drained`는 **이 프록시 프로세스가 관찰한 HTTP 요청에 관한 시점별 결과**다. Worker로 직접 간 요청, 다른 프록시의 요청, 프록시 시작 전에 진행 중이던 요청은 볼 수 없다. 상위 Worker가 HTTP 응답 뒤에 실행하는 별도 작업, 운영체제나 다른 프록시에 남은 데이터, 클라이언트가 응답을 실제로 처리했는지도 보장하지 않는다. Worker 연결 WebSocket은 Gate에 직접 연결되며 여기서 집계하지 않는다. HTTP Upgrade와 CONNECT는 지원하지 않는다.

확인 직후 다른 관리자가 노드를 다시 활성화하거나 프로세스를 교체할 수 있다. 이 도구는 Gate의 입장 기준 설정과 프록시 상태를 하나의 원자적 작업으로 묶지 않고, 제어를 잠그거나 이전 토큰 제거를 자동으로 승인하지 않는다. 운영자는 다른 제어를 중지하고 동일한 프로세스 ID·revision과 직접 접근 차단을 확인한 뒤 입장 기준을 설정하고, 실제 설정 제거 직전에도 전제와 입장 상태를 다시 확인해야 한다. 배포 환경의 실제 인스턴스 목록이나 네트워크 차단을 발견·증명하지도 않는다.

프록시 상태와 Worker 설정, Gate의 입장 기준을 함께 확인하는 로컬 절차는 [전환 통합 관측](freetour-local-cutover-observation.md)을 참고한다. 이 절차도 설정 제거를 자동 승인하지 않는다.

이 서버는 `127.0.0.1`에만 바인딩하고 고정 Host를 확인한다. 제어는 별도 포트의 bearer 비밀, 중복 인증 헤더 거부, 전달 헤더 거부, Origin 검사 및 프로세스·revision 검사로 제한한다. 일반 HTTP 전달에서는 클라이언트가 보낸 전달 헤더와 hop-by-hop 헤더를 제거한다. TLS, 프로덕션 프록시의 호출 제한·고가용성·영속성·종단 간 인프라 검증은 구현하지 않았다.

## 검증과 보안 검토

`node --test test/local-rollout-proxy.e2e.mjs test/local-rollout-control.e2e.mjs`는 로컬 상위 서버에서 동시 요청 20개의 마지막 응답까지의 대기, 클라이언트 중단, 상위 응답 중단, 마지막 노드 보호, 인증·Host·Origin 제한, 이전 프로세스와 오래된 revision의 거부를 확인한다. 별도의 Chrome 통합 시험은 두 실제 로컬 freetour Worker와 Gate·PostgreSQL·Redis를 연결해 이전 Worker의 요청 전환 후 기존 입장과 기준 집계를 확인한다.

| 항목 | 판정과 근거 |
| --- | --- |
| SC-INPUT / SC-API | PASS (로컬 범위): 포트·노드 ID·비밀 형식, 루프백·Host·Origin, 본문과 헤더를 검증한다. 제어와 트래픽 포트를 분리하고 업그레이드를 거부한다. |
| SC-AUTH / SC-CRYPTO | PASS (로컬 범위): 별도 bearer 비밀을 상수 시간 비교하고 중복 인증 헤더를 거부한다. 고유 프로세스 ID와 revision이 오래된 제어를 차단한다. 암호학적으로 충분한 별도 난수와 로컬 호스트 신뢰는 운영자의 책임이다. |
| SC-LOG / SC-OPS | PASS (로컬 구현 범위): CLI로 실행한 프록시는 실제 노드 배정 변경의 동작·노드 ID·프로세스 ID·revision을 표준 오류에 기록하고 요청 본문·쿠키·토큰은 기록하지 않는다. 기록은 best effort이며 관리자 개인 식별, 실패한 인증 기록 및 영속 감사 저장소는 없다. 이 프로세스 밖의 트래픽, 요청 소진과 프록시 재시작 전 상태는 증명하지 못한다. |
| SC-TEST | PASS (로컬 시험): 지연·중단·상위 오류와 상태 변경·재시작을 실제 루프백 HTTP로 확인했다. 두 실제 Worker와 Chrome·Gate 연동을 별도로 확인한다. |
| SC-DB / SC-FILE / SC-SER | N/A: 이 프록시는 DB 쿼리, 사용자 파일 업로드 또는 Java 역직렬화를 추가하지 않는다. |
