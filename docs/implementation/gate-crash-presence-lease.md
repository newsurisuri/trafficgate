# Gate 강제 종료와 연결 리스 시험

PostgreSQL·Redis를 공유하는 두 개의 로컬 Gate JVM에서 연결 중단 자동 종료를 켠 대상을 시험했다. 정원은 2명, 연결 유예 시간은 12초다. 방문자 A와 B는 입장해 첫 Gate에 각각 WebSocket을 연결하고, 방문자 C와 D는 순서대로 대기한다. DB·Redis의 대기열 반영이 끝난 뒤 첫 Gate 프로세스를 강제 종료한다. 종료된 Gate가 정상 연결 종료 처리를 수행하지 못하므로 DB에 연결 리스가 남는다.

Gate 종료 직후 A는 남은 Gate에서 새 자격을 받아 WebSocket에 재접속하고, B는 재접속하지 않는다. 테스트는 리스나 입장 시각을 수정하지 않고 DB 시각에 따라 실제 리스 기한과 12초 유예가 지날 때까지 기다린다.

## 결과

- B의 리스 기한과 유예 시간이 지나기 전까지 250ms 간격의 상태 표본에서 A·B는 `ACTIVE`, C·D는 `WAITING`이었다. 표본 사이의 모든 순간을 관찰한 것은 아니다.
- B의 기한이 지난 뒤 B는 `EXPIRED`, C는 `RESERVED`, D는 `WAITING`으로 확인됐다. A의 종료된 Gate 리스 기한과 유예까지 지난 뒤에도 A는 남은 Gate의 유효한 새 연결로 `ACTIVE`였다. 확인 시점의 예약·입장 합계는 정원인 2명이었다.
- 최종 전체 회귀 실행에서 강제 종료 직후 측정한 잔여 리스는 A 약 35.1초, B 약 35.6초였다. B의 리스 기한과 12초 유예가 지난 약 0.5초 뒤 위 상태를 확인했으며, 기한 전 표본은 186회였다. 이 확인 시각에는 상태 조회와 A의 이전 리스 기한 확인도 포함되므로 정확한 만료 지연 측정이 아니다.

기본 연결 설정에서 리스 길이는 `max(pong 제한 30초, 재검증 주기 5초) + 검사 주기 1초 + 여유 5초`, 즉 36초다. 강제 종료 시점에 남은 리스 길이는 마지막 갱신 시점에 따라 달라지며 그 뒤 유예 시간이 더해진다. 위 수치는 한 차례 로컬 실행의 관찰값으로 복구 시간이나 정원 안전의 운영상 보장이 아니다.

## 초기 503과 시험 범위

처음 작성한 시험은 두 번째 대기자의 DB 등록 상태만 확인하고 Gate를 종료한 직후 새 자격을 요청했다. 이때 503이 발생했고, 응답 직후 확인한 상태는 DB의 다음 작업 순번 6, 반영 순번 5, Redis 반영 순번 5였다. 입장 검증은 DB와 Redis 반영이 끝나지 않은 동안 503으로 실패 닫힘하므로, 미완료 대기열 반영이 관찰된 실패의 원인으로 부합한다. 응답 처리 시점과 진단 조회는 별도 시점이므로 다른 순간의 상태를 완전히 배제하지는 못한다.

최종 시험은 Gate 종료 전에 DB와 Redis의 반영 순번이 같고 건강 상태가 유효한지 확인한다. 따라서 **이미 동기화된 상태에서 Gate가 종료되는 경우**를 검증하며, DB·Redis 반영 도중 Gate가 종료되거나 일시적인 503이 계속되는 경우의 복구 시간을 보장하지 않는다. 제품 코드를 수정하거나 503을 정상 성공으로 처리하지 않았다.

## 실행과 한계

PostgreSQL·Redis 및 `.env`를 준비한 뒤 프로젝트 루트에서 실행한다. 로컬 주소와 고유 시험용 테넌트를 사용하며 Gate 하나만 강제 종료한다.

```sh
set -a
. ./.env
set +a
TRAFFICGATE_INTEGRATION_TESTS=true TRAFFICGATE_MULTIPROCESS_TESTS=true \
  ./gradlew test --tests '*QueueMultiprocessIntegrationTest.crashedGateKeepsLeaseUntilActualDeadlineAndSurvivorPreservesReconnectedAdmission'
```

최종 전체 회귀는 PostgreSQL·Redis, Freetour, Chrome과 다중 Gate를 포함해 220건 중 214건이 통과하고 별도 조건의 부하 시험 6건은 건너뛰었다.

두 Gate는 한 컴퓨터의 JVM이며 Redis 연결은 같은 로컬 프록시를 사용한다. 테스트 클라이언트가 남은 Gate에 직접 재접속하므로 브라우저 자동 재접속·로드밸런서 전환을 검증하지 않는다. 작업자 주기는 테스트 설정인 500ms다. DB·Redis 반영 도중 종료되는 별도의 재현 조건은 [outbox 반영 중 Gate 종료](outbox-crash-lock-timeout.md)를 참고한다. 실제 HTTPS, 다중 호스트, Redis 장애, 대규모 부하 및 재접속이 리스 만료와 정확히 경쟁하는 경우는 별도 검증이 필요하다.

## 보안 검토

- SC-AUTH·SC-TEST: PASS (로컬 시험 범위). 남은 Gate는 새 자격과 현재 입장을 검증하고, 재접속하지 않은 입장이 만료된 뒤 FIFO 대기자를 예약한다.
- SC-OPS: 부분 구현. 실제 호스트 장애·네트워크 분리·로드밸런서·운영 TLS 및 고부하는 검증하지 않았다.
- SC-INPUT·SC-DB·SC-API·SC-LOG·SC-FILE·SC-SER·SC-CRYPTO·SSRF: N/A. 제품 코드, DB 스키마 및 인증·암호화 구현은 변경하지 않았다.
