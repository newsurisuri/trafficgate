# outbox 반영 중 Gate 종료와 PostgreSQL 잠금 제한

Gate는 PostgreSQL의 확정된 outbox 작업을 Redis에 반영한 뒤 같은 DB 트랜잭션에서 완료 상태와 반영 순번을 기록한다. Redis 반영 직후 DB 완료 전에 Gate가 종료되면 Redis가 DB보다 한 작업 앞설 수 있다. 같은 작업 ID와 내용의 재적용은 Redis에서 중복 없이 처리하도록 되어 있다.

## 관찰한 문제와 변경

테스트 전용 outbox 행을 별도 트랜잭션으로 잠가 Gate가 **Redis 반영을 마친 뒤 DB 완료 갱신을 기다리는** 상황을 만들었다. Redis의 반영 순번은 1이고 DB의 반영 순번은 0이며, PostgreSQL에서 Gate의 `UPDATE queue_outbox`가 잠금 대기 중임을 확인한 뒤 그 Gate 프로세스를 강제 종료했다.

변경 전 로컬 DB의 서버 측 `lock_timeout`과 `statement_timeout`은 0이었다. 강제 종료 후에도 DB 쪽 대기 쿼리가 8초 동안 남아 있었고 대상 행 잠금 때문에 다른 Gate도 기다릴 수 있었다. 이는 테스트가 별도 트랜잭션으로 잠금을 계속 보유한 조건에서 관찰된 현상이다.

Gate의 Hikari PostgreSQL 연결마다 초기화 SQL로 **서버 측 `lock_timeout = '4s'`**를 설정하도록 변경했다. 이는 DB 서버가 해당 연결의 개별 잠금 대기를 제한하므로, 대기 중인 Gate 프로세스가 종료되어 클라이언트의 트랜잭션 시간 제한이 더는 동작하지 않는 상황에도 적용된다. PostgreSQL 전체 설정을 변경하지는 않는다.

이 설정은 잠금을 보유한 다른 트랜잭션을 강제 종료하지 않으며, 잠금 대기가 아닌 긴 SQL 실행·네트워크 장애 전체를 제한하는 `statement_timeout`도 아니다. 부하나 관리 작업이 4초보다 오래 잠금을 기다리면 이전보다 빨리 실패할 수 있다. Flyway를 포함해 같은 데이터 소스를 쓰는 작업에도 적용된다. Spring Boot의 `spring.datasource.hikari.connection-init-sql`을 별도로 덮어쓰거나 다른 방식으로 DB에 연결하면 이 기본 제한이 적용되지 않을 수 있다. 값을 운영 환경에서 변경할 때는 모든 Gate의 연결 설정과 재시도·마이그레이션 영향을 함께 검증하고 0으로 설정해 보호를 끄지 않도록 한다.

## 검증한 복구 흐름

1. 작업자 자동 실행을 끈 두 Gate와 별도 테스트 트랜잭션으로 위 잠금 대기를 재현한다. 행 잠금은 테스트 테넌트의 outbox 한 건에만 건다.
2. Redis가 첫 작업을 반영하고 DB 완료 갱신이 잠금 대기 중인 것을 확인한 뒤 첫 Gate를 강제 종료한다. 테스트의 outbox 잠금을 유지해도 서버 측 제한으로 종료된 Gate의 DB 연결이 정리된다. 남은 Gate의 조회는 DB·Redis 반영 불일치 상태에서 503으로 실패 닫힘한다.
3. 테스트가 outbox 행 잠금을 풀고 남은 Gate에서 다른 방문자의 등록을 재시도한다. 남은 Gate가 같은 첫 작업을 재적용해 DB 완료를 기록하고 새 대기 항목을 생성한다. 테스트가 두 번째 작업의 반영을 실행한 뒤 DB와 Redis 모두 첫 번째·두 번째 방문자의 FIFO 순서와 중복 없는 항목을 확인한다. 첫 방문자 승격도 확인한다.
4. 별도 시험에서 Gate를 종료하지 않고 실제 작업자의 잠금 대기를 초과시켰다. PostgreSQL 잠금 초과는 `CannotAcquireLockException`으로 분류됐고, 작업자는 Redis 유실 복구를 시작하지 않았다. 잠금 해제 후 같은 작업을 재반영해 기존 세대를 유지했다.

최종 전체 회귀의 한 로컬 실행에서는 Gate 강제 종료부터 DB 연결 정리 확인까지 약 4.04초가 걸렸고, 남은 Gate도 그 전에 잠금을 기다리는 것이 관찰됐다. 이 값은 표본 측정이며 운영 환경의 장애 복구 시간 보장이 아니다. PostgreSQL·Redis, Freetour, Chrome과 다중 Gate를 포함한 전체 회귀는 222건 중 216건이 통과했고 별도 조건의 부하 시험 6건은 건너뛰었다.

완료되지 않은 작업 중 첫 항목을 Redis가 이미 적용한 조건에 대한 로컬 기능 시험이다. 테스트가 잡은 잠금이 계속 풀리지 않는 경우 남은 Gate가 계속 성공한다고 보장하지 않는다. 클라이언트 재시도 정책, 다른 종류의 DB 연결 중단, 다중 호스트·네트워크 분리, 실제 운영 TLS, 지속 부하 및 모든 장애 시점을 검증한 것은 아니다.

## 실행

PostgreSQL·Redis 및 `.env`를 준비한 뒤 프로젝트 루트에서 실행한다.

```sh
set -a
. ./.env
set +a
TRAFFICGATE_INTEGRATION_TESTS=true TRAFFICGATE_MULTIPROCESS_TESTS=true ./gradlew test \
  --tests '*QueueMultiprocessIntegrationTest.gateCrashAfterRedisApplyReplaysCommittedOutboxWithoutDuplicates' \
  --tests '*QueueMultiprocessIntegrationTest.outboxLockTimeoutDoesNotStartRedisRecoveryAndReplaysSafely'
```

100명 등록·WebSocket·입장 검증의 단일 로컬 측정과 최초 503 응답은 [로컬 부하 기준](local-load-baseline.md#postgresql-잠금-제한-적용-후-단일-측정)에 기록했다. 설정의 성능 영향을 운영 환경에 일반화하지 않는다.

## 보안·운영 검토

- SC-DB·SC-TEST: PASS (로컬 범위). 초기화 SQL은 고정값이며 사용자 입력을 포함하지 않는다. Redis 적용 뒤 DB 미완료, 강제 종료, 잠금 초과와 멱등 재처리 및 FIFO를 실제 저장소로 확인한다.
- SC-OPS: 부분 구현. 개별 잠금 대기만 제한하며, 장기 잠금 보유자·긴 SQL·네트워크 장애·다른 연결 경로는 별도 운영 대책과 검증이 필요하다. 잠금 대기 제한 적용에 따라 정당한 장시간 경합이나 마이그레이션이 실패할 수 있다.
- SC-INPUT·SC-AUTH·SC-API·SC-LOG·SC-FILE·SC-SER·SC-CRYPTO·SSRF: N/A. 외부 입력, 인증·인가, 비밀 처리 또는 암호화 구현을 변경하지 않았다.
