/*
 * @(#)QueueWorkerIntegrityScanIntegrationTest.java
 *
 * SPDX-License-Identifier: BSD-3-Clause
 *
 * Copyright (c) 2026, ChangYeob Lee (surisuri)
 * All rights reserved.
 *
 * Redistribution and use in source and binary forms, with or without
 * modification, are permitted provided that the following conditions are met:
 *
 * 1. Redistributions of source code must retain the above copyright
 *    notice, this list of conditions and the following disclaimer.
 *
 * 2. Redistributions in binary form must reproduce the above copyright
 *    notice, this list of conditions and the following disclaimer in the
 *    documentation and/or other materials provided with the distribution.
 *
 * 3. Neither the name of ChangYeob Lee (surisuri) nor the names of
 *    contributors may be used to endorse or promote products derived
 *    from this software without specific prior written permission.
 *
 * THIS SOFTWARE IS PROVIDED BY THE COPYRIGHT HOLDERS AND CONTRIBUTORS "AS IS"
 * AND ANY EXPRESS OR IMPLIED WARRANTIES, INCLUDING, BUT NOT LIMITED TO, THE
 * IMPLIED WARRANTIES OF MERCHANTABILITY AND FITNESS FOR A PARTICULAR PURPOSE
 * ARE DISCLAIMED. IN NO EVENT SHALL THE COPYRIGHT HOLDER OR CONTRIBUTORS BE
 * LIABLE FOR ANY DIRECT, INDIRECT, INCIDENTAL, SPECIAL, EXEMPLARY, OR
 * CONSEQUENTIAL DAMAGES (INCLUDING, BUT NOT LIMITED TO, PROCUREMENT OF
 * SUBSTITUTE GOODS OR SERVICES; LOSS OF USE, DATA, OR PROFITS; OR BUSINESS
 * INTERRUPTION) HOWEVER CAUSED AND ON ANY THEORY OF LIABILITY, WHETHER IN
 * CONTRACT, STRICT LIABILITY, OR TORT (INCLUDING NEGLIGENCE OR OTHERWISE)
 * ARISING IN ANY WAY OUT OF THE USE OF THIS SOFTWARE, EVEN IF ADVISED OF THE
 * POSSIBILITY OF SUCH DAMAGE.
 */
package per.surisuri.trafficgate.integration;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.data.redis.core.RedisCallback;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.jdbc.core.JdbcTemplate;
import per.surisuri.trafficgate.application.queue.AdmissionService;
import per.surisuri.trafficgate.application.queue.QueueCoordinator;
import per.surisuri.trafficgate.application.queue.QueueRecoveryService;
import per.surisuri.trafficgate.application.queue.QueueWorker;
import per.surisuri.trafficgate.common.tenant.TenantContext;
import per.surisuri.trafficgate.domain.queue.QueueProjectionInconsistentException;
import per.surisuri.trafficgate.external.redis.QueueRedisKeys;

import java.util.ArrayList;
import java.util.List;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.AdditionalAnswers.delegatesTo;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;

/**
 * 다중 worker 순환 무결성 검사 진행과 감지 비용을 격리 저장소에서 확인한다.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-15
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.NONE, properties = {
		"trafficgate.security.code-encryption-key=AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=",
		"trafficgate.worker.auto-promote=false", "trafficgate.worker.preserve-on-redis-unavailable=true",
		"trafficgate.worker.delay-ms=60000", "trafficgate.health-monitor.enabled=false"})
@EnabledIfEnvironmentVariable(named = "TRAFFICGATE_INTEGRATION_TESTS", matches = "true")
class QueueWorkerIntegrityScanIntegrationTest
{
	/**
	 * 대상 페이지 세 개가 되도록 사용하는 테넌트별 대상 수.
	 */
	private static final int TARGETS = 48;
	/**
	 * 검증에 사용할 기본 작업자.
	 */
	@Autowired
	private QueueWorker worker;
	/**
	 * 작업자 내부에서 공유하는 복구 서비스.
	 */
	@Autowired
	private QueueRecoveryService recovery;
	/**
	 * 등록·순위 계약 검증 조정자.
	 */
	@Autowired
	private QueueCoordinator coordinator;
	/**
	 * 서비스 admission 접근을 확인하는 서비스.
	 */
	@Autowired
	private AdmissionService admissions;
	/**
	 * 격리 PostgreSQL 검증 연결.
	 */
	@Autowired
	private JdbcTemplate jdbc;
	/**
	 * 격리 Redis 검증 연결.
	 */
	@Autowired
	private StringRedisTemplate redis;
	/**
	 * 기본 테스트 테넌트 식별자.
	 */
	private String tenant;
	/**
	 * 기본 테넌트 대상 목록.
	 */
	private List<String> targets;
	/**
	 * 두 번째 동시성 검증 테넌트 식별자.
	 */
	private String secondTenant;
	/**
	 * 두 번째 테넌트 대상 목록.
	 */
	private List<String> secondTargets;

	/**
	 * 페이지 순회와 무관한 초기 투영을 만들고 건강 기한을 충분히 연장한다.
	 */
	@BeforeEach
	void setUp()
	{
		tenant = "integrity-" + UUID.randomUUID();
		targets = createTargets(tenant);
		secondTenant = "integrity-" + UUID.randomUUID();
		secondTargets = createTargets(secondTenant);
		worker.runTenantOnce(tenant);
		worker.runTenantOnce(secondTenant);
		jdbc.update(
				"UPDATE target_guard SET health_valid_until = clock_timestamp() + interval '1 hour' WHERE tenant_id = ?",
				tenant);
		jdbc.update(
				"UPDATE target_guard SET health_valid_until = clock_timestamp() + interval '1 hour' WHERE tenant_id = ?",
				secondTenant);
	}

	/**
	 * 한 테넌트의 정렬된 대상 자료를 만든다.
	 *
	 * @param tenantId 대상 테넌트
	 * @return 생성한 대상 ID
	 */
	private List<String> createTargets(String tenantId)
	{
		List<String> created = new ArrayList<>();
		for(int index = 0; index < TARGETS; index++)
		{
			String target = "target-%03d".formatted(index);
			created.add(target);
			jdbc.update("INSERT INTO target_guard (tenant_id, target_id, capacity) VALUES (?, ?, 4)", tenantId, target);
		}
		return created;
	}

	/**
	 * 테넌트 문맥을 비우고 두 테스트 테넌트의 DB·Redis 자료를 제거한다.
	 */
	@AfterEach
	void cleanUp()
	{
		TenantContext.clear();
		cleanTenant(tenant, targets);
		cleanTenant(secondTenant, secondTargets);
	}

	/**
	 * 한 테넌트의 검사 자료를 정리한다.
	 *
	 * @param tenantId      정리할 테넌트
	 * @param tenantTargets 정리할 대상 목록
	 */
	private void cleanTenant(String tenantId, List<String> tenantTargets)
	{
		for(String target : tenantTargets)
		{
			for(long epoch = 1; epoch <= 4; epoch++)
			{
				var keys = QueueRedisKeys.of(tenantId, target, epoch);
				redis.delete(List.of(keys.metadata(), keys.waiting()));
			}
		}
		jdbc.update("DELETE FROM queue_recovery_event WHERE tenant_id = ?", tenantId);
		jdbc.update("DELETE FROM queue_outbox WHERE tenant_id = ?", tenantId);
		jdbc.update("DELETE FROM queue_entry WHERE tenant_id = ?", tenantId);
		jdbc.update("DELETE FROM queue_integrity_scan_cursor WHERE tenant_id = ?", tenantId);
		jdbc.update("DELETE FROM target_guard WHERE tenant_id = ?", tenantId);
	}

	/**
	 * 두 worker가 두 테넌트의 페이지를 나눠 검사하고 유실을 감지한다.
	 * Redis가 없는 대상은 검사 전 등록에서도 fail-closed이며 훼손된 DB 순번을 보존한다.
	 *
	 * @throws Exception 동시 worker 완료 대기가 중단되거나 실패한 경우
	 */
	@Test
	void concurrentWorkersEventuallyDetectLossAndKeepUnscannedTargetFailClosed() throws Exception
	{
		String target = secondTargets.get(TARGETS - 1);
		long epoch = jdbc.queryForObject("SELECT epoch FROM target_guard WHERE tenant_id = ? AND target_id = ?",
										 Long.class, secondTenant, target);
		var keys = QueueRedisKeys.of(secondTenant, target, epoch);
		redis.delete(keys.metadata());

		long beforeNanos = System.nanoTime();
		long[] pgBefore = pgCounters();
		Properties redisBefore = redisStats();
		QueueWorker firstWorker = new QueueWorker(recovery, coordinator, admissions, "", false, 2, true);
		QueueWorker secondWorker = new QueueWorker(recovery, coordinator, admissions, "", false, 2, true);
		var executor = Executors.newFixedThreadPool(2);
		int cycles = 0;
		try
		{
			while(cycles < 4 && !"REDIS_BLOCKED".equals(state(secondTenant, target)))
			{
				Future<?> first = executor.submit(() ->
												  {
													  firstWorker.runTenantOnce(tenant);
													  firstWorker.runTenantOnce(secondTenant);
												  });
				Future<?> second = executor.submit(() ->
												   {
													   secondWorker.runTenantOnce(tenant);
													   secondWorker.runTenantOnce(secondTenant);
												   });
				first.get();
				second.get();
				cycles++;
			}
		}
		finally
		{
			executor.shutdownNow();
			firstWorker.stop();
			secondWorker.stop();
		}
		long elapsedNanos = System.nanoTime() - beforeNanos;
		Thread.sleep(1100); // PostgreSQL publishes pooled backend counters asynchronously.
		long[] pgAfter = pgCounters();
		Properties redisAfter = redisStats();
		assertThat(cycles).isBetween(1, 2);
		assertThat(state(secondTenant, target)).isEqualTo("REDIS_BLOCKED");
		assertThat(
				jdbc.queryForObject("SELECT epoch FROM target_guard WHERE tenant_id = ? AND target_id = ?", Long.class,
									secondTenant, target)).isEqualTo(epoch);
		assertThat(jdbc.queryForObject(
				"SELECT next_queue_sequence FROM target_guard WHERE tenant_id = ? AND target_id = ?", Long.class,
				secondTenant, target)).isZero();
		System.out.printf(
				"integrityScanMeasurement tenantCount=2 workerCount=2 targetsPerTenant=%d cycles=%d elapsedMs=%.3f pgXactCommitDelta=%d pgTuplesReturnedDelta=%d redisCommandCallDelta=%d%n",
				TARGETS, cycles, elapsedNanos / 1_000_000.0, pgAfter[0] - pgBefore[0], pgAfter[1] - pgBefore[1],
				commandCalls(redisAfter) - commandCalls(redisBefore));
	}

	/**
	 * 무결성 검사 페이지에서 SKIP LOCKED로 빠진 대상이 있으면 커서가 전진하지 않는지 확인한다.
	 */
	@Test
	void partialLockedPageDoesNotAdvanceIntegrityCursor()
	{
		String before = jdbc.queryForObject("SELECT after_target FROM queue_integrity_scan_cursor WHERE tenant_id = ?",
											String.class, tenant);
		var delegated = mock(QueueRecoveryService.class, delegatesTo(recovery));
		var omitted = new AtomicBoolean();
		doAnswer(call ->
				 {
					 List<String> requested = call.getArgument(0);
					 List<?> snapshots = recovery.checkClockSnapshots(requested, true);
					 if(requested.size() > 1 && omitted.compareAndSet(false, true))
					 {
						 return snapshots.subList(0, snapshots.size() - 1);
					 }
					 return snapshots;
				 }).when(delegated).checkClockSnapshots(anyList(), eq(true));
		var testWorker = new QueueWorker(delegated, coordinator, admissions, "", false, 1, true);
		try
		{
			testWorker.runTenantOnce(tenant);
			assertThat(omitted).isTrue();
			assertThat(jdbc.queryForObject("SELECT after_target FROM queue_integrity_scan_cursor WHERE tenant_id = ?",
										   String.class, tenant)).isEqualTo(before);
		}
		finally
		{
			testWorker.stop();
			TenantContext.clear();
		}
	}

	/**
	 * 시계 차단 상태인 대상이 일반 대상을 포함한 Redis 검사 페이지를 막지 않는지 확인한다.
	 */
	@Test
	void timeBlockedTargetDoesNotPinIntegrityScanCursor()
	{
		String blockedTarget = targets.get(0);
		UUID incidentId = UUID.randomUUID();
		jdbc.update(
				"UPDATE target_guard SET state='TIME_BLOCKED', clock_checked_at=clock_timestamp()-interval '1 minute', "
						+ "clock_blocked_at=clock_timestamp()-interval '1 minute', clock_previous_state='RUNNING', "
						+ "clock_incident_id=?, health_valid_until=NULL WHERE tenant_id=? AND target_id=?", incidentId,
				tenant, blockedTarget);
		jdbc.update("UPDATE queue_integrity_scan_cursor SET after_target='', lease_owner=NULL, lease_until=NULL "
							+ "WHERE tenant_id=?", tenant);

		worker.runTenantOnce(tenant);

		assertThat(jdbc.queryForObject("SELECT after_target FROM queue_integrity_scan_cursor WHERE tenant_id = ?",
									   String.class, tenant)).isEqualTo("target-016");
		assertThat(jdbc.queryForObject("SELECT state FROM target_guard WHERE tenant_id=? AND target_id=?", String.class,
									   tenant, blockedTarget)).isEqualTo("TIME_BLOCKED");
	}

	/**
	 * Redis 대기 중간 ID 유실이 전체 순서를 바꾸지 않고 이후 방문자를 건너뛰지 않는지 확인한다.
	 */
	@Test
	void missingInteriorIdCannotBeBypassedByRegistrationOrPromotion()
	{
		String target = targets.get(TARGETS - 2);
		TenantContext.set(tenant);
		UUID first = coordinator.register(target, "visitor-1");
		coordinator.dispatchNext(target);
		UUID missing = coordinator.register(target, "visitor-2");
		coordinator.dispatchNext(target);
		UUID third = coordinator.register(target, "visitor-3");
		coordinator.dispatchNext(target);
		long epoch = jdbc.queryForObject("SELECT epoch FROM target_guard WHERE tenant_id = ? AND target_id = ?",
										 Long.class, tenant, target);
		redis.opsForZSet().remove(QueueRedisKeys.of(tenant, target, epoch).waiting(), missing.toString());

		// Head-only request checks cannot prove an interior member exists, but rank-sensitive
		// promotion rechecks the next DB/Redis head before reserving the following visitor.
		UUID fourth = coordinator.register(target, "visitor-4");
		coordinator.dispatchNext(target);
		assertThat(coordinator.promoteNext(target)).contains(first);
		coordinator.dispatchNext(target);
		assertThatThrownBy(() -> coordinator.promoteNext(target)).isInstanceOf(IllegalStateException.class);
		assertThat(jdbc.queryForObject("SELECT status FROM queue_entry WHERE tenant_id=? AND target_id=? AND id=?",
									   String.class, tenant, target, missing)).isEqualTo("WAITING");
		assertThat(jdbc.queryForObject("SELECT status FROM queue_entry WHERE tenant_id=? AND target_id=? AND id=?",
									   String.class, tenant, target, third)).isEqualTo("WAITING");
		assertThat(jdbc.queryForObject("SELECT status FROM queue_entry WHERE tenant_id=? AND target_id=? AND id=?",
									   String.class, tenant, target, fourth)).isEqualTo("WAITING");
		TenantContext.clear();
	}

	/**
	 * Redis 선두만 빠진 경우 후속 등록을 거부하고 같은 DB 세대를 REDIS_BLOCKED로 전환한다.
	 */
	@Test
	void missingRedisHeadBlocksRegistrationWithoutAdvancingSequence()
	{
		String target = targets.get(TARGETS - 3);
		TenantContext.set(tenant);
		UUID first = coordinator.register(target, "head-visitor");
		coordinator.dispatchNext(target);
		long epoch = jdbc.queryForObject("SELECT epoch FROM target_guard WHERE tenant_id = ? AND target_id = ?",
										 Long.class, tenant, target);
		redis.opsForZSet().remove(QueueRedisKeys.of(tenant, target, epoch).waiting(), first.toString());
		long before = jdbc.queryForObject(
				"SELECT next_queue_sequence FROM target_guard WHERE tenant_id=? AND target_id=?", Long.class, tenant,
				target);

		assertThatThrownBy(() -> coordinator.register(target, "later-visitor")).isInstanceOf(
				QueueProjectionInconsistentException.class);
		assertThat(state(target)).isEqualTo("REDIS_BLOCKED");
		assertThat(jdbc.queryForObject("SELECT next_queue_sequence FROM target_guard WHERE tenant_id=? AND target_id=?",
									   Long.class, tenant, target)).isEqualTo(before);
		assertThat(jdbc.queryForObject(
				"SELECT COUNT(*) FROM queue_entry WHERE tenant_id=? AND target_id=? AND visitor_id='later-visitor'",
				Integer.class, tenant, target)).isZero();
		TenantContext.clear();
	}

	/**
	 * 저장된 커서가 worker 재시작 뒤 유지되고 미완료 lease는 같은 페이지를 재시도한다.
	 *
	 * @throws InterruptedException lease 만료를 기다리다 중단된 경우
	 */
	@Test
	void cursorLeaseSerializesWorkersAndRestartResumesTheCommittedCursor() throws InterruptedException
	{
		TenantContext.set(tenant);
		String crashedOwner = UUID.randomUUID().toString();
		String competingOwner = UUID.randomUUID().toString();
		String restartedOwner = UUID.randomUUID().toString();
		String originalCursor = recovery.claimIntegrityScanCursor(crashedOwner, 30_000).orElseThrow();
		assertThat(recovery.claimIntegrityScanCursor(competingOwner, 30_000)).isEmpty();

		// A crashed page does not commit a new position; the next process retries it.
		recovery.releaseIntegrityScanCursor(crashedOwner);
		assertThat(recovery.claimIntegrityScanCursor(competingOwner, 30_000)).contains(originalCursor);
		assertThat(recovery.completeIntegrityScanCursor(competingOwner, "target-030")).isTrue();
		String shortLeaseOwner = UUID.randomUUID().toString();
		assertThat(recovery.claimIntegrityScanCursor(shortLeaseOwner, 20)).contains("target-030");
		Thread.sleep(40);
		assertThat(recovery.claimIntegrityScanCursor(restartedOwner, 30_000)).contains("target-030");
		assertThat(recovery.completeIntegrityScanCursor(shortLeaseOwner, "stale-cursor")).isFalse();
		recovery.releaseIntegrityScanCursor(shortLeaseOwner);
		String postTakeoverCompetitor = UUID.randomUUID().toString();
		assertThat(recovery.claimIntegrityScanCursor(postTakeoverCompetitor, 30_000)).isEmpty();
		assertThat(recovery.completeIntegrityScanCursor(restartedOwner, "target-031")).isTrue();
		String nextOwner = UUID.randomUUID().toString();
		assertThat(recovery.claimIntegrityScanCursor(nextOwner, 30_000)).contains("target-031");
		recovery.releaseIntegrityScanCursor(nextOwner);
		TenantContext.clear();
	}

	/**
	 * 기본 테넌트의 대상 상태를 조회한다.
	 *
	 * @param target 대상 식별자
	 * @return 현재 guard 상태
	 */
	private String state(String target)
	{
		return jdbc.queryForObject("SELECT state FROM target_guard WHERE tenant_id = ? AND target_id = ?", String.class,
								   tenant, target);
	}

	/**
	 * 지정 테넌트의 대상 상태를 조회한다.
	 *
	 * @param tenantId 테넌트 식별자
	 * @param target   대상 식별자
	 * @return 현재 guard 상태
	 */
	private String state(String tenantId, String target)
	{
		return jdbc.queryForObject("SELECT state FROM target_guard WHERE tenant_id = ? AND target_id = ?", String.class,
								   tenantId, target);
	}

	/**
	 * @return 현재 PostgreSQL 데이터베이스의 commit 및 반환 행 누계
	 */
	private long[] pgCounters()
	{
		jdbc.execute("SELECT pg_stat_clear_snapshot()");
		return jdbc.queryForObject(
				"SELECT xact_commit, tup_returned FROM pg_stat_database WHERE datname = current_database()",
				(result, row) -> new long[]{result.getLong(1), result.getLong(2)});
	}

	/**
	 * @return Redis INFO commandstats 값
	 */
	private Properties redisStats()
	{
		return redis.execute(
				(RedisCallback<Properties>) connection -> connection.serverCommands().info("commandstats"));
	}

	/**
	 * INFO commandstats에서 Redis 명령 실행 수를 합산한다.
	 *
	 * @param stats Redis 명령 누계
	 * @return 모든 명령의 호출 누계
	 */
	private long commandCalls(Properties stats)
	{
		return stats.stringPropertyNames().stream().mapToLong(key ->
															  {
																  String value = stats.getProperty(key, "");
																  int start = value.indexOf("calls=");
																  if(start < 0)
																  {
																	  return 0;
																  }
																  int end = value.indexOf(',', start);
																  return Long.parseLong(value.substring(start + 6,
																										end < 0
																										? value.length()
																										: end));
															  }).sum();
	}
}
