/*
 * @(#)ClockWorkerLockIntegrationTest.java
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
 * ARISING IN ANY WAY OUT OF THE USE OF THIS SOFTWARE, EVEN IF ADVISED OF
 * THE POSSIBILITY OF SUCH DAMAGE.
 */
package per.surisuri.trafficgate.integration;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;
import per.surisuri.trafficgate.application.queue.AdminRequestException;
import per.surisuri.trafficgate.application.queue.ClockSafetyService;
import per.surisuri.trafficgate.application.queue.QueueCoordinator;
import per.surisuri.trafficgate.application.queue.QueueRecoveryService;
import per.surisuri.trafficgate.application.queue.QueueWorker;
import per.surisuri.trafficgate.common.tenant.TenantContext;
import per.surisuri.trafficgate.domain.queue.QueueOperation;
import per.surisuri.trafficgate.domain.queue.QueueWorkerSnapshot;
import per.surisuri.trafficgate.external.redis.QueueRedisKeys;
import per.surisuri.trafficgate.external.repository.QueueStateRepository;

import javax.sql.DataSource;
import java.sql.Connection;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;

/**
 * 잠긴 대상이 같은 테넌트의 다른 대상 확인을 지연시키지 않는지 검증한다.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-05
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.NONE, properties = {"trafficgate.worker.tenants=",
																				   "trafficgate.worker.auto-promote=false",
																				   "spring.datasource.hikari.minimum-idle=0",
																				   "spring.datasource.hikari.maximum-pool-size=4"})
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
@EnabledIfEnvironmentVariable(named = "TRAFFICGATE_INTEGRATION_TESTS", matches = "true")
class ClockWorkerLockIntegrationTest
{
	/**
	 * 시험 대상이 속한 테넌트 식별자.
	 */
	private final String tenant = "clock-lock-" + UUID.randomUUID();
	/**
	 * 잠금 경합 시험의 대상 식별자.
	 */
	private static final String LOCKED = "target-000";
	/**
	 * 잠기지 않은 비교 대상 식별자.
	 */
	private static final String OTHER = "target-001";
	/**
	 * 시험에 사용할 DB 조회·수정 템플릿.
	 */
	@Autowired
	JdbcTemplate jdbc;
	/**
	 * 시험용 DB 연결 공급자.
	 */
	@Autowired
	DataSource dataSource;
	/**
	 * 시험에 사용할 Redis 접근 템플릿.
	 */
	@Autowired
	StringRedisTemplate redis;
	/**
	 * 대기열 대상 처리 작업자.
	 */
	@Autowired
	QueueWorker worker;
	/**
	 * 시각 사고 수동 복구 서비스.
	 */
	@Autowired
	ClockSafetyService clockSafety;
	/**
	 * 대기열 등록·조회·승격 조정자.
	 */
	@Autowired
	QueueCoordinator coordinator;
	/**
	 * 대기열 건강 확인과 복구 서비스.
	 */
	@MockitoSpyBean
	QueueRecoveryService recovery;
	/**
	 * DB outbox 완료를 한 번 실패시켜 Redis 선반영 후 단일 sequence 재시도를 검증한다.
	 */
	@MockitoSpyBean
	QueueStateRepository stateRepository;

	/**
	 * 시험 자료와 테넌트 문맥을 정리한다.
	 */
	@AfterEach
	void cleanup()
	{
		List<String> keys = new ArrayList<>();
		for(String target : List.of(LOCKED, OTHER))
		{
			for(long epoch = 1; epoch <= 4; epoch++)
			{
				QueueRedisKeys queue = QueueRedisKeys.of(tenant, target, epoch);
				keys.add(queue.metadata());
				keys.add(queue.waiting());
			}
		}
		redis.delete(keys);
		jdbc.update("DELETE FROM clock_recovery_event WHERE tenant_id=?", tenant);
		jdbc.update("DELETE FROM queue_recovery_event WHERE tenant_id=?", tenant);
		jdbc.update("DELETE FROM queue_outbox WHERE tenant_id=?", tenant);
		jdbc.update("DELETE FROM queue_entry WHERE tenant_id=?", tenant);
		jdbc.update("DELETE FROM target_guard WHERE tenant_id=?", tenant);
	}

	/**
	 * 미반영 등록과 메타데이터 유실이 함께 있으면 재개를 거부한다.
	 */
	@Test
	void clockResumeKeepsUnverifiablePendingProjectionBlocked()
	{
		jdbc.update("INSERT INTO target_guard (tenant_id,target_id,capacity) VALUES (?,?,1)", tenant, LOCKED);
		worker.runTenantOnce(tenant);
		TenantContext.set(tenant);
		try
		{
			UUID entry = coordinator.register(LOCKED, "synthetic-visitor");
			long epoch = jdbc.queryForObject("SELECT epoch FROM target_guard WHERE tenant_id=? AND target_id=?",
											 Long.class, tenant, LOCKED);
			redis.delete(QueueRedisKeys.of(tenant, LOCKED, epoch).metadata());
			jdbc.update(
					"UPDATE target_guard SET clock_checked_at=clock_timestamp()-interval '130 seconds' WHERE tenant_id=? AND target_id=?",
					tenant, LOCKED);
			worker.runTenantOnce(tenant);
			UUID incident = jdbc.queryForObject(
					"SELECT clock_incident_id FROM target_guard WHERE tenant_id=? AND target_id=?", UUID.class, tenant,
					LOCKED);
			assertThatThrownBy(() -> clockSafety.resume(LOCKED, incident)).isInstanceOf(RuntimeException.class);
			assertThat(jdbc.queryForObject("SELECT state FROM target_guard WHERE tenant_id=? AND target_id=?",
										   String.class, tenant, LOCKED)).isEqualTo("TIME_BLOCKED");
			assertThat(jdbc.queryForObject("SELECT status FROM queue_entry WHERE tenant_id=? AND target_id=? AND id=?",
										   String.class, tenant, LOCKED, entry)).isEqualTo("WAITING");
			assertThat(
					jdbc.queryForObject("SELECT count(*) FROM clock_recovery_event WHERE tenant_id=? AND target_id=?",
										Integer.class, tenant, LOCKED)).isZero();
		}
		finally
		{
			TenantContext.clear();
		}
	}

	/**
	 * 미래 checked_at과 blocked_at은 각각 별도로 재개를 차단한다.
	 */
	@Test
	void clockResumeRejectsFutureCheckpointAndFutureIncidentTimestamp()
	{
		jdbc.update("INSERT INTO target_guard (tenant_id,target_id,capacity) VALUES (?,?,1)", tenant, LOCKED);
		worker.runTenantOnce(tenant);
		jdbc.update(
				"UPDATE target_guard SET clock_checked_at=clock_timestamp()-interval '130 seconds' WHERE tenant_id=? AND target_id=?",
				tenant, LOCKED);
		worker.runTenantOnce(tenant);
		UUID incident = jdbc.queryForObject(
				"SELECT clock_incident_id FROM target_guard WHERE tenant_id=? AND target_id=?", UUID.class, tenant,
				LOCKED);
		TenantContext.set(tenant);
		try
		{
			jdbc.update(
					"UPDATE target_guard SET clock_checked_at=clock_timestamp()+interval '1 hour' WHERE tenant_id=? AND target_id=?",
					tenant, LOCKED);
			assertThatThrownBy(() -> clockSafety.resume(LOCKED, incident)).isInstanceOf(RuntimeException.class);
			jdbc.update(
					"UPDATE target_guard SET clock_checked_at=clock_timestamp()-interval '130 seconds', clock_blocked_at=clock_timestamp()+interval '1 hour' WHERE tenant_id=? AND target_id=?",
					tenant, LOCKED);
			var originalFutureBlockedAt = jdbc.queryForObject(
					"SELECT clock_blocked_at FROM target_guard WHERE tenant_id=? AND target_id=?",
					java.sql.Timestamp.class, tenant, LOCKED);
			assertThatThrownBy(() -> clockSafety.resume(LOCKED, incident)).isInstanceOf(RuntimeException.class);
			assertThat(jdbc.queryForObject("SELECT state FROM target_guard WHERE tenant_id=? AND target_id=?",
										   String.class, tenant, LOCKED)).isEqualTo("TIME_BLOCKED");
			assertThat(
					jdbc.queryForObject("SELECT count(*) FROM clock_recovery_event WHERE tenant_id=? AND target_id=?",
										Integer.class, tenant, LOCKED)).isZero();

			// Test-only simulation of externally approved DBA correction; the application does not attest to that evidence.
			jdbc.update(
					"UPDATE target_guard SET clock_blocked_at=clock_timestamp()-interval '1 second' WHERE tenant_id=? AND target_id=?",
					tenant, LOCKED);
			var correctedBlockedAt = jdbc.queryForObject(
					"SELECT clock_blocked_at FROM target_guard WHERE tenant_id=? AND target_id=?",
					java.sql.Timestamp.class, tenant, LOCKED);
			clockSafety.resume(LOCKED, incident);
			assertThat(jdbc.queryForObject("SELECT state FROM target_guard WHERE tenant_id=? AND target_id=?",
										   String.class, tenant, LOCKED)).isEqualTo("RUNNING");
			assertThat(jdbc.queryForObject(
					"SELECT count(*) FROM clock_recovery_event WHERE tenant_id=? AND target_id=? AND incident_id=?",
					Integer.class, tenant, LOCKED, incident)).isEqualTo(1);
			assertThat(jdbc.queryForObject(
					"SELECT blocked_at FROM clock_recovery_event WHERE tenant_id=? AND target_id=? AND incident_id=?",
					java.sql.Timestamp.class, tenant, LOCKED, incident)).isEqualTo(correctedBlockedAt).isNotEqualTo(
					originalFutureBlockedAt);
		}
		finally
		{
			TenantContext.clear();
		}
	}

	/**
	 * 여러 연속 pending outbox를 사고 잠금 아래 재생한 뒤 전체 FIFO 투영을 증명한다.
	 *
	 * @throws Exception 병렬 재개 응답을 기다리는 중 실패한 경우
	 */
	@Test
	void clockResumeReplaysMultipleContiguousPendingOutboxOperations() throws Exception
	{
		jdbc.update("INSERT INTO target_guard (tenant_id,target_id,capacity) VALUES (?,?,1)", tenant, LOCKED);
		worker.runTenantOnce(tenant);
		TenantContext.set(tenant);
		UUID first;
		UUID second;
		long epoch;
		try
		{
			first = coordinator.register(LOCKED, "multi-outbox-first");
			worker.runTenantOnce(tenant);
			second = coordinator.register(LOCKED, "multi-outbox-second");
			worker.runTenantOnce(tenant);
			epoch = jdbc.queryForObject("SELECT epoch FROM target_guard WHERE tenant_id=? AND target_id=?", Long.class,
										tenant, LOCKED);
		}
		finally
		{
			TenantContext.clear();
		}

		// Simulate a process crash after DB operations committed but before their Redis projection became durable.
		jdbc.update("UPDATE queue_outbox SET state='PENDING', completed_at=NULL WHERE tenant_id=? AND target_id=?",
					tenant, LOCKED);
		jdbc.update(
				"UPDATE target_guard SET applied_sequence=0, clock_checked_at=clock_timestamp()-interval '130 seconds' WHERE tenant_id=? AND target_id=?",
				tenant, LOCKED);
		worker.runTenantOnce(tenant);
		UUID incident = jdbc.queryForObject(
				"SELECT clock_incident_id FROM target_guard WHERE tenant_id=? AND target_id=?", UUID.class, tenant,
				LOCKED);
		QueueRedisKeys keys = QueueRedisKeys.of(tenant, LOCKED, epoch);
		redis.delete(keys.waiting());
		redis.opsForHash().put(keys.metadata(), "applied_sequence", "0");
		redis.opsForHash().delete(keys.metadata(), "last_operation_id", "last_digest");

		TenantContext.set(tenant);
		AtomicBoolean failOneCompletion = new AtomicBoolean(true);
		doAnswer(invocation ->
				 {
					 QueueOperation operation = invocation.getArgument(2);
					 if(operation.operationSequence() == 1 && failOneCompletion.compareAndSet(true, false))
					 {
						 throw new IllegalStateException("simulated database completion failure");
					 }
					 return invocation.callRealMethod();
				 }).when(stateRepository).complete(eq(tenant), eq(LOCKED), any(QueueOperation.class));
		var executor = Executors.newFixedThreadPool(2);
		try
		{
			assertThatThrownBy(() -> clockSafety.resume(LOCKED, incident)).isInstanceOf(RuntimeException.class);
			assertThat(
					jdbc.queryForObject("SELECT applied_sequence FROM target_guard WHERE tenant_id=? AND target_id=?",
										Long.class, tenant, LOCKED)).isZero();
			assertThat(jdbc.queryForObject(
					"SELECT count(*) FROM queue_outbox WHERE tenant_id=? AND target_id=? AND state='PENDING'",
					Integer.class, tenant, LOCKED)).isEqualTo(2);
			assertThat(redis.opsForHash().get(keys.metadata(), "applied_sequence")).isEqualTo("1");
			assertThat(redis.opsForZSet().range(keys.waiting(), 0, -1)).containsExactly(first.toString());
			CountDownLatch start = new CountDownLatch(1);
			var attempts = new ArrayList<java.util.concurrent.Future<Boolean>>();
			for(int i = 0; i < 2; i++)
			{
				attempts.add(executor.submit(() ->
											 {
												 TenantContext.set(tenant);
												 try
												 {
													 start.await();
													 clockSafety.resume(LOCKED, incident);
													 return true;
												 }
												 catch(AdminRequestException exception)
												 {
													 return false;
												 }
												 finally
												 {
													 TenantContext.clear();
												 }
											 }));
			}
			start.countDown();
			int successes = 0;
			for(var attempt : attempts)
			{
				if(attempt.get(10, TimeUnit.SECONDS))
				{
					successes++;
				}
			}
			assertThat(successes).isEqualTo(1);
		}
		finally
		{
			executor.shutdownNow();
			TenantContext.clear();
		}

		assertThat(jdbc.queryForObject("SELECT applied_sequence FROM target_guard WHERE tenant_id=? AND target_id=?",
									   Long.class, tenant, LOCKED)).isEqualTo(2L);
		assertThat(jdbc.queryForObject(
				"SELECT count(*) FROM queue_outbox WHERE tenant_id=? AND target_id=? AND state='COMPLETED'",
				Integer.class, tenant, LOCKED)).isEqualTo(2);
		assertThat(redis.opsForZSet().range(keys.waiting(), 0, -1)).containsExactly(first.toString(),
																					second.toString());
		assertThat(jdbc.queryForObject("SELECT state FROM target_guard WHERE tenant_id=? AND target_id=?", String.class,
									   tenant, LOCKED)).isEqualTo("RUNNING");
	}

	/**
	 * 미반영 등록이 있는 같은 사고를 동시에 재개해도 한 번만 복구되는지 검증한다.
	 *
	 * @throws Exception 동시 요청에 실패했을 때
	 */
	@Test
	void concurrentClockResumesCommitExactlyOnce() throws Exception
	{
		jdbc.update("INSERT INTO target_guard (tenant_id,target_id,capacity) VALUES (?,?,1)", tenant, LOCKED);
		worker.runTenantOnce(tenant);
		TenantContext.set(tenant);
		UUID entry;
		try
		{
			entry = coordinator.register(LOCKED, "concurrent-visitor");
		}
		finally
		{
			TenantContext.clear();
		}
		jdbc.update(
				"UPDATE target_guard SET clock_checked_at=clock_timestamp()-interval '130 seconds' WHERE tenant_id=? AND target_id=?",
				tenant, LOCKED);
		worker.runTenantOnce(tenant);
		UUID incident = jdbc.queryForObject(
				"SELECT clock_incident_id FROM target_guard WHERE tenant_id=? AND target_id=?", UUID.class, tenant,
				LOCKED);
		var executor = Executors.newFixedThreadPool(8);
		var start = new CountDownLatch(1);
		try
		{
			var results = new ArrayList<java.util.concurrent.Future<Boolean>>();
			for(int i = 0; i < 8; i++)
			{
				results.add(executor.submit(() ->
											{
												TenantContext.set(tenant);
												try
												{
													start.await();
													try
													{
														clockSafety.resume(LOCKED, incident);
														return true;
													}
													catch(AdminRequestException exception)
													{
														return false;
													}
												}
												finally
												{
													TenantContext.clear();
												}
											}));
			}
			start.countDown();
			int successes = 0;
			for(var result : results)
			{
				if(result.get(10, TimeUnit.SECONDS))
				{
					successes++;
				}
			}
			assertThat(successes).isEqualTo(1);
			assertThat(
					jdbc.queryForObject("SELECT count(*) FROM clock_recovery_event WHERE tenant_id=? AND target_id=?",
										Integer.class, tenant, LOCKED)).isEqualTo(1);
			long epoch = jdbc.queryForObject("SELECT epoch FROM target_guard WHERE tenant_id=? AND target_id=?",
											 Long.class, tenant, LOCKED);
			assertThat(redis.opsForZSet()
							   .range(QueueRedisKeys.of(tenant, LOCKED, epoch).waiting(), 0, -1)).containsExactly(
					entry.toString());
		}
		finally
		{
			executor.shutdownNow();
		}
	}

	/**
	 * 잠긴 대상이 다른 대상의 건강 갱신을 지연시키지 않는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void lockedTargetDoesNotDelayAnotherTargetsHealthRefresh() throws Exception
	{
		jdbc.update("INSERT INTO target_guard (tenant_id,target_id,capacity) VALUES (?,?,1),(?,?,1)", tenant, LOCKED,
					tenant, OTHER);
		worker.runTenantOnce(tenant);
		jdbc.update(
				"UPDATE target_guard SET health_valid_until=clock_timestamp()-interval '1 second' WHERE tenant_id=? AND target_id=?",
				tenant, OTHER);
		var executor = Executors.newSingleThreadExecutor();
		boolean completedWhileLocked = false, otherRefreshedWhileLocked = false;
		try(Connection connection = dataSource.getConnection())
		{
			connection.setAutoCommit(false);
			try(var statement = connection.prepareStatement(
					"SELECT target_id FROM target_guard WHERE tenant_id=? AND target_id=? FOR UPDATE"))
			{
				statement.setString(1, tenant);
				statement.setString(2, LOCKED);
				statement.executeQuery().close();
			}
			var run = executor.submit(() -> worker.runTenantOnce(tenant));
			try
			{
				run.get(2, TimeUnit.SECONDS);
				completedWhileLocked = true;
			}
			catch(TimeoutException ignored)
			{
			}
			otherRefreshedWhileLocked = Boolean.TRUE.equals(jdbc.queryForObject(
					"SELECT health_valid_until > clock_timestamp() FROM target_guard WHERE tenant_id=? AND target_id=?",
					Boolean.class, tenant, OTHER));
			connection.rollback();
			run.get(10, TimeUnit.SECONDS);
		}
		finally
		{
			executor.shutdownNow();
			executor.awaitTermination(5, TimeUnit.SECONDS);
		}
		assertThat(completedWhileLocked).isTrue();
		assertThat(otherRefreshedWhileLocked).isTrue();
	}

	/**
	 * 잠금 해제 후에도 건너뛴 대상이 다음 실행까지 건강하지 않은 상태로 유지되는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void skippedTargetRemainsUnhealthyUntilTheNextPassEvenIfTheLockIsReleased() throws Exception
	{
		jdbc.update("INSERT INTO target_guard (tenant_id,target_id,capacity) VALUES (?,?,1),(?,?,1)", tenant, LOCKED,
					tenant, OTHER);
		worker.runTenantOnce(tenant);
		jdbc.update(
				"UPDATE target_guard SET health_valid_until=clock_timestamp()-interval '1 second' WHERE tenant_id=?",
				tenant);
		var skipped = new CountDownLatch(1);
		var otherStarted = new CountDownLatch(1);
		var releaseOther = new CountDownLatch(1);
		doAnswer(invocation ->
				 {
					 @SuppressWarnings("unchecked") List<String> targets = invocation.getArgument(0);
					 @SuppressWarnings("unchecked") List<QueueWorkerSnapshot> result = (List<QueueWorkerSnapshot>) invocation.callRealMethod();
					 if(targets.contains(LOCKED) && result.stream().noneMatch(
							 snapshot -> LOCKED.equals(snapshot.targetId())))
					 {
						 skipped.countDown();
					 }
					 if(targets.contains(OTHER) && result.stream().anyMatch(
							 snapshot -> OTHER.equals(snapshot.targetId())))
					 {
						 otherStarted.countDown();
						 if(!releaseOther.await(5, TimeUnit.SECONDS))
						 {
							 throw new IllegalStateException("test synchronization timed out");
						 }
					 }
					 return result;
				 }).when(recovery).checkClockSnapshots(any(), anyBoolean());
		var executor = Executors.newSingleThreadExecutor();
		try(Connection connection = dataSource.getConnection())
		{
			connection.setAutoCommit(false);
			try(var statement = connection.prepareStatement(
					"SELECT target_id FROM target_guard WHERE tenant_id=? AND target_id=? FOR UPDATE"))
			{
				statement.setString(1, tenant);
				statement.setString(2, LOCKED);
				statement.executeQuery().close();
			}
			var run = executor.submit(() -> worker.runTenantOnce(tenant));
			try
			{
				assertThat(skipped.await(5, TimeUnit.SECONDS)).isTrue();
				assertThat(otherStarted.await(5, TimeUnit.SECONDS)).isTrue();
				releaseOther.countDown();
				run.get(10, TimeUnit.SECONDS);
				assertThat(jdbc.queryForObject(
						"SELECT health_valid_until > clock_timestamp() FROM target_guard WHERE tenant_id=? AND target_id=?",
						Boolean.class, tenant, LOCKED)).isFalse();
				assertThat(jdbc.queryForObject(
						"SELECT health_valid_until > clock_timestamp() FROM target_guard WHERE tenant_id=? AND target_id=?",
						Boolean.class, tenant, OTHER)).isTrue();
				connection.rollback();
			}
			finally
			{
				releaseOther.countDown();
			}
		}
		finally
		{
			releaseOther.countDown();
			executor.shutdownNow();
			executor.awaitTermination(5, TimeUnit.SECONDS);
		}
		assertThat(jdbc.queryForObject(
				"SELECT health_valid_until > clock_timestamp() FROM target_guard WHERE tenant_id=? AND target_id=?",
				Boolean.class, tenant, LOCKED)).isFalse();
		assertThat(jdbc.queryForObject(
				"SELECT health_valid_until > clock_timestamp() FROM target_guard WHERE tenant_id=? AND target_id=?",
				Boolean.class, tenant, OTHER)).isTrue();
		worker.runTenantOnce(tenant);
		assertThat(jdbc.queryForObject(
				"SELECT count(*) FROM target_guard WHERE tenant_id=? AND health_valid_until > clock_timestamp()",
				Integer.class, tenant)).isEqualTo(2);
	}

	/**
	 * 실제 시각 변화가 없어도 장시간 대상 잠금이 시각 점검을 차단하는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void prolongedTargetLockBlocksClockCheckWithoutAnActualClockJump() throws Exception
	{
		jdbc.update("INSERT INTO target_guard (tenant_id,target_id,capacity) VALUES (?,?,1)", tenant, LOCKED);
		worker.runTenantOnce(tenant);
		TenantContext.set(tenant);
		try
		{
			UUID entry = coordinator.register(LOCKED, "visitor-a");
			assertThat(coordinator.dispatchNext(LOCKED)).isTrue();
			assertThat(recovery.checkClock(LOCKED)).isTrue();
			jdbc.update(
					"UPDATE target_guard SET health_valid_until=clock_timestamp()+interval '2 minutes' WHERE tenant_id=? AND target_id=?",
					tenant, LOCKED);
			long monotonicStart = System.nanoTime();
			long databaseStart = jdbc.queryForObject("SELECT clock_timestamp()", java.sql.Timestamp.class).getTime();
			long databaseElapsed, monotonicElapsed;
			try(Connection connection = dataSource.getConnection())
			{
				connection.setAutoCommit(false);
				try(var statement = connection.prepareStatement(
						"SELECT target_id FROM target_guard WHERE tenant_id=? AND target_id=? FOR UPDATE"))
				{
					statement.setString(1, tenant);
					statement.setString(2, LOCKED);
					statement.executeQuery().close();
				}
				assertThat(recovery.checkClock(LOCKED)).isFalse();
				TimeUnit.MILLISECONDS.sleep(15500);
				databaseElapsed = jdbc.queryForObject("SELECT clock_timestamp()", java.sql.Timestamp.class).getTime()
						- databaseStart;
				monotonicElapsed = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - monotonicStart);
				assertThat(recovery.checkClock(LOCKED)).isFalse();
				connection.rollback();
			}
			assertThat(Math.abs(databaseElapsed - monotonicElapsed)).as("DB and monotonic elapsed time").isLessThan(
					2000);
			assertThatThrownBy(() -> coordinator.register(LOCKED, "visitor-b")).isInstanceOf(
					IllegalStateException.class).hasMessage("target health is unavailable");
			assertThat(recovery.checkClock(LOCKED)).isFalse();
			assertThat(jdbc.queryForObject("SELECT state FROM target_guard WHERE tenant_id=? AND target_id=?",
										   String.class, tenant, LOCKED)).isEqualTo("TIME_BLOCKED");
			long blockedGap = jdbc.queryForObject(
					"SELECT EXTRACT(EPOCH FROM (clock_blocked_at-clock_checked_at))*1000 FROM target_guard WHERE tenant_id=? AND target_id=?",
					Long.class, tenant, LOCKED);
			assertThat(blockedGap).isGreaterThanOrEqualTo(15000);
			System.out.printf(
					"TRAFFICGATE_CLOCK_LOCK_RESULT database_elapsed_ms=%d monotonic_elapsed_ms=%d blocked_gap_ms=%d%n",
					databaseElapsed, monotonicElapsed, blockedGap);
			assertThat(jdbc.queryForList(
					"SELECT id FROM queue_entry WHERE tenant_id=? AND target_id=? ORDER BY queue_sequence", UUID.class,
					tenant, LOCKED)).containsExactly(entry);
		}
		finally
		{
			TenantContext.clear();
		}
	}

	/**
	 * 유휴 최적화가 활성화돼도 종료된 입장 연결을 정리하는지 검증한다.
	 */
	@Test
	void idleOptimizationStillCleansAReleasedAdmissionsConnection()
	{
		jdbc.update("INSERT INTO target_guard (tenant_id,target_id,capacity) VALUES (?,?,1)", tenant, LOCKED);
		worker.runTenantOnce(tenant);
		long epoch = jdbc.queryForObject("SELECT epoch FROM target_guard WHERE tenant_id=? AND target_id=?", Long.class,
										 tenant, LOCKED);
		UUID entry = UUID.randomUUID();
		jdbc.update(
				"INSERT INTO queue_entry (id,tenant_id,target_id,visitor_id,status,queue_sequence,epoch) VALUES (?,?,?,'visitor','RELEASED',1,?)",
				entry, tenant, LOCKED, epoch);
		jdbc.update(
				"INSERT INTO presence_connection (tenant_id,target_id,entry_id,epoch,connection_id,lease_until) VALUES (?,?,?,?,?,clock_timestamp()+interval '1 minute')",
				tenant, LOCKED, entry, epoch, UUID.randomUUID());
		worker.runTenantOnce(tenant);
		assertThat(jdbc.queryForObject("SELECT count(*) FROM presence_connection WHERE tenant_id=? AND target_id=?",
									   Integer.class, tenant, LOCKED)).isZero();
	}

	/**
	 * 재사용한 작업자 스레드가 두 테넌트 문맥을 격리하는지 검증한다.
	 */
	@Test
	void reusedWorkerThreadsKeepTwoTenantsIsolated()
	{
		String otherTenant = "clock-lock-" + UUID.randomUUID();
		try
		{
			jdbc.update(
					"INSERT INTO target_guard (tenant_id,target_id,capacity) VALUES (?,?,1),(?,?,1),(?,?,1),(?,?,1)",
					tenant, LOCKED, tenant, OTHER, otherTenant, LOCKED, otherTenant, OTHER);
			worker.runTenantOnce(tenant);
			assertThat(jdbc.queryForObject(
					"SELECT count(*) FROM target_guard WHERE tenant_id=? AND health_valid_until > clock_timestamp()",
					Integer.class, tenant)).isEqualTo(2);
			assertThat(jdbc.queryForObject(
					"SELECT count(*) FROM target_guard WHERE tenant_id=? AND health_valid_until IS NULL", Integer.class,
					otherTenant)).isEqualTo(2);
			worker.runTenantOnce(otherTenant);
			assertThat(jdbc.queryForObject(
					"SELECT count(*) FROM target_guard WHERE tenant_id=? AND health_valid_until > clock_timestamp()",
					Integer.class, otherTenant)).isEqualTo(2);
			assertThatThrownBy(TenantContext::requireTenantId).isInstanceOf(IllegalStateException.class);
		}
		finally
		{
			for(String target : List.of(LOCKED, OTHER))
			{
				for(long epoch = 1; epoch <= 4; epoch++)
				{
					QueueRedisKeys queue = QueueRedisKeys.of(otherTenant, target, epoch);
					redis.delete(List.of(queue.metadata(), queue.waiting()));
				}
			}
			jdbc.update("DELETE FROM queue_recovery_event WHERE tenant_id=?", otherTenant);
			jdbc.update("DELETE FROM target_guard WHERE tenant_id=?", otherTenant);
		}
	}
}
