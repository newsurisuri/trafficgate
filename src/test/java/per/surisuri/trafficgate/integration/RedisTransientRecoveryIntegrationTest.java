/*
 * @(#)RedisTransientRecoveryIntegrationTest.java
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

import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.data.redis.connection.RedisConnectionFactory;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.support.TransactionTemplate;
import per.surisuri.trafficgate.TrafficGateApplication;
import per.surisuri.trafficgate.application.queue.AdminRequestException;
import per.surisuri.trafficgate.application.queue.AdmissionService;
import per.surisuri.trafficgate.application.queue.ClockSafetyService;
import per.surisuri.trafficgate.application.queue.QueueCoordinator;
import per.surisuri.trafficgate.application.queue.QueueRecoveryService;
import per.surisuri.trafficgate.application.queue.QueueWorker;
import per.surisuri.trafficgate.common.tenant.TenantContext;
import per.surisuri.trafficgate.external.redis.QueueRedisKeys;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.HexFormat;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * 실제 PostgreSQL·Redis에서 일시적인 연결 오류와 데이터 불일치를 구분한다.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-08
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.NONE, properties = {
		"trafficgate.worker.preserve-on-redis-unavailable=${TRAFFICGATE_PRESERVE_ON_REDIS_UNAVAILABLE:false}",
		"trafficgate.worker.auto-promote=false", "trafficgate.worker.health-validity-seconds=600",
		"trafficgate.security.code-encryption-key=AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA="})
@EnabledIfEnvironmentVariable(named = "TRAFFICGATE_INTEGRATION_TESTS", matches = "true")
class RedisTransientRecoveryIntegrationTest
{
	/**
	 * 시험에 사용할 DB 조회·수정 템플릿.
	 */
	@Autowired
	JdbcTemplate jdbc;
	/**
	 * 시험에 사용할 Redis 접근 템플릿.
	 */
	@Autowired
	StringRedisTemplate redis;
	/**
	 * Sentinel 장애 조치 명령과 연결 유형 확인에 사용할 팩터리.
	 */
	@Autowired
	RedisConnectionFactory redisConnectionFactory;
	/**
	 * 페이지 검증에 사용할 실제 DB 상태 저장소.
	 */
	@Autowired
	per.surisuri.trafficgate.domain.queue.QueueStatePort statePort;
	/**
	 * 페이지 검증에 사용할 실제 Redis 투영.
	 */
	@Autowired
	per.surisuri.trafficgate.domain.queue.QueueProjectionPort projectionPort;
	/**
	 * 대기열 대상 처리 작업자.
	 */
	@Autowired
	QueueWorker worker;
	/**
	 * 대기열 등록·조회·승격 조정자.
	 */
	@Autowired
	QueueCoordinator queue;
	/**
	 * 시험의 DB 트랜잭션 실행기.
	 */
	@Autowired
	TransactionTemplate transactions;
	/**
	 * 시각 사고 검증 및 재개 서비스.
	 */
	@Autowired
	ClockSafetyService clockSafety;
	/**
	 * 대기열 건강 확인과 복구 서비스.
	 */
	@Autowired
	QueueRecoveryService recovery;
	/**
	 * 입장 발급·교환·검증 서비스.
	 */
	@Autowired
	AdmissionService admissions;
	/**
	 * 행 잠금 경합을 재현할 격리 DB 연결 원본.
	 */
	@Autowired
	javax.sql.DataSource dataSource;
	/**
	 * 시험 대상이 속한 테넌트 식별자.
	 */
	String tenant;
	/**
	 * 시험 대상 식별자.
	 */
	String target;

	/**
	 * 격리된 테넌트와 대기열 시험 자료를 준비한다.
	 */
	@BeforeEach
	void setup()
	{
		tenant = UUID.randomUUID().toString();
		target = UUID.randomUUID().toString();
		jdbc.update("INSERT INTO target_guard (tenant_id,target_id,capacity) VALUES (?,?,1)", tenant, target);
		worker.runTenantOnce(tenant);
	}

	/**
	 * 시험 테넌트 문맥과 DB·Redis 자료를 정리한다.
	 */
	@AfterEach
	void cleanup()
	{
		TenantContext.clear();
		for(long epoch = 1; epoch <= 8; epoch++)
		{
			var keys = QueueRedisKeys.of(tenant, target, epoch);
			redis.delete(List.of(keys.metadata(), keys.waiting()));
		}
		jdbc.update("DELETE FROM queue_recovery_event WHERE tenant_id=? AND target_id=?", tenant, target);
		jdbc.update("DELETE FROM clock_recovery_event WHERE tenant_id=? AND target_id=?", tenant, target);
		jdbc.update("DELETE FROM queue_outbox WHERE tenant_id=? AND target_id=?", tenant, target);
		jdbc.update("DELETE FROM queue_entry WHERE tenant_id=? AND target_id=?", tenant, target);
		jdbc.update("DELETE FROM target_service_key WHERE tenant_id=? AND target_id=?", tenant, target);
		jdbc.update("DELETE FROM target_guard WHERE tenant_id=? AND target_id=?", tenant, target);
	}

	/**
	 * 정상 투영된 대규모 대기열에서 Redis 차단을 해제한다.
	 */
	@Test
	void redisResumeSupportsOneThousandWaiters()
	{
		verifyLargeRedisResume(1000);
	}

	/**
	 * Sentinel 또는 단일 Redis 연결에서 현재 전체 대기 투영을 증명한다.
	 */
	@Test
	void pagedProjectionProofSupportsConfiguredRedisTopology()
	{
		TenantContext.set(tenant);
		try
		{
			queue.register(target, "sentinel-topology-probe");
			worker.runTenantOnce(tenant);
			Boolean matches = transactions.execute(status ->
												   {
													   var guard = statePort.lock(tenant, target).orElseThrow();
													   return projectionPort.matchesPaged(tenant, target, guard.epoch(),
																						  guard.appliedSequence(),
																						  after -> statePort.waitingPage(
																								  tenant, target,
																								  guard.epoch(), after,
																								  512));
												   });
			assertThat(matches).isTrue();
		}
		finally
		{
			TenantContext.clear();
		}
	}

	/**
	 * Sentinel이 마스터를 바꾼 뒤에도 같은 Gate 프로세스가 대기열을 다시 증명한다.
	 *
	 * @throws InterruptedException 승격 대기 중 시험 스레드가 중단된 경우
	 * @throws java.io.IOException  Sentinel 연결 종료에 실패한 경우
	 */
	@Test
	@EnabledIfEnvironmentVariable(named = "TRAFFICGATE_REDIS_SENTINEL_TESTS", matches = "true")
	void sentinelFailoverReconnectsAndPreservesQueueProjection() throws InterruptedException, java.io.IOException
	{
		assertThat(redisConnectionFactory).isInstanceOf(
				org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory.class);
		var factory = (org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory) redisConnectionFactory;
		assertThat(factory.isRedisSentinelAware()).isTrue();
		TenantContext.set(tenant);
		try
		{
			UUID entry = queue.register(target, "sentinel-failover-probe");
			worker.runTenantOnce(tenant);
			var before = sentinelMaster();
			try(var connection = redisConnectionFactory.getSentinelConnection())
			{
				connection.failover(() -> "tgmaster");
			}
			long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
			var after = before;
			while(System.nanoTime() < deadline && after.equals(before))
			{
				Thread.sleep(100);
				after = sentinelMaster();
			}
			assertThat(after).isNotEqualTo(before);
			worker.runTenantOnce(tenant);
			Boolean matches = transactions.execute(status ->
												   {
													   var guard = statePort.lock(tenant, target).orElseThrow();
													   return projectionPort.matchesPaged(tenant, target, guard.epoch(),
																						  guard.appliedSequence(),
																						  cursor -> statePort.waitingPage(
																								  tenant, target,
																								  guard.epoch(), cursor,
																								  512));
												   });
			assertThat(matches).isTrue();
			Boolean preserved = transactions.execute(status ->
													 {
														 var guard = statePort.lock(tenant, target).orElseThrow();
														 return statePort.findLive(tenant, target,
																				   "sentinel-failover-probe",
																				   guard.epoch()).filter(
																		 item -> item.id().equals(entry.toString()))
																 .isPresent();
													 });
			assertThat(preserved).isTrue();
		}
		finally
		{
			TenantContext.clear();
		}
	}

	/**
	 * 현재 Sentinel이 보고하는 마스터 주소를 읽는다.
	 *
	 * @return Sentinel이 보고하는 마스터 주소
	 * @throws IllegalStateException 마스터 개수가 예상과 다른 경우
	 * @throws java.io.IOException   Sentinel 연결 종료에 실패한 경우
	 */
	private String sentinelMaster() throws java.io.IOException
	{
		try(var connection = redisConnectionFactory.getSentinelConnection())
		{
			var masters = connection.masters();
			if(masters == null || masters.size() != 1)
			{
				throw new IllegalStateException("unexpected Sentinel master count");
			}
			return masters.iterator().next().asString();
		}
	}

	/**
	 * 기본 무제한 정책의 1,001번째 대기자도 보존한다.
	 */
	@Test
	void redisResumeSupportsOneThousandAndOneWaiters()
	{
		verifyLargeRedisResume(1001);
	}

	/**
	 * 큰 합성 대기열의 전체 비교도 시험한다.
	 */
	@Test
	@EnabledIfEnvironmentVariable(named = "TRAFFICGATE_LOAD_TESTS", matches = "true")
	void redisResumeSupportsOneHundredThousandWaiters()
	{
		verifyLargeRedisResume(100000);
	}

	/**
	 * 시각 사고에서도 1,000명을 전부 확인한다.
	 */
	@Test
	void clockResumeSupportsOneThousandWaiters()
	{
		verifyLargeClockResume(1000);
	}

	/**
	 * 시각 사고에서도 1,001명을 전부 확인한다.
	 */
	@Test
	void clockResumeSupportsOneThousandAndOneWaiters()
	{
		verifyLargeClockResume(1001);
	}

	/**
	 * 실제 시계 조작 없이 미래 사고 기록이 재개를 막는 한계를 검증한다.
	 */
	@Test
	void correctedClockStillRejectsFutureBlockedAt()
	{
		jdbc.update(
				"UPDATE target_guard SET clock_checked_at=clock_timestamp()-interval '130 seconds' WHERE tenant_id=? AND target_id=?",
				tenant, target);
		worker.runTenantOnce(tenant);
		UUID incident = jdbc.queryForObject(
				"SELECT clock_incident_id FROM target_guard WHERE tenant_id=? AND target_id=?", UUID.class, tenant,
				target);
		jdbc.update(
				"UPDATE target_guard SET clock_blocked_at=clock_timestamp()+interval '1 hour' WHERE tenant_id=? AND target_id=?",
				tenant, target);
		TenantContext.set(tenant);
		try
		{
			assertThatThrownBy(() -> clockSafety.resume(target, incident)).isInstanceOf(AdminRequestException.class);
		}
		finally
		{
			TenantContext.clear();
		}
		assertThat(state()).isEqualTo("TIME_BLOCKED");
	}

	/**
	 * 시각 점검이 반환한 상태와 복구 세대가 같은 UPDATE의 결과인지 확인한다.
	 */
	@Test
	void clockCheckReturnsAtomicRecoverySnapshot()
	{
		long epoch = epoch();
		String recoveryId = UUID.randomUUID().toString();
		jdbc.update("UPDATE target_guard SET recovery_requires_recheck=false WHERE tenant_id=? AND target_id=?", tenant,
					target);
		jdbc.update(
				"UPDATE target_guard SET state='RECOVERING',recovery_id=CAST(? AS uuid),initialization_started=true WHERE tenant_id=? AND target_id=?",
				recoveryId, tenant, target);
		TenantContext.set(tenant);
		try
		{
			var snapshot = recovery.checkClockSnapshot(target, true).orElseThrow();
			assertThat(snapshot.state()).isEqualTo(per.surisuri.trafficgate.domain.queue.ETargetGuardState.RECOVERING);
			assertThat(snapshot.epoch()).isEqualTo(epoch);
			assertThat(snapshot.recoveryId()).isEqualTo(recoveryId);
			assertThat(snapshot.initializationStarted()).isTrue();
			assertThat(jdbc.queryForObject(
					"SELECT recovery_requires_recheck FROM target_guard WHERE tenant_id=? AND target_id=?",
					Boolean.class, tenant, target)).isTrue();
			jdbc.update(
					"UPDATE target_guard SET clock_checked_at=clock_timestamp()-interval '130 seconds' WHERE tenant_id=? AND target_id=?",
					tenant, target);
			assertThat(recovery.checkClockSnapshot(target, true)).isEmpty();
			assertThat(state()).isEqualTo("TIME_BLOCKED");
		}
		finally
		{
			TenantContext.clear();
		}
	}

	/**
	 * 잠긴 대상을 건너뛸 때 스냅샷과 보호 표시를 만들지 않는다.
	 *
	 * @throws Exception 시험용 잠금 연결에 실패한 경우
	 */
	@Test
	void clockSnapshotSkipsLockedTarget() throws Exception
	{
		jdbc.update("UPDATE target_guard SET recovery_requires_recheck=false WHERE tenant_id=? AND target_id=?", tenant,
					target);
		try(var connection = dataSource.getConnection())
		{
			connection.setAutoCommit(false);
			try(var statement = connection.prepareStatement(
					"SELECT target_id FROM target_guard WHERE tenant_id=? AND target_id=? FOR UPDATE"))
			{
				statement.setString(1, tenant);
				statement.setString(2, target);
				statement.executeQuery().close();
			}
			TenantContext.set(tenant);
			try
			{
				assertThat(recovery.checkClockSnapshot(target, true)).isEmpty();
			}
			finally
			{
				TenantContext.clear();
				connection.rollback();
			}
		}
		assertThat(jdbc.queryForObject(
				"SELECT recovery_requires_recheck FROM target_guard WHERE tenant_id=? AND target_id=?", Boolean.class,
				tenant, target)).isFalse();
	}

	/**
	 * 시각 재개는 ACTIVE의 절대 이용 기한을 연장하지 않는다.
	 */
	@Test
	void clockResumeDoesNotExtendActiveDeadline()
	{
		UUID active = UUID.randomUUID();
		jdbc.update(
				"INSERT INTO queue_entry(id,tenant_id,target_id,visitor_id,status,queue_sequence,epoch,active_until) VALUES (?,?,?,'active','ACTIVE',1,?,clock_timestamp()+interval '60 seconds')",
				active, tenant, target, epoch());
		jdbc.update("UPDATE target_guard SET next_queue_sequence=1 WHERE tenant_id=? AND target_id=?", tenant, target);
		var deadline = jdbc.queryForObject("SELECT active_until FROM queue_entry WHERE id=?", java.sql.Timestamp.class,
										   active);
		jdbc.update(
				"UPDATE target_guard SET clock_checked_at=clock_timestamp()-interval '130 seconds' WHERE tenant_id=? AND target_id=?",
				tenant, target);
		worker.runTenantOnce(tenant);
		UUID incident = jdbc.queryForObject(
				"SELECT clock_incident_id FROM target_guard WHERE tenant_id=? AND target_id=?", UUID.class, tenant,
				target);
		TenantContext.set(tenant);
		try
		{
			clockSafety.resume(target, incident);
		}
		finally
		{
			TenantContext.clear();
		}
		assertThat(jdbc.queryForObject("SELECT active_until FROM queue_entry WHERE id=?", java.sql.Timestamp.class,
									   active)).isEqualTo(deadline);
	}

	/**
	 * 기존 DB 역할을 공유하는 구형 쓰기는 차단 해제 증명을 요구하지 않음을 확인한다.
	 */
	@Test
	void currentDatabaseBarrierDoesNotFenceLegacyResume()
	{
		var ids = populateWaiting(2);
		long epoch = epoch();
		TenantContext.set(tenant);
		try
		{
			assertThat(recovery.blockRedis(target, epoch)).isTrue();
			redis.opsForZSet().remove(QueueRedisKeys.of(tenant, target, epoch).waiting(), ids.get(1));
			transactions.executeWithoutResult(status ->
											  {
												  jdbc.update(
														  "UPDATE target_guard SET recovery_requires_recheck=true WHERE tenant_id=? AND target_id=?",
														  tenant, target);
												  jdbc.queryForObject("SELECT activate_tenant_recovery_policy(?, ?)",
																	  String.class, tenant, UUID.randomUUID());
												  int changed = jdbc.update(
														  "UPDATE target_guard SET state='RUNNING', health_valid_until=clock_timestamp()+interval '120 seconds' WHERE tenant_id=? AND target_id=? AND state='REDIS_BLOCKED' AND epoch=? AND applied_sequence=next_operation_sequence",
														  tenant, target, epoch);
												  assertThat(changed).isEqualTo(1);
												  assertThat(state()).isEqualTo("RUNNING");
												  status.setRollbackOnly();
											  });
			assertThat(state()).isEqualTo("REDIS_BLOCKED");
		}
		finally
		{
			TenantContext.clear();
		}
	}

	/**
	 * 실제 등록 및 outbox 반영으로 만든 1,001명도 동일 세대에서 재개한다.
	 */
	@Test
	void redisResumePreservesNormallyRegisteredOneThousandAndOneWaiters()
	{
		long epoch = epoch();
		var ids = new java.util.ArrayList<String>();
		TenantContext.set(tenant);
		try
		{
			for(int i = 0; i < 1001; i++)
			{
				ids.add(queue.register(target, "normal-" + i).toString());
				queue.dispatchNext(target);
			}
			assertThat(recovery.blockRedis(target, epoch)).isTrue();
			assertThat(recovery.reconcileRedisBlock(target, epoch)).isTrue();
			assertThat(state()).isEqualTo("RUNNING");
			assertThat(epoch()).isEqualTo(epoch);
			assertThat(redis.opsForZSet().range(QueueRedisKeys.of(tenant, target, epoch).waiting(), 0,
												-1)).containsExactlyElementsOf(ids);
			assertThat(jdbc.queryForObject(
					"SELECT count(*) FROM queue_outbox WHERE tenant_id=? AND target_id=? AND state='COMPLETED'",
					Integer.class, tenant, target)).isEqualTo(1001);
		}
		finally
		{
			TenantContext.clear();
		}
	}

	/**
	 * 대규모 투영의 후순위 누락은 재개를 허용하지 않는다.
	 */
	@Test
	void largeRedisResumeRejectsMissingFollower()
	{
		var ids = populateWaiting(1001);
		long epoch = epoch();
		TenantContext.set(tenant);
		try
		{
			assertThat(recovery.blockRedis(target, epoch)).isTrue();
			redis.opsForZSet().remove(QueueRedisKeys.of(tenant, target, epoch).waiting(), ids.get(1000));
			assertThat(recovery.reconcileRedisBlock(target, epoch)).isTrue();
			assertThat(state()).isEqualTo("REDIS_BLOCKED");
			assertThat(jdbc.queryForObject(
					"SELECT count(*) FROM queue_entry WHERE tenant_id=? AND target_id=? AND status='WAITING'",
					Integer.class, tenant, target)).isEqualTo(1001);
		}
		finally
		{
			TenantContext.clear();
		}
	}

	/**
	 * 기본 보존 설정이 꺼져도 후순위 유실은 차단하고 정확한 수리 후 재개한다.
	 */
	@Test
	void runningFollowerLossBlocksWithoutInvalidatingQueue()
	{
		long epoch = epoch();
		var defaultWorker = new QueueWorker(recovery, queue, admissions, "", false, 1, false);
		TenantContext.set(tenant);
		try
		{
			UUID first = queue.register(target, "first");
			queue.dispatchNext(target);
			UUID second = queue.register(target, "second");
			queue.dispatchNext(target);
			String key = QueueRedisKeys.of(tenant, target, epoch).waiting();
			Double secondScore = redis.opsForZSet().score(key, second.toString());
			assertThat(secondScore).isNotNull();
			redis.opsForZSet().remove(key, second.toString());

			defaultWorker.runTenantOnce(tenant);
			assertThat(state()).isEqualTo("REDIS_BLOCKED");
			assertThat(epoch()).isEqualTo(epoch);
			assertThat(jdbc.queryForObject(
					"SELECT count(*) FROM queue_entry WHERE tenant_id=? AND target_id=? AND status='WAITING'",
					Integer.class, tenant, target)).isEqualTo(2);

			defaultWorker.runTenantOnce(tenant);
			assertThat(state()).isEqualTo("REDIS_BLOCKED");
			redis.opsForZSet().add(key, second.toString(), secondScore);

			defaultWorker.runTenantOnce(tenant);
			assertThat(state()).isEqualTo("RUNNING");
			assertThat(epoch()).isEqualTo(epoch);
			assertThat(redis.opsForZSet().range(key, 0, -1)).containsExactly(first.toString(), second.toString());
		}
		finally
		{
			TenantContext.clear();
			defaultWorker.stop();
		}
	}

	/**
	 * 정상 상태에서도 같은 인원 수의 다른 Redis 항목을 전체 증명으로 탐지한다.
	 */
	@Test
	void runningSameCountReplacementBlocksWithoutInvalidatingQueue()
	{
		var ids = populateWaiting(1001);
		long epoch = epoch();
		TenantContext.set(tenant);
		try
		{
			String key = QueueRedisKeys.of(tenant, target, epoch).waiting();
			redis.opsForZSet().remove(key, ids.get(750));
			redis.opsForZSet().add(key, UUID.randomUUID().toString(), 751);

			assertThat(recovery.refreshHealth(target, false)).isEqualTo(
					per.surisuri.trafficgate.application.queue.EQueueHealthRefresh.NOT_REFRESHED);
			assertThat(state()).isEqualTo("REDIS_BLOCKED");
			assertThat(epoch()).isEqualTo(epoch);
			assertThat(jdbc.queryForObject(
					"SELECT count(*) FROM queue_entry WHERE tenant_id=? AND target_id=? AND status='WAITING'",
					Integer.class, tenant, target)).isEqualTo(1001);
		}
		finally
		{
			TenantContext.clear();
		}
	}

	/**
	 * 정상 상태에서도 같은 항목 수와 선두를 유지한 후순위 점수 변조를 탐지한다.
	 */
	@Test
	void runningFollowerScoreChangeBlocksWithoutInvalidatingQueue()
	{
		long epoch = epoch();
		TenantContext.set(tenant);
		try
		{
			UUID first = queue.register(target, "first");
			queue.dispatchNext(target);
			UUID second = queue.register(target, "second");
			queue.dispatchNext(target);
			String key = QueueRedisKeys.of(tenant, target, epoch).waiting();
			redis.opsForZSet().add(key, second.toString(), 200);

			assertThat(recovery.refreshHealth(target, false)).isEqualTo(
					per.surisuri.trafficgate.application.queue.EQueueHealthRefresh.NOT_REFRESHED);
			assertThat(state()).isEqualTo("REDIS_BLOCKED");
			assertThat(epoch()).isEqualTo(epoch);
			assertThat(jdbc.queryForObject("SELECT count(*) FROM queue_entry WHERE id IN (?,?) AND status='WAITING'",
										   Integer.class, first, second)).isEqualTo(2);
		}
		finally
		{
			TenantContext.clear();
		}
	}

	/**
	 * 검사한 페이지가 중간에 변경됐다 복원돼도 혼합 결과로 재개하지 않는다.
	 */
	@Test
	void pagedProofRejectsMutationEvenWhenRedisIsRestored()
	{
		var ids = populateWaiting(1001);
		long epoch = epoch();
		var mutated = new java.util.concurrent.atomic.AtomicBoolean();
		TenantContext.set(tenant);
		try
		{
			assertThat(recovery.blockRedis(target, epoch)).isTrue();
			Boolean matched = transactions.execute(status ->
												   {
													   var guard = statePort.lock(tenant, target).orElseThrow();
													   return projectionPort.matchesPaged(tenant, target, epoch,
																						  guard.appliedSequence(),
																						  after ->
																						  {
																							  if(after > 0
																									  && mutated.compareAndSet(
																									  false, true))
																							  {
																								  String key = QueueRedisKeys.of(
																												  tenant,
																												  target, epoch)
																										  .waiting();
																								  redis.opsForZSet()
																										  .add(key,
																											   ids.get(0),
																											   9999);
																								  redis.opsForZSet()
																										  .add(key,
																											   ids.get(0),
																											   1);
																							  }
																							  return statePort.waitingPage(
																									  tenant, target,
																									  epoch, after,
																									  512);
																						  });
												   });
			assertThat(mutated.get()).isTrue();
			assertThat(matched).isFalse();
			assertThat(state()).isEqualTo("REDIS_BLOCKED");
			assertThat(recovery.reconcileRedisBlock(target, epoch)).isTrue();
			assertThat(state()).isEqualTo("RUNNING");
		}
		finally
		{
			TenantContext.clear();
		}
	}

	/**
	 * 감시 연결이 끊기고 재연결돼도 이전 페이지의 결과로 재개하지 않는다.
	 */
	@Test
	void pagedProofRejectsLostWatchConnection()
	{
		populateWaiting(1001);
		long epoch = epoch();
		var killed = new java.util.concurrent.atomic.AtomicBoolean();
		TenantContext.set(tenant);
		try
		{
			assertThat(recovery.blockRedis(target, epoch)).isTrue();
			try
			{
				Boolean matched = transactions.execute(status ->
													   {
														   var guard = statePort.lock(tenant, target).orElseThrow();
														   return projectionPort.matchesPaged(tenant, target, epoch,
																							  guard.appliedSequence(),
																							  after ->
																							  {
																								  if(after > 0
																										  && killed.compareAndSet(
																										  false, true))
																								  {
																									  redis.execute(
																											  (org.springframework.data.redis.core.RedisCallback<Void>) connection ->
																											  {
																												  var client = connection.serverCommands()
																														  .getClientList()
																														  .stream()
																														  .filter(item -> item.getName()
																																  != null
																																  && item.getName()
																																  .startsWith(
																																		  "trafficgate-proof-"))
																														  .findFirst()
																														  .orElseThrow();
																												  String address = client.getAddressPort();
																												  int split = address.lastIndexOf(
																														  ':');
																												  connection.serverCommands()
																														  .killClient(
																																  address.substring(
																																		  0,
																																		  split),
																																  Integer.parseInt(
																																		  address.substring(
																																				  split
																																						  + 1)));
																												  return null;
																											  });
																								  }
																								  return statePort.waitingPage(
																										  tenant,
																										  target, epoch,
																										  after, 512);
																							  });
													   });
				assertThat(matched).isFalse();
			}
			catch(per.surisuri.trafficgate.domain.queue.QueueProjectionUnavailableException expected)
			{
				// 연결을 복구하지 못한 경우에도 차단을 유지한다.
			}
			assertThat(killed.get()).isTrue();
			assertThat(state()).isEqualTo("REDIS_BLOCKED");
		}
		finally
		{
			TenantContext.clear();
		}
	}

	/**
	 * DB 페이지 조회 실패를 Redis 장애로 오인하지 않는다.
	 */
	@Test
	void pagedProofPreservesDatabaseFailureClassification()
	{
		populateWaiting(2);
		long epoch = epoch();
		var failure = new org.springframework.dao.TransientDataAccessResourceException("synthetic database failure");
		TenantContext.set(tenant);
		try
		{
			assertThat(recovery.blockRedis(target, epoch)).isTrue();
			assertThatThrownBy(() -> transactions.execute(status ->
														  {
															  var guard = statePort.lock(tenant, target).orElseThrow();
															  return projectionPort.matchesPaged(tenant, target, epoch,
																								 guard.appliedSequence(),
																								 after ->
																								 {
																									 throw failure;
																								 });
														  })).isSameAs(failure);
			assertThat(state()).isEqualTo("REDIS_BLOCKED");
		}
		finally
		{
			TenantContext.clear();
		}
	}

	/**
	 * 크기별 Redis 차단 재개와 원래 순서 보존을 확인한다.
	 *
	 * @param count 생성할 대기 인원
	 */
	private void verifyLargeRedisResume(int count)
	{
		var ids = populateWaiting(count);
		long epoch = epoch();
		TenantContext.set(tenant);
		try
		{
			assertThat(recovery.blockRedis(target, epoch)).isTrue();
			assertThat(recovery.reconcileRedisBlock(target, epoch)).isTrue();
			assertThat(state()).isEqualTo("RUNNING");
			assertThat(epoch()).isEqualTo(epoch);
			assertThat(redis.opsForZSet().range(QueueRedisKeys.of(tenant, target, epoch).waiting(), 0,
												-1)).containsExactlyElementsOf(ids);
		}
		finally
		{
			TenantContext.clear();
		}
	}

	/**
	 * 크기별 시각 사고 재개와 원래 순서 보존을 확인한다.
	 *
	 * @param count 생성할 대기 인원
	 */
	private void verifyLargeClockResume(int count)
	{
		var ids = populateWaiting(count);
		long epoch = epoch();
		jdbc.update(
				"UPDATE target_guard SET clock_checked_at=clock_timestamp()-interval '130 seconds' WHERE tenant_id=? AND target_id=?",
				tenant, target);
		worker.runTenantOnce(tenant);
		UUID incident = jdbc.queryForObject(
				"SELECT clock_incident_id FROM target_guard WHERE tenant_id=? AND target_id=?", UUID.class, tenant,
				target);
		TenantContext.set(tenant);
		try
		{
			clockSafety.resume(target, incident);
			assertThat(state()).isEqualTo("RUNNING");
			assertThat(epoch()).isEqualTo(epoch);
			assertThat(redis.opsForZSet().range(QueueRedisKeys.of(tenant, target, epoch).waiting(), 0,
												-1)).containsExactlyElementsOf(ids);
		}
		finally
		{
			TenantContext.clear();
		}
	}

	/**
	 * 실제 DB와 Redis에 일치하는 합성 대기열을 생성한다.
	 *
	 * @param count 생성할 대기 인원
	 * @return 순번순 항목 식별자
	 */
	private List<String> populateWaiting(int count)
	{
		long epoch = epoch();
		jdbc.update(
				"INSERT INTO queue_entry(id,tenant_id,target_id,visitor_id,status,queue_sequence,epoch) SELECT gen_random_uuid(),?,?, 'visitor-' || n, 'WAITING',n,? FROM generate_series(1,?) n",
				tenant, target, epoch, count);
		jdbc.update("UPDATE target_guard SET next_queue_sequence=? WHERE tenant_id=? AND target_id=?", count, tenant,
					target);
		var ids = jdbc.queryForList(
				"SELECT id::text FROM queue_entry WHERE tenant_id=? AND target_id=? ORDER BY queue_sequence",
				String.class, tenant, target);
		var tuples = new java.util.HashSet<org.springframework.data.redis.core.ZSetOperations.TypedTuple<String>>();
		for(int i = 0; i < ids.size(); i++)
		{
			tuples.add(new org.springframework.data.redis.core.DefaultTypedTuple<>(ids.get(i), (double) i + 1));
		}
		redis.opsForZSet().add(QueueRedisKeys.of(tenant, target, epoch).waiting(), tuples);
		return ids;
	}

	/**
	 * 정상 미반영 등록을 시각 사고 중 조정하고 원래 순서를 유지한다.
	 */
	@Test
	void clockResumeReconcilesPendingEnqueueWithoutLosingFifo()
	{
		long currentEpoch = epoch();
		TenantContext.set(tenant);
		UUID first = queue.register(target, "first");
		queue.dispatchNext(target);
		UUID second = queue.register(target, "second");
		TenantContext.clear();
		jdbc.update(
				"UPDATE target_guard SET clock_checked_at=clock_timestamp()-interval '130 seconds' WHERE tenant_id=? AND target_id=?",
				tenant, target);
		worker.runTenantOnce(tenant);
		UUID incident = jdbc.queryForObject(
				"SELECT clock_incident_id FROM target_guard WHERE tenant_id=? AND target_id=?", UUID.class, tenant,
				target);
		TenantContext.set(tenant);
		try
		{
			clockSafety.resume(target, incident);
		}
		finally
		{
			TenantContext.clear();
		}
		assertThat(state()).isEqualTo("RUNNING");
		assertThat(epoch()).isEqualTo(currentEpoch);
		assertThat(redis.opsForZSet()
						   .range(QueueRedisKeys.of(tenant, target, currentEpoch).waiting(), 0, -1)).containsExactly(
				first.toString(), second.toString());
		worker.runTenantOnce(tenant);
		TenantContext.set(tenant);
		try
		{
			assertThat(queue.promoteNext(target)).contains(first);
		}
		finally
		{
			TenantContext.clear();
		}
	}

	/**
	 * 선두가 같아도 후순위 항목이 유실되면 시각 재개를 거부한다.
	 */
	@Test
	void clockResumeRejectsLostFollowerEvenWithMatchingHead()
	{
		long currentEpoch = epoch();
		TenantContext.set(tenant);
		UUID first = queue.register(target, "first");
		queue.dispatchNext(target);
		UUID second = queue.register(target, "second");
		queue.dispatchNext(target);
		TenantContext.clear();
		redis.opsForZSet().remove(QueueRedisKeys.of(tenant, target, currentEpoch).waiting(), second.toString());
		jdbc.update(
				"UPDATE target_guard SET clock_checked_at=clock_timestamp()-interval '130 seconds' WHERE tenant_id=? AND target_id=?",
				tenant, target);
		worker.runTenantOnce(tenant);
		UUID incident = jdbc.queryForObject(
				"SELECT clock_incident_id FROM target_guard WHERE tenant_id=? AND target_id=?", UUID.class, tenant,
				target);
		TenantContext.set(tenant);
		try
		{
			assertThatThrownBy(() -> clockSafety.resume(target, incident)).isInstanceOf(RuntimeException.class);
		}
		finally
		{
			TenantContext.clear();
		}
		assertThat(state()).isEqualTo("TIME_BLOCKED");
		assertThat(redis.opsForZSet()
						   .range(QueueRedisKeys.of(tenant, target, currentEpoch).waiting(), 0, -1)).containsExactly(
				first.toString());
	}

	/**
	 * Redis 차단 중 후순위 유실을 선두 일치만으로 정상 복구하지 않는다.
	 */
	@Test
	void redisBlockDoesNotResumeAfterFollowerLoss()
	{
		long currentEpoch = epoch();
		TenantContext.set(tenant);
		UUID first = queue.register(target, "first");
		queue.dispatchNext(target);
		UUID second = queue.register(target, "second");
		queue.dispatchNext(target);
		assertThat(recovery.blockRedis(target, currentEpoch)).isTrue();
		TenantContext.clear();
		redis.opsForZSet().remove(QueueRedisKeys.of(tenant, target, currentEpoch).waiting(), second.toString());
		worker.runTenantOnce(tenant);
		assertThat(state()).isEqualTo("REDIS_BLOCKED");
		assertThat(epoch()).isEqualTo(currentEpoch);
		assertThat(jdbc.queryForObject("SELECT count(*) FROM queue_entry WHERE id IN (?,?) AND status='WAITING'",
									   Integer.class, first, second)).isEqualTo(2);
	}

	/**
	 * 항목 수와 선두가 같아도 후순위 점수가 바뀌면 차단을 유지한다.
	 */
	@Test
	void redisBlockDoesNotResumeAfterFollowerScoreChanges()
	{
		long currentEpoch = epoch();
		TenantContext.set(tenant);
		UUID first = queue.register(target, "first");
		queue.dispatchNext(target);
		UUID second = queue.register(target, "second");
		queue.dispatchNext(target);
		assertThat(recovery.blockRedis(target, currentEpoch)).isTrue();
		TenantContext.clear();
		redis.opsForZSet().add(QueueRedisKeys.of(tenant, target, currentEpoch).waiting(), second.toString(), 100);
		worker.runTenantOnce(tenant);
		assertThat(state()).isEqualTo("REDIS_BLOCKED");
		assertThat(epoch()).isEqualTo(currentEpoch);
		assertThat(jdbc.queryForObject("SELECT count(*) FROM queue_entry WHERE id IN (?,?) AND status='WAITING'",
									   Integer.class, first, second)).isEqualTo(2);
	}

	/**
	 * pending outbox 단계를 독립 커밋한 뒤 시각 사고를 재개한다.
	 */
	@Test
	void clockResumeCommitsPendingOutboxBeforeFinishingRecovery()
	{
		long currentEpoch = epoch();
		TenantContext.set(tenant);
		UUID first = queue.register(target, "first");
		queue.dispatchNext(target);
		UUID second = queue.register(target, "second");
		TenantContext.clear();
		jdbc.update(
				"UPDATE target_guard SET clock_checked_at=clock_timestamp()-interval '130 seconds' WHERE tenant_id=? AND target_id=?",
				tenant, target);
		worker.runTenantOnce(tenant);
		UUID incident = jdbc.queryForObject(
				"SELECT clock_incident_id FROM target_guard WHERE tenant_id=? AND target_id=?", UUID.class, tenant,
				target);
		TenantContext.set(tenant);
		try
		{
			clockSafety.resume(target, incident);
		}
		finally
		{
			TenantContext.clear();
		}
		assertThat(state()).isEqualTo("RUNNING");
		assertThat(epoch()).isEqualTo(currentEpoch);
		assertThat(jdbc.queryForObject("SELECT count(*) FROM clock_recovery_event WHERE tenant_id=? AND target_id=?",
									   Integer.class, tenant, target)).isEqualTo(1);
	}

	/**
	 * 후순위 유실과 미반영 작업이 함께 있어도 대기열을 무효화하지 않는다.
	 */
	@Test
	void clockResumeCommitsPendingOutboxBeforeRejectingLostFollower()
	{
		long currentEpoch = epoch();
		TenantContext.set(tenant);
		UUID first = queue.register(target, "first");
		queue.dispatchNext(target);
		UUID second = queue.register(target, "second");
		queue.dispatchNext(target);
		UUID third = queue.register(target, "third");
		TenantContext.clear();
		redis.opsForZSet().remove(QueueRedisKeys.of(tenant, target, currentEpoch).waiting(), second.toString());
		jdbc.update(
				"UPDATE target_guard SET clock_checked_at=clock_timestamp()-interval '130 seconds' WHERE tenant_id=? AND target_id=?",
				tenant, target);
		worker.runTenantOnce(tenant);
		UUID incident = jdbc.queryForObject(
				"SELECT clock_incident_id FROM target_guard WHERE tenant_id=? AND target_id=?", UUID.class, tenant,
				target);
		TenantContext.set(tenant);
		try
		{
			for(int i = 0; i < 2; i++)
			{
				assertThatThrownBy(() -> clockSafety.resume(target, incident)).isInstanceOf(
						AdminRequestException.class);
			}
		}
		finally
		{
			TenantContext.clear();
		}
		assertThat(state()).isEqualTo("TIME_BLOCKED");
		assertThat(epoch()).isEqualTo(currentEpoch);
		assertThat(redis.opsForZSet()
						   .range(QueueRedisKeys.of(tenant, target, currentEpoch).waiting(), 0, -1)).containsExactly(
				first.toString(), third.toString());
		assertThat(jdbc.queryForObject(
				"SELECT next_operation_sequence-applied_sequence FROM target_guard WHERE tenant_id=? AND target_id=?",
				Long.class, tenant, target)).isZero();
		assertThat(jdbc.queryForObject(
				"SELECT count(*) FROM queue_outbox WHERE tenant_id=? AND target_id=? AND state='COMPLETED'",
				Integer.class, tenant, target)).isEqualTo(3);
	}

	/**
	 * 일시 장애가 모든 Gate를 차단하고 반영 여부가 불명확한 작업을 재적용하는지 검증한다.
	 */
	@Test
	void temporaryOutageBlocksAllGatesAndReplaysAnAmbiguousAppliedOperation()
	{
		long epoch = epoch();
		TenantContext.set(tenant);
		UUID first = queue.register(target, "first");
		queue.dispatchNext(target);
		UUID second = queue.register(target, "second");
		transactions.executeWithoutResult(status ->
										  {
											  assertThat(queue.dispatchNext(target)).isTrue();
											  status.setRollbackOnly();
										  });
		TenantContext.clear();
		blockUsingDisconnectedGate();
		assertThat(state()).isEqualTo("REDIS_BLOCKED");
		assertThat(epoch()).isEqualTo(epoch);
		TenantContext.set(tenant);
		assertThatThrownBy(() -> queue.register(target, "third")).isInstanceOf(IllegalStateException.class);
		assertThatThrownBy(() -> queue.promoteNext(target)).isInstanceOf(IllegalStateException.class);
		TenantContext.clear();
		worker.runTenantOnce(tenant);
		assertThat(state()).isEqualTo("RUNNING");
		assertThat(epoch()).isEqualTo(epoch);
		assertThat(redis.opsForZSet().range(QueueRedisKeys.of(tenant, target, epoch).waiting(), 0, -1)).containsExactly(
				first.toString(), second.toString());
		assertThat(jdbc.queryForObject(
				"SELECT count(*) FROM queue_entry WHERE tenant_id=? AND target_id=? AND status='WAITING'",
				Integer.class, tenant, target)).isEqualTo(2);
		TenantContext.set(tenant);
		assertThat(queue.promoteNext(target)).contains(first);
		TenantContext.clear();
	}

	/**
	 * 보호된 대상이 구버전 작업자의 초기화를 거부하고 대기열을 유지하는지 검증한다.
	 */
	@Test
	void preserveFalseWorkerCannotResetProtectedTargetAndKeepsItsQueue()
	{
		long epoch = epoch();
		assertThat(jdbc.queryForObject(
				"SELECT recovery_requires_recheck FROM target_guard WHERE tenant_id=? AND target_id=?", Boolean.class,
				tenant, target)).isTrue();
		TenantContext.set(tenant);
		UUID first = queue.register(target, "first");
		queue.dispatchNext(target);
		TenantContext.clear();
		assertThatThrownBy(() -> jdbc.update(
				"UPDATE target_guard SET state='RECOVERING',epoch=epoch+1 WHERE tenant_id=? AND target_id=?", tenant,
				target)).isInstanceOf(org.springframework.dao.DataIntegrityViolationException.class);
		try(ConfigurableApplicationContext legacy = new SpringApplicationBuilder(TrafficGateApplication.class).web(
				WebApplicationType.NONE).run("--spring.data.redis.port=1",
											 "--trafficgate.worker.preserve-on-redis-unavailable=false",
											 "--trafficgate.worker.auto-promote=false"))
		{
			legacy.getBean(QueueWorker.class).runTenantOnce(tenant);
		}
		assertThat(state()).isEqualTo("REDIS_BLOCKED");
		assertThat(epoch()).isEqualTo(epoch);
		assertThat(jdbc.queryForObject("SELECT status FROM queue_entry WHERE id=?", String.class, first)).isEqualTo(
				"WAITING");
		worker.runTenantOnce(tenant);
		assertThat(state()).isEqualTo("RUNNING");
		assertThat(epoch()).isEqualTo(epoch);
		assertThat(redis.opsForZSet().range(QueueRedisKeys.of(tenant, target, epoch).waiting(), 0, -1)).containsExactly(
				first.toString());
	}

	/**
	 * 실행 중인 작업자가 유실을 발견해도 차단 상태에서 다시 확인하는지 검증한다.
	 */
	@Test
	void confirmedLossIsRecheckedUnderBlockedStateEvenWhenDetectedByRunningWorker()
	{
		long epoch = epoch();
		TenantContext.set(tenant);
		UUID first = queue.register(target, "first");
		queue.dispatchNext(target);
		TenantContext.clear();
		redis.delete(QueueRedisKeys.of(tenant, target, epoch).metadata());
		worker.runTenantOnce(tenant);
		assertThat(state()).isEqualTo("REDIS_BLOCKED");
		assertThat(epoch()).isEqualTo(epoch);
		assertThat(jdbc.queryForObject("SELECT status FROM queue_entry WHERE id=?", String.class, first)).isEqualTo(
				"WAITING");
		assertThat(jdbc.queryForObject(
				"SELECT recovery_requires_recheck FROM target_guard WHERE tenant_id=? AND target_id=?", Boolean.class,
				tenant, target)).isTrue();
	}

	/**
	 * 테넌트 보호 정책을 적용한 Redis 유실에서도 기존 대기열이 보존되는지 검증한다.
	 */
	@Test
	void tenantBarrierKeepsConfirmedLossBlocked()
	{
		try
		{
			assertThat(jdbc.queryForObject("SELECT activate_tenant_recovery_policy(?,CAST(? AS uuid))", String.class,
										   tenant, UUID.randomUUID().toString())).isEqualTo("ACTIVATED");
			long before = epoch();
			TenantContext.set(tenant);
			UUID entry = queue.register(target, "confirmed-loss");
			queue.dispatchNext(target);
			TenantContext.clear();
			redis.delete(QueueRedisKeys.of(tenant, target, before).metadata());
			worker.runTenantOnce(tenant);
			assertThat(state()).isEqualTo("REDIS_BLOCKED");
			assertThat(epoch()).isEqualTo(before);
			assertThat(jdbc.queryForObject("SELECT status FROM queue_entry WHERE id=?", String.class, entry)).isEqualTo(
					"WAITING");
		}
		finally
		{
			TenantContext.clear();
			jdbc.update("DELETE FROM tenant_recovery_policy_audit WHERE tenant_id=?", tenant);
			jdbc.update("DELETE FROM tenant_recovery_policy WHERE tenant_id=?", tenant);
		}
	}

	/**
	 * 대상 행이 잠긴 동안에는 시각 확인과 보호 표시가 적용되지 않는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void busyTargetIsNotMarkedProtectedUntilClockCheckObtainsTheRowLock() throws Exception
	{
		String otherTarget = target + "-unarmed";
		jdbc.update("INSERT INTO target_guard (tenant_id,target_id,capacity) VALUES (?,?,1)", tenant, otherTarget);
		var entered = new CountDownLatch(1);
		var release = new CountDownLatch(1);
		var executor = Executors.newSingleThreadExecutor();
		try
		{
			var locked = executor.submit(() -> transactions.executeWithoutResult(status ->
																				 {
																					 jdbc.queryForObject(
																							 "SELECT target_id FROM target_guard WHERE tenant_id=? AND target_id=? FOR UPDATE",
																							 String.class, tenant,
																							 otherTarget);
																					 entered.countDown();
																					 try
																					 {
																						 if(!release.await(5,
																										   TimeUnit.SECONDS))
																						 {
																							 throw new IllegalStateException(
																									 "lock test timed out");
																						 }
																					 }
																					 catch(InterruptedException exception)
																					 {
																						 Thread.currentThread()
																								 .interrupt();
																						 throw new IllegalStateException(
																								 exception);
																					 }
																				 }));
			assertThat(entered.await(5, TimeUnit.SECONDS)).isTrue();
			TenantContext.set(tenant);
			assertThat(recovery.checkClockAndProtectRecovery(otherTarget)).isFalse();
			assertThat(jdbc.queryForObject(
					"SELECT recovery_requires_recheck FROM target_guard WHERE tenant_id=? AND target_id=?",
					Boolean.class, tenant, otherTarget)).isFalse();
			release.countDown();
			locked.get(5, TimeUnit.SECONDS);
			assertThat(recovery.checkClockAndProtectRecovery(otherTarget)).isTrue();
			assertThat(jdbc.queryForObject(
					"SELECT recovery_requires_recheck FROM target_guard WHERE tenant_id=? AND target_id=?",
					Boolean.class, tenant, otherTarget)).isTrue();
		}
		finally
		{
			TenantContext.clear();
			release.countDown();
			executor.shutdownNow();
			executor.awaitTermination(5, TimeUnit.SECONDS);
			jdbc.update("DELETE FROM target_guard WHERE tenant_id=? AND target_id=?", tenant, otherTarget);
		}
	}

	/**
	 * 확인된 Redis 메타데이터 유실에서 차단과 기존 대기를 유지한다.
	 */
	@Test
	void confirmedRedisMetadataLossRemainsBlocked()
	{
		long epoch = epoch();
		TenantContext.set(tenant);
		UUID first = queue.register(target, "first");
		queue.dispatchNext(target);
		TenantContext.clear();
		blockUsingDisconnectedGate();
		assertThat(state()).isEqualTo("REDIS_BLOCKED");
		redis.delete(QueueRedisKeys.of(tenant, target, epoch).metadata());
		worker.runTenantOnce(tenant);
		assertThat(state()).isEqualTo("REDIS_BLOCKED");
		assertThat(epoch()).isEqualTo(epoch);
		assertThat(jdbc.queryForObject("SELECT status FROM queue_entry WHERE id=?", String.class, first)).isEqualTo(
				"WAITING");
	}

	/**
	 * 차단 중 불일치 확인이 트랜잭션 롤백 후에도 차단을 유지하는지 검증한다.
	 */
	@Test
	void blockedMismatchKeepsQueueOnRollback()
	{
		long epoch = epoch();
		TenantContext.set(tenant);
		UUID first = queue.register(target, "first");
		queue.dispatchNext(target);
		TenantContext.clear();
		blockUsingDisconnectedGate();
		redis.delete(QueueRedisKeys.of(tenant, target, epoch).metadata());
		TenantContext.set(tenant);
		Logger logger = (Logger) LoggerFactory.getLogger(QueueRecoveryService.class);
		var events = new ListAppender<ILoggingEvent>();
		events.start();
		logger.addAppender(events);
		try
		{
			transactions.executeWithoutResult(status ->
											  {
												  assertThat(recovery.reconcileRedisBlock(target, epoch)).isTrue();
												  assertThat(state()).isEqualTo("REDIS_BLOCKED");
												  status.setRollbackOnly();
											  });
			assertThat(events.list).noneMatch(event -> event.getFormattedMessage().contains("recovery started"));
		}
		finally
		{
			logger.detachAppender(events);
			events.stop();
		}
		assertThat(state()).isEqualTo("REDIS_BLOCKED");
		assertThat(epoch()).isEqualTo(epoch);
		assertThat(jdbc.queryForObject("SELECT status FROM queue_entry WHERE id=?", String.class, first)).isEqualTo(
				"WAITING");
		TenantContext.clear();
	}

	/**
	 * 장애 후 선두 유실 시 뒤 방문자를 승격하지 않고 차단을 유지한다.
	 */
	@Test
	void confirmedHeadLossRemainsBlockedWithoutPromotingTheWrongVisitor()
	{
		long epoch = epoch();
		TenantContext.set(tenant);
		UUID first = queue.register(target, "first");
		queue.dispatchNext(target);
		UUID second = queue.register(target, "second");
		queue.dispatchNext(target);
		TenantContext.clear();
		blockUsingDisconnectedGate();
		redis.opsForZSet().remove(QueueRedisKeys.of(tenant, target, epoch).waiting(), first.toString());
		worker.runTenantOnce(tenant);
		assertThat(state()).isEqualTo("REDIS_BLOCKED");
		assertThat(epoch()).isEqualTo(epoch);
		assertThat(jdbc.queryForObject("SELECT count(*) FROM queue_entry WHERE id IN (?,?) AND status='WAITING'",
									   Integer.class, first, second)).isEqualTo(2);
		assertThat(jdbc.queryForObject("SELECT count(*) FROM queue_entry WHERE id IN (?,?) AND status='RESERVED'",
									   Integer.class, first, second)).isZero();
	}

	/**
	 * 이전 세대의 요청이 현재 대상을 차단하거나 재개하지 못하는지 검증한다.
	 */
	@Test
	void staleEpochCannotBlockOrResumeTheCurrentTarget()
	{
		long epoch = epoch();
		TenantContext.set(tenant);
		assertThat(recovery.blockRedis(target, epoch + 1)).isFalse();
		assertThat(state()).isEqualTo("RUNNING");
		assertThat(recovery.blockRedis(target, epoch)).isTrue();
		assertThat(recovery.beginRecovery(target, epoch, UUID.randomUUID())).isFalse();
		assertThat(recovery.reconcileRedisBlock(target, epoch + 1)).isTrue();
		assertThat(state()).isEqualTo("REDIS_BLOCKED");
		TenantContext.clear();
		worker.runTenantOnce(tenant);
		assertThat(state()).isEqualTo("RUNNING");
		assertThat(epoch()).isEqualTo(epoch);
	}

	/**
	 * 차단과 재조정이 테넌트별로 격리되는지 검증한다.
	 */
	@Test
	void blockAndReconciliationAreIsolatedByTenant()
	{
		String foreignTenant = UUID.randomUUID().toString();
		jdbc.update("INSERT INTO target_guard (tenant_id,target_id,capacity) VALUES (?,?,1)", foreignTenant, target);
		try
		{
			TenantContext.clear();
			assertThatThrownBy(() -> recovery.blockRedis(target, epoch())).isInstanceOf(IllegalStateException.class);
			TenantContext.set(tenant);
			assertThat(recovery.blockRedis(target, epoch())).isTrue();
			assertThat(state()).isEqualTo("REDIS_BLOCKED");
			assertThat(jdbc.queryForObject("SELECT state FROM target_guard WHERE tenant_id=? AND target_id=?",
										   String.class, foreignTenant, target)).isEqualTo("RUNNING");
			assertThat(recovery.reconcileRedisBlock(target, epoch())).isTrue();
			assertThat(state()).isEqualTo("RUNNING");
			assertThat(jdbc.queryForObject("SELECT state FROM target_guard WHERE tenant_id=? AND target_id=?",
										   String.class, foreignTenant, target)).isEqualTo("RUNNING");
		}
		finally
		{
			TenantContext.clear();
			jdbc.update("DELETE FROM target_guard WHERE tenant_id=? AND target_id=?", foreignTenant, target);
		}
	}

	/**
	 * 일시 장애 동안 기존 입장과 정원 제한이 유지되는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void activeAdmissionAndCapacityRemainProtectedDuringTemporaryOutage() throws Exception
	{
		String secret = "synthetic-service-secret-for-test-only-123456";
		String digest = HexFormat.of().formatHex(
				MessageDigest.getInstance("SHA-256").digest(secret.getBytes(StandardCharsets.UTF_8)));
		jdbc.update(
				"INSERT INTO target_service_key (tenant_id,target_id,service_id,key_id,secret_hash) VALUES (?,?,?,?,?)",
				tenant, target, "shop", "key-1", digest);
		TenantContext.set(tenant);
		UUID activeId = queue.register(target, "first");
		queue.dispatchNext(target);
		assertThat(queue.promoteNext(target)).contains(activeId);
		queue.dispatchNext(target);
		String code = admissions.claim(target, activeId, "first", "claim-key").code();
		var active = admissions.exchange(target, "shop", "key-1", secret, code, "exchange-key");
		UUID waiting = queue.register(target, "second");
		queue.dispatchNext(target);
		TenantContext.clear();
		blockUsingDisconnectedGate();
		TenantContext.set(tenant);
		assertThatThrownBy(() -> admissions.verify(target, "shop", "key-1", secret, activeId)).isInstanceOf(
				IllegalStateException.class);
		assertThatThrownBy(() -> queue.promoteNext(target)).isInstanceOf(IllegalStateException.class);
		TenantContext.clear();
		worker.runTenantOnce(tenant);
		TenantContext.set(tenant);
		assertThat(admissions.verify(target, "shop", "key-1", secret, activeId)).isEqualTo(active);
		assertThat(queue.promoteNext(target)).isEmpty();
		assertThat(queue.status(target, "second").orElseThrow().entryId()).isEqualTo(waiting);
		TenantContext.clear();
	}

	/**
	 * 두 작업자가 같은 차단 대상을 조정해도 작업이 중복되지 않는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void twoWorkersReconcileTheSameBlockedTargetWithoutDuplicates() throws Exception
	{
		long epoch = epoch();
		TenantContext.set(tenant);
		UUID first = queue.register(target, "first");
		queue.dispatchNext(target);
		UUID second = queue.register(target, "second");
		TenantContext.clear();
		blockUsingDisconnectedGate();
		try(ConfigurableApplicationContext other = new SpringApplicationBuilder(TrafficGateApplication.class).web(
				WebApplicationType.NONE).run("--trafficgate.worker.preserve-on-redis-unavailable=true",
											 "--trafficgate.worker.auto-promote=false"))
		{
			QueueWorker otherWorker = other.getBean(QueueWorker.class);
			var executor = Executors.newFixedThreadPool(2);
			var start = new CountDownLatch(1);
			try
			{
				var left = executor.submit(() ->
										   {
											   start.await();
											   worker.runTenantOnce(tenant);
											   return null;
										   });
				var right = executor.submit(() ->
											{
												start.await();
												otherWorker.runTenantOnce(tenant);
												return null;
											});
				start.countDown();
				left.get(10, TimeUnit.SECONDS);
				right.get(10, TimeUnit.SECONDS);
			}
			finally
			{
				executor.shutdownNow();
				executor.awaitTermination(5, TimeUnit.SECONDS);
			}
		}
		worker.runTenantOnce(tenant);
		assertThat(state()).isEqualTo("RUNNING");
		assertThat(epoch()).isEqualTo(epoch);
		assertThat(redis.opsForZSet().range(QueueRedisKeys.of(tenant, target, epoch).waiting(), 0, -1)).containsExactly(
				first.toString(), second.toString());
	}

	/**
	 * 시각 사고 복구 후 Redis 차단 상태를 복원한 다음 재조정하는지 검증한다.
	 */
	@Test
	void clockIncidentRestoresRedisBlockedStateBeforeReconciliation()
	{
		long epoch = epoch();
		TenantContext.set(tenant);
		UUID first = queue.register(target, "first");
		queue.dispatchNext(target);
		TenantContext.clear();
		blockUsingDisconnectedGate();
		jdbc.update(
				"UPDATE target_guard SET clock_checked_at=clock_timestamp()-interval '20 seconds' WHERE tenant_id=? AND target_id=?",
				tenant, target);
		worker.runTenantOnce(tenant);
		assertThat(state()).isEqualTo("TIME_BLOCKED");
		assertThat(
				jdbc.queryForObject("SELECT clock_previous_state FROM target_guard WHERE tenant_id=? AND target_id=?",
									String.class, tenant, target)).isEqualTo("REDIS_BLOCKED");
		UUID incident = jdbc.queryForObject(
				"SELECT clock_incident_id FROM target_guard WHERE tenant_id=? AND target_id=?", UUID.class, tenant,
				target);
		TenantContext.set(tenant);
		try
		{
			clockSafety.resume(target, incident);
		}
		catch(AdminRequestException failure)
		{
			try
			{
				var guard = jdbc.queryForMap(
						"SELECT state, clock_timestamp() >= clock_checked_at AS checked_time_valid, "
								+ "clock_timestamp() >= clock_blocked_at AS blocked_time_valid, "
								+ "extract(epoch from clock_timestamp()) * 1000 AS database_epoch_ms "
								+ "FROM target_guard WHERE tenant_id=? AND target_id=?", tenant, target);
				throw new AssertionError("clock resume rejected; guard after failure=" + guard + ", host_epoch_ms="
												 + System.currentTimeMillis(), failure);
			}
			catch(org.springframework.dao.DataAccessException diagnosticFailure)
			{
				failure.addSuppressed(diagnosticFailure);
				throw failure;
			}
		}
		finally
		{
			TenantContext.clear();
		}
		assertThat(state()).isEqualTo("REDIS_BLOCKED");
		worker.runTenantOnce(tenant);
		assertThat(state()).isEqualTo("RUNNING");
		assertThat(epoch()).isEqualTo(epoch);
		assertThat(redis.opsForZSet().range(QueueRedisKeys.of(tenant, target, epoch).waiting(), 0, -1)).containsExactly(
				first.toString());
	}

	/**
	 * Redis 차단 중 남은 outbox와 ACTIVE 기한을 보존하고 시각 재개 뒤에만 재조정하는지 검증한다.
	 */
	@Test
	void clockResumeKeepsRedisBlockedStateUntilPendingOutboxIsReconciled()
	{
		long currentEpoch = epoch();
		String secret = "synthetic-service-secret-for-test-only-123456";
		String digest;
		try
		{
			digest = HexFormat.of().formatHex(
					MessageDigest.getInstance("SHA-256").digest(secret.getBytes(StandardCharsets.UTF_8)));
		}
		catch(java.security.NoSuchAlgorithmException exception)
		{
			throw new IllegalStateException(exception);
		}
		jdbc.update(
				"INSERT INTO target_service_key (tenant_id,target_id,service_id,key_id,secret_hash) VALUES (?,?,?,?,?)",
				tenant, target, "shop", "key-1", digest);
		TenantContext.set(tenant);
		UUID first = queue.register(target, "first");
		queue.dispatchNext(target);
		assertThat(queue.promoteNext(target)).contains(first);
		queue.dispatchNext(target);
		String code = admissions.claim(target, first, "first", "clock-redis-claim").code();
		var active = admissions.exchange(target, "shop", "key-1", secret, code, "clock-redis-exchange");
		var activeDeadline = jdbc.queryForObject(
				"SELECT active_until FROM queue_entry WHERE tenant_id=? AND target_id=? AND id=?",
				java.sql.Timestamp.class, tenant, target, first);
		UUID second = queue.register(target, "second");
		TenantContext.clear();

		blockUsingDisconnectedGate();
		assertThat(state()).isEqualTo("REDIS_BLOCKED");
		assertThat(jdbc.queryForObject(
				"SELECT next_operation_sequence-applied_sequence FROM target_guard WHERE tenant_id=? AND target_id=?",
				Long.class, tenant, target)).isEqualTo(1L);
		assertThat(jdbc.queryForObject(
				"SELECT count(*) FROM queue_outbox WHERE tenant_id=? AND target_id=? AND state='PENDING'",
				Integer.class, tenant, target)).isEqualTo(1);

		jdbc.update(
				"UPDATE target_guard SET clock_checked_at=clock_timestamp()-interval '20 seconds' WHERE tenant_id=? AND target_id=?",
				tenant, target);
		worker.runTenantOnce(tenant);
		assertThat(state()).isEqualTo("TIME_BLOCKED");
		UUID incident = jdbc.queryForObject(
				"SELECT clock_incident_id FROM target_guard WHERE tenant_id=? AND target_id=?", UUID.class, tenant,
				target);
		assertThat(
				jdbc.queryForObject("SELECT clock_previous_state FROM target_guard WHERE tenant_id=? AND target_id=?",
									String.class, tenant, target)).isEqualTo("REDIS_BLOCKED");

		TenantContext.set(tenant);
		try
		{
			clockSafety.resume(target, incident);
		}
		finally
		{
			TenantContext.clear();
		}

		assertThat(state()).isEqualTo("REDIS_BLOCKED");
		assertThat(epoch()).isEqualTo(currentEpoch);
		assertThat(
				jdbc.queryForObject("SELECT active_until FROM queue_entry WHERE tenant_id=? AND target_id=? AND id=?",
									java.sql.Timestamp.class, tenant, target, first)).isEqualTo(activeDeadline);
		assertThat(jdbc.queryForObject(
				"SELECT count(*) FROM queue_outbox WHERE tenant_id=? AND target_id=? AND state='PENDING'",
				Integer.class, tenant, target)).isEqualTo(1);
		TenantContext.set(tenant);
		try
		{
			assertThatThrownBy(() -> queue.register(target, "must-remain-blocked")).isInstanceOf(
					IllegalStateException.class);
			assertThatThrownBy(() -> admissions.verify(target, "shop", "key-1", secret, first)).isInstanceOf(
					IllegalStateException.class);
		}
		finally
		{
			TenantContext.clear();
		}

		worker.runTenantOnce(tenant);
		assertThat(state()).isEqualTo("RUNNING");
		assertThat(epoch()).isEqualTo(currentEpoch);
		assertThat(
				jdbc.queryForObject("SELECT active_until FROM queue_entry WHERE tenant_id=? AND target_id=? AND id=?",
									java.sql.Timestamp.class, tenant, target, first)).isEqualTo(activeDeadline);
		TenantContext.set(tenant);
		try
		{
			assertThat(admissions.verify(target, "shop", "key-1", secret, first)).isEqualTo(active);
		}
		finally
		{
			TenantContext.clear();
		}
		assertThat(jdbc.queryForObject(
				"SELECT count(*) FROM queue_outbox WHERE tenant_id=? AND target_id=? AND state='PENDING'",
				Integer.class, tenant, target)).isZero();
		assertThat(redis.opsForZSet()
						   .range(QueueRedisKeys.of(tenant, target, currentEpoch).waiting(), 0, -1)).containsExactly(
				second.toString());
	}

	/**
	 * Redis 연결이 차단된 Gate를 사용해 대상을 차단한다.
	 */
	private void blockUsingDisconnectedGate()
	{
		try(ConfigurableApplicationContext disconnected = new SpringApplicationBuilder(
				TrafficGateApplication.class).web(WebApplicationType.NONE).run("--spring.data.redis.port=1",
																			   "--trafficgate.worker.preserve-on-redis-unavailable=true",
																			   "--trafficgate.worker.auto-promote=false"))
		{
			disconnected.getBean(QueueWorker.class).runTenantOnce(tenant);
		}
	}

	/**
	 * @return 현재 시험 대상의 DB 상태
	 */
	private String state()
	{
		return jdbc.queryForObject("SELECT state FROM target_guard WHERE tenant_id=? AND target_id=?", String.class,
								   tenant, target);
	}

	/**
	 * @return 현재 시험 대상의 대기열 세대
	 */
	private long epoch()
	{
		return jdbc.queryForObject("SELECT epoch FROM target_guard WHERE tenant_id=? AND target_id=?", Long.class,
								   tenant, target);
	}
}
