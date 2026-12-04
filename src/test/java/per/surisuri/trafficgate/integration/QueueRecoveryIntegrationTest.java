/*
 * @(#)QueueRecoveryIntegrationTest.java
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
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.jdbc.core.JdbcTemplate;
import per.surisuri.trafficgate.TrafficGateApplication;
import per.surisuri.trafficgate.application.queue.QueueCoordinator;
import per.surisuri.trafficgate.application.queue.QueueRecoveryService;
import per.surisuri.trafficgate.application.queue.QueueWorker;
import per.surisuri.trafficgate.common.tenant.TenantContext;
import per.surisuri.trafficgate.domain.queue.RecoverySnapshot;
import per.surisuri.trafficgate.external.redis.QueueRedisKeys;

import java.util.List;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

/**
 * 대기열 장애 복구의 통합 동작을 검증한다.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-03
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.NONE, properties = {
		"trafficgate.security.code-encryption-key=", "trafficgate.worker.auto-promote=true"})
@EnabledIfEnvironmentVariable(named = "TRAFFICGATE_INTEGRATION_TESTS", matches = "true")
class QueueRecoveryIntegrationTest
{
	/**
	 * 대기열 등록·조회·승격 조정자.
	 */
	@Autowired
	private QueueCoordinator coordinator;
	/**
	 * 대기열 대상 처리 작업자.
	 */
	@Autowired
	private QueueWorker worker;
	/**
	 * 대기열 건강 확인과 복구 서비스.
	 */
	@Autowired
	private QueueRecoveryService recovery;
	/**
	 * 시험에 사용할 DB 조회·수정 템플릿.
	 */
	@Autowired
	private JdbcTemplate jdbc;
	/**
	 * 시험에 사용할 Redis 접근 템플릿.
	 */
	@Autowired
	private StringRedisTemplate redis;
	/**
	 * 시험 대상이 속한 테넌트 식별자.
	 */
	private String tenantId;
	/**
	 * 시험 대상 식별자.
	 */
	private String targetId;

	/**
	 * 시험할 테넌트와 대상을 준비한다.
	 */
	@BeforeEach
	void setUp()
	{
		tenantId = UUID.randomUUID().toString();
		targetId = UUID.randomUUID().toString();
		jdbc.update("INSERT INTO target_guard (tenant_id, target_id, capacity) VALUES (?, ?, 2)", tenantId, targetId);
	}

	/**
	 * 시험 자료와 테넌트 문맥을 정리한다.
	 */
	@AfterEach
	void cleanUp()
	{
		TenantContext.clear();
		for(long epoch = 1; epoch <= 8; epoch++)
		{
			QueueRedisKeys keys = QueueRedisKeys.of(tenantId, targetId, epoch);
			redis.delete(List.of(keys.metadata(), keys.waiting()));
		}
		jdbc.update("DELETE FROM queue_recovery_event WHERE tenant_id = ? AND target_id = ?", tenantId, targetId);
		jdbc.update("DELETE FROM queue_outbox WHERE tenant_id = ? AND target_id = ?", tenantId, targetId);
		jdbc.update("DELETE FROM queue_entry WHERE tenant_id = ? AND target_id = ?", tenantId, targetId);
		jdbc.update("DELETE FROM target_guard WHERE tenant_id = ? AND target_id = ?", tenantId, targetId);
	}

	/**
	 * 작업자가 대상을 초기화하고 대기 중인 등록을 반영하는지 검증한다.
	 */
	@Test
	void workerInitializesTargetAndDispatchesPendingRegistration()
	{
		worker.runTenantOnce(tenantId);
		assertThatThrownBy(TenantContext::requireTenantId).isInstanceOf(IllegalStateException.class);
		assertThat(state()).isEqualTo("RUNNING");
		Double remaining = jdbc.queryForObject("SELECT extract(epoch FROM (health_valid_until - clock_timestamp())) "
													   + "FROM target_guard WHERE tenant_id = ? AND target_id = ?",
											   Double.class, tenantId, targetId);
		assertThat(remaining).isPositive().isLessThanOrEqualTo(5.0);
		long epoch = epoch();
		TenantContext.set(tenantId);
		UUID entry = coordinator.register(targetId, "visitor-a");
		TenantContext.clear();

		worker.runTenantOnce(tenantId);
		QueueRedisKeys keys = QueueRedisKeys.of(tenantId, targetId, epoch);
		assertThat(redis.opsForZSet().range(keys.waiting(), 0, -1)).containsExactly(entry.toString());
		assertThat(
				jdbc.queryForObject("SELECT status FROM queue_entry WHERE tenant_id = ? AND target_id = ? AND id = ?",
									String.class, tenantId, targetId, entry)).isEqualTo("WAITING");
		assertThat(
				jdbc.queryForObject("SELECT applied_sequence FROM target_guard WHERE tenant_id = ? AND target_id = ?",
									Long.class, tenantId, targetId)).isEqualTo(1L);
	}

	/**
	 * 대기열 선두 유실 시 새 세대를 시작하고 기존 항목을 무효화하는지 검증한다.
	 */
	@Test
	void missingHeadBlocksAndPreservesTheCurrentEpochAndWaitingEntry()
	{
		worker.runTenantOnce(tenantId);
		long oldEpoch = epoch();
		TenantContext.set(tenantId);
		UUID entry = coordinator.register(targetId, "visitor-a");
		TenantContext.clear();
		worker.runTenantOnce(tenantId);
		QueueRedisKeys oldKeys = QueueRedisKeys.of(tenantId, targetId, oldEpoch);
		redis.opsForZSet().remove(oldKeys.waiting(), entry.toString());

		worker.runTenantOnce(tenantId);
		assertThat(epoch()).isEqualTo(oldEpoch);
		assertThat(state()).isEqualTo("REDIS_BLOCKED");
		assertThat(
				jdbc.queryForObject("SELECT status FROM queue_entry WHERE tenant_id = ? AND target_id = ? AND id = ?",
									String.class, tenantId, targetId, entry)).isEqualTo("WAITING");
		TenantContext.set(tenantId);
		assertThat(recovery.beginRecovery(targetId, oldEpoch, UUID.randomUUID())).isFalse();
		assertThat(state()).isEqualTo("REDIS_BLOCKED");
	}

	/**
	 * 보호 중인 RUNNING 대상이 epoch를 바꾸지 않고 기존 파괴적 초기화를 거부하는지 검증한다.
	 */
	@Test
	void protectedRunningTargetRejectsDirectRecoveryAndPreservesState()
	{
		worker.runTenantOnce(tenantId);
		long protectedEpoch = epoch();
		assertThat(jdbc.queryForObject(
				"SELECT recovery_requires_recheck FROM target_guard WHERE tenant_id=? AND target_id=?", Boolean.class,
				tenantId, targetId)).isTrue();

		TenantContext.set(tenantId);
		try
		{
			assertThatThrownBy(() -> recovery.beginRecovery(targetId, protectedEpoch, UUID.randomUUID())).isInstanceOf(
					DataIntegrityViolationException.class);
		}
		finally
		{
			TenantContext.clear();
		}

		assertThat(state()).isEqualTo("RUNNING");
		assertThat(epoch()).isEqualTo(protectedEpoch);
	}

	/**
	 * Redis 초기화가 끝날 때까지 미완료 복구가 등록을 차단하는지 검증한다.
	 */
	@Test
	void incompleteRecoveryBlocksRegistrationUntilRedisInitializationCompletes()
	{
		worker.runTenantOnce(tenantId);
		long oldEpoch = epoch();
		// Exercise legacy direct recovery mechanics; protected-reset behavior has separate coverage.
		jdbc.update("UPDATE target_guard SET recovery_requires_recheck=false WHERE tenant_id=? AND target_id=?",
					tenantId, targetId);
		TenantContext.set(tenantId);
		assertThat(recovery.beginRecovery(targetId, oldEpoch, UUID.randomUUID())).isTrue();
		assertThatThrownBy(() -> coordinator.register(targetId, "visitor-a")).isInstanceOf(IllegalStateException.class);
		TenantContext.clear();
		worker.runTenantOnce(tenantId);
		assertThat(state()).isEqualTo("RUNNING");
		assertThat(epoch()).isGreaterThan(oldEpoch);
	}

	/**
	 * 지연된 초기화가 이미 실행 중인 대기열을 초기화하지 못하는지 검증한다.
	 */
	@Test
	void delayedInitializationCannotResetAQueueThatIsAlreadyRunning()
	{
		worker.runTenantOnce(tenantId);
		TenantContext.set(tenantId);
		RecoverySnapshot initialized = recovery.snapshot(targetId);
		UUID entry = coordinator.register(targetId, "visitor-a");
		TenantContext.clear();
		worker.runTenantOnce(tenantId);

		TenantContext.set(tenantId);
		recovery.initialize(targetId, initialized);
		TenantContext.clear();
		QueueRedisKeys keys = QueueRedisKeys.of(tenantId, targetId, initialized.epoch());
		assertThat(redis.opsForZSet().range(keys.waiting(), 0, -1)).containsExactly(entry.toString());
		assertThat(redis.opsForHash().get(keys.metadata(), "applied_sequence")).isEqualTo("1");
	}

	/**
	 * 초기화 결과가 불확실하면 새 세대로 이동한 뒤 재시도하는지 검증한다.
	 */
	@Test
	void uncertainInitializationMovesToANewEpochBeforeRetry()
	{
		worker.runTenantOnce(tenantId);
		// Exercise recovery initialization without bypassing the protected-reset regression test.
		jdbc.update("UPDATE target_guard SET recovery_requires_recheck=false WHERE tenant_id=? AND target_id=?",
					tenantId, targetId);
		TenantContext.set(tenantId);
		assertThat(recovery.beginRecovery(targetId, epoch(), UUID.randomUUID())).isTrue();
		RecoverySnapshot delayed = recovery.advanceRecovery(targetId);
		assertThat(delayed).isNotNull();
		recovery.advanceRecovery(targetId);
		assertThat(epoch()).isGreaterThan(delayed.epoch());
		recovery.initialize(targetId, delayed);
		TenantContext.clear();

		worker.runTenantOnce(tenantId);
		assertThat(state()).isEqualTo("RUNNING");
		long currentEpoch = epoch();
		assertThat(currentEpoch).isGreaterThan(delayed.epoch());
		TenantContext.set(tenantId);
		UUID entry = coordinator.register(targetId, "visitor-a");
		TenantContext.clear();
		worker.runTenantOnce(tenantId);
		QueueRedisKeys current = QueueRedisKeys.of(tenantId, targetId, currentEpoch);
		assertThat(redis.opsForZSet().range(current.waiting(), 0, -1)).containsExactly(entry.toString());
	}

	/**
	 * 손상된 복구 메타데이터가 다른 세대로 이동하는지 검증한다.
	 */
	@Test
	void corruptRecoveryMetadataMovesToAnotherEpoch()
	{
		worker.runTenantOnce(tenantId);
		// Model an older unprotected target; corrupted metadata must still move to a fresh epoch.
		jdbc.update("UPDATE target_guard SET recovery_requires_recheck=false WHERE tenant_id=? AND target_id=?",
					tenantId, targetId);
		TenantContext.set(tenantId);
		assertThat(recovery.beginRecovery(targetId, epoch(), UUID.randomUUID())).isTrue();
		RecoverySnapshot attempted = recovery.advanceRecovery(targetId);
		TenantContext.clear();
		QueueRedisKeys corrupt = QueueRedisKeys.of(tenantId, targetId, attempted.epoch());
		redis.opsForValue().set(corrupt.metadata(), "wrong-type");

		worker.runTenantOnce(tenantId);
		assertThat(state()).isEqualTo("RUNNING");
		assertThat(epoch()).isGreaterThan(attempted.epoch());
	}

	/**
	 * 설정된 테넌트의 대상만 처리하는지 검증한다.
	 */
	@Test
	void onlyConfiguredTenantTargetsAreProcessed()
	{
		worker.runTenantOnce(UUID.randomUUID().toString());
		assertThat(epoch()).isEqualTo(1);
		assertThat(jdbc.queryForObject(
				"SELECT health_valid_until IS NULL FROM target_guard WHERE tenant_id = ? AND target_id = ?",
				Boolean.class, tenantId, targetId)).isTrue();
	}

	/**
	 * 설정된 스케줄러가 대상을 자동으로 초기화하는지 검증한다.
	 */
	@Test
	void configuredSchedulerAutomaticallyInitializesTheTarget()
	{
		try(ConfigurableApplicationContext scheduled = new SpringApplicationBuilder(TrafficGateApplication.class).web(
				WebApplicationType.NONE).run("--trafficgate.worker.tenants=" + tenantId,
											 "--trafficgate.worker.delay-ms=100"))
		{
			await().atMost(8, TimeUnit.SECONDS).untilAsserted(() ->
															  {
																  assertThat(epoch()).isGreaterThan(1);
																  assertThat(state()).isEqualTo("RUNNING");
																  assertThat(jdbc.queryForObject(
																		  "SELECT health_valid_until > clock_timestamp() FROM target_guard "
																				  + "WHERE tenant_id = ? AND target_id = ?",
																		  Boolean.class, tenantId, targetId)).isTrue();
															  });
		}
	}

	/**
	 * 두 애플리케이션 컨텍스트가 하나의 실행 중 상태로 복구하는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void twoApplicationContextsConvergeOnOneRunningRecovery() throws Exception
	{
		try(ConfigurableApplicationContext secondContext = new SpringApplicationBuilder(
				TrafficGateApplication.class).web(WebApplicationType.NONE).run())
		{
			QueueWorker second = secondContext.getBean(QueueWorker.class);
			CountDownLatch start = new CountDownLatch(1);
			var executor = Executors.newFixedThreadPool(2);
			try
			{
				var firstResult = executor.submit(() ->
												  {
													  start.await();
													  worker.runTenantOnce(tenantId);
													  return null;
												  });
				var secondResult = executor.submit(() ->
												   {
													   start.await();
													   second.runTenantOnce(tenantId);
													   return null;
												   });
				start.countDown();
				firstResult.get(10, TimeUnit.SECONDS);
				secondResult.get(10, TimeUnit.SECONDS);
				worker.runTenantOnce(tenantId);
				assertThat(state()).isEqualTo("RUNNING");
				TenantContext.set(tenantId);
				UUID entry = coordinator.register(targetId, "visitor-a");
				TenantContext.clear();
				worker.runTenantOnce(tenantId);
				assertThat(redis.opsForZSet().range(QueueRedisKeys.of(tenantId, targetId, epoch()).waiting(), 0,
													-1)).containsExactly(entry.toString());
			}
			finally
			{
				executor.shutdownNow();
				executor.awaitTermination(5, TimeUnit.SECONDS);
			}
		}
	}

	/**
	 * Redis 연결 실패 시 다른 작업자가 복구할 때까지 입장을 중지하는지 검증한다.
	 */
	@Test
	void redisConnectionFailureStopsAdmissionUntilAnotherWorkerRecovers()
	{
		worker.runTenantOnce(tenantId);
		long originalEpoch = epoch();
		try(ConfigurableApplicationContext disconnected = new SpringApplicationBuilder(
				TrafficGateApplication.class).web(WebApplicationType.NONE).run("--spring.data.redis.port=1"))
		{
			disconnected.getBean(QueueWorker.class).runTenantOnce(tenantId);
			assertThat(state()).isEqualTo("REDIS_BLOCKED");
			assertThat(epoch()).isEqualTo(originalEpoch);
			TenantContext.set(tenantId);
			assertThatThrownBy(() -> coordinator.register(targetId, "visitor-a")).isInstanceOf(
					IllegalStateException.class);
			TenantContext.clear();
		}
		worker.runTenantOnce(tenantId);
		assertThat(state()).isEqualTo("RUNNING");
		// Exact reconciliation resumes a sound empty projection in the same protected epoch.
		assertThat(epoch()).isEqualTo(originalEpoch);
		TenantContext.set(tenantId);
		assertThat(coordinator.register(targetId, "visitor-a")).isNotNull();
	}

	/**
	 * @return 현재 시험 대상의 대기열 세대
	 */
	private long epoch()
	{
		return jdbc.queryForObject("SELECT epoch FROM target_guard WHERE tenant_id = ? AND target_id = ?", Long.class,
								   tenantId, targetId);
	}

	/**
	 * @return 현재 시험 대상의 DB 상태
	 */
	private String state()
	{
		return jdbc.queryForObject("SELECT state FROM target_guard WHERE tenant_id = ? AND target_id = ?", String.class,
								   tenantId, targetId);
	}
}
