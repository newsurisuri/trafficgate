/*
 * @(#)QueueAutoPromotionIntegrationTest.java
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
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.jdbc.core.JdbcTemplate;
import per.surisuri.trafficgate.TrafficGateApplication;
import per.surisuri.trafficgate.application.queue.AdmissionService;
import per.surisuri.trafficgate.application.queue.QueueCoordinator;
import per.surisuri.trafficgate.application.queue.QueueWorker;
import per.surisuri.trafficgate.common.tenant.TenantContext;
import per.surisuri.trafficgate.external.redis.QueueRedisKeys;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 대기 방문자의 자동 승격을 통합 검증한다.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-03
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.NONE, properties = {
		"trafficgate.security.code-encryption-key=AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=",
		"trafficgate.worker.auto-promote=true"})
@EnabledIfEnvironmentVariable(named = "TRAFFICGATE_INTEGRATION_TESTS", matches = "true")
class QueueAutoPromotionIntegrationTest
{
	/**
	 * 대기열 등록·조회·승격 조정자.
	 */
	@Autowired
	private QueueCoordinator coordinator;
	/**
	 * 입장 발급·교환·검증 서비스.
	 */
	@Autowired
	private AdmissionService admissions;
	/**
	 * 대기열 대상 처리 작업자.
	 */
	@Autowired
	private QueueWorker worker;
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
	private String tenant;
	/**
	 * 시험 대상 식별자.
	 */
	private String target;

	/**
	 * 자동 승격 시험에 사용할 테넌트와 대상을 준비한다.
	 */
	@BeforeEach
	void setUp()
	{
		tenant = UUID.randomUUID().toString();
		target = UUID.randomUUID().toString();
		jdbc.update("INSERT INTO target_guard (tenant_id, target_id, capacity) VALUES (?, ?, 10)", tenant, target);
		worker.runTenantOnce(tenant);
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
			QueueRedisKeys keys = QueueRedisKeys.of(tenant, target, epoch);
			redis.delete(List.of(keys.metadata(), keys.waiting()));
		}
		jdbc.update("DELETE FROM queue_recovery_event WHERE tenant_id = ? AND target_id = ?", tenant, target);
		jdbc.update("DELETE FROM queue_outbox WHERE tenant_id = ? AND target_id = ?", tenant, target);
		jdbc.update("DELETE FROM queue_entry WHERE tenant_id = ? AND target_id = ?", tenant, target);
		jdbc.update("DELETE FROM target_service_key WHERE tenant_id = ? AND target_id = ?", tenant, target);
		jdbc.update("DELETE FROM target_guard WHERE tenant_id = ? AND target_id = ?", tenant, target);
	}

	/**
	 * 두 작업자가 선착순 10명만 승격하고 만료 예약을 다음 방문자로 대체하는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void twoWorkersPromoteOnlyFirstTenAndReplaceAnExpiredReservation() throws Exception
	{
		List<UUID> visitors = new ArrayList<>();
		TenantContext.set(tenant);
		for(int index = 0; index < 100; index++)
		{
			visitors.add(coordinator.register(target, "visitor-" + index));
			coordinator.dispatchNext(target);
		}
		TenantContext.clear();
		try(ConfigurableApplicationContext second = new SpringApplicationBuilder(TrafficGateApplication.class).web(
				WebApplicationType.NONE).run(
				"--trafficgate.security.code-encryption-key=AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=",
				"--trafficgate.worker.auto-promote=true"))
		{
			QueueWorker secondWorker = second.getBean(QueueWorker.class);
			CountDownLatch start = new CountDownLatch(1);
			var executor = Executors.newFixedThreadPool(2);
			try
			{
				var first = executor.submit(() ->
											{
												start.await();
												worker.runTenantOnce(tenant);
												return null;
											});
				var other = executor.submit(() ->
											{
												start.await();
												secondWorker.runTenantOnce(tenant);
												return null;
											});
				start.countDown();
				first.get(15, TimeUnit.SECONDS);
				other.get(15, TimeUnit.SECONDS);
				worker.runTenantOnce(tenant);
			}
			finally
			{
				executor.shutdownNow();
				executor.awaitTermination(5, TimeUnit.SECONDS);
			}
		}
		List<UUID> reserved = jdbc.queryForList(
				"SELECT id FROM queue_entry WHERE tenant_id = ? AND target_id = ? AND status = 'RESERVED' ORDER BY queue_sequence",
				UUID.class, tenant, target);
		assertThat(reserved).containsExactlyElementsOf(visitors.subList(0, 10));
		jdbc.update(
				"UPDATE queue_entry SET claim_until = clock_timestamp() - interval '1 second' WHERE tenant_id = ? AND target_id = ? AND id = ?",
				tenant, target, visitors.get(0));
		worker.runTenantOnce(tenant);
		reserved = jdbc.queryForList(
				"SELECT id FROM queue_entry WHERE tenant_id = ? AND target_id = ? AND status = 'RESERVED' ORDER BY queue_sequence",
				UUID.class, tenant, target);
		assertThat(reserved).containsExactlyElementsOf(visitors.subList(1, 11));
	}

	/**
	 * 10명 입장 중 100명이 대기하고 종료 후 다음 방문자가 승격되는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void oneHundredWaitWhileTenAreActiveAndReleasePromotesTheNextVisitor() throws Exception
	{
		List<UUID> visitors = new ArrayList<>();
		TenantContext.set(tenant);
		try
		{
			for(int index = 0; index < 110; index++)
			{
				visitors.add(coordinator.register(target, "visitor-" + index));
				coordinator.dispatchNext(target);
			}
		}
		finally
		{
			TenantContext.clear();
		}
		worker.runTenantOnce(tenant);

		String secret = "synthetic-service-secret-for-test-only-123456";
		String hash = HexFormat.of().formatHex(
				MessageDigest.getInstance("SHA-256").digest(secret.getBytes(StandardCharsets.UTF_8)));
		jdbc.update(
				"INSERT INTO target_service_key (tenant_id, target_id, service_id, key_id, secret_hash) VALUES (?, ?, ?, ?, ?)",
				tenant, target, "shop", "key-1", hash);
		TenantContext.set(tenant);
		try
		{
			for(int index = 0; index < 10; index++)
			{
				String code = admissions.claim(target, visitors.get(index), "visitor-" + index, "claim-" + index)
						.code();
				admissions.exchange(target, "shop", "key-1", secret, code, "exchange-" + index);
			}
		}
		finally
		{
			TenantContext.clear();
		}
		assertThat(jdbc.queryForObject(
				"SELECT count(*) FROM queue_entry WHERE tenant_id = ? AND target_id = ? AND status = 'ACTIVE'",
				Integer.class, tenant, target)).isEqualTo(10);
		assertThat(jdbc.queryForObject(
				"SELECT count(*) FROM queue_entry WHERE tenant_id = ? AND target_id = ? AND status = 'WAITING'",
				Integer.class, tenant, target)).isEqualTo(100);

		TenantContext.set(tenant);
		try
		{
			admissions.release(target, "shop", "key-1", secret, visitors.get(0));
		}
		finally
		{
			TenantContext.clear();
		}
		worker.runTenantOnce(tenant);
		assertThat(
				jdbc.queryForObject("SELECT status FROM queue_entry WHERE tenant_id = ? AND target_id = ? AND id = ?",
									String.class, tenant, target, visitors.get(10))).isEqualTo("RESERVED");
		assertThat(jdbc.queryForObject(
				"SELECT count(*) FROM queue_entry WHERE tenant_id = ? AND target_id = ? AND status = 'WAITING'",
				Integer.class, tenant, target)).isEqualTo(99);
		assertThat(jdbc.queryForObject(
				"SELECT count(*) FROM queue_entry WHERE tenant_id = ? AND target_id = ? AND status IN ('ACTIVE', 'RESERVED')",
				Integer.class, tenant, target)).isEqualTo(10);
	}

	/**
	 * 입장 종료 후 다음 작업자 실행에서 자동 승격되는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void releaseIsFollowedByAutomaticPromotionOnTheNextWorkerPass() throws Exception
	{
		jdbc.update("UPDATE target_guard SET capacity = 1 WHERE tenant_id = ? AND target_id = ?", tenant, target);
		TenantContext.set(tenant);
		UUID first = coordinator.register(target, "visitor-a");
		coordinator.dispatchNext(target);
		UUID second = coordinator.register(target, "visitor-b");
		coordinator.dispatchNext(target);
		TenantContext.clear();
		worker.runTenantOnce(tenant);
		String secret = "synthetic-service-secret-for-test-only-123456";
		String hash = HexFormat.of().formatHex(
				MessageDigest.getInstance("SHA-256").digest(secret.getBytes(StandardCharsets.UTF_8)));
		jdbc.update(
				"INSERT INTO target_service_key (tenant_id, target_id, service_id, key_id, secret_hash) VALUES (?, ?, ?, ?, ?)",
				tenant, target, "shop", "key-1", hash);
		TenantContext.set(tenant);
		String code = admissions.claim(target, first, "visitor-a", "claim-key").code();
		admissions.exchange(target, "shop", "key-1", secret, code, "exchange-key");
		admissions.release(target, "shop", "key-1", secret, first);
		TenantContext.clear();
		worker.runTenantOnce(tenant);
		assertThat(
				jdbc.queryForObject("SELECT status FROM queue_entry WHERE tenant_id = ? AND target_id = ? AND id = ?",
									String.class, tenant, target, first)).isEqualTo("RELEASED");
		assertThat(
				jdbc.queryForObject("SELECT status FROM queue_entry WHERE tenant_id = ? AND target_id = ? AND id = ?",
									String.class, tenant, target, second)).isEqualTo("RESERVED");
	}

	/**
	 * Redis 선두가 없으면 다음 방문자를 승격하지 않는지 검증한다.
	 */
	@Test
	void missingRedisHeadBlocksTheTargetAndPreservesItsQueue()
	{
		TenantContext.set(tenant);
		UUID first = coordinator.register(target, "visitor-a");
		coordinator.dispatchNext(target);
		coordinator.register(target, "visitor-b");
		coordinator.dispatchNext(target);
		TenantContext.clear();
		long epoch = jdbc.queryForObject("SELECT epoch FROM target_guard WHERE tenant_id = ? AND target_id = ?",
										 Long.class, tenant, target);
		redis.opsForZSet().remove(QueueRedisKeys.of(tenant, target, epoch).waiting(), first.toString());
		worker.runTenantOnce(tenant);
		assertThat(jdbc.queryForObject(
				"SELECT count(*) FROM queue_entry WHERE tenant_id = ? AND target_id = ? AND status = 'RESERVED'",
				Integer.class, tenant, target)).isZero();
		assertThat(jdbc.queryForObject("SELECT state FROM target_guard WHERE tenant_id = ? AND target_id = ?",
									   String.class, tenant, target)).isEqualTo("REDIS_BLOCKED");
		assertThat(
				jdbc.queryForObject("SELECT epoch FROM target_guard WHERE tenant_id = ? AND target_id = ?", Long.class,
									tenant, target)).isEqualTo(epoch);
		assertThat(jdbc.queryForObject(
				"SELECT count(*) FROM queue_entry WHERE tenant_id = ? AND target_id = ? AND status = 'WAITING'",
				Integer.class, tenant, target)).isEqualTo(2);
	}

	/**
	 * 정원이 가득 차 있어도 Redis 선두 유실을 감지하는지 검증한다.
	 */
	@Test
	void fullCapacityMissingRedisHeadBlocksWithoutChangingRankOrCapacity()
	{
		jdbc.update("UPDATE target_guard SET capacity = 1 WHERE tenant_id = ? AND target_id = ?", tenant, target);
		TenantContext.set(tenant);
		UUID first = coordinator.register(target, "visitor-a");
		coordinator.dispatchNext(target);
		assertThat(coordinator.promoteNext(target)).contains(first);
		coordinator.dispatchNext(target);
		UUID second = coordinator.register(target, "visitor-b");
		coordinator.dispatchNext(target);
		TenantContext.clear();
		long epoch = jdbc.queryForObject("SELECT epoch FROM target_guard WHERE tenant_id=? AND target_id=?", Long.class,
										 tenant, target);
		redis.opsForZSet().remove(QueueRedisKeys.of(tenant, target, epoch).waiting(), second.toString());
		worker.runTenantOnce(tenant);
		assertThat(jdbc.queryForObject("SELECT state FROM target_guard WHERE tenant_id=? AND target_id=?", String.class,
									   tenant, target)).isEqualTo("REDIS_BLOCKED");
		assertThat(jdbc.queryForObject("SELECT epoch FROM target_guard WHERE tenant_id=? AND target_id=?", Long.class,
									   tenant, target)).isEqualTo(epoch);
		assertThat(jdbc.queryForObject("SELECT status FROM queue_entry WHERE tenant_id=? AND target_id=? AND id=?",
									   String.class, tenant, target, first)).isEqualTo("RESERVED");
		assertThat(jdbc.queryForObject("SELECT status FROM queue_entry WHERE tenant_id=? AND target_id=? AND id=?",
									   String.class, tenant, target, second)).isEqualTo("WAITING");
		assertThat(jdbc.queryForObject("SELECT capacity FROM target_guard WHERE tenant_id=? AND target_id=?",
									   Integer.class, tenant, target)).isEqualTo(1);
	}

	/**
	 * 정원 증가 후 다음 작업자 실행에서 대기 방문자가 승격되는지 검증한다.
	 */
	@Test
	void increasedCapacityPromotesTheWaitingVisitorOnTheNextPass()
	{
		jdbc.update("UPDATE target_guard SET capacity=1 WHERE tenant_id=? AND target_id=?", tenant, target);
		TenantContext.set(tenant);
		UUID first = coordinator.register(target, "visitor-a");
		coordinator.dispatchNext(target);
		assertThat(coordinator.promoteNext(target)).contains(first);
		coordinator.dispatchNext(target);
		UUID second = coordinator.register(target, "visitor-b");
		coordinator.dispatchNext(target);
		TenantContext.clear();
		worker.runTenantOnce(tenant);
		assertThat(jdbc.queryForObject("SELECT status FROM queue_entry WHERE tenant_id=? AND target_id=? AND id=?",
									   String.class, tenant, target, second)).isEqualTo("WAITING");
		jdbc.update("UPDATE target_guard SET capacity=2 WHERE tenant_id=? AND target_id=?", tenant, target);
		worker.runTenantOnce(tenant);
		assertThat(jdbc.queryForObject("SELECT status FROM queue_entry WHERE tenant_id=? AND target_id=? AND id=?",
									   String.class, tenant, target, second)).isEqualTo("RESERVED");
	}
}
