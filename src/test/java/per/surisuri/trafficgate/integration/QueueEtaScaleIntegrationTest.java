/*
 * @(#)QueueEtaScaleIntegrationTest.java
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
 * notice, this list of conditions and the following disclaimer.
 *
 * 2. Redistributions in binary form must reproduce the above copyright
 * notice, this list of conditions and the following disclaimer in the
 * documentation and/or other materials provided with the distribution.
 *
 * 3. Neither the name of ChangYeob Lee (surisuri) nor the names of
 * contributors may be used to endorse or promote products derived
 * from this software without specific prior written permission.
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

import org.apache.ibatis.executor.statement.StatementHandler;
import org.apache.ibatis.plugin.Interceptor;
import org.apache.ibatis.plugin.Intercepts;
import org.apache.ibatis.plugin.Invocation;
import org.apache.ibatis.plugin.Signature;
import org.apache.ibatis.reflection.SystemMetaObject;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import per.surisuri.trafficgate.application.queue.QueueCoordinator;
import per.surisuri.trafficgate.application.queue.QueueStatus;
import per.surisuri.trafficgate.common.tenant.TenantContext;
import per.surisuri.trafficgate.external.redis.QueueRedisKeys;

import java.sql.Connection;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * 격리된 PostgreSQL과 Redis에서 ETA 입력값과 SQL 준비 문 개수를 검증한다.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-15
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.NONE, properties = {
		"trafficgate.health-monitor.enabled=false", "trafficgate.worker.tenants=",
		"trafficgate.waiting-cleanup.enabled=false"})
@EnabledIfEnvironmentVariable(named = "TRAFFICGATE_ETA_SCALE_TESTS", matches = "true")
@Import(QueueEtaScaleIntegrationTest.CountConfig.class)
class QueueEtaScaleIntegrationTest
{
	/**
	 * 현재 테스트에서 MyBatis 문이 준비된 전체 횟수.
	 */
	private static final AtomicLong PREPARES = new AtomicLong();
	/**
	 * 현재 테스트에서 매퍼 문별 준비 횟수.
	 */
	private static final Map<String, AtomicLong> PREPARES_BY_ID = new ConcurrentHashMap<>();

	/**
	 * Spring이 일회용 테스트 서비스만 사용하도록 연결 설정을 제공한다.
	 *
	 * @param registry Spring 동적 속성 등록기
	 */
	@DynamicPropertySource
	static void isolatedStorage(DynamicPropertyRegistry registry)
	{
		String url = System.getenv().getOrDefault("TRAFFICGATE_POSTGRES_URL", "");
		String redisPort = System.getenv().getOrDefault("TRAFFICGATE_REDIS_PORT", "");
		if(!url.matches("jdbc:postgresql://127\\.0\\.0\\.1:(?!5432/)[0-9]{1,5}/tg_eta_test") || !System.getenv()
				.getOrDefault("TRAFFICGATE_REDIS_HOST", "").equals("127.0.0.1") || !redisPort.matches("[0-9]{1,5}")
				|| redisPort.equals("6379"))
		{
			throw new IllegalStateException("dedicated local PostgreSQL and Redis ports required");
		}
		registry.add("spring.datasource.url", () -> url);
		registry.add("spring.datasource.username", () -> "tgtest");
		registry.add("spring.datasource.password", () -> "tg-synthetic-password");
		registry.add("spring.data.redis.host", () -> "127.0.0.1");
		registry.add("spring.data.redis.port", () -> redisPort);
	}

	/**
	 * 이 테스트 컨텍스트의 MyBatis PreparedStatement와 문 ID를 모두 집계한다.
	 *
	 * @author changyeob lee(surisuri)
	 * @version 1.0 2026-11-15
	 */
	@Intercepts(@Signature(type = StatementHandler.class, method = "prepare", args = {Connection.class, Integer.class}))
	static class PrepareCounter implements Interceptor
	{
		@Override
		public Object intercept(Invocation invocation) throws Throwable
		{
			PREPARES.incrementAndGet();
			String statement = SystemMetaObject.forObject(invocation.getTarget()).getValue(
					"delegate.mappedStatement.id").toString();
			PREPARES_BY_ID.computeIfAbsent(statement, ignored -> new AtomicLong()).incrementAndGet();
			return invocation.proceed();
		}
	}

	/**
	 * 이 통합 테스트 컨텍스트에만 문 계수기를 등록한다.
	 *
	 * @author changyeob lee(surisuri)
	 * @version 1.0 2026-11-15
	 */
	@TestConfiguration(proxyBeanMethods = false)
	static class CountConfig
	{
		/**
		 * @return MyBatis 문 준비 호출을 기록하는 인터셉터
		 */
		@Bean
		Interceptor etaPrepareCounter()
		{
			return new PrepareCounter();
		}
	}

	/**
	 * 검증할 대기열 조정자.
	 */
	@Autowired
	private QueueCoordinator coordinator;
	/**
	 * 합성 테스트 데이터베이스 접근 객체.
	 */
	@Autowired
	private JdbcTemplate jdbc;
	/**
	 * 합성 테스트 Redis 접근 객체.
	 */
	@Autowired
	private StringRedisTemplate redis;
	/**
	 * 현재 테스트 픽스처에서 사용할 테넌트.
	 */
	private String tenant;
	/**
	 * 현재 테스트 픽스처에서 사용할 대상.
	 */
	private String target;
	/**
	 * 현재 테스트 픽스처에서 사용할 Redis 대기열 키.
	 */
	private QueueRedisKeys keys;

	/**
	 * 현재 테스트가 만든 합성 데이터베이스 행과 Redis 키만 제거한다.
	 */
	@AfterEach
	void cleanup()
	{
		if(tenant == null)
		{
			return;
		}
		TenantContext.clear();
		redis.delete(List.of(keys.metadata(), keys.waiting()));
		jdbc.update("DELETE FROM queue_outbox WHERE tenant_id=? AND target_id=?", tenant, target);
		jdbc.update("DELETE FROM queue_entry WHERE tenant_id=? AND target_id=?", tenant, target);
		jdbc.update("DELETE FROM target_guard WHERE tenant_id=? AND target_id=?", tenant, target);
	}

	/**
	 * 대기열 크기가 달라도 상태 조회의 SQL 문 구성이 일정한지 검증한다.
	 */
	@Test
	void statusPreparedStatementCountIsConstantForOneThrough257PlusWaiters()
	{
		List<Integer> observed = new ArrayList<>();
		for(int count : List.of(1, 10, 50, 100, 257, 512))
		{
			seed(count, 1);
			PREPARES.set(0);
			PREPARES_BY_ID.clear();
			QueueStatus status = coordinator.status(target, "visitor-1").orElseThrow();
			int prepares = Math.toIntExact(PREPARES.get());
			observed.add(prepares);
			assertThat(status.position()).isEqualTo(1L);
			assertThat(PREPARES_BY_ID).containsKeys("per.surisuri.trafficgate.external.repository.QueueMapper.share",
													"per.surisuri.trafficgate.external.repository.QueueMapper.live",
													"per.surisuri.trafficgate.external.repository.QueueMapper.waitingAhead",
													"per.surisuri.trafficgate.external.repository.QueueMapper.recentPromotionAges",
													"per.surisuri.trafficgate.external.repository.QueueMapper.etaSnapshot",
													"per.surisuri.trafficgate.external.repository.QueueMapper.healthy");
			assertThat(PREPARES_BY_ID.get("per.surisuri.trafficgate.external.repository.QueueMapper.etaSnapshot")
							   .get()).isEqualTo(1);
			System.out.println(
					"ETA_SCALE waiters=" + count + " prepares=" + prepares + " statements=" + PREPARES_BY_ID.entrySet()
							.stream()
							.collect(java.util.stream.Collectors.toMap(Map.Entry::getKey, e -> e.getValue().get())));
		}
		assertThat(observed).containsOnly(observed.get(0));
	}

	/**
	 * 활성 기한, 대상 정원 변경, RESERVED 불확실성 및 승격률 근거를 ETA에 반영하는지 검증한다.
	 */
	@Test
	void etaUsesCapacityActiveDeadlineReservedStateAndPromotionEvidence()
	{
		seed(1, 1);
		addRateEvidence(false);
		setOccupied("ACTIVE", Instant.now().plusSeconds(90));
		QueueStatus full = coordinator.status(target, "visitor-1").orElseThrow();
		assertThat(full.estimatedWaitSeconds()).isBetween(80L, 100L);

		jdbc.update("UPDATE target_guard SET capacity=2 WHERE tenant_id=? AND target_id=?", tenant, target);
		QueueStatus oneSlotAvailable = coordinator.status(target, "visitor-1").orElseThrow();
		assertThat(oneSlotAvailable.estimatedWaitSeconds()).isEqualTo(10L);

		jdbc.update("DELETE FROM queue_entry WHERE tenant_id=? AND target_id=? AND status='ACTIVE'", tenant, target);
		setOccupied("RESERVED", null);
		assertThat(coordinator.status(target, "visitor-1").orElseThrow().estimatedWaitSeconds()).isNull();
	}

	/**
	 * 승격 표본이 없거나 오래됐거나 ACTIVE 기한을 입증할 수 없으면 ETA를 추측하지 않는지 검증한다.
	 */
	@Test
	void sparseStaleAndMissingDeadlineEvidenceReturnUnknown()
	{
		seed(1, 1);
		assertThat(coordinator.status(target, "visitor-1").orElseThrow().estimatedWaitSeconds()).isNull();
		addRateEvidence(true);
		assertThat(coordinator.status(target, "visitor-1").orElseThrow().estimatedWaitSeconds()).isNull();
		jdbc.update("DELETE FROM queue_entry WHERE tenant_id=? AND target_id=? AND status='RELEASED'", tenant, target);
		addRateEvidence(false);
		setOccupied("ACTIVE", null);
		assertThat(coordinator.status(target, "visitor-1").orElseThrow().estimatedWaitSeconds()).isNull();
		jdbc.update(
				"UPDATE queue_entry SET active_until=clock_timestamp()-interval '1 second' WHERE tenant_id=? AND target_id=? AND status='ACTIVE'",
				tenant, target);
		assertThat(coordinator.status(target, "visitor-1").orElseThrow().estimatedWaitSeconds()).isNull();
	}

	/**
	 * SQL 문을 준비하기 전에 방문자 일괄 조회를 최대 200명으로 제한하는지 검증한다.
	 */
	@Test
	void rejects257VisitorBatchBeforePreparingSql()
	{
		seed(1, 1);
		PREPARES.set(0);
		assertThatThrownBy(() -> coordinator.statuses(target, java.util.stream.IntStream.range(0, 257)
				.mapToObj(i -> "visitor-" + i).toList())).isInstanceOf(IllegalArgumentException.class);
		assertThat(PREPARES.get()).isZero();
	}

	/**
	 * FIFO 순서의 WAITING 행과 일치하는 Redis 투영 상태를 갖춘 정상 대상을 만든다.
	 *
	 * @param waitingCount 합성 대기자 수
	 * @param capacity     대상 입장 정원
	 */
	private void seed(int waitingCount, int capacity)
	{
		cleanup();
		tenant = "eta-test-" + UUID.randomUUID();
		target = "target";
		keys = QueueRedisKeys.of(tenant, target, 1);
		TenantContext.set(tenant);
		jdbc.update(
				"INSERT INTO target_guard(tenant_id,target_id,capacity,next_queue_sequence,clock_checked_at,health_valid_until) "
						+ "VALUES(?,?,?, ?,clock_timestamp(),clock_timestamp()+interval '10 minutes')", tenant, target,
				capacity, waitingCount);
		redis.opsForHash().putAll(keys.metadata(), Map.of("epoch", "1", "applied_sequence", "0", "initialized", "1"));
		for(int i = 1; i <= waitingCount; i++)
		{
			UUID id = UUID.randomUUID();
			String visitor = "visitor-" + i;
			jdbc.update(
					"INSERT INTO queue_entry(id,tenant_id,target_id,visitor_id,status,queue_sequence,epoch) VALUES(?,?,?,?,'WAITING',?,1)",
					id, tenant, target, visitor, i);
			redis.opsForZSet().add(keys.waiting(), id.toString(), i);
		}
	}

	/**
	 * 유효 구간 안이거나 최신성 기준을 벗어난 승격 시각 세 개를 추가한다.
	 *
	 * @param stale 표본을 허용 최신성 구간보다 오래된 관측값으로 만들지 여부
	 */
	private void addRateEvidence(boolean stale)
	{
		Instant now = Instant.now();
		for(int age : new int[]{5, 15, 25})
		{
			jdbc.update(
					"INSERT INTO queue_entry(id,tenant_id,target_id,visitor_id,status,queue_sequence,epoch,reserved_at) "
							+ "VALUES(?,?,?,?,'RELEASED',?,1,?)", UUID.randomUUID(), tenant, target, "rate-" + age,
					10_000L + age, java.sql.Timestamp.from(now.minusSeconds(stale ? 3600 : age)));
		}
	}

	/**
	 * 현재 `RESERVED` 또는 `ACTIVE` 상태의 점유 항목 하나를 추가한다.
	 *
	 * @param status 점유 상태
	 * @param until  절대 ACTIVE 기한이며, 입증할 수 없는 기한을 만들 때는 null
	 */
	private void setOccupied(String status, Instant until)
	{
		jdbc.update(
				"INSERT INTO queue_entry(id,tenant_id,target_id,visitor_id,status,queue_sequence,epoch,active_until) "
						+ "VALUES(?,?,?,?,?,9000,1,?)", UUID.randomUUID(), tenant, target, "occupied-" + status, status,
				until == null ? null : java.sql.Timestamp.from(until));
	}
}
