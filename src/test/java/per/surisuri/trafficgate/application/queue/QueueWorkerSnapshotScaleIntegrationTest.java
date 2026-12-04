/*
 * @(#)QueueWorkerSnapshotScaleIntegrationTest.java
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
package per.surisuri.trafficgate.application.queue;

import org.apache.ibatis.executor.statement.StatementHandler;
import org.apache.ibatis.plugin.Interceptor;
import org.apache.ibatis.plugin.Intercepts;
import org.apache.ibatis.plugin.Invocation;
import org.apache.ibatis.plugin.Signature;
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
import per.surisuri.trafficgate.common.tenant.TenantContext;
import per.surisuri.trafficgate.external.redis.QueueRedisKeys;

import java.sql.Connection;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 빈 대기열의 단일 작업자 회차에서 SQL 준비 횟수와 건강 기한을 관측한다.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-14
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.NONE, properties = {
		"trafficgate.health-monitor.enabled=false", "trafficgate.worker.tenants=",
		"trafficgate.worker.auto-promote=false", "trafficgate.waiting-cleanup.enabled=false"})
@EnabledIfEnvironmentVariable(named = "TRAFFICGATE_WORKER_SNAPSHOT_SCALE", matches = "true")
@Import(QueueWorkerSnapshotScaleIntegrationTest.CountConfig.class)
class QueueWorkerSnapshotScaleIntegrationTest
{
	/**
	 * MyBatis 문 준비 횟수.
	 */
	private static final AtomicLong QUERIES = new AtomicLong();
	/**
	 * MyBatis 문 식별자별 준비 횟수.
	 */
	private static final Map<String, AtomicLong> QUERY_IDS = new ConcurrentHashMap<>();

	/**
	 * 기본 서비스 포트를 피하고 환경에서 지정한 시험 저장소만 연결한다.
	 *
	 * @param registry 시험용 Spring 속성 레지스트리
	 */
	@DynamicPropertySource
	static void isolatedStorage(DynamicPropertyRegistry registry)
	{
		String db = System.getenv().getOrDefault("TRAFFICGATE_POSTGRES_URL", "");
		String redisHost = System.getenv().getOrDefault("TRAFFICGATE_REDIS_HOST", "");
		String redisPort = System.getenv().getOrDefault("TRAFFICGATE_REDIS_PORT", "");
		if(!db.matches("jdbc:postgresql://127\\.0\\.0\\.1:(?!5432/)[0-9]{1,5}/[A-Za-z0-9_-]+") || !redisHost.equals(
				"127.0.0.1") || !redisPort.matches("[0-9]{1,5}") || redisPort.equals("6379"))
		{
			throw new IllegalStateException("isolated local PostgreSQL and Redis ports required");
		}
		registry.add("spring.datasource.url", () -> db);
		registry.add("spring.data.redis.host", () -> redisHost);
		registry.add("spring.data.redis.port", () -> redisPort);
	}

	/**
	 * 실행된 MyBatis 문 준비를 계수한다.
	 *
	 * @author changyeob lee(surisuri)
	 * @version 1.0 2026-11-14
	 */
	@Intercepts(@Signature(type = StatementHandler.class, method = "prepare", args = {Connection.class, Integer.class}))
	static class Counter implements Interceptor
	{
		/**
		 * {@inheritDoc}
		 */
		@Override
		public Object intercept(Invocation invocation) throws Throwable
		{
			QUERIES.incrementAndGet();
			String id = org.apache.ibatis.reflection.SystemMetaObject.forObject(invocation.getTarget()).getValue(
					"delegate.mappedStatement.id").toString();
			QUERY_IDS.computeIfAbsent(id, ignored -> new AtomicLong()).incrementAndGet();
			return invocation.proceed();
		}
	}

	/**
	 * 시험에만 계수기를 등록한다.
	 *
	 * @author changyeob lee(surisuri)
	 * @version 1.0 2026-11-14
	 */
	@TestConfiguration(proxyBeanMethods = false)
	static class CountConfig
	{
		/**
		 * @return MyBatis 문 계수기
		 */
		@Bean
		Interceptor counter()
		{
			return new Counter();
		}
	}

	/**
	 * 대상 복구 서비스.
	 */
	@Autowired
	QueueRecoveryService recovery;
	/**
	 * 대기열 조정 서비스.
	 */
	@Autowired
	QueueCoordinator coordinator;
	/**
	 * 입장 서비스.
	 */
	@Autowired
	AdmissionService admissions;
	/**
	 * 격리 데이터베이스.
	 */
	@Autowired
	JdbcTemplate jdbc;
	/**
	 * 격리 Redis.
	 */
	@Autowired
	StringRedisTemplate redis;

	/**
	 * 회차당 무결성 페이지 상한과 건강 기한을 확인한다.
	 */
	@Test
	void countsMaintenanceStatementsAndHealthDeadlines()
	{
		for(int n : new int[]{1, 10, 50, 100, 300})
		{
			String tenant = "snapshot-scale-" + UUID.randomUUID();
			var worker = new QueueWorker(recovery, coordinator, admissions, "", false, 2, false);
			try
			{
				for(int i = 0; i < n; i++)
				{
					String target = String.format(java.util.Locale.ROOT, "t%04d", i);
					jdbc.update("INSERT INTO target_guard (tenant_id,target_id,capacity) VALUES (?,?,1)", tenant,
								target);
					var keys = QueueRedisKeys.of(tenant, target, 1);
					redis.opsForHash().putAll(keys.metadata(),
											  Map.of("epoch", "1", "applied_sequence", "0", "initialized", "1"));
				}
				jdbc.update(
						"UPDATE target_guard SET clock_checked_at=clock_timestamp(), health_valid_until=NULL WHERE tenant_id=?",
						tenant);
				QUERIES.set(0);
				QUERY_IDS.clear();
				long started = System.nanoTime();
				worker.runTenantOnce(tenant);
				long elapsed = (System.nanoTime() - started) / 1_000_000;
				long count = QUERIES.get();
				Map<String, Long> byStatement = QUERY_IDS.entrySet().stream().collect(
						java.util.stream.Collectors.toMap(Map.Entry::getKey, entry -> entry.getValue().get()));
				Integer expired = jdbc.queryForObject(
						"SELECT count(*) FROM target_guard WHERE tenant_id=? AND (health_valid_until IS NULL OR health_valid_until <= clock_timestamp())",
						Integer.class, tenant);
				int missedDue = countRemainingCandidates(tenant);
				System.out.println("SNAPSHOT_SCALE n=" + n + " mybatis_prepares=" + count + " elapsed_ms=" + elapsed
										   + " unhealthy_after=" + expired + " missed_due=" + missedDue
										   + " statement_ids=" + byStatement);
				assertThat(count).as("due-work statements for %s targets", n).isGreaterThan(0);
				assertThat(expired).isZero();
				assertThat(missedDue).as("missed due targets for %s targets", n).isZero();
			}
			finally
			{
				worker.stop();
				for(int i = 0; i < n; i++)
				{
					var keys = QueueRedisKeys.of(tenant, String.format(java.util.Locale.ROOT, "t%04d", i), 1);
					redis.delete(java.util.List.of(keys.metadata(), keys.waiting()));
				}
				jdbc.update("DELETE FROM target_guard WHERE tenant_id=?", tenant);
			}
		}
	}

	/**
	 * worker 후보 API를 페이지 끝까지 조회해 처리 후 남은 due 대상을 센다.
	 *
	 * @param tenant 조회할 테넌트 식별자
	 * @return 처리 후 남은 due 대상 수
	 */
	private int countRemainingCandidates(String tenant)
	{
		var previous = TenantContext.currentTenantId();
		TenantContext.set(tenant);
		try
		{
			String after = "";
			int count = 0;
			while(true)
			{
				List<String> page = recovery.workerCandidates(after, 256, 0, false);
				count += page.size();
				if(page.size() < 256)
				{
					return count;
				}
				after = page.get(page.size() - 1);
			}
		}
		finally
		{
			TenantContext.clear();
			previous.ifPresent(TenantContext::set);
		}
	}

	/**
	 * 대상 후보 축소 뒤에도 테넌트 경계와 기존 세대의 FIFO 순서를 보존한다.
	 */
	@Test
	void preservesTenantBoundaryEpochAndFifoWhileRefreshingDueTarget()
	{
		String tenant = "snapshot-fifo-" + UUID.randomUUID();
		String foreignTenant = "snapshot-foreign-" + UUID.randomUUID();
		String target = "fifo-target";
		var keys = QueueRedisKeys.of(tenant, target, 1);
		var worker = new QueueWorker(recovery, coordinator, admissions, "", false, 1, false);
		try
		{
			jdbc.update("INSERT INTO target_guard (tenant_id,target_id,capacity) VALUES (?,?,1),(?,?,1)", tenant,
						target, foreignTenant, target);
			jdbc.update(
					"UPDATE target_guard SET clock_checked_at=clock_timestamp(),health_valid_until=clock_timestamp()+interval '5 seconds' WHERE tenant_id=?",
					tenant);
			jdbc.update(
					"UPDATE target_guard SET clock_checked_at=clock_timestamp(),health_valid_until=clock_timestamp()-interval '1 second' WHERE tenant_id=?",
					foreignTenant);
			redis.opsForHash().putAll(keys.metadata(),
									  Map.of("epoch", "1", "applied_sequence", "0", "initialized", "1"));

			TenantContext.set(tenant);
			UUID first = coordinator.register(target, "visitor-first");
			assertThat(coordinator.dispatchNext(target)).isTrue();
			UUID second = coordinator.register(target, "visitor-second");
			assertThat(coordinator.dispatchNext(target)).isTrue();
			List<String> before = List.copyOf(redis.opsForZSet().range(keys.waiting(), 0, -1));
			assertThat(before).containsExactly(first.toString(), second.toString());
			jdbc.update(
					"UPDATE target_guard SET health_valid_until=clock_timestamp()-interval '1 second' WHERE tenant_id=? AND target_id=?",
					tenant, target);

			TenantContext.clear();
			worker.runTenantOnce(tenant);

			assertThat(redis.opsForZSet().range(keys.waiting(), 0, -1)).containsExactlyElementsOf(before);
			assertThat(
					jdbc.queryForObject("SELECT epoch FROM target_guard WHERE tenant_id=? AND target_id=?", Long.class,
										tenant, target)).isEqualTo(1L);
			assertThat(jdbc.queryForObject("SELECT state FROM target_guard WHERE tenant_id=? AND target_id=?",
										   String.class, tenant, target)).isEqualTo("RUNNING");
			assertThat(jdbc.queryForObject(
					"SELECT health_valid_until > clock_timestamp() FROM target_guard WHERE tenant_id=? AND target_id=?",
					Boolean.class, tenant, target)).isTrue();
			assertThat(jdbc.queryForObject(
					"SELECT health_valid_until <= clock_timestamp() FROM target_guard WHERE tenant_id=? AND target_id=?",
					Boolean.class, foreignTenant, target)).isTrue();
			assertThat(jdbc.queryForObject("SELECT count(*) FROM queue_recovery_event WHERE tenant_id IN (?,?)",
										   Integer.class, tenant, foreignTenant)).isZero();
		}
		finally
		{
			TenantContext.clear();
			worker.stop();
			redis.delete(List.of(keys.metadata(), keys.waiting()));
			jdbc.update("DELETE FROM queue_outbox WHERE tenant_id IN (?,?)", tenant, foreignTenant);
			jdbc.update("DELETE FROM queue_entry WHERE tenant_id IN (?,?)", tenant, foreignTenant);
			jdbc.update("DELETE FROM target_guard WHERE tenant_id IN (?,?)", tenant, foreignTenant);
		}
	}
}
