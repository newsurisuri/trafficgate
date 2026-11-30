/*
 * @(#)ClockMonitorLoadIntegrationTest.java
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
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import per.surisuri.trafficgate.TrafficGateApplication;
import per.surisuri.trafficgate.application.queue.QueueWorker;
import per.surisuri.trafficgate.external.redis.QueueRedisKeys;
import tools.jackson.databind.ObjectMapper;

import java.sql.Connection;
import java.sql.Timestamp;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 같은 JVM의 두 Gate 컨텍스트와 로컬 저장소로 대상별 감시 지연을 측정한다.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-05
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.NONE, properties = {"trafficgate.worker.tenants=", "trafficgate.worker.auto-promote=false", "trafficgate.security.code-encryption-key=AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=", "spring.datasource.hikari.minimum-idle=0", "spring.datasource.hikari.maximum-pool-size=5"})
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
@EnabledIfEnvironmentVariable(named = "TRAFFICGATE_INTEGRATION_TESTS", matches = "true")
@EnabledIfEnvironmentVariable(named = "TRAFFICGATE_LOAD_TESTS", matches = "true")
class ClockMonitorLoadIntegrationTest
{
	/**
	 * 부하 시험 대상 수.
	 */
	private static final int TARGETS = targetCount();
	/**
	 * 시험에서 활성 입장으로 채울 비율.
	 */
	private static final int ACTIVE_PERCENT = activePercent();
	/**
	 * 시험용 대기 항목 생성 여부.
	 */
	private static final boolean WAITING = waiting();
	/**
	 * 부하 상태를 관찰할 시간(초).
	 */
	private static final int OBSERVE_SECONDS = 30;
	/**
	 * 시험에서 사용하는 가상의 테넌트 식별자.
	 */
	private static final String TENANT = "clock-load-" + UUID.randomUUID();
	/**
	 * 시각 시험의 첫 번째 대상 식별자.
	 */
	private static final String FIRST = "target-000000";

	/**
	 * 시각 모니터 부하 시험의 로컬 저장소 설정을 등록한다.
	 *
	 * @param registry 동적 속성 등록기
	 */
	@DynamicPropertySource
	static void localDependencies(DynamicPropertyRegistry registry)
	{
		String url = System.getenv().getOrDefault("TRAFFICGATE_POSTGRES_URL", "jdbc:postgresql://127.0.0.1:5432/trafficgate");
		String redisHost = System.getenv().getOrDefault("TRAFFICGATE_REDIS_HOST", "127.0.0.1");
		if(!url.matches("jdbc:postgresql://127\\.0\\.0\\.1:[0-9]{1,5}/[A-Za-z0-9_-]+")
				|| !redisHost.equals("127.0.0.1"))
		{
			throw new IllegalStateException("clock load tests require local dependencies");
		}
		registry.add("spring.datasource.url", () -> url);
		registry.add("spring.data.redis.host", () -> "127.0.0.1");
		registry.add("trafficgate.worker.auto-promote", () -> WAITING);
	}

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
	 * 대기열 대상 처리 작업자.
	 */
	@Autowired
	QueueWorker worker;
	/**
	 * 시험 요청과 응답의 JSON 처리기.
	 */
	@Autowired
	ObjectMapper json;
	/**
	 * 시험용 DB 연결 공급자.
	 */
	@Autowired
	javax.sql.DataSource dataSource;
	/**
	 * 시험 측정 결과를 기록할 자료.
	 */
	final Map<String, Object> report = new LinkedHashMap<>();
	/**
	 * 시험에 사용할 대상 목록.
	 */
	final List<String> targets = new ArrayList<>();

	/**
	 * 시험 프로세스와 저장소 자료를 정리한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@AfterEach
	void cleanup() throws Exception
	{
		try
		{
			var output = java.nio.file.Path.of("build/reports/trafficgate-clock-load/latest.json");
			java.nio.file.Files.createDirectories(output.getParent());
			java.nio.file.Files.writeString(output, json.writerWithDefaultPrettyPrinter().writeValueAsString(report));
			java.nio.file.Files.writeString(output.resolveSibling("run-" + TARGETS + "-" + UUID.randomUUID()
					                                                      + ".json"), json.writerWithDefaultPrettyPrinter().writeValueAsString(report));
			System.out.println("CLOCK_LOAD " + json.writeValueAsString(report));
		}
		finally
		{
			List<String> keys = new ArrayList<>();
			for(String target : targets)
			{
				for(long epoch = 1; epoch <= 4; epoch++)
				{
					QueueRedisKeys queueKeys = QueueRedisKeys.of(TENANT, target, epoch);
					keys.add(queueKeys.metadata());
					keys.add(queueKeys.waiting());
				}
			}
			if(!keys.isEmpty())
			{
				redis.delete(keys);
			}
			jdbc.update("DELETE FROM clock_recovery_event WHERE tenant_id=?", TENANT);
			jdbc.update("DELETE FROM queue_recovery_event WHERE tenant_id=?", TENANT);
			jdbc.update("DELETE FROM queue_outbox WHERE tenant_id=?", TENANT);
			jdbc.update("DELETE FROM queue_entry WHERE tenant_id=?", TENANT);
			jdbc.update("DELETE FROM target_guard WHERE tenant_id=?", TENANT);
		}
	}

	/**
	 * 두 작업자가 잠금 및 시각 사고 중 다른 대상의 건강 상태를 유지하는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void twoWorkersKeepOtherTargetsHealthyDuringOneLockAndClockIncident() throws Exception
	{
		report.put("targets", TARGETS);
		report.put("active_percent_requested", ACTIVE_PERCENT);
		report.put("waiting_per_active_target", WAITING ? 1 : 0);
		report.put("auto_promote", WAITING);
		report.put("gate_contexts", 2);
		report.put("target_parallelism_per_gate", 2);
		report.put("observation_seconds", OBSERVE_SECONDS);
		report.put("lock_seconds", 8);
		report.put("phase", "setup");
		try
		{
			runScenario();
		}
		catch(Exception |
		      AssertionError failure)
		{
			report.put("failure_type", failure.getClass().getSimpleName());
			throw failure;
		}
	}

	/**
	 * 다중 대상 잠금과 시각 사고 부하 시나리오를 실행한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	private void runScenario() throws Exception
	{
		for(int i = 0; i < TARGETS; i++)
		{
			targets.add("target-" + String.format(java.util.Locale.ROOT, "%06d", i));
		}
		jdbc.batchUpdate("INSERT INTO target_guard (tenant_id,target_id,capacity) VALUES (?,?,10)", targets, 100, (statement, target) ->
		{
			statement.setString(1, TENANT);
			statement.setString(2, target);
		});
		int activeCount = Math.min(TARGETS - 1, TARGETS * ACTIVE_PERCENT / 100);
		List<String> activeTargets = targets.subList(1, 1 + activeCount);
		jdbc.batchUpdate("INSERT INTO queue_entry (id,tenant_id,target_id,visitor_id,status,queue_sequence,epoch,active_until) VALUES (?,?,?,'visitor','ACTIVE',1,1,clock_timestamp()+interval '5 minutes')", activeTargets, 100, (statement, target) ->
		{
			statement.setObject(1, UUID.randomUUID());
			statement.setString(2, TENANT);
			statement.setString(3, target);
		});
		if(WAITING)
		{
			jdbc.batchUpdate("INSERT INTO queue_entry (id,tenant_id,target_id,visitor_id,status,queue_sequence,epoch) VALUES (?,?,?,'waiting','WAITING',2,1)", activeTargets, 100, (statement, target) ->
			{
				statement.setObject(1, UUID.randomUUID());
				statement.setString(2, TENANT);
				statement.setString(3, target);
			});
		}
		jdbc.batchUpdate("UPDATE target_guard SET capacity=?,next_queue_sequence=?,next_operation_sequence=?,applied_sequence=? WHERE tenant_id=? AND target_id=?", activeTargets, 100, (statement, target) ->
		{
			statement.setInt(1, WAITING ? 1 : 10);
			statement.setInt(2, WAITING ? 2 : 1);
			statement.setInt(3, WAITING ? 3 : 2);
			statement.setInt(4, WAITING ? 3 : 2);
			statement.setString(5, TENANT);
			statement.setString(6, target);
		});
		Map<String, UUID> waitingIds = new java.util.HashMap<>();
		if(WAITING)
		{
			jdbc.query("SELECT target_id,id FROM queue_entry WHERE tenant_id=? AND status='WAITING'", rs ->
			{
				waitingIds.put(rs.getString(1), rs.getObject(2, UUID.class));
			}, TENANT);
		}
		for(int i = 0; i < targets.size(); i++)
		{
			String target = targets.get(i);
			QueueRedisKeys keys = QueueRedisKeys.of(TENANT, target, 1);
			redis.opsForHash().putAll(keys.metadata(), Map.of("initialized", "1", "epoch", "1", "applied_sequence",
			                                                  i > 0 && i <= activeCount ? (WAITING ? "3" : "2")
			                                                                            : "0", "recovery_id", UUID.randomUUID().toString()));
			if(waitingIds.containsKey(target))
			{
				redis.opsForZSet().add(keys.waiting(), waitingIds.get(target).toString(), 2);
			}
		}
		report.put("active_targets", activeCount);
		AtomicBoolean running = new AtomicBoolean(true);
		List<Long> firstPasses = Collections.synchronizedList(new ArrayList<>()), secondPasses = Collections.synchronizedList(new ArrayList<>());
		List<String> workerErrors = Collections.synchronizedList(new ArrayList<>());
		var executor = Executors.newFixedThreadPool(2);
		try(ConfigurableApplicationContext second = new SpringApplicationBuilder(TrafficGateApplication.class).web(WebApplicationType.NONE).run("--trafficgate.worker.tenants=",
		                                                                                                                                        "--trafficgate.worker.auto-promote="
				                                                                                                                                        + WAITING, "--trafficgate.security.code-encryption-key=AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=", "--spring.datasource.hikari.minimum-idle=0", "--spring.datasource.hikari.maximum-pool-size=5");
		    Connection lock = dataSource.getConnection())
		{
			jdbc.update("UPDATE target_guard SET clock_checked_at=clock_timestamp(), health_valid_until=clock_timestamp()+interval '30 seconds' WHERE tenant_id=?", TENANT);
			lock.setAutoCommit(false);
			try(var statement = lock.prepareStatement("SELECT target_id FROM target_guard WHERE tenant_id=? AND target_id=? FOR UPDATE"))
			{
				statement.setString(1, TENANT);
				statement.setString(2, FIRST);
				statement.executeQuery().close();
			}
			CountDownLatch start = new CountDownLatch(1);
			executor.submit(() -> cycle(worker, running, start, firstPasses, workerErrors));
			executor.submit(() -> cycle(second.getBean(QueueWorker.class), running, start, secondPasses, workerErrors));
			long started = System.nanoTime();
			start.countDown();
			boolean lockHeld = true, incidentInjected = false, incidentObserved = false;
			int maxOtherBlocked = 0, maxOtherNotRunning = 0, maxOtherEpochChanged = 0, maxUnhealthy = 0, samples = 0;
			long maxRunningGapMs = 0, incidentObservedMs = -1;
			var clockEvents = new ArrayList<Map<String, Long>>();
			report.put("clock_discontinuities", clockEvents);
			Instant previousDb = null, previousHost = null;
			long previousElapsed = -1;
			report.put("phase", "observing");
			do
			{
				long elapsed = elapsed(started);
				if(lockHeld && elapsed >= 8000)
				{
					lock.commit();
					lockHeld = false;
				}
				if(!incidentInjected && elapsed >= 10000)
				{
					jdbc.update("UPDATE target_guard SET clock_checked_at=clock_timestamp()-interval '130 seconds' WHERE tenant_id=? AND target_id=?", TENANT, FIRST);
					incidentInjected = true;
				}
				Map<String, Object> sample = jdbc.queryForMap("SELECT clock_timestamp() AS db_now, "
						                                              + "count(*) FILTER (WHERE state='TIME_BLOCKED' AND target_id != ?) AS other_blocked, "
						                                              + "count(*) FILTER (WHERE state != 'RUNNING' AND target_id != ?) AS other_not_running, "
						                                              + "count(*) FILTER (WHERE epoch != 1 AND target_id != ?) AS other_epoch_changed, "
						                                              + "count(*) FILTER (WHERE state='RUNNING' AND target_id != ? AND (health_valid_until IS NULL OR health_valid_until <= clock_timestamp() OR clock_timestamp() NOT BETWEEN clock_checked_at-interval '1 second' AND clock_checked_at+interval '15 seconds')) AS unhealthy, "
						                                              + "COALESCE(max(EXTRACT(EPOCH FROM (clock_timestamp()-clock_checked_at))*1000) FILTER (WHERE state='RUNNING' AND target_id != ?),0)::bigint AS max_gap "
						                                              + "FROM target_guard WHERE tenant_id=?", FIRST, FIRST, FIRST, FIRST, FIRST, TENANT);
				Instant dbTime = ((Timestamp) sample.get("db_now")).toInstant(), hostTime = Instant.now();
				long currentElapsed = elapsed(started);
				if(previousDb != null)
				{
					long elapsedGap = currentElapsed
							- previousElapsed, dbGap = Duration.between(previousDb, dbTime).toMillis(), hostGap = Duration.between(previousHost, hostTime).toMillis();
					if(PresenceLoadClock.hasDiscontinuity(elapsedGap, dbGap, hostGap))
					{
						clockEvents.add(Map.of("elapsed_gap_ms", elapsedGap, "db_gap_ms", dbGap, "host_gap_ms", hostGap));
					}
				}
				previousDb = dbTime;
				previousHost = hostTime;
				previousElapsed = currentElapsed;
				maxOtherBlocked = Math.max(maxOtherBlocked, ((Number) sample.get("other_blocked")).intValue());
				maxOtherNotRunning = Math.max(maxOtherNotRunning, ((Number) sample.get("other_not_running")).intValue());
				maxOtherEpochChanged = Math.max(maxOtherEpochChanged, ((Number) sample.get("other_epoch_changed")).intValue());
				maxUnhealthy = Math.max(maxUnhealthy, ((Number) sample.get("unhealthy")).intValue());
				maxRunningGapMs = Math.max(maxRunningGapMs, ((Number) sample.get("max_gap")).longValue());
				if(incidentInjected && !incidentObserved
						&& "TIME_BLOCKED".equals(jdbc.queryForObject("SELECT state FROM target_guard WHERE tenant_id=? AND target_id=?", String.class, TENANT, FIRST)))
				{
					incidentObserved = true;
					incidentObservedMs = currentElapsed;
				}
				report.put("samples", samples + 1);
				report.put("max_sampled_running_gap_ms", maxRunningGapMs);
				report.put("max_sampled_unhealthy_targets", maxUnhealthy);
				report.put("max_other_blocked", maxOtherBlocked);
				report.put("max_other_not_running", maxOtherNotRunning);
				report.put("max_other_epoch_changed", maxOtherEpochChanged);
				report.put("incident_injected", incidentInjected);
				report.put("incident_observed", incidentObserved);
				samples++;
				Thread.sleep(250);
			}
			while(elapsed(started) < OBSERVE_SECONDS * 1000L);
			if(lockHeld)
			{
				lock.commit();
			}
			running.set(false);
			executor.shutdown();
			assertThat(executor.awaitTermination(20, TimeUnit.SECONDS)).isTrue();
			int finalOtherBlocked = jdbc.queryForObject("SELECT count(*) FROM target_guard WHERE tenant_id=? AND target_id != ? AND state='TIME_BLOCKED'", Integer.class, TENANT, FIRST);
			int finalActive = jdbc.queryForObject("SELECT count(*) FROM queue_entry WHERE tenant_id=? AND status='ACTIVE'", Integer.class, TENANT);
			int finalWaiting = jdbc.queryForObject("SELECT count(*) FROM queue_entry WHERE tenant_id=? AND status='WAITING'", Integer.class, TENANT);
			report.put("phase", "assertions");
			report.put("samples", samples);
			report.put("clock_discontinuities", clockEvents);
			report.put("first_worker_passes", firstPasses.size());
			report.put("second_worker_passes", secondPasses.size());
			report.put("first_worker_pass_ms", List.copyOf(firstPasses));
			report.put("second_worker_pass_ms", List.copyOf(secondPasses));
			report.put("first_worker_max_pass_ms", max(firstPasses));
			report.put("second_worker_max_pass_ms", max(secondPasses));
			report.put("max_sampled_running_gap_ms", maxRunningGapMs);
			report.put("max_sampled_unhealthy_targets", maxUnhealthy);
			report.put("max_other_blocked", maxOtherBlocked);
			report.put("final_other_blocked", finalOtherBlocked);
			report.put("max_other_not_running", maxOtherNotRunning);
			report.put("max_other_epoch_changed", maxOtherEpochChanged);
			report.put("final_active_entries", finalActive);
			report.put("final_waiting_entries", finalWaiting);
			report.put("incident_injected", incidentInjected);
			report.put("incident_observed", incidentObserved);
			report.put("incident_observed_ms", incidentObservedMs);
			report.put("worker_errors", List.copyOf(workerErrors));
			assertThat(clockEvents).isEmpty();
			assertThat(workerErrors).isEmpty();
			assertThat(incidentObserved).isTrue();
			assertThat(maxOtherBlocked).isZero();
			assertThat(maxOtherNotRunning).isZero();
			assertThat(maxOtherEpochChanged).isZero();
			assertThat(finalOtherBlocked).isZero();
			assertThat(finalActive).isEqualTo(activeCount);
			assertThat(finalWaiting).isEqualTo(WAITING ? activeCount : 0);
			assertThat(maxUnhealthy).as("다른 대상의 건강 확인이 만료되지 않아야 한다").isZero();
			report.put("phase", "complete");
		}
		finally
		{
			running.set(false);
			executor.shutdownNow();
			executor.awaitTermination(20, TimeUnit.SECONDS);
		}
	}

	/**
	 * 시작 신호 후 작업자를 반복 실행하고 시간과 오류를 기록한다.
	 *
	 * @param worker  실행할 대기열 작업자
	 * @param running 작업자 실행 플래그
	 * @param start   시작 단조 시각(나노초)
	 * @param passes  작업 실행 시간 목록
	 * @param errors  실패 유형 목록
	 */
	private static void cycle(QueueWorker worker, AtomicBoolean running, CountDownLatch start, List<Long> passes, List<String> errors)
	{
		try
		{
			if(!start.await(10, TimeUnit.SECONDS))
			{
				throw new IllegalStateException("start timeout");
			}
			while(running.get())
			{
				long started = System.nanoTime();
				worker.runTenantOnce(TENANT);
				passes.add(elapsed(started));
				if(running.get())
				{
					Thread.sleep(2000);
				}
			}
		}
		catch(InterruptedException exception)
		{
			Thread.currentThread().interrupt();
		}
		catch(RuntimeException exception)
		{
			errors.add(exception.getClass().getSimpleName());
		}
	}

	/**
	 * 측정값의 최댓값을 조회한다.
	 *
	 * @param values 측정값 목록
	 * @return 최댓값, 값이 없으면 -1
	 */
	private static long max(List<Long> values)
	{
		synchronized(values)
		{
			return values.stream().mapToLong(Long::longValue).max().orElse(-1);
		}
	}

	/**
	 * 단조 시각 기준의 경과 시간을 계산한다.
	 *
	 * @param started 시작 단조 시각(나노초)
	 * @return 경과 시간(밀리초)
	 */
	private static long elapsed(long started)
	{
		return TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started);
	}

	/**
	 * 시각 부하 시험의 대상 수 설정을 검증한다.
	 *
	 * @return 허용 범위의 대상 수
	 */
	private static int targetCount()
	{
		int count = Integer.parseInt(System.getenv().getOrDefault("TRAFFICGATE_CLOCK_LOAD_TARGETS", "100"));
		if(count < 2 || count > 1000)
		{
			throw new IllegalArgumentException("target count must be 2..1000");
		}
		return count;
	}

	/**
	 * 부하 시험의 활성 입장 비율 설정을 검증한다.
	 *
	 * @return 허용 범위의 비율
	 */
	private static int activePercent()
	{
		int percent = Integer.parseInt(System.getenv().getOrDefault("TRAFFICGATE_CLOCK_LOAD_ACTIVE_PERCENT", "0"));
		if(percent < 0 || percent > 100)
		{
			throw new IllegalArgumentException("active percent must be 0..100");
		}
		return percent;
	}

	/**
	 * 부하 시험의 대기 항목 사용 설정을 검증한다.
	 *
	 * @return 대기 항목 사용 여부
	 */
	private static boolean waiting()
	{
		String value = System.getenv().getOrDefault("TRAFFICGATE_CLOCK_LOAD_WAITING", "false");
		if(!List.of("true", "false").contains(value))
		{
			throw new IllegalArgumentException("invalid waiting option");
		}
		return Boolean.parseBoolean(value);
	}
}
