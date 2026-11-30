/*
 * @(#)PresenceLoadIntegrationTest.java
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

import com.zaxxer.hikari.HikariDataSource;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import per.surisuri.trafficgate.application.queue.QueueCoordinator;
import per.surisuri.trafficgate.application.queue.QueueWorker;
import per.surisuri.trafficgate.common.tenant.TenantContext;
import per.surisuri.trafficgate.domain.queue.GateRoute;
import per.surisuri.trafficgate.domain.queue.PresenceCredentialPort;
import per.surisuri.trafficgate.external.redis.QueueRedisKeys;
import per.surisuri.trafficgate.external.security.GateRouteSigner;
import tools.jackson.databind.ObjectMapper;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.WebSocket;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 합성 입장으로 실제 연결을 유지하는 로컬 전용 측정이며 운영 처리량 시험이 아니다.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-04
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT, properties = {"trafficgate.public.origin=https://gate.test", "trafficgate.public.route-key-id=load-key", "trafficgate.public.route-signing-key=AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=", "trafficgate.public.visitor-hmac-key=AQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQE=", "trafficgate.security.code-encryption-key=AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=", "trafficgate.security.presence-signing-key=AQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQE=", "trafficgate.public.rate-limit-per-client=20000", "trafficgate.public.rate-limit-per-tenant=20000", "trafficgate.worker.auto-promote=true", "trafficgate.worker.health-validity-seconds=120", "trafficgate.worker.delay-ms=2000", "spring.datasource.hikari.minimum-idle=0", "spring.datasource.hikari.maximum-pool-size=10"})
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
@EnabledIfEnvironmentVariable(named = "TRAFFICGATE_INTEGRATION_TESTS", matches = "true")
@EnabledIfEnvironmentVariable(named = "TRAFFICGATE_LOAD_TESTS", matches = "true")
class PresenceLoadIntegrationTest
{
	/**
	 * 시험에서 사용하는 가상의 테넌트 식별자.
	 */
	private static final String TENANT = "presence-load-" + UUID.randomUUID();
	/**
	 * 시험 대상 식별자.
	 */
	private static final String TARGET = "target-" + UUID.randomUUID();
	/**
	 * 시험용 DB 연결의 애플리케이션 이름.
	 */
	private static final String DB_APPLICATION = "trafficgate-presence-load-" + UUID.randomUUID();
	/**
	 * 시험에서 사용할 입장 연결 수.
	 */
	private static final int COUNT = count();
	/**
	 * 시험에서 사용할 대기 방문자 수.
	 */
	private static final int WAITERS = 10;
	/**
	 * 부하 상태를 관찰할 시간(초).
	 */
	private static final int OBSERVE_SECONDS = observeSeconds();
	/**
	 * 입장 연결 부하 실행 모드.
	 */
	private static final String MODE = mode();

	/**
	 * 입장 연결 부하 시험의 동적 설정을 등록한다.
	 *
	 * @param registry 동적 속성 등록기
	 */
	@DynamicPropertySource
	static void properties(DynamicPropertyRegistry registry)
	{
		assertLocalDependencies();
		registry.add("spring.datasource.url", () -> System.getenv().getOrDefault("TRAFFICGATE_POSTGRES_URL", "jdbc:postgresql://127.0.0.1:5432/trafficgate"));
		registry.add("spring.data.redis.host", () -> "127.0.0.1");
		registry.add("spring.datasource.hikari.data-source-properties.ApplicationName", () -> DB_APPLICATION);
		registry.add("trafficgate.worker.tenants", () -> TENANT);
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
	 * 공개 경로 토큰 서명 및 검증기.
	 */
	@Autowired
	GateRouteSigner signer;
	/**
	 * 입장 연결 자격 발급·검증 계약.
	 */
	@Autowired
	PresenceCredentialPort credentials;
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
	 * 시험용 서버 포트.
	 */
	@LocalServerPort
	int port;
	/**
	 * 시험용 HTTP 및 WebSocket 클라이언트.
	 */
	final HttpClient client = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build();
	/**
	 * 시험에서 연 WebSocket 목록.
	 */
	final List<WebSocket> sockets = new ArrayList<>(Collections.nCopies(COUNT, null));
	/**
	 * 시험 연결의 관찰자 목록.
	 */
	final List<Probe> probes = new ArrayList<>();
	/**
	 * 시험 연결의 수신 허용 상태.
	 */
	final AtomicBoolean accepting = new AtomicBoolean(true);
	/**
	 * 시험 측정 결과를 기록할 자료.
	 */
	final Map<String, Object> report = new java.util.LinkedHashMap<>();
	/**
	 * 시험 시작 단조 시각.
	 */
	final long testStarted = System.nanoTime();
	/**
	 * 현재 시험 진행 단계.
	 */
	String phase = "setup";

	/**
	 * 시험 대상과 저장소 자료를 정리한다.
	 */
	@AfterEach
	void cleanup()
	{
		accepting.set(false);
		report.put("phase_at_end", phase);
		report.put("total_elapsed_ms", elapsed(testStarted));
		report.put("connection_observations", connectionObservations());
		RuntimeException reportFailure = null;
		try
		{
			Path output = Path.of("build/reports/trafficgate-presence-load/latest.json");
			Files.createDirectories(output.getParent());
			Files.writeString(output, json.writerWithDefaultPrettyPrinter().writeValueAsString(report));
			Path run = output.resolveSibling("run-" + MODE + "-" + COUNT + "-" + UUID.randomUUID() + ".json");
			Files.writeString(run, json.writerWithDefaultPrettyPrinter().writeValueAsString(report));
			System.out.println("PRESENCE_LOAD_REPORT " + run + " " + json.writeValueAsString(report));
		}
		catch(Exception exception)
		{
			reportFailure = new IllegalStateException("cannot save presence load report", exception);
		}
		sockets.stream().filter(java.util.Objects::nonNull).forEach(WebSocket::abort);
		TenantContext.clear();
		for(long epoch = 1; epoch <= 8; epoch++)
		{
			QueueRedisKeys keys = QueueRedisKeys.of(TENANT, TARGET, epoch);
			redis.delete(List.of(keys.metadata(), keys.waiting()));
		}
		String prefix = "trafficgate:rate:{" + digest(TENANT) + "}:";
		redis.delete(List.of(prefix + "tenant", prefix + "client:" + digest("127.0.0.1")));
		jdbc.update("DELETE FROM public_gate_route WHERE tenant_id=? AND target_id=?", TENANT, TARGET);
		jdbc.update("DELETE FROM queue_recovery_event WHERE tenant_id=? AND target_id=?", TENANT, TARGET);
		jdbc.update("DELETE FROM queue_outbox WHERE tenant_id=? AND target_id=?", TENANT, TARGET);
		jdbc.update("DELETE FROM queue_entry WHERE tenant_id=? AND target_id=?", TENANT, TARGET);
		jdbc.update("DELETE FROM target_guard WHERE tenant_id=? AND target_id=?", TENANT, TARGET);
		if(reportFailure != null)
		{
			throw reportFailure;
		}
	}

	/**
	 * 입장 연결 갱신과 연결 종료 후 다음 방문자의 입장을 부하 조건에서 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void activeConnectionsRenewAndNextVisitorsEnterAfterDisconnect() throws Exception
	{
		report.put("mode", MODE);
		report.put("requested_connections", COUNT);
		report.put("observation_seconds", OBSERVE_SECONDS);
		try
		{
			runLoad();
		}
		catch(Exception |
		      AssertionError failure)
		{
			report.put("failure_type", failure.getClass().getSimpleName());
			throw failure;
		}
	}

	/**
	 * 입장 연결 부하 시나리오를 실행하고 결과를 기록한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	private void runLoad() throws Exception
	{
		UUID routeId = UUID.randomUUID();
		GateRoute route = new GateRoute(TENANT, TARGET, routeId);
		jdbc.update("INSERT INTO target_guard (tenant_id,target_id,capacity,presence_disconnect_enabled,presence_grace_seconds) VALUES (?,?,?,true,30)", TENANT, TARGET, COUNT);
		jdbc.update("INSERT INTO public_gate_route (tenant_id,target_id,route_id,landing_url) VALUES (?,?,?,?)", TENANT, TARGET, routeId, "https://shop.example/landing");
		awaitTargetReady();
		long epoch = jdbc.queryForObject("SELECT epoch FROM target_guard WHERE tenant_id=? AND target_id=?", Long.class, TENANT, TARGET);
		report.put("initial_target_state", jdbc.queryForObject("SELECT state FROM target_guard WHERE tenant_id=? AND target_id=?", String.class, TENANT, TARGET));
		report.put("initial_health_valid", jdbc.queryForObject("SELECT COALESCE(health_valid_until>clock_timestamp(),false) FROM target_guard WHERE tenant_id=? AND target_id=?", Boolean.class, TENANT, TARGET));
		report.put("initial_redis_metadata", Boolean.TRUE.equals(redis.hasKey(QueueRedisKeys.of(TENANT, TARGET, epoch).metadata())));
		List<UUID> entries = new ArrayList<>();
		for(int i = 0; i < COUNT; i++)
		{
			entries.add(UUID.randomUUID());
		}
		AtomicInteger sequence = new AtomicInteger();
		jdbc.batchUpdate("INSERT INTO queue_entry (id,tenant_id,target_id,visitor_id,status,queue_sequence,epoch,active_until,presence_grace_seconds,presence_seen_at) VALUES (?,?,?,?,'ACTIVE',?,?,clock_timestamp()+? * interval '1 second',300,clock_timestamp())", entries, 100, (statement, entry) ->
		{
			int i = sequence.incrementAndGet();
			statement.setObject(1, entry);
			statement.setString(2, TENANT);
			statement.setString(3, TARGET);
			statement.setString(4, "visitor-" + i);
			statement.setInt(5, i);
			statement.setLong(6, epoch);
			statement.setInt(7, OBSERVE_SECONDS + 600);
		});
		jdbc.update("UPDATE target_guard SET next_queue_sequence=? WHERE tenant_id=? AND target_id=?", COUNT, TENANT, TARGET);
		String routeToken = signer.issue(TENANT, TARGET, routeId, Instant.now().plusSeconds(OBSERVE_SECONDS + 600));
		URI uri = URI.create("ws://127.0.0.1:" + port + "/api/v1/gates/" + routeToken + "/presence");
		List<Long> readyMillis = new ArrayList<>();
		List<CompletableFuture<OpenResult>> opens = new ArrayList<>();
		phase = "opening";
		long openStarted = System.nanoTime();
		for(int i = 0; i < entries.size(); i++)
		{
			UUID entry = entries.get(i);
			Probe probe = new Probe();
			probes.add(probe);
			long started = System.nanoTime();
			String credential = credentials.issue(route, entry, epoch, "https://shop.example", Instant.now().plusSeconds(
					OBSERVE_SECONDS + 600)).credential();
			String auth = json.writeValueAsString(Map.of("type", "AUTH", "credential", credential));
			int index = i;
			CompletableFuture<OpenResult> opening = client.newWebSocketBuilder().header("Origin", "https://shop.example").buildAsync(uri, probe).thenCompose(socket ->
																																							 {
																																								 sockets.set(index, socket);
																																								 if(!accepting.get())
																																								 {
																																									 socket.abort();
																																									 return CompletableFuture.failedFuture(new IllegalStateException("test ended"));
																																								 }
																																								 return socket.sendText(auth, true).thenCompose(sent -> probe.ready);
																																							 }).orTimeout(30, TimeUnit.SECONDS).handle((ready, failure) -> new OpenResult(elapsed(started),
			                                                                                                                                                                                                                              failure
					                                                                                                                                                                                                                              == null
			                                                                                                                                                                                                                              ? "ready"
			                                                                                                                                                                                                                              : failureCategory(failure, probe)));
			opens.add(opening);
			if("sequential".equals(MODE))
			{
				OpenResult result = opening.join();
				if(!"ready".equals(result.outcome()))
				{
					report.put("opening_failure", result.outcome());
					report.put("ready_connections", i);
					throw new IllegalStateException("sequential connection did not become ready");
				}
			}
		}
		CompletableFuture.allOf(opens.toArray(CompletableFuture[]::new)).get(35, TimeUnit.SECONDS);
		var openResults = opens.stream().map(CompletableFuture::join).toList();
		readyMillis.addAll(openResults.stream().filter(result -> "ready".equals(result.outcome())).map(OpenResult::millis).toList());
		long openTotalMs = elapsed(openStarted);
		report.put("open_total_ms", openTotalMs);
		report.put("ready_connections", readyMillis.size());
		report.put("ready_p95_ms", percentile(readyMillis, .95));
		report.put("opening_outcomes", openResults.stream().collect(java.util.stream.Collectors.groupingBy(OpenResult::outcome, java.util.TreeMap::new, java.util.stream.Collectors.counting())));
		assertThat(readyMillis).hasSize(COUNT);
		jdbc.update("UPDATE queue_entry SET presence_grace_seconds=8 WHERE tenant_id=? AND target_id=?", TENANT, TARGET);
		phase = "registering_waiters";
		long waiterStarted = System.nanoTime();
		TenantContext.set(TENANT);
		try
		{
			for(int i = 0; i < WAITERS; i++)
			{
				queue.register(TARGET, "waiter-" + i);
				queue.dispatchNext(TARGET);
			}
		}
		finally
		{
			TenantContext.clear();
		}
		long waiterTotalMs = elapsed(waiterStarted);
		report.put("waiter_registration_total_ms", waiterTotalMs);

		Map<UUID, Instant> lastLease = new HashMap<>();
		var renewedConnections = new java.util.HashSet<UUID>();
		List<Long> renewalGaps = new ArrayList<>();
		List<Map<String, Object>> snapshots = new ArrayList<>();
		List<Map<String, Object>> clockDiscontinuities = new ArrayList<>();
		Instant previousDbTime = null, previousHostTime = null;
		long previousSampleMs = -1;
		boolean previousOffset = false;
		report.put("clock_discontinuities", clockDiscontinuities);
		int minLive = COUNT, maxDbLockWaiters = 0, maxPoolPending = 0, samples = 0;
		long observeStarted = System.nanoTime();
		phase = "observing";
		do
		{
			var rows = jdbc.query("SELECT connection_id,lease_until FROM presence_connection WHERE tenant_id=? AND target_id=? AND lease_until>clock_timestamp()", (rs, row) -> Map.entry(rs.getObject(1, UUID.class), rs.getTimestamp(2).toInstant()), TENANT, TARGET);
			minLive = Math.min(minLive, rows.size());
			for(var row : rows)
			{
				Instant old = lastLease.put(row.getKey(), row.getValue());
				if(old != null && row.getValue().isAfter(old))
				{
					renewalGaps.add(Duration.between(old, row.getValue()).toMillis());
					renewedConnections.add(row.getKey());
				}
			}
			maxDbLockWaiters = Math.max(maxDbLockWaiters, jdbc.queryForObject("SELECT count(*) FROM pg_stat_activity WHERE application_name=? AND wait_event_type='Lock'", Integer.class, DB_APPLICATION));
			var pool = ((HikariDataSource) dataSource).getHikariPoolMXBean();
			if(pool != null)
			{
				maxPoolPending = Math.max(maxPoolPending, pool.getThreadsAwaitingConnection());
			}
			if(samples % 4 == 0 || rows.size() != COUNT)
			{
				Map<String, Object> snapshot = new java.util.LinkedHashMap<>();
				long queryStarted = System.nanoTime();
				snapshot.putAll(jdbc.queryForMap(
						"SELECT clock_timestamp() AS db_now, g.state, g.epoch, g.health_valid_until, "
								+ "(SELECT count(*) FROM queue_entry e WHERE e.tenant_id=g.tenant_id AND e.target_id=g.target_id AND e.status='ACTIVE') AS active_count, "
								+ "(SELECT count(*) FROM queue_entry e WHERE e.tenant_id=g.tenant_id AND e.target_id=g.target_id AND e.status='EXPIRED') AS expired_count, "
								+ "(SELECT min(e.active_until) FROM queue_entry e WHERE e.tenant_id=g.tenant_id AND e.target_id=g.target_id) AS earliest_active_until, "
								+ "(SELECT min(p.lease_until) FROM presence_connection p WHERE p.tenant_id=g.tenant_id AND p.target_id=g.target_id) AS earliest_lease_until, "
								+ "(SELECT max(p.lease_until) FROM presence_connection p WHERE p.tenant_id=g.tenant_id AND p.target_id=g.target_id) AS latest_lease_until "
								+ "FROM target_guard g WHERE g.tenant_id=? AND g.target_id=?", TENANT, TARGET));
				Instant dbTime = ((java.sql.Timestamp) snapshot.get("db_now")).toInstant(), hostTime = Instant.now();
				long sampleMs = elapsed(observeStarted);
				long queryMs = elapsed(queryStarted), offsetMs = Duration.between(dbTime, hostTime).toMillis();
				snapshot.put("elapsed_ms", sampleMs);
				snapshot.put("host_now", hostTime.toString());
				snapshot.put("db_query_ms", queryMs);
				boolean hasOffset = PresenceLoadClock.hasOffset(offsetMs);
				Map<String, Object> event = null;
				if(previousDbTime != null)
				{
					long elapsedGap = sampleMs - previousSampleMs;
					long dbGap = Duration.between(previousDbTime, dbTime).toMillis();
					long hostGap = Duration.between(previousHostTime, hostTime).toMillis();
					if(PresenceLoadClock.hasDiscontinuity(elapsedGap, dbGap, hostGap))
					{
						event = new java.util.LinkedHashMap<>();
						event.put("elapsed_ms", sampleMs);
						event.put("elapsed_gap_ms", elapsedGap);
						event.put("db_gap_ms", dbGap);
						event.put("host_gap_ms", hostGap);
						event.put("previous_db_now", previousDbTime.toString());
						event.put("db_now", dbTime.toString());
						event.put("previous_host_now", previousHostTime.toString());
						event.put("host_now", hostTime.toString());
					}
				}
				if(event == null && hasOffset && !previousOffset)
				{
					event = new java.util.LinkedHashMap<>();
					event.put("elapsed_ms", sampleMs);
					event.put("db_now", dbTime.toString());
					event.put("host_now", hostTime.toString());
				}
				if(event != null)
				{
					event.put("host_minus_db_ms", offsetMs);
					event.put("db_query_ms", queryMs);
					clockDiscontinuities.add(event);
				}
				previousOffset = hasOffset;
				previousDbTime = dbTime;
				previousHostTime = hostTime;
				previousSampleMs = sampleMs;
				if(snapshots.size() < 120)
				{
					snapshots.add(snapshot);
				}
				report.put("snapshots", snapshots);
			}
			samples++;
			Thread.sleep(500);
		}
		while(elapsed(observeStarted) < OBSERVE_SECONDS * 1000L);
		long unexpectedClosed = probes.stream().filter(p -> p.closed.isDone()).count();
		int activeBeforeClose = statusCount("ACTIVE");
		phase = "disconnecting_and_promoting";
		long closeStarted = System.nanoTime();
		int closeErrors = 0, closeAttempts = 0;
		if(unexpectedClosed == 0)
		{
			for(int i = 0; i < WAITERS; i++)
			{
				closeAttempts++;
				try
				{
					sockets.get(i).sendClose(WebSocket.NORMAL_CLOSURE, "test complete").get(5, TimeUnit.SECONDS);
				}
				catch(java.util.concurrent.ExecutionException exception)
				{
					closeErrors++;
				}
			}
			long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
			while(statusCount("RESERVED") < WAITERS && System.nanoTime() < deadline)
			{
				Thread.sleep(200);
			}
		}
		long promotionMs = unexpectedClosed == 0 ? elapsed(closeStarted) : -1;
		int reserved = statusCount("RESERVED"), activeAfterClose = statusCount("ACTIVE"), expired = statusCount("EXPIRED");
		long remainingClosed = probes.subList(WAITERS, probes.size()).stream().filter(p -> p.closed.isDone()).count();
		report.put("connections", COUNT);
		report.put("open_total_ms", openTotalMs);
		report.put("ready_p95_ms", percentile(readyMillis, .95));
		report.put("waiter_registration_total_ms", waiterTotalMs);
		report.put("observation_seconds", OBSERVE_SECONDS);
		report.put("samples", samples);
		report.put("renewals_observed", renewalGaps.size());
		report.put("connections_renewed", renewedConnections.size());
		report.put("renewal_gap_p95_ms", percentile(renewalGaps, .95));
		report.put("renewal_gap_max_ms", percentile(renewalGaps, 1));
		report.put("minimum_connection_records", minLive);
		report.put("unexpected_closed_before_release", unexpectedClosed);
		report.put("active_before_release", activeBeforeClose);
		report.put("max_sampled_db_lock_waiters", maxDbLockWaiters);
		report.put("max_sampled_pool_pending", maxPoolPending);
		report.put("grace_seconds", 8);
		report.put("planned_intentional_disconnects", WAITERS);
		report.put("intentional_disconnects", closeAttempts);
		report.put("promotion_all_ms", promotionMs);
		report.put("intentional_close_errors", closeErrors);
		report.put("reserved_after_disconnect", reserved);
		report.put("active_after_disconnect", activeAfterClose);
		report.put("expired_after_disconnect", expired);
		report.put("remaining_connections_closed", remainingClosed);
		report.put("remaining_close_codes", probes.subList(WAITERS, probes.size()).stream().filter(p -> p.closed.isDone()
				&& !p.closed.isCompletedExceptionally()).collect(java.util.stream.Collectors.groupingBy(p -> p.closed.join().toString(), java.util.TreeMap::new, java.util.stream.Collectors.counting())));
		phase = "assertions";
		assertThat(clockDiscontinuities).as("database and monotonic time must be comparable during measurement").isEmpty();
		assertThat(renewalGaps).isNotEmpty();
		assertThat(renewedConnections).hasSize(COUNT);
		assertThat(minLive).isEqualTo(COUNT);
		assertThat(unexpectedClosed).isZero();
		assertThat(closeErrors).isZero();
		assertThat(activeBeforeClose).isEqualTo(COUNT);
		assertThat(reserved).isEqualTo(WAITERS);
		assertThat(expired).isEqualTo(WAITERS);
		assertThat(activeAfterClose).isEqualTo(COUNT - WAITERS);
		assertThat(remainingClosed).isZero();
		phase = "complete";
	}

	/**
	 * 부하 시작 전 대상이 초기화되고 건강 상태가 유효할 때까지 작업자 실행을 재시도한다.
	 * 다른 건강 확인 작업이 대상 잠금을 보유하면 한 번의 작업자 실행은 대상을 건너뛸 수 있다.
	 *
	 * @throws InterruptedException  대기 중 스레드가 중단된 경우
	 * @throws IllegalStateException 제한 시간 안에 대상이 준비되지 않은 경우
	 */
	private void awaitTargetReady() throws InterruptedException
	{
		long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(15);
		while(System.nanoTime() - deadline < 0)
		{
			worker.runTenantOnce(TENANT);
			Boolean ready = jdbc.queryForObject(
					"SELECT state='RUNNING' AND COALESCE(health_valid_until>clock_timestamp(),false) "
							+ "AND next_operation_sequence=applied_sequence FROM target_guard WHERE tenant_id=? AND target_id=?", Boolean.class, TENANT, TARGET);
			if(Boolean.TRUE.equals(ready))
			{
				return;
			}
			Thread.sleep(100);
		}
		throw new IllegalStateException("presence load target did not become healthy");
	}

	/**
	 * 지정한 상태의 대기 항목 수를 조회한다.
	 *
	 * @param status 조회할 대기 상태
	 * @return 해당 상태의 항목 수
	 */
	private int statusCount(String status)
	{
		return jdbc.queryForObject("SELECT count(*) FROM queue_entry WHERE tenant_id=? AND target_id=? AND status=?", Integer.class, TENANT, TARGET, status);
	}

	/**
	 * 단조 시각 기준의 경과 시간을 계산한다.
	 *
	 * @param start 시작 단조 시각(나노초)
	 * @return 경과 시간(밀리초)
	 */
	private static long elapsed(long start)
	{
		return TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
	}

	/**
	 * 시험용 문자열의 SHA-256 해시를 계산한다.
	 *
	 * @param value 해시할 문자열
	 * @return 16진수 해시
	 */
	private static String digest(String value)
	{
		try
		{
			return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(value.getBytes(StandardCharsets.UTF_8)));
		}
		catch(java.security.NoSuchAlgorithmException exception)
		{
			throw new IllegalStateException(exception);
		}
	}

	/**
	 * 측정값의 지정된 백분위를 계산한다.
	 *
	 * @param values 측정값 목록
	 * @param q      백분위 비율
	 * @return 해당 백분위 측정값
	 */
	private static long percentile(List<Long> values, double q)
	{
		if(values.isEmpty())
		{
			return -1;
		}
		var sorted = values.stream().sorted().toList();
		return sorted.get(Math.max(0, (int) Math.ceil(sorted.size() * q) - 1));
	}

	/**
	 * 입장 연결 부하 수 설정을 검증한다.
	 *
	 * @return 허용 범위의 연결 수
	 */
	private static int count()
	{
		int n = Integer.parseInt(System.getenv().getOrDefault("TRAFFICGATE_PRESENCE_LOAD_CONNECTIONS", "100"));
		if(n < WAITERS || n > 1000)
		{
			throw new IllegalArgumentException("presence load count must be 10..1000");
		}
		return n;
	}

	/**
	 * 입장 연결 관찰 시간 설정을 검증한다.
	 *
	 * @return 허용 범위의 관찰 시간(초)
	 */
	private static int observeSeconds()
	{
		int n = Integer.parseInt(System.getenv().getOrDefault("TRAFFICGATE_PRESENCE_LOAD_SECONDS", "25"));
		if(n < 25 || n > 1800)
		{
			throw new IllegalArgumentException("observation seconds must be 25..1800");
		}
		return n;
	}

	/**
	 * 입장 연결 부하 모드 설정을 검증한다.
	 *
	 * @return 검증된 부하 모드
	 */
	private static String mode()
	{
		String mode = System.getenv().getOrDefault("TRAFFICGATE_PRESENCE_LOAD_MODE", "sequential");
		if(!List.of("sequential", "burst").contains(mode))
		{
			throw new IllegalArgumentException("invalid presence load mode");
		}
		return mode;
	}

	/**
	 * 입장 연결 실패를 안전한 유형으로 분류한다.
	 *
	 * @param failure 발생한 예외
	 * @param probe   연결 관찰자
	 * @return 실패 유형
	 */
	private static String failureCategory(Throwable failure, Probe probe)
	{
		while((failure instanceof CompletionException || failure instanceof java.util.concurrent.ExecutionException)
				&& failure.getCause() != null)
		{
			failure = failure.getCause();
		}
		if(failure instanceof java.net.http.WebSocketHandshakeException handshake)
		{
			return "handshake_http_" + handshake.getResponse().statusCode();
		}
		if(probe.closeCode != null)
		{
			return "closed_" + probe.closeCode;
		}
		StringBuilder category = new StringBuilder(failure.getClass().getSimpleName());
		for(int i = 0; failure.getCause() != null && i < 3; i++)
		{
			failure = failure.getCause();
			category.append('_').append(failure.getClass().getSimpleName());
		}
		return category.toString();
	}

	/**
	 * 시험 연결의 관찰 결과를 조회한다.
	 *
	 * @return 연결 관찰 결과 목록
	 */
	private List<Map<String, Object>> connectionObservations()
	{
		List<Map<String, Object>> observations = new ArrayList<>();
		for(int i = 0; i < probes.size(); i++)
		{
			Probe probe = probes.get(i);
			WebSocket socket = sockets.get(i);
			if(probe.closed.isDone() || (socket != null && (socket.isOutputClosed() || socket.isInputClosed())))
			{
				Map<String, Object> item = new java.util.LinkedHashMap<>();
				item.put("index", i);
				item.put("close_code", probe.closeCode);
				item.put("closed_at_ms", probe.closedAtMs);
				item.put("error_type", probe.errorType);
				item.put("output_closed", socket != null && socket.isOutputClosed());
				item.put("input_closed", socket != null && socket.isInputClosed());
				observations.add(item);
				if(observations.size() >= 30)
				{
					break;
				}
			}
		}
		return observations;
	}

	/**
	 * 입장 연결 시도의 측정 결과.
	 *
	 * @param millis  연결 소요 시간(밀리초)
	 * @param outcome 연결 결과
	 * @author changyeob lee(surisuri)
	 * @version 1.0 2026-11-04
	 */
	private record OpenResult(long millis,
	                          String outcome)
	{
	}

	/**
	 * 부하 시험의 DB와 Redis가 로컬 주소인지 확인한다.
	 */
	private static void assertLocalDependencies()
	{
		String db = System.getenv().getOrDefault("TRAFFICGATE_POSTGRES_URL", "jdbc:postgresql://127.0.0.1:5432/trafficgate");
		if(!db.matches("jdbc:postgresql://127\\.0\\.0\\.1:[0-9]{1,5}/[A-Za-z0-9_-]+")
				|| !System.getenv().getOrDefault("TRAFFICGATE_REDIS_HOST", "127.0.0.1").equals("127.0.0.1"))
		{
			throw new IllegalStateException("load tests require local dependencies");
		}
	}

	/**
	 * 부하 시험용 입장 WebSocket 관찰자.
	 *
	 * @author changyeob lee(surisuri)
	 * @version 1.0 2026-11-04
	 */
	private final class Probe
			implements WebSocket.Listener
	{
		/**
		 * 연결 준비 결과를 전달할 비동기 값.
		 */
		final CompletableFuture<String> ready = new CompletableFuture<>();
		/**
		 * 연결 종료 코드를 전달할 비동기 값.
		 */
		final CompletableFuture<Integer> closed = new CompletableFuture<>();
		/**
		 * 관찰된 WebSocket 종료 코드.
		 */
		volatile Integer closeCode;
		/**
		 * 관찰된 오류의 유형.
		 */
		volatile String errorType;
		/**
		 * 시험 시작 후 연결이 종료되기까지의 시간(밀리초).
		 */
		volatile long closedAtMs;

		/**
		 * {@inheritDoc}
		 */
		@Override
		public void onOpen(WebSocket socket)
		{
			socket.request(1);
		}

		/**
		 * {@inheritDoc}
		 */
		@Override
		public CompletionStage<?> onText(WebSocket socket, CharSequence text, boolean last)
		{
			if(last && text.toString().contains("READY"))
			{
				ready.complete("READY");
			}
			socket.request(1);
			return null;
		}

		/**
		 * {@inheritDoc}
		 */
		@Override
		public CompletionStage<?> onPing(WebSocket socket, ByteBuffer data)
		{
			socket.request(1);
			return socket.sendPong(data);
		}

		/**
		 * {@inheritDoc}
		 */
		@Override
		public CompletionStage<?> onClose(WebSocket socket, int code, String reason)
		{
			closeCode = code;
			closedAtMs = elapsed(testStarted);
			closed.complete(code);
			ready.completeExceptionally(new IllegalStateException("connection closed before READY"));
			return null;
		}

		/**
		 * {@inheritDoc}
		 */
		@Override
		public void onError(WebSocket socket, Throwable error)
		{
			errorType = error.getClass().getSimpleName();
			closedAtMs = elapsed(testStarted);
			ready.completeExceptionally(error);
			closed.completeExceptionally(error);
		}
	}
}
