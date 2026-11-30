/*
 * @(#)QueueLoadIntegrationTest.java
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
import com.zaxxer.hikari.HikariDataSource;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.junit.jupiter.api.io.TempDir;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.boot.web.server.servlet.context.ServletWebServerApplicationContext;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.data.redis.core.RedisCallback;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import per.surisuri.trafficgate.TrafficGateApplication;
import per.surisuri.trafficgate.application.queue.QueueCoordinator;
import per.surisuri.trafficgate.application.queue.QueueRecoveryService;
import per.surisuri.trafficgate.application.queue.QueueWorker;
import per.surisuri.trafficgate.common.tenant.TenantContext;
import per.surisuri.trafficgate.external.redis.QueueRedisKeys;
import per.surisuri.trafficgate.external.security.GateRouteSigner;
import per.surisuri.trafficgate.external.security.VisitorIdentity;
import per.surisuri.trafficgate.interfaces.controller.v1.api.ApiExceptionHandler;
import per.surisuri.trafficgate.interfaces.security.GateRouteFilter;
import tools.jackson.databind.ObjectMapper;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.net.http.WebSocket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 로컬 전용 100 대기·10 입장 부하 기준 측정. 실제 운영 처리량을 뜻하지 않는다.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-03
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT, properties = {"trafficgate.public.origin=https://gate.test", "trafficgate.public.route-key-id=load-key", "trafficgate.public.route-signing-key=AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=", "trafficgate.public.visitor-hmac-key=AQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQE=", "trafficgate.security.code-encryption-key=AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=", "trafficgate.public.rate-limit-per-client=20000", "trafficgate.public.rate-limit-per-tenant=20000", "trafficgate.target.require-https=false", "trafficgate.worker.auto-promote=false", "trafficgate.worker.health-validity-seconds=30", "trafficgate.worker.delay-ms=2000"})
@EnabledIfEnvironmentVariable(named = "TRAFFICGATE_INTEGRATION_TESTS", matches = "true")
@EnabledIfEnvironmentVariable(named = "TRAFFICGATE_LOAD_TESTS", matches = "true")
class QueueLoadIntegrationTest
{
	/**
	 * 시험에서 사용하는 가상의 테넌트 식별자.
	 */
	private static final String TENANT = "load-" + UUID.randomUUID();
	/**
	 * 요청 제한 시험용 테넌트 식별자.
	 */
	private static final String RATE_TENANT = "load-rate-" + UUID.randomUUID();
	/**
	 * 시험용 대상 서비스 비밀.
	 */
	private static final String SECRET = "synthetic-service-secret-for-load-test-only-123456";
	/**
	 * 시험 방문자 수.
	 */
	private static final int VISITORS = 100;
	/**
	 * 시험 대상의 입장 정원.
	 */
	private static final int CAPACITY = 10;
	/**
	 * 시험용 DB 연결의 애플리케이션 이름.
	 */
	private static final String DB_APPLICATION = "trafficgate-load-" + UUID.randomUUID();

	/**
	 * 로컬 부하 시험의 동적 설정을 등록한다.
	 *
	 * @param registry 동적 속성 등록기
	 */
	@DynamicPropertySource
	static void properties(DynamicPropertyRegistry registry)
	{
		assertLocalDependencies();
		String redisPort = System.getenv().getOrDefault("TRAFFICGATE_REDIS_PORT", "6379");
		if(!redisPort.matches("[0-9]{1,5}") || Integer.parseInt(redisPort) < 1 || Integer.parseInt(redisPort) > 65535)
		{
			throw new IllegalStateException("load tests require a local Redis port");
		}
		registry.add("spring.datasource.url", () -> System.getenv().getOrDefault("TRAFFICGATE_POSTGRES_URL", "jdbc:postgresql://127.0.0.1:5432/trafficgate"));
		registry.add("spring.data.redis.host", () -> "127.0.0.1");
		registry.add("spring.data.redis.port", () -> redisPort);
		registry.add("spring.data.redis.url", () -> "redis://127.0.0.1:" + redisPort);
		registry.add("spring.datasource.hikari.data-source-properties.ApplicationName", () -> DB_APPLICATION);
		registry.add("trafficgate.worker.tenants", () -> TENANT);
		registry.add("trafficgate.public.registration-max-attempts", () -> loadAttempts());
		registry.add("trafficgate.public.registration-serialization-enabled", () -> loadSerializationEnabled());
		registry.add("trafficgate.websocket.waiting-leases-enabled", () -> waitingLeasesEnabled());
		registry.add("trafficgate.waiting-cleanup.enabled", () -> waitingCleanupEnabled());
		registry.add("trafficgate.waiting-cleanup.delay-ms", () -> waitingCleanupEnabled() ? 1000 : 60000);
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
	 * 방문자 쿠키 식별 및 검증기.
	 */
	@Autowired
	VisitorIdentity identities;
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
	 * 대기열 건강 확인과 복구 서비스.
	 */
	@Autowired
	QueueRecoveryService recovery;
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
	 * 순간 등록 부하 대상 식별자.
	 */
	final String burstTarget = "burst-" + UUID.randomUUID();
	/**
	 * WebSocket 부하 대상 식별자.
	 */
	final String socketTarget = "socket-" + UUID.randomUUID();
	/**
	 * 요청 제한 부하 대상 식별자.
	 */
	final String rateTarget = "rate-" + UUID.randomUUID();
	/**
	 * 순간 등록 부하 대상의 공개 경로 토큰.
	 */
	String burstRoute;
	/**
	 * WebSocket 부하 대상의 공개 경로 토큰.
	 */
	String socketRoute;

	/**
	 * 부하 시험 대상과 저장소 상태를 준비한다.
	 *
	 * @throws Exception 시험 준비에 실패했을 때
	 */
	@BeforeEach
	void setup() throws Exception
	{
		assertLocalDependencies();
		burstRoute = createTarget(burstTarget);
		socketRoute = createTarget(socketTarget);
		jdbc.update("INSERT INTO target_service_key (tenant_id, target_id, service_id, key_id, secret_hash) VALUES (?, ?, ?, ?, ?)", TENANT, socketTarget, "load-service", "load-key", digest(SECRET));
		worker.runTenantOnce(TENANT);
	}

	/**
	 * 부하 시험 프로세스와 저장소 자료를 정리한다.
	 *
	 * @throws Exception 시험 정리에 실패했을 때
	 */
	@AfterEach
	void cleanup() throws Exception
	{
		TenantContext.clear();
		for(String target : List.of(burstTarget, socketTarget))
		{
			for(long epoch = 1; epoch <= 8; epoch++)
			{
				QueueRedisKeys keys = QueueRedisKeys.of(TENANT, target, epoch);
				redis.delete(List.of(keys.metadata(), keys.waiting()));
			}
			jdbc.update("DELETE FROM public_gate_route WHERE tenant_id = ? AND target_id = ?", TENANT, target);
			jdbc.update("DELETE FROM queue_recovery_event WHERE tenant_id = ? AND target_id = ?", TENANT, target);
			jdbc.update("DELETE FROM queue_outbox WHERE tenant_id = ? AND target_id = ?", TENANT, target);
			jdbc.update("DELETE FROM queue_entry WHERE tenant_id = ? AND target_id = ?", TENANT, target);
			jdbc.update("DELETE FROM target_service_key WHERE tenant_id = ? AND target_id = ?", TENANT, target);
			jdbc.update("DELETE FROM target_guard WHERE tenant_id = ? AND target_id = ?", TENANT, target);
		}
		for(String kind : List.of("trafficgate:rate:", "trafficgate:target-rate:"))
		{
			String prefix = kind + "{" + digest(TENANT) + "}:";
			redis.delete(List.of(prefix + "tenant", prefix + "client:" + digest("127.0.0.1")));
		}
		jdbc.update("DELETE FROM public_gate_route WHERE tenant_id = ? AND target_id = ?", RATE_TENANT, rateTarget);
		jdbc.update("DELETE FROM target_guard WHERE tenant_id = ? AND target_id = ?", RATE_TENANT, rateTarget);
		String ratePrefix = "trafficgate:rate:{" + digest(RATE_TENANT) + "}:";
		redis.delete(List.of(ratePrefix + "tenant", ratePrefix + "client:" + digest("127.0.0.1")));
	}

	/**
	 * 두 Gate의 순간 WebSocket 접속과 대상 입장 검증 부하를 측정한다.
	 *
	 * @throws Exception 시험 실행에 실패했을 때
	 */
	@Test
	void measureBurstWebSocketsAndTargetVerificationAcrossTwoGates() throws Exception
	{
		try(ConfigurableApplicationContext second = new SpringApplicationBuilder(TrafficGateApplication.class).web(WebApplicationType.SERVLET).run("--server.port=0", "--trafficgate.public.origin=https://gate.test",
		                                                                                                                                           "--spring.datasource.url="
				                                                                                                                                           + System.getenv().getOrDefault("TRAFFICGATE_POSTGRES_URL", "jdbc:postgresql://127.0.0.1:5432/trafficgate"), "--spring.data.redis.host=127.0.0.1",
		                                                                                                                                           "--spring.data.redis.port="
				                                                                                                                                           + System.getenv().getOrDefault("TRAFFICGATE_REDIS_PORT", "6379"),
		                                                                                                                                           "--spring.datasource.hikari.data-source-properties.ApplicationName="
				                                                                                                                                           + DB_APPLICATION, "--trafficgate.public.route-key-id=load-key", "--trafficgate.public.route-signing-key=AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=", "--trafficgate.public.visitor-hmac-key=AQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQE=", "--trafficgate.security.code-encryption-key=AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=", "--trafficgate.public.rate-limit-per-client=20000", "--trafficgate.public.rate-limit-per-tenant=20000", "--trafficgate.target.require-https=false", "--trafficgate.worker.auto-promote=false",
		                                                                                                                                           "--trafficgate.websocket.waiting-leases-enabled="
				                                                                                                                                           + waitingLeasesEnabled(),
		                                                                                                                                           "--trafficgate.waiting-cleanup.enabled="
				                                                                                                                                           + waitingCleanupEnabled(),
		                                                                                                                                           "--trafficgate.waiting-cleanup.delay-ms="
				                                                                                                                                           + (
				                                                                                                                                           waitingCleanupEnabled()
				                                                                                                                                           ? 1000
				                                                                                                                                           : 60000),
		                                                                                                                                           "--trafficgate.public.registration-max-attempts="
				                                                                                                                                           + loadAttempts(),
		                                                                                                                                           "--trafficgate.public.registration-serialization-enabled="
				                                                                                                                                           + loadSerializationEnabled(), "--trafficgate.worker.health-validity-seconds=30",
		                                                                                                                                           "--trafficgate.worker.tenants="
				                                                                                                                                           + TENANT))
		{
			int otherPort = ((ServletWebServerApplicationContext) second).getWebServer().getPort();
			var visitors = new ArrayList<Visitor>();
			for(int i = 0; i < VISITORS; i++)
			{
				visitors.add(visitor(i % 2 == 0 ? port : otherPort, burstRoute));
			}
			Logger apiLogger = (Logger) LoggerFactory.getLogger(ApiExceptionHandler.class);
			Logger filterLogger = (Logger) LoggerFactory.getLogger(GateRouteFilter.class);
			ListAppender<ILoggingEvent> apiEvents = new ListAppender<>(), filterEvents = new ListAppender<>();
			apiEvents.start();
			filterEvents.start();
			apiLogger.addAppender(apiEvents);
			filterLogger.addAppender(filterEvents);
			ResourceSamples burstResources = new ResourceSamples((HikariDataSource) dataSource, second.getBean(HikariDataSource.class));
			var burstMonitor = Executors.newSingleThreadScheduledExecutor();
			long redisCommandsBefore, burstMillis;
			List<TimedResponse> burst;
			try
			{
				redisCommandsBefore = redisCommandCount();
				burstResources.start();
				burstMonitor.scheduleAtFixedRate(burstResources::sample, 0, 25, TimeUnit.MILLISECONDS);
				long burstStart = System.nanoTime();
				burst = runConcurrent(VISITORS, i -> register(
						i % 2 == 0 ? port : otherPort, burstRoute, visitors.get(i)));
				burstMillis = elapsedMs(burstStart);
			}
			finally
			{
				try
				{
					burstMonitor.shutdownNow();
					burstMonitor.awaitTermination(5, TimeUnit.SECONDS);
				}
				finally
				{
					try
					{
						burstResources.close();
					}
					finally
					{
						apiLogger.detachAppender(apiEvents);
						filterLogger.detachAppender(filterEvents);
						apiEvents.stop();
						filterEvents.stop();
					}
				}
			}
			Map<Integer, Long> burstStatuses = statusCounts(burst);
			Map<String, Long> burstFailureTypes = failureTypes(apiEvents.list, filterEvents.list);
			long redisCommandsAfter = redisCommandCount();
			long accepted = burstStatuses.getOrDefault(200, 0L);
			int databaseCount = jdbc.queryForObject("SELECT count(*) FROM queue_entry WHERE tenant_id = ? AND target_id = ?", Integer.class, TENANT, burstTarget);
			assertThat(databaseCount).isEqualTo((int) accepted);
			List<Integer> pending = new ArrayList<>();
			for(int i = 0; i < burst.size(); i++)
			{
				if(burst.get(i).status() != 200)
				{
					pending.add(i);
				}
			}
			List<Map<Integer, Long>> retryStatuses = new ArrayList<>();
			long retryStarted = System.nanoTime();
			for(int wave = 0; wave < 4 && !pending.isEmpty(); wave++)
			{
				Thread.sleep(1000);
				List<Integer> waveClients = List.copyOf(pending);
				var responses = runConcurrent(waveClients.size(), i ->
				{
					int index = waveClients.get(i);
					return register(index % 2 == 0 ? port : otherPort, burstRoute, visitors.get(index));
				});
				retryStatuses.add(statusCounts(responses));
				pending.clear();
				for(int i = 0; i < responses.size(); i++)
				{
					if(responses.get(i).status() != 200)
					{
						pending.add(waveClients.get(i));
					}
				}
			}
			long retryMillis = elapsedMs(retryStarted);
			int totalRegistered = jdbc.queryForObject("SELECT count(*) FROM queue_entry WHERE tenant_id = ? AND target_id = ?", Integer.class, TENANT, burstTarget);
			assertThat(totalRegistered).isEqualTo(VISITORS - pending.size());

			List<Visitor> socketVisitors = new ArrayList<>();
			List<UUID> entries = new ArrayList<>();
			for(int i = 0; i < VISITORS; i++)
			{
				Visitor visitor = visitor(i % 2 == 0 ? port : otherPort, socketRoute);
				socketVisitors.add(visitor);
				TenantContext.set(TENANT);
				try
				{
					entries.add(queue.register(socketTarget, identities.identify(visitor.visitorValue(), TENANT, socketTarget)));
					queue.dispatchNext(socketTarget);
				}
				finally
				{
					TenantContext.clear();
				}
			}
			CountDownLatch waiting = new CountDownLatch(VISITORS), reserved = new CountDownLatch(CAPACITY);
			List<String> errors = Collections.synchronizedList(new ArrayList<>());
			List<Long> firstEventMs = Collections.synchronizedList(new ArrayList<>());
			List<SocketProbe> probes = new ArrayList<>();
			List<WebSocket> sockets = new ArrayList<>();
			try
			{
				List<CompletableFuture<WebSocket>> connections = new ArrayList<>();
				for(int i = 0; i < VISITORS; i++)
				{
					int gatePort = i % 2 == 0 ? port : otherPort;
					SocketProbe probe = new SocketProbe(entries.get(i), waiting, reserved, errors, firstEventMs);
					probes.add(probe);
					connections.add(client.newWebSocketBuilder().header("Origin", "https://gate.test").header("Cookie", socketVisitors.get(i).visitorCookie()).buildAsync(URI.create(
							"ws://127.0.0.1:" + gatePort + gatePath(socketRoute) + "/ws"), probe));
				}
				for(var connection : connections)
				{
					sockets.add(connection.get(20, TimeUnit.SECONDS));
				}
				assertThat(waiting.await(20, TimeUnit.SECONDS)).as("100 waiting events").isTrue();
				assertThat(errors).isEmpty();
				boolean tracking = waitingLeasesEnabled();
				boolean cleanup = waitingCleanupEnabled();
				if(tracking && cleanup)
				{
					List<String> refreshClosures = Collections.synchronizedList(new ArrayList<>());
					for(int i = VISITORS - 10; i < VISITORS; i++)
					{
						CountDownLatch connected = new CountDownLatch(1);
						SocketProbe extra = new SocketProbe(entries.get(i), connected, new CountDownLatch(1), refreshClosures, new ArrayList<>());
						int gatePort = i % 2 == 0 ? port : otherPort;
						WebSocket reconnect = client.newWebSocketBuilder().header("Origin", "https://gate.test").header("Cookie", socketVisitors.get(i).visitorCookie()).buildAsync(URI.create(
								"ws://127.0.0.1:" + gatePort + gatePath(socketRoute)
										+ "/ws"), extra).get(10, TimeUnit.SECONDS);
						assertThat(connected.await(10, TimeUnit.SECONDS)).isTrue();
						reconnect.sendClose(WebSocket.NORMAL_CLOSURE, "refresh").get(5, TimeUnit.SECONDS);
					}
					org.awaitility.Awaitility.await().atMost(15, TimeUnit.SECONDS).untilAsserted(() ->
																								 {
																									 assertThat(jdbc.queryForObject("SELECT count(*) FROM waiting_connection_checkpoint WHERE tenant_id=? AND target_id=?", Integer.class, TENANT, socketTarget)).isEqualTo(10);
																									 assertThat(jdbc.queryForObject("SELECT count(*) FROM waiting_connection WHERE tenant_id=? AND target_id=? AND closed_at IS NULL AND lease_until>clock_timestamp()", Integer.class, TENANT, socketTarget)).isEqualTo(VISITORS);
																								 });
					org.awaitility.Awaitility.await().atMost(5, TimeUnit.SECONDS).untilAsserted(() ->
																								{
																									assertThat(refreshClosures).hasSize(10).allMatch(close -> close.equals("websocket closed: 1000 refresh"));
																								});
				}
				long promotionStart = System.nanoTime();
				for(int i = 0; i < CAPACITY; i++)
				{
					TenantContext.set(TENANT);
					try
					{
						assertThat(queue.promoteNext(socketTarget)).contains(entries.get(i));
						queue.dispatchNext(socketTarget);
					}
					finally
					{
						TenantContext.clear();
					}
					assertThat(occupied(socketTarget)).isLessThanOrEqualTo(CAPACITY);
				}
				assertThat(reserved.await(15, TimeUnit.SECONDS)).as("10 reservation events").isTrue();
				long promotionMillis = elapsedMs(promotionStart);
				for(int i = 0; i < CAPACITY; i++)
				{
					assertThat(probes.get(i).reservedSeen).isTrue();
					claimAndExchange(i % 2 == 0 ? port : otherPort, socketRoute, socketVisitors.get(i), entries.get(i));
				}
				var verifies = runConcurrent(100, i -> verify(
						i % 2 == 0 ? port : otherPort, socketRoute, entries.get(i % CAPACITY)));
				assertThat(occupied(socketTarget)).isEqualTo(CAPACITY);
				assertThat(jdbc.queryForObject("SELECT count(*) FROM queue_entry WHERE tenant_id = ? AND target_id = ? AND status = 'WAITING'", Integer.class, TENANT, socketTarget)).isEqualTo(
						VISITORS - CAPACITY);
				assertThat(probes.subList(CAPACITY, VISITORS)).allMatch(probe -> probe.closeCode == null);
				assertThat(errors).allMatch(error -> error.startsWith("websocket closed: 1008 "));
				assertThat(errors).hasSizeLessThanOrEqualTo(CAPACITY);
				var report = new java.util.LinkedHashMap<String, Object>();
				report.put("scenario", "local-100-waiting-10-capacity-two-gates");
				report.put("registration_serialization_enabled", loadSerializationEnabled());
				report.put("conditions", Map.of("instances", 2, "visitor_count", VISITORS, "capacity", CAPACITY, "public_rate_per_ip_per_minute", 20000, "public_rate_per_tenant_per_minute", 20000, "worker_delay_ms", 2000, "websocket_update_ms", 1000, "network", "loopback", "tls", false, "registration_max_attempts", loadAttempts()));
				report.put("burst_registration", Map.of("responses", burstStatuses, "p50_ms", percentile(burst, 0.50), "p95_ms", percentile(burst, 0.95), "p99_ms", percentile(burst, 0.99), "elapsed_ms", burstMillis, "logged_failure_types", burstFailureTypes));
				report.put("burst_resources", Map.of("samples", burstResources.samples.get(), "sample_failures", burstResources.failures.get(), "max_hikari_active", burstResources.maxActive.get(), "max_hikari_waiting_threads", burstResources.maxPoolWaiting.get(), "max_db_lock_waiters", burstResources.maxLockWaiting.get(), "max_db_connections_observed", burstResources.maxObservedDbConnections.get(), "database_commits_delta_global",
				                                     burstResources.commitsAfter
						                                     - burstResources.commitsBefore, "database_rollbacks_delta_global",
				                                     burstResources.rollbacksAfter
						                                     - burstResources.rollbacksBefore, "redis_commands_delta_global",
				                                     redisCommandsAfter - redisCommandsBefore));
				report.put("registration_retries", Map.of("waves", retryStatuses, "eventually_registered", totalRegistered, "unresolved", pending.size(), "elapsed_ms", retryMillis, "retry_spacing_ms", 1000));
				report.put("websocket", Map.of("connected", sockets.size(), "first_status_p50_ms", percentileLong(firstEventMs, .50), "first_status_p95_ms", percentileLong(firstEventMs, .95), "reservation_broadcast_ms", promotionMillis));
				report.put("waiting_lease_tracking", tracking);
				report.put("waiting_cleanup_enabled", cleanup);
				report.put("target_verify", Map.of("requests", verifies.size(), "responses", statusCounts(verifies), "p50_ms", percentile(verifies, .50), "p95_ms", percentile(verifies, .95), "p99_ms", percentile(verifies, .99)));
				report.put("default_ip_limit", measureDefaultIpLimit());
				report.put("capacity_invariant", "10 active or reserved; 90 waiting");
				report.put("note", "Synthetic local baseline, two Spring contexts in one JVM, raised public rate limits, no TLS, sequential queue seeding for WebSocket phase; not a capacity guarantee.");
				Path file = Path.of("build/reports/trafficgate-load/latest.json");
				Files.createDirectories(file.getParent());
				Files.writeString(file, json.writerWithDefaultPrettyPrinter().writeValueAsString(report));
				System.out.println("TRAFFICGATE_LOAD_RESULT " + json.writeValueAsString(report));
			}
			finally
			{
				sockets.forEach(WebSocket::abort);
			}
		}
	}

	/**
	 * 15초 동안 외부 재시도 없이 초당 20건의 등록을 제안한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	@EnabledIfEnvironmentVariable(named = "TRAFFICGATE_SUSTAINED_LOAD_TESTS", matches = "true")
	void measureSustainedArrivalsWithLiveWebSockets() throws Exception
	{
		final int requests = 300, intervalMs = 50, maxInFlight = 20;
		try(ConfigurableApplicationContext second = new SpringApplicationBuilder(TrafficGateApplication.class).web(WebApplicationType.SERVLET).run("--server.port=0", "--trafficgate.public.origin=https://gate.test",
		                                                                                                                                           "--spring.datasource.url="
				                                                                                                                                           + System.getenv().getOrDefault("TRAFFICGATE_POSTGRES_URL", "jdbc:postgresql://127.0.0.1:5432/trafficgate"), "--spring.data.redis.host=127.0.0.1",
		                                                                                                                                           "--spring.data.redis.port="
				                                                                                                                                           + System.getenv().getOrDefault("TRAFFICGATE_REDIS_PORT", "6379"),
		                                                                                                                                           "--spring.datasource.hikari.data-source-properties.ApplicationName="
				                                                                                                                                           + DB_APPLICATION, "--trafficgate.public.route-key-id=load-key", "--trafficgate.public.route-signing-key=AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=", "--trafficgate.public.visitor-hmac-key=AQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQE=", "--trafficgate.security.code-encryption-key=AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=", "--trafficgate.public.rate-limit-per-client=20000", "--trafficgate.public.rate-limit-per-tenant=20000", "--trafficgate.target.require-https=false", "--trafficgate.worker.auto-promote=false", "--trafficgate.websocket.waiting-leases-enabled=false",
		                                                                                                                                           "--trafficgate.public.registration-max-attempts="
				                                                                                                                                           + loadAttempts(),
		                                                                                                                                           "--trafficgate.public.registration-serialization-enabled="
				                                                                                                                                           + loadSerializationEnabled(), "--trafficgate.worker.health-validity-seconds=30",
		                                                                                                                                           "--trafficgate.worker.tenants="
				                                                                                                                                           + TENANT))
		{
			int otherPort = ((ServletWebServerApplicationContext) second).getWebServer().getPort();
			var users = new ArrayList<Visitor>();
			var seeded = new ArrayList<UUID>();
			for(int i = 0; i < VISITORS; i++)
			{
				Visitor visitor = visitor(i % 2 == 0 ? port : otherPort, socketRoute);
				users.add(visitor);
				TenantContext.set(TENANT);
				try
				{
					seeded.add(queue.register(socketTarget, identities.identify(visitor.visitorValue(), TENANT, socketTarget)));
					queue.dispatchNext(socketTarget);
				}
				finally
				{
					TenantContext.clear();
				}
			}
			var incoming = new ArrayList<Visitor>();
			for(int i = 0; i < requests; i++)
			{
				incoming.add(visitor(i % 2 == 0 ? port : otherPort, socketRoute));
			}
			CountDownLatch waiting = new CountDownLatch(VISITORS), reserved = new CountDownLatch(CAPACITY);
			List<String> errors = Collections.synchronizedList(new ArrayList<>());
			List<Long> firstEventMs = Collections.synchronizedList(new ArrayList<>());
			var probes = new ArrayList<SocketProbe>();
			var sockets = new ArrayList<WebSocket>();
			try
			{
				var connections = new ArrayList<CompletableFuture<WebSocket>>();
				for(int i = 0; i < VISITORS; i++)
				{
					int gatePort = i % 2 == 0 ? port : otherPort;
					var probe = new SocketProbe(seeded.get(i), waiting, reserved, errors, firstEventMs);
					probes.add(probe);
					connections.add(client.newWebSocketBuilder().header("Origin", "https://gate.test").header("Cookie", users.get(i).visitorCookie()).buildAsync(URI.create(
							"ws://127.0.0.1:" + gatePort + gatePath(socketRoute) + "/ws"), probe));
				}
				for(var connection : connections)
				{
					sockets.add(connection.get(20, TimeUnit.SECONDS));
				}
				assertThat(waiting.await(20, TimeUnit.SECONDS)).isTrue();
				assertThat(errors).isEmpty();
				HikariDataSource poolOne = dataSource.unwrap(HikariDataSource.class);
				HikariDataSource poolTwo = second.getBean(javax.sql.DataSource.class).unwrap(HikariDataSource.class);
				var metrics = new ResourceSamples(poolOne, poolTwo);
				metrics.clockTarget = socketTarget;
				long redisBefore = redisMemory();
				long redisCommandsBefore = redisCommandCount();
				var result = runSustained(incoming, otherPort, requests, intervalMs, maxInFlight, metrics);
				long redisCommandsAfter = redisCommandCount();
				long redisAfter = redisMemory();
				worker.runTenantOnce(TENANT);
				Path clockFile = Path.of("build/reports/trafficgate-load/sustained-clock-latest.json");
				var clockReport = writeClockReport(clockFile, metrics, result);
				System.out.println("TRAFFICGATE_SUSTAINED_CLOCK " + json.writeValueAsString(clockReport));
				List<String> databaseQueue = jdbc.queryForList("SELECT id::text FROM queue_entry WHERE tenant_id = ? AND target_id = ? AND status = 'WAITING' ORDER BY queue_sequence", String.class, TENANT, socketTarget);
				long epoch = jdbc.queryForObject("SELECT epoch FROM target_guard WHERE tenant_id = ? AND target_id = ?", Long.class, TENANT, socketTarget);
				QueueRedisKeys keys = QueueRedisKeys.of(TENANT, socketTarget, epoch);
				var redisQueue = redis.opsForZSet().range(keys.waiting(), 0, -1);
				assertThat(redisQueue).isNotNull();
				assertThat(new ArrayList<>(redisQueue)).containsExactlyElementsOf(databaseQueue);
				int confirmed = (int) result.statuses().getOrDefault(200, 0L).longValue();
				assertThat(databaseQueue.size()).isBetween(
						VISITORS + confirmed, VISITORS + confirmed + result.transportFailures());
				assertThat(databaseQueue.subList(0, VISITORS)).containsExactlyElementsOf(seeded.stream().map(UUID::toString).toList());
				long waitingKeyBytes = redisKeyMemory(keys.waiting());
				long unavailableMessages = probes.stream().mapToLong(p -> p.unavailableEvents.get()).sum();
				long closed = sockets.stream().filter(WebSocket::isInputClosed).count();
				assertThat(errors).isEmpty();
				assertThat(metrics.samples.get()).isPositive();
				assertThat(metrics.maxObservedDbConnections.get()).isPositive();
				for(int i = 0; i < CAPACITY; i++)
				{
					TenantContext.set(TENANT);
					try
					{
						assertThat(queue.promoteNext(socketTarget)).contains(seeded.get(i));
						queue.dispatchNext(socketTarget);
					}
					finally
					{
						TenantContext.clear();
					}
					assertThat(occupied(socketTarget)).isLessThanOrEqualTo(CAPACITY);
				}
				boolean reservationsObserved = reserved.await(15, TimeUnit.SECONDS);
				if(!reservationsObserved)
				{
					var diagnostic = Map.of("reservedRows", jdbc.queryForList("SELECT id::text,status FROM queue_entry WHERE tenant_id=? AND target_id=? AND status='RESERVED' ORDER BY queue_sequence", TENANT, socketTarget), "socketReservations", probes.stream().map(p -> p.expected
							+ "="
							+ p.reservedSeen).toList(), "errors", List.copyOf(errors), "unavailableEvents", probes.stream().mapToInt(p -> p.unavailableEvents.get()).sum());
					System.out.println(
							"TRAFFICGATE_SUSTAINED_RESERVATION_DIAGNOSTIC " + json.writeValueAsString(diagnostic));
				}
				assertThat(reservationsObserved).as("all capacity reservation events observed").isTrue();
				var reservationStatuses = probes.subList(0, CAPACITY).stream().map(p -> p.expected + "="
						+ p.reservedSeen).toList();
				assertThat(errors).as("WebSocket errors after queue reservations").isEmpty();
				assertThat(probes.subList(0, CAPACITY)).as("FIFO visitor reservations %s", reservationStatuses).allMatch(p -> p.reservedSeen);
				var report = new java.util.LinkedHashMap<String, Object>();
				report.put("scenario", "local-sustained-20-rps-15s-100-websockets");
				report.put("registration_serialization_enabled", loadSerializationEnabled());
				report.put("conditions", Map.of("instances", 2, "contexts_in_one_jvm", true, "registration_attempts", loadAttempts(), "scheduled_requests", requests, "interval_ms", intervalMs, "max_in_flight", maxInFlight, "public_rate_per_ip_per_minute", 20000, "initial_websockets", VISITORS, "auto_promotion", false));
				report.put("arrivals", Map.of("responses", result.statuses(), "generator_dropped", result.generatorDropped(), "transport_failures", result.transportFailures(), "elapsed_ms", result.elapsedMillis(), "p50_ms", percentile(result.responses(), .50), "p95_ms", percentile(result.responses(), .95), "p99_ms", percentile(result.responses(), .99), "schedule_lag_p95_ms", percentileLong(result.scheduleLags(), .95)));
				var resourceReport = new java.util.LinkedHashMap<>(metrics.report(redisBefore, redisAfter, waitingKeyBytes));
				resourceReport.put("redis_commands_delta_global", redisCommandsAfter - redisCommandsBefore);
				report.put("resources", resourceReport);
				report.put("websocket", Map.of("connected", sockets.size(), "closed_before_promotion", closed, "unavailable_messages", unavailableMessages, "first_status_p95_ms", percentileLong(firstEventMs, .95)));
				report.put("correctness", Map.of("waiting_before_promotion", databaseQueue.size(), "database_redis_order_match", true, "fifo_promotions", CAPACITY, "capacity", CAPACITY));
				report.put("note", "Local synthetic 15 second open-loop run. Public limits raised, users bootstrapped in advance, no external retries; global DB and Redis counters include unrelated activity and monitoring.");
				Path file = Path.of("build/reports/trafficgate-load/sustained-latest.json");
				Files.createDirectories(file.getParent());
				Files.writeString(file, json.writerWithDefaultPrettyPrinter().writeValueAsString(report));
				System.out.println("TRAFFICGATE_SUSTAINED_RESULT " + json.writeValueAsString(report));
			}
			finally
			{
				sockets.forEach(WebSocket::abort);
			}
		}
	}

	/**
	 * 차단 시각 관찰 자료에 대상 식별자가 포함되지 않는지 검증한다.
	 *
	 * @param directory 시험용 임시 디렉터리
	 * @throws Exception 시험 실행에 실패했을 때
	 */
	@Test
	void blockedClockEvidenceDoesNotContainTargetIdentifiers(@TempDir Path directory) throws Exception
	{
		jdbc.update("UPDATE target_guard SET clock_checked_at=clock_timestamp()-interval '20 seconds' WHERE tenant_id=? AND target_id=?", TENANT, socketTarget);
		TenantContext.set(TENANT);
		try
		{
			assertThat(recovery.checkClock(socketTarget)).isFalse();
		}
		finally
		{
			TenantContext.clear();
		}
		var pool = (HikariDataSource) dataSource;
		var result = new SustainedResult(List.of(new TimedResponse(503, 1)), List.of(0L), 0, 0, 1);
		Path report = directory.resolve("clock-report.json");
		writeClockReport(report, new ResourceSamples(pool, pool), result);
		String written = Files.readString(report);
		var recorded = json.readTree(written);
		assertThat(recorded.path("final_target").path("state").asText()).isEqualTo("TIME_BLOCKED");
		assertThat(recorded.path("final_target").path("blocked_gap_ms").asLong()).isGreaterThanOrEqualTo(20000);
		assertThat(recorded.path("responses").path("503").asInt()).isEqualTo(1);
		assertThat(written).doesNotContain(TENANT, socketTarget);
	}

	/**
	 * 부하 시험의 시각 관측 결과를 파일로 기록한다.
	 *
	 * @param file    보고서를 저장할 파일
	 * @param metrics 자원 및 시각 관측값
	 * @param result  지속 부하 시험 결과
	 * @return 기록한 보고서
	 * @throws Exception 보고서 생성 또는 기록에 실패했을 때
	 */
	private Map<String, Object> writeClockReport(Path file, ResourceSamples metrics, SustainedResult result)
			throws Exception
	{
		var report = new java.util.LinkedHashMap<String, Object>();
		report.put("registration_serialization_enabled", loadSerializationEnabled());
		report.put("responses", result.statuses());
		report.put("samples", metrics.samples.get());
		report.put("sample_failures", metrics.failures.get());
		report.put("max_clock_age_ms", metrics.maxClockAgeMillis.get());
		report.put("min_clock_age_ms", metrics.samples.get() == 0 ? null : metrics.minClockAgeMillis.get());
		report.put("max_forward_clock_step_ms", metrics.maxForwardClockStepMillis.get());
		report.put("max_backward_clock_step_ms", metrics.maxBackwardClockStepMillis.get());
		report.put("max_sample_interval_ms", metrics.maxClockSampleIntervalMillis.get());
		report.put("time_blocked_samples", metrics.clockBlockedSamples.get());
		report.put("final_target", jdbc.queryForMap("SELECT state, CAST(EXTRACT(EPOCH FROM (clock_timestamp()-clock_checked_at))*1000 AS bigint) AS clock_age_ms, CAST(EXTRACT(EPOCH FROM (clock_blocked_at-clock_checked_at))*1000 AS bigint) AS blocked_gap_ms FROM target_guard WHERE tenant_id=? AND target_id=?", TENANT, socketTarget));
		Files.createDirectories(file.getParent());
		Files.writeString(file, json.writerWithDefaultPrettyPrinter().writeValueAsString(report));
		return report;
	}

	/**
	 * 두 Gate에 일정 간격으로 등록 부하를 생성하고 자원을 관찰한다.
	 *
	 * @param visitors    등록할 방문자 목록
	 * @param otherPort   두 번째 Gate 포트
	 * @param count       요청 수
	 * @param intervalMs  요청 간격(밀리초)
	 * @param maxInFlight 동시 요청 한도
	 * @param metrics     자원 관측기
	 * @return 지속 부하 결과
	 * @throws Exception 시험 실행 또는 종료에 실패했을 때
	 */
	private SustainedResult runSustained(List<Visitor> visitors, int otherPort, int count, int intervalMs, int maxInFlight, ResourceSamples metrics)
			throws Exception
	{
		var scheduler = Executors.newScheduledThreadPool(1);
		var executor = Executors.newFixedThreadPool(maxInFlight);
		var monitoring = Executors.newSingleThreadScheduledExecutor();
		var permits = new Semaphore(maxInFlight);
		var done = new CountDownLatch(count);
		var responses = Collections.synchronizedList(new ArrayList<TimedResponse>());
		var lags = Collections.synchronizedList(new ArrayList<Long>());
		var dropped = new AtomicInteger();
		var failures = new AtomicInteger();
		long start = System.nanoTime();
		try
		{
			metrics.start();
			monitoring.scheduleAtFixedRate(metrics::sample, 0, 200, TimeUnit.MILLISECONDS);
			for(int i = 0; i < count; i++)
			{
				int index = i;
				scheduler.schedule(() ->
								   {
									   lags.add(Math.max(0, elapsedMs(start) - (long) index * intervalMs));
									   if(!permits.tryAcquire())
									   {
										   dropped.incrementAndGet();
										   done.countDown();
										   return;
									   }
									   executor.execute(() ->
														{
															try
															{
																responses.add(register(index % 2 == 0 ? port
							                                                                          : otherPort, socketRoute, visitors.get(index)));
															}
						                                    catch(Exception exception)
															{
																failures.incrementAndGet();
															}
						                                    finally
															{
																permits.release();
																done.countDown();
															}
														});
								   }, (long) i * intervalMs, TimeUnit.MILLISECONDS);
			}
			if(!done.await(45, TimeUnit.SECONDS))
			{
				throw new AssertionError("sustained load timed out");
			}
			assertThat(responses).isNotEmpty();
			return new SustainedResult(List.copyOf(responses), List.copyOf(lags), dropped.get(), failures.get(), elapsedMs(start));
		}
		finally
		{
			scheduler.shutdownNow();
			executor.shutdownNow();
			monitoring.shutdownNow();
			scheduler.awaitTermination(5, TimeUnit.SECONDS);
			executor.awaitTermination(5, TimeUnit.SECONDS);
			monitoring.awaitTermination(5, TimeUnit.SECONDS);
			metrics.close();
		}
	}

	/**
	 * Redis 서버의 전체 사용 메모리를 조회한다.
	 *
	 * @return Redis 사용 메모리(바이트)
	 */
	private long redisMemory()
	{
		var info = redis.execute((RedisCallback<java.util.Properties>) connection -> connection.serverCommands().info("memory"));
		if(info == null || info.getProperty("used_memory") == null)
		{
			throw new IllegalStateException("Redis memory statistics unavailable");
		}
		return Long.parseLong(info.getProperty("used_memory"));
	}

	/**
	 * Redis 서버의 누적 처리 명령 수를 조회한다.
	 *
	 * @return 누적 명령 수
	 */
	private long redisCommandCount()
	{
		var info = redis.execute((RedisCallback<java.util.Properties>) connection -> connection.serverCommands().info("stats"));
		if(info == null || info.getProperty("total_commands_processed") == null)
		{
			throw new IllegalStateException("Redis command statistics unavailable");
		}
		return Long.parseLong(info.getProperty("total_commands_processed"));
	}

	/**
	 * 지정한 Redis 키의 메모리 사용량을 조회한다.
	 *
	 * @param key 조회할 Redis 키
	 * @return 키 사용 메모리(바이트)
	 */
	private long redisKeyMemory(String key)
	{
		Long size = redis.execute((RedisCallback<Long>) connection ->
		{
			@SuppressWarnings("unchecked") var commands = (io.lettuce.core.api.async.RedisServerAsyncCommands<byte[], byte[]>) connection.getNativeConnection();
			try
			{
				return commands.memoryUsage(key.getBytes(StandardCharsets.UTF_8)).get(3, TimeUnit.SECONDS);
			}
			catch(Exception exception)
			{
				throw new IllegalStateException("Redis key memory statistics unavailable", exception);
			}
		});
		if(size == null)
		{
			throw new IllegalStateException("Redis key memory statistics unavailable");
		}
		return size;
	}

	/**
	 * 지속 부하 시험의 요청·발생기 결과.
	 *
	 * @param responses         요청 응답 목록
	 * @param scheduleLags      요청 예약 지연 목록
	 * @param generatorDropped  발생기가 누락한 요청 수
	 * @param transportFailures 전송 실패 수
	 * @param elapsedMillis     경과 시간(밀리초)
	 * @author changyeob lee(surisuri)
	 * @version 1.0 2026-11-03
	 */
	private record SustainedResult(List<TimedResponse> responses,
	                               List<Long> scheduleLags,
	                               int generatorDropped,
								   int transportFailures,
	                               long elapsedMillis)
	{
		/**
		 * 응답을 HTTP 상태별로 집계한다.
		 *
		 * @return 상태 코드별 응답 수
		 */
		Map<Integer, Long> statuses()
		{
			return statusCounts(responses);
		}
	}

	/**
	 * 지속 부하 중 DB 연결 및 자원 관측기.
	 *
	 * @author changyeob lee(surisuri)
	 * @version 1.0 2026-11-03
	 */
	private final class ResourceSamples
			implements AutoCloseable
	{
		/**
		 * 첫 번째 Gate의 DB 연결 풀.
		 */
		final HikariDataSource first;
		/**
		 * 두 번째 Gate의 DB 연결 풀.
		 */
		final HikariDataSource second;
		/**
		 * 관찰된 최대 활성 DB 연결 수.
		 */
		final AtomicInteger maxActive = new AtomicInteger();
		/**
		 * 관찰된 최대 연결 풀 대기 스레드 수.
		 */
		final AtomicInteger maxPoolWaiting = new AtomicInteger();
		/**
		 * 관찰된 최대 DB 잠금 대기 수.
		 */
		final AtomicInteger maxLockWaiting = new AtomicInteger();
		/**
		 * 관찰된 최대 DB 연결 수.
		 */
		final AtomicInteger maxObservedDbConnections = new AtomicInteger();
		/**
		 * 자원 관측 표본 수.
		 */
		final AtomicInteger samples = new AtomicInteger();
		/**
		 * 자원 관측 실패 수.
		 */
		final AtomicInteger failures = new AtomicInteger();
		/**
		 * 관찰된 최대 시각 확인 경과 시간(밀리초).
		 */
		final AtomicLong maxClockAgeMillis = new AtomicLong();
		/**
		 * 관찰된 최소 시각 확인 경과 시간(밀리초).
		 */
		final AtomicLong minClockAgeMillis = new AtomicLong(Long.MAX_VALUE);
		/**
		 * 관찰된 최대 전방 시각 변화(밀리초).
		 */
		final AtomicLong maxForwardClockStepMillis = new AtomicLong();
		/**
		 * 관찰된 최대 후방 시각 변화(밀리초).
		 */
		final AtomicLong maxBackwardClockStepMillis = new AtomicLong();
		/**
		 * 시각 표본 간 관찰된 최대 간격(밀리초).
		 */
		final AtomicLong maxClockSampleIntervalMillis = new AtomicLong();
		/**
		 * 시각 차단 상태로 관찰된 표본 수.
		 */
		final AtomicInteger clockBlockedSamples = new AtomicInteger();
		/**
		 * 시각 안전 부하 시험의 대상 식별자.
		 */
		String clockTarget;
		/**
		 * 이전 DB 시각 표본(밀리초).
		 */
		long previousDatabaseMillis;
		/**
		 * 이전 단조 시각 표본(나노초).
		 */
		long previousMonotonicNanos;
		/**
		 * DB 자원과 시각을 관찰할 시험용 연결.
		 */
		java.sql.Connection monitor;
		/**
		 * 관찰 시작 전 DB 커밋 수.
		 */
		long commitsBefore;
		/**
		 * 관찰 시작 전 DB 롤백 수.
		 */
		long rollbacksBefore;
		/**
		 * 관찰 종료 후 DB 커밋 수.
		 */
		long commitsAfter;
		/**
		 * 관찰 종료 후 DB 롤백 수.
		 */
		long rollbacksAfter;

		/**
		 * 두 Gate의 연결 풀을 관측할 수집기를 만든다.
		 *
		 * @param first  첫 번째 Gate 연결 풀
		 * @param second 두 번째 Gate 연결 풀
		 */
		ResourceSamples(HikariDataSource first, HikariDataSource second)
		{
			this.first = first;
			this.second = second;
		}

		/**
		 * 자원 관측용 DB 연결과 초기 통계를 준비한다.
		 *
		 * @throws Exception 관측 준비에 실패했을 때
		 */
		void start() throws Exception
		{
			var props = new java.util.Properties();
			props.setProperty("user", first.getUsername());
			props.setProperty("password", first.getPassword());
			props.setProperty("ApplicationName", "trafficgate-load-monitor");
			monitor = java.sql.DriverManager.getConnection(first.getJdbcUrl(), props);
			long[] before = transactionCounts();
			commitsBefore = before[0];
			rollbacksBefore = before[1];
		}

		/**
		 * 연결 풀·DB 잠금 및 시각 상태를 한 차례 관찰한다.
		 */
		void sample()
		{
			try
			{
				var a = first.getHikariPoolMXBean();
				var b = second.getHikariPoolMXBean();
				maxActive.accumulateAndGet(a.getActiveConnections() + b.getActiveConnections(), Math::max);
				maxPoolWaiting.accumulateAndGet(
						a.getThreadsAwaitingConnection() + b.getThreadsAwaitingConnection(), Math::max);
				try(var statement = monitor.prepareStatement("SELECT count(*), count(*) FILTER (WHERE wait_event_type = 'Lock') FROM pg_stat_activity WHERE application_name = ?"))
				{
					statement.setString(1, DB_APPLICATION);
					try(var rows = statement.executeQuery())
					{
						rows.next();
						maxObservedDbConnections.accumulateAndGet(rows.getInt(1), Math::max);
						maxLockWaiting.accumulateAndGet(rows.getInt(2), Math::max);
					}
				}
				if(clockTarget != null)
				{
					sampleClock();
				}
				samples.incrementAndGet();
			}
			catch(Exception exception)
			{
				failures.incrementAndGet();
			}
		}

		/**
		 * DB 시각과 단조 시각의 간격을 관찰한다.
		 *
		 * @throws Exception 시각 조회에 실패했을 때
		 */
		private void sampleClock() throws Exception
		{
			try(var statement = monitor.prepareStatement("SELECT clock_timestamp(), clock_checked_at, state FROM target_guard WHERE tenant_id = ? AND target_id = ?"))
			{
				statement.setString(1, TENANT);
				statement.setString(2, clockTarget);
				try(var rows = statement.executeQuery())
				{
					if(!rows.next())
					{
						throw new IllegalStateException("clock target unavailable");
					}
					long monotonic = System.nanoTime();
					long database = rows.getTimestamp(1).getTime();
					long checked = rows.getTimestamp(2).getTime();
					long age = database - checked;
					maxClockAgeMillis.accumulateAndGet(age, Math::max);
					minClockAgeMillis.accumulateAndGet(age, Math::min);
					if(previousMonotonicNanos != 0)
					{
						long elapsed = TimeUnit.NANOSECONDS.toMillis(monotonic - previousMonotonicNanos);
						long difference = database - previousDatabaseMillis - elapsed;
						maxClockSampleIntervalMillis.accumulateAndGet(elapsed, Math::max);
						maxForwardClockStepMillis.accumulateAndGet(difference, Math::max);
						maxBackwardClockStepMillis.accumulateAndGet(-difference, Math::max);
					}
					previousDatabaseMillis = database;
					previousMonotonicNanos = monotonic;
					if("TIME_BLOCKED".equals(rows.getString(3)))
					{
						clockBlockedSamples.incrementAndGet();
					}
				}
			}
		}

		/**
		 * 현재 DB의 누적 커밋·롤백 수를 조회한다.
		 *
		 * @return 커밋 수와 롤백 수 배열
		 * @throws Exception 통계 조회에 실패했을 때
		 */
		long[] transactionCounts() throws Exception
		{
			try(var statement = monitor.createStatement();
			    var rows = statement.executeQuery("SELECT xact_commit, xact_rollback FROM pg_stat_database WHERE datname = current_database()"))
			{
				if(!rows.next())
				{
					throw new IllegalStateException("database statistics unavailable");
				}
				return new long[]{rows.getLong(1), rows.getLong(2)};
			}
		}

		/**
		 * {@inheritDoc}
		 */
		@Override
		public void close() throws Exception
		{
			if(monitor != null)
			{
				try
				{
					long[] after = transactionCounts();
					commitsAfter = after[0];
					rollbacksAfter = after[1];
				}
				finally
				{
					monitor.close();
				}
			}
		}

		/**
		 * 자원 관측과 Redis 메모리 측정 결과를 정리한다.
		 *
		 * @param redisBefore 시험 전 Redis 전체 메모리
		 * @param redisAfter  시험 후 Redis 전체 메모리
		 * @param keyBytes    대기열 키 메모리
		 * @return 자원 측정 보고서
		 */
		Map<String, Object> report(long redisBefore, long redisAfter, long keyBytes)
		{
			return Map.ofEntries(Map.entry("samples", samples.get()), Map.entry("sample_failures", failures.get()), Map.entry("max_hikari_active", maxActive.get()), Map.entry("max_hikari_waiting_threads", maxPoolWaiting.get()), Map.entry("max_db_connections_observed", maxObservedDbConnections.get()), Map.entry("max_db_lock_waiters", maxLockWaiting.get()), Map.entry("database_commits_delta_global",
			                                                                                                                                                                                                                                                                                                                                                                    commitsAfter
					                                                                                                                                                                                                                                                                                                                                                                    - commitsBefore), Map.entry("database_rollbacks_delta_global",
			                                                                                                                                                                                                                                                                                                                                                                                                        rollbacksAfter
					                                                                                                                                                                                                                                                                                                                                                                                                        - rollbacksBefore), Map.entry("redis_used_memory_before_global", redisBefore), Map.entry("redis_used_memory_after_global", redisAfter), Map.entry("queue_sorted_set_bytes", keyBytes));
		}
	}

	/**
	 * 시험용 대상을 만들고 공개 경로를 발급한다.
	 *
	 * @param target 생성할 대상 식별자
	 * @return 발급된 경로 토큰
	 */
	private String createTarget(String target)
	{
		UUID route = UUID.randomUUID();
		jdbc.update("INSERT INTO target_guard (tenant_id, target_id, capacity) VALUES (?, ?, ?)", TENANT, target, CAPACITY);
		jdbc.update("INSERT INTO public_gate_route (tenant_id, target_id, route_id) VALUES (?, ?, ?)", TENANT, target, route);
		return signer.issue(TENANT, target, route, Instant.now().plusSeconds(600));
	}

	/**
	 * 기본 IP 요청 제한을 로컬 부하로 측정한다.
	 *
	 * @return 요청 제한 측정 결과
	 * @throws Exception 시험 실행에 실패했을 때
	 */
	private Map<String, Object> measureDefaultIpLimit() throws Exception
	{
		UUID routeId = UUID.randomUUID();
		jdbc.update("INSERT INTO target_guard (tenant_id, target_id, capacity) VALUES (?, ?, ?)", RATE_TENANT, rateTarget, CAPACITY);
		jdbc.update("INSERT INTO public_gate_route (tenant_id, target_id, route_id) VALUES (?, ?, ?)", RATE_TENANT, rateTarget, routeId);
		String route = signer.issue(RATE_TENANT, rateTarget, routeId, Instant.now().plusSeconds(600));
		try(ConfigurableApplicationContext limited = new SpringApplicationBuilder(TrafficGateApplication.class).web(WebApplicationType.SERVLET).run("--server.port=0", "--trafficgate.public.origin=https://gate.test",
		                                                                                                                                            "--spring.datasource.url="
				                                                                                                                                            + System.getenv().getOrDefault("TRAFFICGATE_POSTGRES_URL", "jdbc:postgresql://127.0.0.1:5432/trafficgate"), "--spring.data.redis.host=127.0.0.1", "--trafficgate.public.route-key-id=load-key",
		                                                                                                                                            "--spring.data.redis.port="
				                                                                                                                                            + System.getenv().getOrDefault("TRAFFICGATE_REDIS_PORT", "6379"), "--trafficgate.public.route-signing-key=AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=", "--trafficgate.public.visitor-hmac-key=AQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQE=", "--trafficgate.public.rate-limit-per-client=100", "--trafficgate.public.rate-limit-per-tenant=1000", "--trafficgate.worker.tenants="))
		{
			int limitedPort = ((ServletWebServerApplicationContext) limited).getWebServer().getPort();
			List<TimedResponse> responses = new ArrayList<>();
			for(int i = 0; i < 101; i++)
			{
				responses.add(timed(HttpRequest.newBuilder(uri(limitedPort, route, "/visitor")).GET().build()));
			}
			Map<Integer, Long> counts = statusCounts(responses);
			assertThat(counts).containsEntry(200, 100L).containsEntry(429, 1L);
			return Map.of("requests", 101, "client_limit_per_minute", 100, "responses", counts);
		}
	}

	/**
	 * Gate에서 방문자와 CSRF 자격을 발급받는다.
	 *
	 * @param gatePort Gate 수신 포트
	 * @param route    공개 경로 토큰
	 * @return 방문자 자격
	 * @throws Exception 요청 또는 파싱에 실패했을 때
	 */
	private Visitor visitor(int gatePort, String route) throws Exception
	{
		HttpResponse<String> response = client.send(HttpRequest.newBuilder(uri(gatePort, route, "/visitor")).GET().build(), HttpResponse.BodyHandlers.ofString());
		assertThat(response.statusCode()).isEqualTo(200);
		String visitor = response.headers().allValues("Set-Cookie").stream().filter(value -> value.startsWith("__Host-trafficgate-visitor=")).findFirst().orElseThrow().split(";", 2)[0];
		String csrfCookie = response.headers().allValues("Set-Cookie").stream().filter(value -> value.startsWith("__Host-trafficgate-csrf=")).findFirst().orElseThrow().split(";", 2)[0];
		return new Visitor(visitor, csrfCookie, json.readTree(response.body()).path("data").path("csrfToken").asText());
	}

	/**
	 * 방문자 등록 요청의 응답과 소요 시간을 측정한다.
	 *
	 * @param gatePort Gate 수신 포트
	 * @param route    공개 경로 토큰
	 * @param visitor  방문자 자격
	 * @return 측정된 HTTP 응답
	 * @throws Exception 요청에 실패했을 때
	 */
	private TimedResponse register(int gatePort, String route, Visitor visitor) throws Exception
	{
		var request = HttpRequest.newBuilder(uri(gatePort, route, "/entries")).header("Origin", "https://gate.test").header("Cookie",
		                                                                                                                    visitor.visitorCookie()
				                                                                                                                    + "; "
				                                                                                                                    + visitor.csrfCookie()).header("X-XSRF-TOKEN", visitor.csrf()).POST(HttpRequest.BodyPublishers.noBody()).build();
		return timed(request);
	}

	/**
	 * 방문자 예약을 수락하고 입장 코드를 교환한다.
	 *
	 * @param gatePort Gate 수신 포트
	 * @param route    공개 경로 토큰
	 * @param visitor  방문자 자격
	 * @param entry    대기 항목 식별자
	 * @throws Exception 요청 또는 응답 검증에 실패했을 때
	 */
	private void claimAndExchange(int gatePort, String route, Visitor visitor, UUID entry) throws Exception
	{
		var claim = HttpRequest.newBuilder(uri(gatePort, route, "/admissions/" + entry
				+ "/claim")).header("Origin", "https://gate.test").header("Cookie", visitor.visitorCookie() + "; "
				+ visitor.csrfCookie()).header("X-XSRF-TOKEN", visitor.csrf()).header("Idempotency-Key", "auto-"
				+ entry).POST(HttpRequest.BodyPublishers.noBody()).build();
		var claimed = client.send(claim, HttpResponse.BodyHandlers.ofString());
		assertThat(claimed.statusCode()).isEqualTo(200);
		String code = json.readTree(claimed.body()).path("data").path("code").asText();
		String body = json.writeValueAsString(Map.of("code", code));
		var exchange = serviceHeaders(HttpRequest.newBuilder(uri(gatePort, route, "/target/codes/exchange"))).header("Idempotency-Key",
		                                                                                                             "exchange-"
				                                                                                                             + entry).header("Content-Type", "application/json").POST(HttpRequest.BodyPublishers.ofString(body)).build();
		assertThat(client.send(exchange, HttpResponse.BodyHandlers.discarding()).statusCode()).isEqualTo(200);
	}

	/**
	 * 대상 서버 입장 검증 요청의 소요 시간을 측정한다.
	 *
	 * @param gatePort Gate 수신 포트
	 * @param route    공개 경로 토큰
	 * @param entry    입장 항목 식별자
	 * @return 측정된 HTTP 응답
	 * @throws Exception 요청에 실패했을 때
	 */
	private TimedResponse verify(int gatePort, String route, UUID entry) throws Exception
	{
		return timed(serviceHeaders(HttpRequest.newBuilder(uri(gatePort, route, "/target/admissions/" + entry
				+ "/verify"))).POST(HttpRequest.BodyPublishers.noBody()).build());
	}

	/**
	 * 시험용 대상 서비스 인증 헤더를 요청에 추가한다.
	 *
	 * @param builder HTTP 요청 빌더
	 * @return 인증 헤더가 추가된 빌더
	 */
	private HttpRequest.Builder serviceHeaders(HttpRequest.Builder builder)
	{
		return builder.header("Authorization", "Bearer "
				+ SECRET).header("X-TrafficGate-Service", "load-service").header("X-TrafficGate-Key-Id", "load-key");
	}

	/**
	 * HTTP 요청의 응답과 소요 시간을 측정한다.
	 *
	 * @param request 실행할 HTTP 요청
	 * @return 측정된 HTTP 응답
	 * @throws Exception 요청에 실패했을 때
	 */
	private TimedResponse timed(HttpRequest request) throws Exception
	{
		long started = System.nanoTime();
		int status = client.send(request, HttpResponse.BodyHandlers.discarding()).statusCode();
		return new TimedResponse(status, elapsedMs(started));
	}

	/**
	 * 번호가 부여된 요청을 동시에 실행한다.
	 *
	 * @param count   요청 수
	 * @param request 실행할 요청
	 * @return 측정된 응답 목록
	 * @throws Exception 실행 또는 대기에 실패했을 때
	 */
	private List<TimedResponse> runConcurrent(int count, IndexedRequest request) throws Exception
	{
		var executor = Executors.newFixedThreadPool(count);
		CountDownLatch start = new CountDownLatch(1);
		try
		{
			var futures = new ArrayList<java.util.concurrent.Future<TimedResponse>>();
			for(int i = 0; i < count; i++)
			{
				int index = i;
				futures.add(executor.submit(() ->
											{
												if(!start.await(10, TimeUnit.SECONDS))
												{
													throw new IllegalStateException("test start timeout");
												}
												return request.send(index);
											}));
			}
			start.countDown();
			var results = new ArrayList<TimedResponse>();
			for(var future : futures)
			{
				results.add(future.get(30, TimeUnit.SECONDS));
			}
			return results;
		}
		finally
		{
			executor.shutdownNow();
			executor.awaitTermination(5, TimeUnit.SECONDS);
		}
	}

	/**
	 * 지정한 대상의 정원 점유 수를 조회한다.
	 *
	 * @param target 대상 식별자
	 * @return 예약 및 활성 입장 수
	 */
	private int occupied(String target)
	{
		return jdbc.queryForObject("SELECT count(*) FROM queue_entry WHERE tenant_id = ? AND target_id = ? AND status IN ('ACTIVE','RESERVED')", Integer.class, TENANT, target);
	}

	/**
	 * 시험용 Gate API 주소를 만든다.
	 *
	 * @param gatePort Gate 수신 포트
	 * @param route    공개 경로 토큰
	 * @param suffix   Gate API 경로 접미사
	 * @return 구성된 URI
	 */
	private static URI uri(int gatePort, String route, String suffix)
	{
		return URI.create("http://127.0.0.1:" + gatePort + gatePath(route) + suffix);
	}

	/**
	 * 공개 경로 토큰의 Gate API 경로를 만든다.
	 *
	 * @param route 공개 경로 토큰
	 * @return Gate API 경로
	 */
	private static String gatePath(String route)
	{
		return "/api/v1/gates/" + route;
	}

	/**
	 * 단조 시각의 경과 시간을 계산한다.
	 *
	 * @param start 시작 단조 시각(나노초)
	 * @return 경과 시간(밀리초)
	 */
	private static long elapsedMs(long start)
	{
		return TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
	}

	/**
	 * API 및 필터 로그의 실패 유형을 집계한다.
	 *
	 * @param apiEvents    API 로그 이벤트
	 * @param filterEvents 필터 로그 이벤트
	 * @return 실패 유형별 횟수
	 */
	private static Map<String, Long> failureTypes(List<ILoggingEvent> apiEvents, List<ILoggingEvent> filterEvents)
	{
		var result = new java.util.TreeMap<String, Long>();
		for(ILoggingEvent event : java.util.stream.Stream.concat(apiEvents.stream(), filterEvents.stream()).toList())
		{
			String message = event.getMessage();
			if(!"Public gate request failed: eventId={}, failureType={}".equals(message)
					&& !"Public gate dependency failed: eventId={}, failureType={}".equals(message))
			{
				continue;
			}
			Object[] args = event.getArgumentArray();
			String type = args != null && args.length > 1 && args[1] instanceof String value
					              && value.matches("[A-Za-z0-9]{1,100}") ? value : "other";
			result.merge(type, 1L, Long::sum);
		}
		return result;
	}

	/**
	 * 응답 소요 시간의 지정된 백분위 값을 계산한다.
	 *
	 * @param values 측정된 응답 목록
	 * @param q      백분위 비율
	 * @return 해당 백분위 소요 시간
	 */
	private static long percentile(List<TimedResponse> values, double q)
	{
		return percentileLong(values.stream().map(TimedResponse::millis).toList(), q);
	}

	/**
	 * 정수 측정값의 지정된 백분위를 계산한다.
	 *
	 * @param values 측정값 목록
	 * @param q      백분위 비율
	 * @return 해당 백분위 측정값
	 */
	private static long percentileLong(List<Long> values, double q)
	{
		var sorted = values.stream().sorted().toList();
		return sorted.get(Math.max(0, (int) Math.ceil(sorted.size() * q) - 1));
	}

	/**
	 * 측정된 응답을 HTTP 상태별로 집계한다.
	 *
	 * @param values 측정된 응답 목록
	 * @return 상태별 응답 수
	 */
	private static Map<Integer, Long> statusCounts(List<TimedResponse> values)
	{
		return values.stream().collect(java.util.stream.Collectors.groupingBy(TimedResponse::status, java.util.TreeMap::new, java.util.stream.Collectors.counting()));
	}

	/**
	 * 시험용 문자열의 SHA-256 해시를 계산한다.
	 *
	 * @param text 해시할 문자열
	 * @return 16진수 해시
	 * @throws Exception 해시 계산에 실패했을 때
	 */
	private static String digest(String text) throws Exception
	{
		return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(text.getBytes(StandardCharsets.UTF_8)));
	}

	/**
	 * 부하 시험의 DB와 Redis가 로컬 주소인지 확인한다.
	 */
	private static void assertLocalDependencies()
	{
		String db = System.getenv().getOrDefault("TRAFFICGATE_POSTGRES_URL", "jdbc:postgresql://127.0.0.1:5432/trafficgate");
		String redisHost = System.getenv().getOrDefault("TRAFFICGATE_REDIS_HOST", "127.0.0.1");
		if(!db.matches("jdbc:postgresql://127\\.0\\.0\\.1:[0-9]{1,5}/[A-Za-z0-9_-]+") || !redisHost.equals("127.0.0.1"))
		{
			throw new IllegalStateException("load tests require local dependencies");
		}
	}

	/**
	 * 부하 시험에 설정된 등록 시도 횟수를 검증한다.
	 *
	 * @return 허용 범위의 시도 횟수
	 */
	private static int loadAttempts()
	{
		int attempts = Integer.parseInt(System.getenv().getOrDefault("TRAFFICGATE_LOAD_REGISTRATION_ATTEMPTS", "6"));
		if(attempts < 1 || attempts > 10)
		{
			throw new IllegalStateException("invalid test attempt limit");
		}
		return attempts;
	}

	/**
	 * 부하 시험의 등록 직렬화 설정을 읽는다.
	 *
	 * @return 직렬화가 켜져 있으면 true
	 */
	private static boolean loadSerializationEnabled()
	{
		String value = System.getenv().getOrDefault("TRAFFICGATE_LOAD_REGISTRATION_SERIALIZATION_ENABLED", "true");
		if(!value.equals("true") && !value.equals("false"))
		{
			throw new IllegalStateException("invalid test serialization flag");
		}
		return Boolean.parseBoolean(value);
	}

	/**
	 * 대기 연결 lease 통합 게이트를 활성화할지 확인한다.
	 *
	 * @return 환경에서 대기 lease 게이트를 켰으면 true
	 */
	private static boolean waitingLeasesEnabled()
	{
		return testFlag("TRAFFICGATE_WAITING_LEASES_ENABLED");
	}

	/**
	 * 대기 연결 정리 통합 게이트를 활성화할지 확인한다.
	 *
	 * @return 환경에서 대기 정리 게이트를 켰으면 true
	 */
	private static boolean waitingCleanupEnabled()
	{
		return testFlag("TRAFFICGATE_WAITING_CLEANUP_ENABLED");
	}

	/**
	 * 선택적 통합 게이트의 불리언 환경 변수를 읽는다.
	 *
	 * @param name 환경 변수 이름
	 * @return 게이트가 켜져 있으면 true
	 */
	private static boolean testFlag(String name)
	{
		String value = System.getenv().getOrDefault(name, "false");
		if(!value.equals("true") && !value.equals("false"))
		{
			throw new IllegalStateException("invalid test gate flag");
		}
		return Boolean.parseBoolean(value);
	}

	/**
	 * 대기 부하 시험의 방문자 자격.
	 *
	 * @param visitorCookie 방문자 쿠키
	 * @param csrfCookie    CSRF 쿠키
	 * @param csrf          CSRF 토큰
	 * @author changyeob lee(surisuri)
	 * @version 1.0 2026-11-03
	 */
	private record Visitor(String visitorCookie,
	                       String csrfCookie,
	                       String csrf)
	{
		/**
		 * 쿠키 헤더에서 방문자 값을 추출한다.
		 *
		 * @return 방문자 쿠키 값
		 */
		String visitorValue()
		{
			return visitorCookie.substring(visitorCookie.indexOf('=') + 1);
		}
	}

	/**
	 * 부하 요청의 HTTP 상태와 소요 시간.
	 *
	 * @param status HTTP 상태
	 * @param millis 요청 소요 시간(밀리초)
	 * @author changyeob lee(surisuri)
	 * @version 1.0 2026-11-03
	 */
	private record TimedResponse(int status,
	                             long millis)
	{
	}

	/**
	 * 번호를 부여한 부하 요청의 실행 계약.
	 *
	 * @author changyeob lee(surisuri)
	 * @version 1.0 2026-11-03
	 */
	@FunctionalInterface
	private interface IndexedRequest
	{
		/**
		 * 지정된 번호의 부하 요청을 실행한다.
		 *
		 * @param index 요청 번호
		 * @return 응답 상태와 소요 시간
		 * @throws Exception 요청 실행에 실패했을 때
		 */
		TimedResponse send(int index) throws Exception;
	}

	/**
	 * 대기 WebSocket 부하 시험 관찰자.
	 *
	 * @author changyeob lee(surisuri)
	 * @version 1.0 2026-11-03
	 */
	private final class SocketProbe
			implements WebSocket.Listener
	{
		/**
		 * 관찰자가 확인할 예상 대기 항목 식별자.
		 */
		final UUID expected;
		/**
		 * 대기 상태 이벤트 수신 신호.
		 */
		final CountDownLatch waiting;
		/**
		 * 예약 상태 이벤트 수신 신호.
		 */
		final CountDownLatch reserved;
		/**
		 * 시험 중 관찰된 오류 목록.
		 */
		final List<String> errors;
		/**
		 * 최초 이벤트의 경과 시간 목록.
		 */
		final List<Long> firstEvents;
		/**
		 * WebSocket 이벤트 측정을 시작한 단조 시각.
		 */
		final long start = System.nanoTime();
		/**
		 * 분할 수신된 WebSocket 메시지 조각.
		 */
		final StringBuilder fragments = new StringBuilder();
		/**
		 * 대기 상태 이벤트 관찰 여부.
		 */
		volatile boolean waitingSeen;
		/**
		 * 예약 상태 이벤트 관찰 여부.
		 */
		volatile boolean reservedSeen;
		/**
		 * 서버가 연결을 닫았다면 기록할 종료 코드.
		 */
		volatile Integer closeCode;
		/**
		 * 관찰된 장애 알림 수.
		 */
		final AtomicInteger unavailableEvents = new AtomicInteger();

		/**
		 * 대기·예약 이벤트와 오류를 수집할 관찰자를 만든다.
		 *
		 * @param expected    예상 대기 항목 식별자
		 * @param waiting     대기 이벤트 신호
		 * @param reserved    예약 이벤트 신호
		 * @param errors      관찰된 오류 목록
		 * @param firstEvents 최초 이벤트 시각 목록
		 */
		SocketProbe(UUID expected, CountDownLatch waiting, CountDownLatch reserved, List<String> errors, List<Long> firstEvents)
		{
			this.expected = expected;
			this.waiting = waiting;
			this.reserved = reserved;
			this.errors = errors;
			this.firstEvents = firstEvents;
		}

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
		public CompletionStage<?> onText(WebSocket socket, CharSequence data, boolean last)
		{
			fragments.append(data);
			if(last)
			{
				try
				{
					var event = json.readTree(fragments.toString());
					if("UNAVAILABLE".equals(event.path("type").asText()))
					{
						unavailableEvents.incrementAndGet();
					}
					if("QUEUE_STATUS".equals(event.path("type").asText()))
					{
						var info = event.path("data");
						if(!expected.toString().equals(info.path("entryId").asText()))
						{
							errors.add("incorrect admission delivered");
						}
						if(!waitingSeen && "WAITING".equals(info.path("status").asText()))
						{
							waitingSeen = true;
							firstEvents.add(elapsedMs(start));
							waiting.countDown();
						}
						if(!reservedSeen && "RESERVED".equals(info.path("status").asText()))
						{
							reservedSeen = true;
							reserved.countDown();
						}
					}
				}
				catch(Exception exception)
				{
					errors.add("invalid websocket event");
				}
				fragments.setLength(0);
			}
			socket.request(1);
			return null;
		}

		/**
		 * {@inheritDoc}
		 */
		@Override
		public CompletionStage<?> onPing(WebSocket socket, java.nio.ByteBuffer message)
		{
			socket.request(1);
			return socket.sendPong(message);
		}

		/**
		 * {@inheritDoc}
		 */
		@Override
		public void onError(WebSocket socket, Throwable error)
		{
			errors.add("websocket transport failed");
		}

		/**
		 * {@inheritDoc}
		 */
		@Override
		public CompletionStage<?> onClose(WebSocket socket, int statusCode, String reason)
		{
			closeCode = statusCode;
			errors.add("websocket closed: " + statusCode + " " + reason);
			return null;
		}
	}
}
