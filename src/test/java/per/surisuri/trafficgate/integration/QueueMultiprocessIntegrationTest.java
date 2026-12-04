/*
 * @(#)QueueMultiprocessIntegrationTest.java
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
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.transaction.support.TransactionTemplate;
import per.surisuri.trafficgate.application.queue.AdminRequestException;
import per.surisuri.trafficgate.application.queue.ClockSafetyService;
import per.surisuri.trafficgate.application.queue.QueueCoordinator;
import per.surisuri.trafficgate.application.queue.QueueRecoveryService;
import per.surisuri.trafficgate.application.queue.QueueWorker;
import per.surisuri.trafficgate.common.tenant.TenantContext;
import per.surisuri.trafficgate.domain.queue.GateRoute;
import per.surisuri.trafficgate.domain.queue.PresenceCredentialPort;
import per.surisuri.trafficgate.external.redis.QueueRedisKeys;
import per.surisuri.trafficgate.external.security.GateRouteSigner;
import per.surisuri.trafficgate.external.security.VisitorIdentity;
import tools.jackson.databind.ObjectMapper;

import javax.sql.DataSource;
import java.io.IOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.net.http.WebSocket;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.sql.Connection;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * 별도 Gate JVM과 로컬 전용 Redis 연결 차단기를 이용한다.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-04
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.NONE, properties = {
		"trafficgate.public.route-key-id=load-key",
		"trafficgate.public.route-signing-key=AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=",
		"trafficgate.worker.tenants=", "trafficgate.worker.auto-promote=false",
		"trafficgate.worker.health-validity-seconds=120",
		"trafficgate.security.presence-signing-key=AQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQE=",
		"spring.datasource.hikari.minimum-idle=0", "spring.datasource.hikari.maximum-pool-size=4"})
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
@EnabledIfEnvironmentVariable(named = "TRAFFICGATE_INTEGRATION_TESTS", matches = "true")
@EnabledIfEnvironmentVariable(named = "TRAFFICGATE_MULTIPROCESS_TESTS", matches = "true")
class QueueMultiprocessIntegrationTest
{
	/**
	 * 다중 프로세스 시험의 로컬 저장소 설정을 등록한다.
	 *
	 * @param registry 동적 속성 등록기
	 */
	@DynamicPropertySource
	static void localDependencies(DynamicPropertyRegistry registry)
	{
		String url = System.getenv().getOrDefault("TRAFFICGATE_POSTGRES_URL",
												  "jdbc:postgresql://127.0.0.1:5432/trafficgate");
		String host = System.getenv().getOrDefault("TRAFFICGATE_REDIS_HOST", "127.0.0.1");
		String port = System.getenv().getOrDefault("TRAFFICGATE_REDIS_PORT", "6379");
		if(!url.matches("jdbc:postgresql://127\\.0\\.0\\.1:[0-9]{1,5}/[A-Za-z0-9_-]+") || !host.equals("127.0.0.1")
				|| !port.matches("[0-9]{1,5}") || Integer.parseInt(port) < 1 || Integer.parseInt(port) > 65535)
		{
			throw new IllegalStateException("multiprocess test requires local dependencies");
		}
		registry.add("spring.datasource.url", () -> url);
		registry.add("spring.data.redis.host", () -> host);
		registry.add("spring.data.redis.port", () -> port);
		registry.add("spring.data.redis.url", () -> "redis://127.0.0.1:" + port);
	}

	/**
	 * 시험용 대상 서비스 비밀.
	 */
	private static final String SECRET = "multiprocess-synthetic-service-secret-123456789";
	/**
	 * 시험 대상이 속한 테넌트 식별자.
	 */
	private final String tenant = "multiprocess-" + UUID.randomUUID();
	/**
	 * 시험 대상 식별자.
	 */
	private final String target = "target-" + UUID.randomUUID();
	/**
	 * 시험용 HTTP 및 WebSocket 클라이언트.
	 */
	private final HttpClient http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(2)).build();
	/**
	 * 시험에서 시작한 Gate 프로세스 목록.
	 */
	private final List<Process> processes = new ArrayList<>();
	/**
	 * 시험에서 추가로 생성한 대상 목록.
	 */
	private final List<String> extraTargets = new ArrayList<>();
	/**
	 * 시험에서 추가로 생성한 테넌트 목록.
	 */
	private final List<String> additionalTenants = new ArrayList<>();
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
	 * 시험 요청과 응답의 JSON 처리기.
	 */
	@Autowired
	ObjectMapper json;
	/**
	 * 시각 사고 검증 및 재개 서비스.
	 */
	@Autowired
	ClockSafetyService clockSafety;
	/**
	 * 시험의 DB 트랜잭션 실행기.
	 */
	@Autowired
	TransactionTemplate transactions;
	/**
	 * 입장 연결 자격 발급·검증 계약.
	 */
	@Autowired
	PresenceCredentialPort credentials;
	/**
	 * 대기열 대상 처리 작업자.
	 */
	@Autowired
	QueueWorker localWorker;
	/**
	 * Redis 차단을 시작할 복구 서비스.
	 */
	@Autowired
	QueueRecoveryService queueRecovery;
	/**
	 * 대기열 등록·조회·승격 조정자.
	 */
	@Autowired
	QueueCoordinator coordinator;
	/**
	 * 시험용 DB 연결 공급자.
	 */
	@Autowired
	DataSource dataSource;

	/**
	 * 시험 프로세스와 저장소 자료를 정리한다.
	 *
	 * @throws Exception 프로세스 종료 또는 정리에 실패했을 때
	 */
	@AfterEach
	void cleanup() throws Exception
	{
		for(Process process : processes)
		{
			process.destroy();
		}
		for(Process process : processes)
		{
			if(!process.waitFor(5, TimeUnit.SECONDS))
			{
				process.destroyForcibly().waitFor();
			}
		}
		for(String owner : additionalTenants)
		{
			jdbc.update("DELETE FROM gate_inventory_config_audit WHERE tenant_id=?", owner);
			jdbc.update("DELETE FROM gate_inventory_config WHERE tenant_id=?", owner);
			jdbc.update("DELETE FROM gate_instance_report WHERE tenant_id=?", owner);
			List<String> tenantKeys = new ArrayList<>();
			jdbc.query("SELECT target_id,epoch FROM target_guard WHERE tenant_id=?", rs ->
			{
				for(long i = 1; i <= rs.getLong(2); i++)
				{
					QueueRedisKeys keys = QueueRedisKeys.of(owner, rs.getString(1), i);
					tenantKeys.add(keys.metadata());
					tenantKeys.add(keys.waiting());
				}
			}, owner);
			if(!tenantKeys.isEmpty())
			{
				redis.delete(tenantKeys);
			}
			jdbc.update("DELETE FROM queue_recovery_event WHERE tenant_id=?", owner);
			jdbc.update("DELETE FROM clock_recovery_event WHERE tenant_id=?", owner);
			jdbc.update("DELETE FROM queue_outbox WHERE tenant_id=?", owner);
			jdbc.update("DELETE FROM queue_entry WHERE tenant_id=?", owner);
			jdbc.update("DELETE FROM target_guard WHERE tenant_id=?", owner);
		}
		jdbc.update("DELETE FROM gate_inventory_config_audit WHERE tenant_id=?", tenant);
		jdbc.update("DELETE FROM gate_inventory_config WHERE tenant_id=?", tenant);
		jdbc.update("DELETE FROM gate_instance_report WHERE tenant_id=?", tenant);
		for(String extraTarget : extraTargets)
		{
			Long extraEpoch = jdbc.query("SELECT epoch FROM target_guard WHERE tenant_id=? AND target_id=?",
										 rs -> rs.next() ? rs.getLong(1) : null, tenant, extraTarget);
			if(extraEpoch != null)
			{
				for(long i = 1; i <= extraEpoch; i++)
				{
					QueueRedisKeys keys = QueueRedisKeys.of(tenant, extraTarget, i);
					redis.delete(List.of(keys.metadata(), keys.waiting()));
				}
			}
			jdbc.update("DELETE FROM queue_recovery_event WHERE tenant_id=? AND target_id=?", tenant, extraTarget);
			jdbc.update("DELETE FROM clock_recovery_event WHERE tenant_id=? AND target_id=?", tenant, extraTarget);
			jdbc.update("DELETE FROM queue_outbox WHERE tenant_id=? AND target_id=?", tenant, extraTarget);
			jdbc.update("DELETE FROM queue_entry WHERE tenant_id=? AND target_id=?", tenant, extraTarget);
			jdbc.update("DELETE FROM public_gate_route WHERE tenant_id=? AND target_id=?", tenant, extraTarget);
			jdbc.update("DELETE FROM target_guard WHERE tenant_id=? AND target_id=?", tenant, extraTarget);
		}
		Long epoch = jdbc.query("SELECT epoch FROM target_guard WHERE tenant_id=? AND target_id=?",
								rs -> rs.next() ? rs.getLong(1) : null, tenant, target);
		if(epoch != null)
		{
			for(long i = 1; i <= epoch; i++)
			{
				QueueRedisKeys keys = QueueRedisKeys.of(tenant, target, i);
				redis.delete(List.of(keys.metadata(), keys.waiting()));
			}
		}
		jdbc.update("DELETE FROM public_gate_route WHERE tenant_id=? AND target_id=?", tenant, target);
		jdbc.update("DELETE FROM queue_recovery_event WHERE tenant_id=? AND target_id=?", tenant, target);
		jdbc.update("DELETE FROM clock_recovery_event WHERE tenant_id=? AND target_id=?", tenant, target);
		jdbc.update("DELETE FROM queue_outbox WHERE tenant_id=? AND target_id=?", tenant, target);
		jdbc.update("DELETE FROM queue_entry WHERE tenant_id=? AND target_id=?", tenant, target);
		jdbc.update("DELETE FROM target_service_key WHERE tenant_id=? AND target_id=?", tenant, target);
		jdbc.update("DELETE FROM admin_config_audit WHERE tenant_id=? AND target_id=?", tenant, target);
		jdbc.update("DELETE FROM target_guard WHERE tenant_id=? AND target_id=?", tenant, target);
		for(String kind : List.of("trafficgate:rate:", "trafficgate:target-rate:"))
		{
			String prefix = kind + "{" + digest(tenant) + "}:";
			redis.delete(List.of(prefix + "tenant", prefix + "client:" + digest("127.0.0.1")));
		}
		redis.delete("trafficgate:admin-rate:{" + digest(tenant) + "}:client:" + digest("127.0.0.1"));
	}

	/**
	 * 두 Gate 프로세스에서 등록 중 관리자 조회가 동작하는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	@EnabledIfEnvironmentVariable(named = "TRAFFICGATE_ADMIN_MULTIPROCESS_TESTS", matches = "true")
	void administratorReadsDuringRegistrationAcrossTwoGateProcesses() throws Exception
	{
		final int waiting = 5000, active = 10, visitorCount = 100;
		String db = System.getenv().getOrDefault("TRAFFICGATE_POSTGRES_URL",
												 "jdbc:postgresql://127.0.0.1:5432/trafficgate");
		String adminToken = "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
		var targets = new ArrayList<String>();
		var routes = new ArrayList<String>();
		for(int i = 0; i < 20; i++)
		{
			String current = i == 0 ? target : "admin-multi-" + UUID.randomUUID();
			if(i != 0)
			{
				extraTargets.add(current);
			}
			targets.add(current);
			UUID routeId = UUID.randomUUID();
			jdbc.update("INSERT INTO target_guard (tenant_id,target_id,capacity,next_queue_sequence) VALUES (?,?,?,?)",
						tenant, current, active, waiting + active);
			jdbc.update(
					"INSERT INTO public_gate_route (tenant_id,target_id,route_id,landing_url) VALUES (?,?,?,'https://shop.example/landing')",
					tenant, current, routeId);
			jdbc.update(
					"INSERT INTO queue_entry (id,tenant_id,target_id,visitor_id,status,queue_sequence,epoch,active_until) "
							+ "SELECT gen_random_uuid(),?,?, 'fixture-'||n,CASE WHEN n<=? THEN 'ACTIVE' ELSE 'WAITING' END,n,1, "
							+ "CASE WHEN n<=? THEN clock_timestamp()+interval '1 hour' ELSE NULL END FROM generate_series(1,?) n",
					tenant, current, active, active, waiting + active);
			var keys = QueueRedisKeys.of(tenant, current, 1);
			redis.opsForHash().putAll(keys.metadata(),
									  Map.of("initialized", "1", "epoch", "1", "applied_sequence", "0"));
			List<org.springframework.data.redis.core.ZSetOperations.TypedTuple<String>> queue = jdbc.query(
					"SELECT id::text,queue_sequence FROM queue_entry WHERE tenant_id=? AND target_id=? AND status='WAITING' ORDER BY queue_sequence",
					(rs, row) -> new org.springframework.data.redis.core.DefaultTypedTuple<>(rs.getString(1),
																							 rs.getDouble(2)), tenant,
					current);
			assertThat(redis.opsForZSet().add(keys.waiting(), new LinkedHashSet<>(queue))).isEqualTo(waiting);
			if(i < 4)
			{
				routes.add(signer.issue(tenant, current, routeId, Instant.now().plusSeconds(600)));
			}
		}
		jdbc.update(
				"UPDATE target_guard SET clock_checked_at=clock_timestamp(),health_valid_until=clock_timestamp()+interval '30 seconds' WHERE tenant_id=?",
				tenant);
		int adminPort;
		try(ServerSocket reserved = new ServerSocket(0, 1, InetAddress.getByName("127.0.0.1")))
		{
			adminPort = reserved.getLocalPort();
		}
		String origin = "http://127.0.0.1:" + adminPort;
		try(RedisProxy proxy = new RedisProxy())
		{
			processes.add(startGate(adminPort, proxy.port(), db, "admin-multi-1", 500, 4, true, tenant, origin,
									digest(adminToken)));
			processes.add(
					startGate(0, proxy.port(), db, "admin-multi-2", 500, 4, true, tenant, origin, digest(adminToken)));
			int first = awaitGatePort(processes.get(0), "admin-multi-1"), second = awaitGatePort(processes.get(1),
																								 "admin-multi-2");
			assertThat(processes.get(0).pid()).isNotEqualTo(processes.get(1).pid());
			await().atMost(40, TimeUnit.SECONDS).untilAsserted(() ->
															   {
																   assertThat(processes).allMatch(Process::isAlive);
																   assertThat(ready(first, routes.get(0))).isTrue();
																   assertThat(ready(second, routes.get(0))).isTrue();
																   assertThat(jdbc.queryForObject(
																		   "SELECT count(*) FROM target_guard WHERE tenant_id=? AND state='RUNNING' AND epoch=1 AND health_valid_until>clock_timestamp() AND clock_checked_at>clock_timestamp()-interval '15 seconds'",
																		   Integer.class, tenant)).isEqualTo(20);
															   });
			var visitors = new ArrayList<List<Visitor>>();
			for(String route : routes)
			{
				var group = new ArrayList<Visitor>();
				for(int i = 0; i < visitorCount; i++)
				{
					group.add(visitor(i % 2 == 0 ? first : second, route));
				}
				visitors.add(group);
			}
			var rounds = new ArrayList<Map<String, Object>>();
			for(int i = 0; i < 4; i++)
			{
				rounds.add(adminMultiRound(first, second, origin, adminToken, targets, targets.get(i), routes.get(i),
										   visitors.get(i), i == 1 || i == 2));
			}
			assertThat(jdbc.queryForObject(
					"SELECT count(*) FROM target_guard WHERE tenant_id=? AND (state<>'RUNNING' OR epoch<>1)",
					Integer.class, tenant)).isZero();
			var report = new LinkedHashMap<String, Object>();
			report.put("measuredAt", Instant.now().toString());
			report.put("gates", 2);
			report.put("targets", 20);
			report.put("waitingPerTargetInitially", waiting);
			report.put("activePerTargetInitially", active);
			report.put("visitorsPerRound", visitorCount);
			report.put("rounds", rounds);
			Path output = Path.of("build/reports/trafficgate-admin-multiprocess/latest.json");
			Files.createDirectories(output.getParent());
			json.writerWithDefaultPrettyPrinter().writeValue(output.toFile(), report);
		}
	}

	/**
	 * 두 Gate에 방문자 등록과 선택적인 관리자 조회를 동시에 실행한다.
	 *
	 * @param first     첫 번째 Gate 포트
	 * @param second    두 번째 Gate 포트
	 * @param origin    관리자 요청 origin
	 * @param token     시험용 관리자 토큰
	 * @param targets   조회할 대상 목록
	 * @param current   현재 대상 식별자
	 * @param route     공개 경로 토큰
	 * @param visitors  등록할 방문자 목록
	 * @param withAdmin 관리자 조회 실행 여부
	 * @return 다중 Gate 측정 결과
	 * @throws Exception 시험 실행에 실패했을 때
	 */
	private Map<String, Object> adminMultiRound(int first, int second, String origin, String token,
												List<String> targets, String current, String route,
												List<Visitor> visitors, boolean withAdmin) throws Exception
	{
		int count = visitors.size();
		var pool = Executors.newFixedThreadPool(count + (withAdmin ? 1 : 0));
		var ready = new CountDownLatch(count + (withAdmin ? 1 : 0));
		var start = new CountDownLatch(1);
		var done = new CountDownLatch(count);
		try
		{
			var futures = new ArrayList<Future<AdminMultiSample>>();
			for(int i = 0; i < count; i++)
			{
				int gate = i % 2 == 0 ? first : second;
				Visitor v = visitors.get(i);
				futures.add(pool.submit(() ->
										{
											ready.countDown();
											if(!start.await(10, TimeUnit.SECONDS))
											{
												throw new IllegalStateException("start timeout");
											}
											try
											{
												var request = uri(gate, route, "/entries").header("Origin", origin)
														.header("Cookie", v.cookie() + "; " + v.csrfCookie()).header(
																"X-XSRF-TOKEN", v.csrf()).POST(
																HttpRequest.BodyPublishers.noBody()).build();
												long begun = System.nanoTime();
												var response = send(request);
												return new AdminMultiSample(gate == first ? 1 : 2,
																			response.statusCode(), begun,
																			System.nanoTime());
											}
											finally
											{
												done.countDown();
											}
										}));
			}
			Future<List<AdminMultiSample>> admin = withAdmin ? pool.submit(() ->
																		   {
																			   ready.countDown();
																			   if(!start.await(10, TimeUnit.SECONDS))
																			   {
																				   throw new IllegalStateException(
																						   "start timeout");
																			   }
																			   var samples = new ArrayList<AdminMultiSample>();
																			   String query = String.join("&",
																										  targets.stream()
																												  .map(id -> "targetId="
																														  + id)
																												  .toList());
																			   do
																			   {
																				   int port = samples.size() % 2 == 0
																							  ? first : second;
																				   var request = HttpRequest.newBuilder(
																								   URI.create(
																										   "http://127.0.0.1:"
																												   + port
																												   + "/api/v1/admin/queue-status?"
																												   + query))
																						   .timeout(Duration.ofSeconds(
																								   4)).header(
																								   "Authorization",
																								   "Bearer " + token)
																						   .GET().build();
																				   long begun = System.nanoTime();
																				   var response = send(request);
																				   long ended = System.nanoTime();
																				   if(response.statusCode() == 200)
																				   {
																					   var rows = json.readTree(
																							   response.body()).path(
																							   "data");
																					   assertThat(
																							   rows.size()).isEqualTo(
																							   targets.size());
																					   var seen = new HashSet<String>();
																					   for(var row : rows)
																					   {
																						   assertThat(seen.add(
																								   row.path("targetId")
																										   .asText())).isTrue();
																						   assertThat(
																								   row.path("waiting")
																										   .asLong()).isBetween(
																								   5000L, 5100L);
																						   assertThat(row.path("active")
																											  .asLong()).isEqualTo(
																								   10);
																						   assertThat(
																								   row.path("reserved")
																										   .asLong()).isZero();
																					   }
																					   assertThat(
																							   seen).containsExactlyInAnyOrderElementsOf(
																							   targets);
																				   }
																				   samples.add(new AdminMultiSample(
																						   port == first ? 1 : 2,
																						   response.statusCode(), begun,
																						   ended));
																				   if(done.getCount() == 0
																						   || samples.size() >= 50)
																				   {
																					   break;
																				   }
																				   Thread.sleep(100);
																			   }
																			   while(true);
																			   return samples;
																		   }) : null;
			assertThat(ready.await(10, TimeUnit.SECONDS)).isTrue();
			Instant roundStart = Instant.now();
			long started = System.nanoTime();
			start.countDown();
			var registrations = new ArrayList<AdminMultiSample>();
			for(var future : futures)
			{
				registrations.add(future.get(30, TimeUnit.SECONDS));
			}
			long elapsedMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started);
			var reads = admin == null ? List.<AdminMultiSample>of() : admin.get(30, TimeUnit.SECONDS);
			Instant roundEnd = Instant.now();
			assertThat(registrations).allSatisfy(sample -> assertThat(sample.status()).isIn(200, 429, 503));
			assertThat(registrations.stream().filter(sample -> sample.gate() == 1)).hasSize(count / 2);
			assertThat(registrations.stream().filter(sample -> sample.gate() == 2)).hasSize(count / 2);
			long accepted = registrations.stream().filter(sample -> sample.status() == 200).count();
			assertThat(accepted).isPositive();
			if(withAdmin)
			{
				assertThat(reads).isNotEmpty().allSatisfy(sample -> assertThat(sample.status()).isEqualTo(200));
			}
			long overlaps = reads.stream().filter(read -> registrations.stream()
							.anyMatch(registration -> read.start() < registration.end() && registration.start() < read.end()))
					.count();
			if(withAdmin)
			{
				for(int gate : List.of(1, 2))
				{
					assertThat(reads.stream().filter(read -> read.gate() == gate).anyMatch(
							read -> registrations.stream().anyMatch(registration -> read.start() < registration.end()
									&& registration.start() < read.end()))).isTrue();
				}
			}
			var retries = new ArrayList<AdminMultiSample>();
			var retryFutures = new ArrayList<Future<AdminMultiSample>>();
			for(int i = 0; i < registrations.size(); i++)
			{
				if(registrations.get(i).status() == 503)
				{
					int gate = i % 2 == 0 ? first : second;
					Visitor v = visitors.get(i);
					retryFutures.add(pool.submit(() ->
												 {
													 Thread.sleep(250);
													 var request = uri(gate, route, "/entries").header("Origin", origin)
															 .header("Cookie", v.cookie() + "; " + v.csrfCookie())
															 .header("X-XSRF-TOKEN", v.csrf()).POST(
																	 HttpRequest.BodyPublishers.noBody()).build();
													 long begun = System.nanoTime();
													 var response = send(request);
													 return new AdminMultiSample(gate == first ? 1 : 2,
																				 response.statusCode(), begun,
																				 System.nanoTime());
												 }));
				}
			}
			for(var future : retryFutures)
			{
				retries.add(future.get(30, TimeUnit.SECONDS));
			}
			assertThat(retries).allSatisfy(sample -> assertThat(sample.status()).isIn(200, 429, 503));
			accepted += retries.stream().filter(sample -> sample.status() == 200).count();
			await().atMost(20, TimeUnit.SECONDS).untilAsserted(() -> assertThat(jdbc.queryForObject(
					"SELECT state='RUNNING' AND epoch=1 AND next_operation_sequence=applied_sequence FROM target_guard WHERE tenant_id=? AND target_id=?",
					Boolean.class, tenant, current)).isTrue());
			var database = jdbc.queryForList(
					"SELECT id::text FROM queue_entry WHERE tenant_id=? AND target_id=? AND epoch=1 AND status='WAITING' ORDER BY queue_sequence",
					String.class, tenant, current);
			assertThat(database).hasSize((int) (5000 + accepted));
			var projection = redis.opsForZSet().range(QueueRedisKeys.of(tenant, current, 1).waiting(), 0, -1);
			assertThat(projection).isNotNull();
			assertThat(new ArrayList<>(projection)).containsExactlyElementsOf(database);
			assertThat(jdbc.queryForObject(
					"SELECT count(*) FROM (SELECT queue_sequence,row_number() OVER (ORDER BY queue_sequence) AS expected FROM queue_entry WHERE tenant_id=? AND target_id=? AND epoch=1 AND status='WAITING') q WHERE queue_sequence<>expected+10",
					Long.class, tenant, current)).isZero();
			assertThat(jdbc.queryForObject(
					"SELECT count(*) FROM queue_entry WHERE tenant_id=? AND target_id=? AND epoch=1 AND status IN ('ACTIVE','RESERVED')",
					Integer.class, tenant, current)).isEqualTo(10);
			var result = new LinkedHashMap<String, Object>();
			result.put("adminReadsEnabled", withAdmin);
			result.put("registrationResponses", adminMultiStatuses(registrations));
			result.put("registrationMillis", adminMultiStatistics(registrations));
			result.put("registrationResponsesByGate", adminMultiStatusesByGate(registrations));
			result.put("initialFailureTypes", adminMultiFailureTypes(roundStart, roundEnd));
			result.put("retryResponses", adminMultiStatuses(retries));
			result.put("registeredAfterRetry", accepted);
			result.put("elapsedMillis", elapsedMillis);
			result.put("adminReadCount", reads.size());
			result.put("adminReadsOverlappingRegistrations", overlaps);
			if(!reads.isEmpty())
			{
				result.put("adminResponses", adminMultiStatuses(reads));
				result.put("adminResponsesByGate", adminMultiStatusesByGate(reads));
				result.put("adminMillis", adminMultiStatistics(reads));
			}
			result.put("databaseRedisOrderMatch", true);
			return result;
		}
		finally
		{
			start.countDown();
			pool.shutdownNow();
			assertThat(pool.awaitTermination(10, TimeUnit.SECONDS)).isTrue();
		}
	}

	/**
	 * 관리자 요청 측정값을 HTTP 상태별로 집계한다.
	 *
	 * @param samples 요청 측정값 목록
	 * @return 상태별 요청 수
	 */
	private static Map<Integer, Long> adminMultiStatuses(List<AdminMultiSample> samples)
	{
		return samples.stream().collect(java.util.stream.Collectors.groupingBy(AdminMultiSample::status, TreeMap::new,
																			   java.util.stream.Collectors.counting()));
	}

	/**
	 * 지정한 시간 구간의 Gate 실패 유형을 집계한다.
	 *
	 * @param from  구간 시작 시각
	 * @param until 구간 종료 시각
	 * @return 실패 유형별 횟수
	 * @throws IOException 로그를 읽지 못했을 때
	 */
	private Map<String, Long> adminMultiFailureTypes(Instant from, Instant until) throws IOException
	{
		Map<String, Long> counts = new TreeMap<>();
		var type = java.util.regex.Pattern.compile("failureType=([A-Za-z0-9]{1,100})(?:\\s|$)");
		for(String name : List.of("admin-multi-1", "admin-multi-2"))
		{
			try(var lines = Files.lines(Path.of("build/reports/trafficgate-load", name + ".log")))
			{
				lines.filter(line -> line.contains("Public gate request failed:") || line.contains(
						"Public gate dependency failed:")).forEach(line ->
																   {
																	   int end = line.indexOf(' ');
																	   if(end <= 0)
																	   {
																		   return;
																	   }
																	   try
																	   {
																		   Instant timestamp = java.time.OffsetDateTime.parse(
																				   line.substring(0, end)).toInstant();
																		   var matcher = type.matcher(line);
																		   if(!timestamp.isBefore(from)
																				   && !timestamp.isAfter(until)
																				   && matcher.find())
																		   {
																			   counts.merge(matcher.group(1), 1L,
																							Long::sum);
																		   }
																	   }
																	   catch(java.time.format.DateTimeParseException ignored)
																	   {
																	   }
																   });
			}
		}
		return counts;
	}

	/**
	 * 관리자 요청 측정값을 Gate와 HTTP 상태별로 집계한다.
	 *
	 * @param samples 요청 측정값 목록
	 * @return Gate별 상태별 요청 수
	 */
	private static Map<Integer, Map<Integer, Long>> adminMultiStatusesByGate(List<AdminMultiSample> samples)
	{
		return samples.stream().collect(java.util.stream.Collectors.groupingBy(AdminMultiSample::gate, TreeMap::new,
																			   java.util.stream.Collectors.groupingBy(
																					   AdminMultiSample::status,
																					   TreeMap::new,
																					   java.util.stream.Collectors.counting())));
	}

	/**
	 * 관리자 요청 소요 시간의 통계를 계산한다.
	 *
	 * @param samples 요청 측정값 목록
	 * @return 요청 시간 통계
	 */
	private static Map<String, Object> adminMultiStatistics(List<AdminMultiSample> samples)
	{
		var values = samples.stream().map(sample -> (sample.end() - sample.start()) / 1_000_000.0).sorted().toList();
		return Map.of("samples", values.size(), "p50", values.get((values.size() - 1) / 2), "p95",
					  values.get((int) Math.ceil(values.size() * .95) - 1), "max", values.get(values.size() - 1));
	}

	/**
	 * 다중 Gate 관리자 요청 측정값.
	 *
	 * @param gate   Gate 번호
	 * @param status HTTP 상태
	 * @param start  요청 시작 시각
	 * @param end    요청 종료 시각
	 * @author changyeob lee(surisuri)
	 * @version 1.0 2026-11-04
	 */
	private record AdminMultiSample(int gate, int status, long start, long end)
	{
	}

	/**
	 * 갱신된 공개 경로가 두 Gate에서 허용되는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void renewedRouteIsAcceptedAcrossBothGateProcesses() throws Exception
	{
		String db = System.getenv().getOrDefault("TRAFFICGATE_POSTGRES_URL",
												 "jdbc:postgresql://127.0.0.1:5432/trafficgate");
		String adminToken = "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
		UUID routeId = UUID.randomUUID();
		jdbc.update("INSERT INTO target_guard (tenant_id,target_id,capacity) VALUES (?,?,1)", tenant, target);
		jdbc.update(
				"INSERT INTO public_gate_route (tenant_id,target_id,route_id,landing_url,expires_at) VALUES (?,?,?,'https://shop.example/landing',clock_timestamp()-interval '1 day')",
				tenant, target, routeId);
		String oldToken = signer.issue(tenant, target, routeId, Instant.now().plusSeconds(600));
		String expiredToken = signer.issue(tenant, target, routeId, Instant.now().minusSeconds(60));
		int adminPort;
		try(ServerSocket reserved = new ServerSocket(0, 1, InetAddress.getByName("127.0.0.1")))
		{
			adminPort = reserved.getLocalPort();
		}
		String origin = "http://127.0.0.1:" + adminPort;
		try(RedisProxy proxy = new RedisProxy())
		{
			processes.add(startGate(adminPort, proxy.port(), db, "renew-gate-1", 500, 4, true, tenant, origin,
									digest(adminToken)));
			processes.add(startGate(0, proxy.port(), db, "renew-gate-2"));
			int first = awaitGatePort(processes.get(0), "renew-gate-1"), second = awaitGatePort(processes.get(1),
																								"renew-gate-2");
			await().atMost(40, TimeUnit.SECONDS).untilAsserted(() ->
															   {
																   assertThat(processes).allMatch(Process::isAlive);
																   assertThat(ready(first, oldToken)).isTrue();
																   assertThat(ready(second, oldToken)).isTrue();
															   });
			for(int port : List.of(first, second))
			{
				assertThat(send(uri(port, expiredToken, "/visitor").GET().build()).statusCode()).isEqualTo(404);
			}
			String body = json.writeValueAsString(Map.of("routeId", routeId));
			var renewed = send(HttpRequest.newBuilder(
							URI.create(origin + "/api/v1/admin/targets/" + target + "/routes/renew")).timeout(
							Duration.ofSeconds(4)).header("Authorization", "Bearer " + adminToken).header("Origin", origin)
									   .header("Content-Type", "application/json")
									   .POST(HttpRequest.BodyPublishers.ofString(body)).build());
			assertThat(renewed.statusCode()).isEqualTo(200);
			var data = json.readTree(renewed.body()).path("data");
			assertThat(data.path("extended").asBoolean()).isTrue();
			String aliasUrl = data.path("target").path("waitingUrl").asText();
			assertThat(aliasUrl).isEqualTo(origin + "/" + target);
			var resolved = send(HttpRequest.newBuilder(URI.create(origin + "/api/v1/public-routes/" + target)).timeout(
					Duration.ofSeconds(4)).GET().build());
			assertThat(resolved.statusCode()).isEqualTo(200);
			String newToken = json.readTree(resolved.body()).path("data").asText();
			for(int port : List.of(first, second))
			{
				assertThat(send(uri(port, oldToken, "/visitor").GET().build()).statusCode()).isEqualTo(200);
				assertThat(send(uri(port, newToken, "/visitor").GET().build()).statusCode()).isEqualTo(200);
				assertThat(send(uri(port, expiredToken, "/visitor").GET().build()).statusCode()).isEqualTo(404);
			}
			assertThat(jdbc.queryForObject(
					"SELECT count(*) FROM admin_config_audit WHERE tenant_id=? AND target_id=? AND action='ROUTE_RENEW' AND route_id=?",
					Integer.class, tenant, target, routeId)).isEqualTo(1);
		}
	}

	/**
	 * 서비스 키 교체가 두 Gate에 반영되는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void serviceKeyRotationIsSharedByBothGateProcesses() throws Exception
	{
		String db = System.getenv().getOrDefault("TRAFFICGATE_POSTGRES_URL",
												 "jdbc:postgresql://127.0.0.1:5432/trafficgate");
		String adminToken = "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
		UUID routeId = UUID.randomUUID();
		jdbc.update("INSERT INTO target_guard (tenant_id,target_id,capacity) VALUES (?,?,1)", tenant, target);
		jdbc.update("INSERT INTO public_gate_route (tenant_id,target_id,route_id,landing_url) VALUES (?,?,?,?)", tenant,
					target, routeId, "https://shop.example/landing");
		jdbc.update(
				"INSERT INTO target_service_key (tenant_id,target_id,service_id,key_id,secret_hash) VALUES (?,?,?,?,?)",
				tenant, target, "load-service", "load-key", digest(SECRET));
		String route = signer.issue(tenant, target, routeId, Instant.now().plusSeconds(600));
		int adminPort;
		try(ServerSocket reserved = new ServerSocket(0, 1, InetAddress.getByName("127.0.0.1")))
		{
			adminPort = reserved.getLocalPort();
		}
		String adminOrigin = "http://127.0.0.1:" + adminPort;
		try(RedisProxy proxy = new RedisProxy())
		{
			processes.add(startGate(adminPort, proxy.port(), db, "rotation-gate-1", 500, 4, true, tenant, adminOrigin,
									digest(adminToken)));
			processes.add(startGate(0, proxy.port(), db, "rotation-gate-2"));
			int firstPort = awaitGatePort(processes.get(0), "rotation-gate-1");
			int secondPort = awaitGatePort(processes.get(1), "rotation-gate-2");
			assertThat(firstPort).isEqualTo(adminPort);
			await().atMost(40, TimeUnit.SECONDS).pollInterval(Duration.ofMillis(200)).untilAsserted(() ->
																									{
																										assertThat(
																												processes).allMatch(
																												Process::isAlive);
																										assertThat(
																												state()).isEqualTo(
																												"RUNNING");
																										assertThat(
																												ready(firstPort,
																													  route)).isTrue();
																										assertThat(
																												ready(secondPort,
																													  route)).isTrue();
																									});
			Visitor firstVisitor = visitor(secondPort, route);
			UUID firstAdmission = registerEventually(secondPort, route, firstVisitor);
			await().atMost(10, TimeUnit.SECONDS).untilAsserted(
					() -> assertThat(statusIds("RESERVED")).containsExactly(firstAdmission));
			String code = claimAndExchange(secondPort, route, firstVisitor, firstAdmission);
			Visitor waitingVisitor = visitor(secondPort, route);
			UUID waitingAdmission = registerEventually(secondPort, route, waitingVisitor);
			await().atMost(10, TimeUnit.SECONDS).untilAsserted(() ->
															   {
																   assertThat(statusIds("ACTIVE")).containsExactly(
																		   firstAdmission);
																   assertThat(statusIds("WAITING")).containsExactly(
																		   waitingAdmission);
																   for(int port : List.of(firstPort, secondPort))
																   {
																	   assertThat(send(service(uri(port, route,
																								   "/target/admissions/"
																										   + firstAdmission
																										   + "/verify")).POST(
																					   HttpRequest.BodyPublishers.noBody())
																							   .build()).statusCode()).isEqualTo(
																			   200);
																   }
															   });
			var oldPresenceResponse = send(service(
					uri(firstPort, route, "/target/admissions/" + firstAdmission + "/presence-credential")).POST(
					HttpRequest.BodyPublishers.noBody()).build());
			assertThat(oldPresenceResponse.statusCode()).isEqualTo(200);
			String oldPresenceCredential = json.readTree(oldPresenceResponse.body()).path("data").path("credential")
					.asText();
			String adminPath = adminOrigin + "/api/v1/admin/targets/" + target + "/service-keys";
			String request = json.writeValueAsString(Map.of("routeId", routeId, "serviceId", "load-service"));
			var issued = send(HttpRequest.newBuilder(URI.create(adminPath)).timeout(Duration.ofSeconds(4)).header(
							"Authorization", "Bearer " + adminToken).header("Origin", adminOrigin).header("Content-Type",
																										  "application/json")
									  .POST(HttpRequest.BodyPublishers.ofString(request)).build());
			assertThat(issued.statusCode()).isEqualTo(200);
			var replacement = json.readTree(issued.body()).path("data");
			String newKeyId = replacement.path("keyId").asText();
			String newSecret = replacement.path("serviceSecret").asText();
			for(int port : List.of(firstPort, secondPort))
			{
				var response = send(service(uri(port, route, "/target/admissions/" + firstAdmission + "/verify"),
											newKeyId, newSecret).POST(HttpRequest.BodyPublishers.noBody()).build());
				assertThat(response.statusCode()).isEqualTo(200);
			}
			var revoked = send(HttpRequest.newBuilder(URI.create(adminPath + "/load-key/revoke")).timeout(
							Duration.ofSeconds(4)).header("Authorization", "Bearer " + adminToken).header("Origin", adminOrigin)
									   .header("Content-Type", "application/json")
									   .POST(HttpRequest.BodyPublishers.ofString(request)).build());
			assertThat(revoked.statusCode()).isEqualTo(200);
			for(int port : List.of(firstPort, secondPort))
			{
				assertThat(send(service(uri(port, route, "/target/admissions/" + firstAdmission + "/verify")).POST(
						HttpRequest.BodyPublishers.noBody()).build()).statusCode()).isEqualTo(401);
				assertThat(send(service(uri(port, route, "/target/admissions/" + firstAdmission + "/verify"), newKeyId,
										newSecret).POST(HttpRequest.BodyPublishers.noBody())
										.build()).statusCode()).isEqualTo(200);
				assertThat(send(service(
						uri(port, route, "/target/admissions/" + firstAdmission + "/presence-credential")).POST(
						HttpRequest.BodyPublishers.noBody()).build()).statusCode()).isEqualTo(401);
				assertThat(send(service(
						uri(port, route, "/target/admissions/" + firstAdmission + "/presence-credential"), newKeyId,
						newSecret).POST(HttpRequest.BodyPublishers.noBody()).build()).statusCode()).isEqualTo(200);
				var rejectedRetry = send(service(uri(port, route, "/target/codes/exchange")).header("Content-Type",
																									"application/json")
												 .header("Idempotency-Key", "exchange-" + firstAdmission)
												 .POST(HttpRequest.BodyPublishers.ofString(
														 json.writeValueAsString(Map.of("code", code)))).build());
				assertThat(rejectedRetry.statusCode()).isEqualTo(401);
				var retry = send(service(uri(port, route, "/target/codes/exchange"), newKeyId, newSecret).header(
								"Content-Type", "application/json").header("Idempotency-Key", "exchange-" + firstAdmission)
										 .POST(HttpRequest.BodyPublishers.ofString(
												 json.writeValueAsString(Map.of("code", code)))).build());
				assertThat(retry.statusCode()).isEqualTo(200);
				assertThat(json.readTree(retry.body()).path("data").path("admissionId").asText()).isEqualTo(
						firstAdmission.toString());
			}
			var presence = new PresenceProbe();
			WebSocket socket = presenceSocket(secondPort, route, presence);
			try
			{
				socket.sendText(json.writeValueAsString(Map.of("type", "AUTH", "credential", oldPresenceCredential)),
								true).get(5, TimeUnit.SECONDS);
				assertThat(presence.ready.get(8, TimeUnit.SECONDS)).contains("READY");
			}
			finally
			{
				socket.sendClose(WebSocket.NORMAL_CLOSURE, "test complete").get(5, TimeUnit.SECONDS);
			}
			assertThat(send(service(uri(secondPort, route, "/target/admissions/" + firstAdmission + "/release")).POST(
					HttpRequest.BodyPublishers.noBody()).build()).statusCode()).isEqualTo(401);
			assertThat(statusIds("ACTIVE")).containsExactly(firstAdmission);
			assertThat(statusIds("WAITING")).containsExactly(waitingAdmission);
			assertThat(send(service(uri(firstPort, route, "/target/admissions/" + firstAdmission + "/release"),
									newKeyId, newSecret).POST(HttpRequest.BodyPublishers.noBody())
									.build()).statusCode()).isEqualTo(200);
			await().atMost(10, TimeUnit.SECONDS).untilAsserted(
					() -> assertThat(statusIds("RESERVED")).containsExactly(waitingAdmission));
			var audit = send(HttpRequest.newBuilder(URI.create(adminPath + "/audit")).timeout(Duration.ofSeconds(4))
									 .header("Authorization", "Bearer " + adminToken).GET().build());
			assertThat(audit.statusCode()).isEqualTo(200);
			assertThat(audit.body()).contains("KEY_ISSUE", "KEY_REVOKE", newKeyId, "load-key").doesNotContain(newSecret,
																											  SECRET);
		}
	}

	/**
	 * Redis 반영 후 Gate가 종료돼도 outbox를 중복 없이 재적용하는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void gateCrashAfterRedisApplyReplaysCommittedOutboxWithoutDuplicates() throws Exception
	{
		assertThat(jdbc.queryForObject("SHOW lock_timeout", String.class)).isEqualTo("4s");
		String db = System.getenv().getOrDefault("TRAFFICGATE_POSTGRES_URL",
												 "jdbc:postgresql://127.0.0.1:5432/trafficgate");
		UUID routeId = UUID.randomUUID();
		jdbc.update("INSERT INTO target_guard (tenant_id,target_id,capacity) VALUES (?,?,1)", tenant, target);
		jdbc.update("INSERT INTO public_gate_route (tenant_id,target_id,route_id) VALUES (?,?,?)", tenant, target,
					routeId);
		String route = signer.issue(tenant, target, routeId, Instant.now().plusSeconds(600));
		try(RedisProxy proxy = new RedisProxy())
		{
			// 작업자 없이 두 Gate를 시작해 테스트가 반영 지점을 명시적으로 제어한다.
			processes.add(startGate(0, proxy.port(), db, "outbox-crash-1", 500, 4, false, ""));
			processes.add(startGate(0, proxy.port(), db, "outbox-crash-2", 500, 4, false, ""));
			int firstPort = awaitGatePort(processes.get(0), "outbox-crash-1");
			int secondPort = awaitGatePort(processes.get(1), "outbox-crash-2");
			localWorker.runTenantOnce(tenant);
			await().atMost(10, TimeUnit.SECONDS).untilAsserted(() ->
															   {
																   assertThat(state()).isEqualTo("RUNNING");
																   assertThat(ready(firstPort, route)).isTrue();
																   assertThat(ready(secondPort, route)).isTrue();
															   });
			Visitor firstVisitor = visitor(firstPort, route), secondVisitor = visitor(firstPort, route);
			var firstRegistration = register(firstPort, route, firstVisitor);
			assertThat(firstRegistration.statusCode()).isEqualTo(200);
			UUID first = UUID.fromString(json.readTree(firstRegistration.body()).path("data").path("entryId").asText());
			long originalEpoch = epoch();
			QueueRedisKeys keys = QueueRedisKeys.of(tenant, target, originalEpoch);
			var operation = jdbc.queryForMap(
					"SELECT id,payload_digest FROM queue_outbox WHERE tenant_id=? AND target_id=? AND epoch=? AND operation_sequence=1",
					tenant, target, originalEpoch);
			UUID operationId = (UUID) operation.get("id");
			try(Connection outboxLock = dataSource.getConnection())
			{
				outboxLock.setAutoCommit(false);
				try(var statement = outboxLock.prepareStatement(
						"SELECT id FROM queue_outbox WHERE tenant_id=? AND target_id=? AND id=? FOR UPDATE"))
				{
					statement.setString(1, tenant);
					statement.setString(2, target);
					statement.setObject(3, operationId);
					try(var rows = statement.executeQuery())
					{
						assertThat(rows.next()).isTrue();
					}
				}
				var pending = http.sendAsync(uri(firstPort, route, "/entries").header("Origin", "https://gate.test")
													 .header("Cookie",
															 secondVisitor.cookie() + "; " + secondVisitor.csrfCookie())
													 .header("X-XSRF-TOKEN", secondVisitor.csrf())
													 .POST(HttpRequest.BodyPublishers.noBody()).build(),
											 HttpResponse.BodyHandlers.ofString());
				await().atMost(4, TimeUnit.SECONDS).pollInterval(Duration.ofMillis(25)).untilAsserted(() ->
																									  {
																										  assertThat(
																												  redis.opsForHash()
																														  .get(keys.metadata(),
																															   "applied_sequence")).isEqualTo(
																												  "1");
																										  assertThat(
																												  jdbc.queryForObject(
																														  "SELECT count(*) FROM pg_stat_activity WHERE application_name=? AND wait_event_type='Lock' AND query ILIKE '%UPDATE queue_outbox%'",
																														  Integer.class,
																														  "trafficgate-outbox-crash-1")).isEqualTo(
																												  1);
																									  });
				assertThat(jdbc.queryForObject(
						"SELECT applied_sequence FROM target_guard WHERE tenant_id=? AND target_id=?", Long.class,
						tenant, target)).isZero();
				assertThat(jdbc.queryForObject("SELECT state FROM queue_outbox WHERE id=?", String.class,
											   operationId)).isEqualTo("PENDING");
				assertThat(redis.opsForHash().get(keys.metadata(), "last_operation_id")).isEqualTo(
						operationId.toString());
				assertThat(redis.opsForHash().get(keys.metadata(), "last_digest")).isEqualTo(
						operation.get("payload_digest"));
				assertThat(redis.opsForZSet().range(keys.waiting(), 0, -1)).containsExactly(first.toString());
				long killStarted = System.nanoTime();
				assertThat(processes.get(0).destroyForcibly().waitFor(5, TimeUnit.SECONDS)).isTrue();
				assertThat(pending.handle((response, error) -> response == null ? -1 : response.statusCode())
								   .get(5, TimeUnit.SECONDS)).isNotEqualTo(200);
				var blockedStatus = http.sendAsync(uri(secondPort, route, "/entries/me").timeout(Duration.ofSeconds(10))
														   .header("Cookie", firstVisitor.cookie()).GET().build(),
												   HttpResponse.BodyHandlers.ofString());
				await().atMost(2, TimeUnit.SECONDS).pollInterval(Duration.ofMillis(25)).until(
						() -> blockedStatus.isDone() || jdbc.queryForObject(
								"SELECT count(*) FROM pg_stat_activity WHERE application_name=? AND wait_event_type='Lock'",
								Integer.class, "trafficgate-outbox-crash-2") > 0);
				boolean survivorWaited = !blockedStatus.isDone();
				// Gate가 죽어도 PostgreSQL 자체가 잠금 대기를 제한해 행 잠금을 반환해야 한다.
				await().atMost(8, TimeUnit.SECONDS).pollInterval(Duration.ofMillis(100)).untilAsserted(() -> assertThat(
						jdbc.queryForObject("SELECT count(*) FROM pg_stat_activity WHERE application_name=?",
											Integer.class, "trafficgate-outbox-crash-1")).isZero());
				long cleanupMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - killStarted);
				assertThat(blockedStatus.get(5, TimeUnit.SECONDS).statusCode()).isEqualTo(503);
				outboxLock.rollback();
				assertThat(jdbc.queryForObject(
						"SELECT applied_sequence FROM target_guard WHERE tenant_id=? AND target_id=?", Long.class,
						tenant, target)).isZero();
				assertThat(jdbc.queryForObject("SELECT state FROM queue_outbox WHERE id=?", String.class,
											   operationId)).isEqualTo("PENDING");
				assertThat(jdbc.queryForObject("SELECT count(*) FROM queue_entry WHERE tenant_id=? AND target_id=?",
											   Integer.class, tenant, target)).isEqualTo(1);
				System.out.println("TRAFFICGATE_OUTBOX_CRASH_RESULT survivor_waited_for_lock=" + survivorWaited
										   + " backend_cleanup_ms=" + cleanupMillis);
			}
			var secondRegistration = register(secondPort, route, secondVisitor);
			assertThat(secondRegistration.statusCode()).isEqualTo(200);
			UUID second = UUID.fromString(json.readTree(secondRegistration.body()).path("data").path("entryId")
												  .asText());
			TenantContext.set(tenant);
			try
			{
				assertThat(coordinator.dispatchNext(target)).isTrue();
			}
			finally
			{
				TenantContext.clear();
			}
			assertThat(epoch()).isEqualTo(originalEpoch);
			assertThat(
					jdbc.queryForObject("SELECT applied_sequence FROM target_guard WHERE tenant_id=? AND target_id=?",
										Long.class, tenant, target)).isEqualTo(2L);
			assertThat(jdbc.queryForObject(
					"SELECT count(*) FROM queue_outbox WHERE tenant_id=? AND target_id=? AND state='COMPLETED'",
					Integer.class, tenant, target)).isEqualTo(2);
			assertThat(statusIds("WAITING")).containsExactly(first, second);
			assertThat(redis.opsForZSet().range(keys.waiting(), 0, -1)).containsExactly(first.toString(),
																						second.toString());
			var retry = register(secondPort, route, secondVisitor);
			assertThat(retry.statusCode()).isEqualTo(200);
			assertThat(json.readTree(retry.body()).path("data").path("entryId").asText()).isEqualTo(second.toString());
			TenantContext.set(tenant);
			try
			{
				assertThat(coordinator.promoteNext(target)).contains(first);
				assertThat(coordinator.dispatchNext(target)).isTrue();
			}
			finally
			{
				TenantContext.clear();
			}
			assertThat(statusIds("RESERVED")).containsExactly(first);
			assertThat(statusIds("WAITING")).containsExactly(second);
			assertThat(redis.opsForZSet().range(keys.waiting(), 0, -1)).containsExactly(second.toString());
		}
	}

	/**
	 * outbox 잠금 시간 초과만으로 복구를 시작하지 않고 안전하게 재적용하는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void outboxLockTimeoutDoesNotStartRedisRecoveryAndReplaysSafely() throws Exception
	{
		jdbc.update("INSERT INTO target_guard (tenant_id,target_id,capacity) VALUES (?,?,1)", tenant, target);
		localWorker.runTenantOnce(tenant);
		long originalEpoch = epoch();
		UUID first;
		TenantContext.set(tenant);
		try
		{
			first = coordinator.register(target, "lock-timeout-visitor");
		}
		finally
		{
			TenantContext.clear();
		}
		UUID operationId = jdbc.queryForObject(
				"SELECT id FROM queue_outbox WHERE tenant_id=? AND target_id=? AND epoch=? AND operation_sequence=1",
				UUID.class, tenant, target, originalEpoch);
		Integer recoveryCount = jdbc.queryForObject(
				"SELECT count(*) FROM queue_recovery_event WHERE tenant_id=? AND target_id=?", Integer.class, tenant,
				target);
		QueueRedisKeys keys = QueueRedisKeys.of(tenant, target, originalEpoch);
		var executor = Executors.newSingleThreadExecutor();
		try(Connection outboxLock = dataSource.getConnection())
		{
			outboxLock.setAutoCommit(false);
			try(var statement = outboxLock.prepareStatement(
					"SELECT id FROM queue_outbox WHERE tenant_id=? AND target_id=? AND id=? FOR UPDATE"))
			{
				statement.setString(1, tenant);
				statement.setString(2, target);
				statement.setObject(3, operationId);
				try(var rows = statement.executeQuery())
				{
					assertThat(rows.next()).isTrue();
				}
			}
			var processing = executor.submit(() -> localWorker.runTenantOnce(tenant));
			await().atMost(4, TimeUnit.SECONDS).pollInterval(Duration.ofMillis(25)).untilAsserted(
					() -> assertThat(redis.opsForHash().get(keys.metadata(), "applied_sequence")).isEqualTo("1"));
			processing.get(8, TimeUnit.SECONDS);
			assertThat(state()).isEqualTo("RUNNING");
			assertThat(epoch()).isEqualTo(originalEpoch);
			assertThat(
					jdbc.queryForObject("SELECT count(*) FROM queue_recovery_event WHERE tenant_id=? AND target_id=?",
										Integer.class, tenant, target)).isEqualTo(recoveryCount);
			assertThat(
					jdbc.queryForObject("SELECT applied_sequence FROM target_guard WHERE tenant_id=? AND target_id=?",
										Long.class, tenant, target)).isZero();
			assertThat(jdbc.queryForObject("SELECT state FROM queue_outbox WHERE id=?", String.class,
										   operationId)).isEqualTo("PENDING");
			assertThat(redis.opsForZSet().range(keys.waiting(), 0, -1)).containsExactly(first.toString());
			outboxLock.rollback();
			localWorker.runTenantOnce(tenant);
			assertThat(state()).isEqualTo("RUNNING");
			assertThat(epoch()).isEqualTo(originalEpoch);
			assertThat(
					jdbc.queryForObject("SELECT applied_sequence FROM target_guard WHERE tenant_id=? AND target_id=?",
										Long.class, tenant, target)).isEqualTo(1L);
			assertThat(jdbc.queryForObject("SELECT state FROM queue_outbox WHERE id=?", String.class,
										   operationId)).isEqualTo("COMPLETED");
			assertThat(redis.opsForZSet().range(keys.waiting(), 0, -1)).containsExactly(first.toString());
		}
		finally
		{
			executor.shutdownNow();
			executor.awaitTermination(5, TimeUnit.SECONDS);
		}
	}

	/**
	 * 보호 대상이 Redis를 잃은 실제 V25 Gate의 초기화를 거부하는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	@EnabledIfEnvironmentVariable(named = "TRAFFICGATE_LEGACY_GATE_JAR", matches = ".+")
	void protectedTargetRejectsARealV25GateResetWhenOnlyThatGateLosesRedis() throws Exception
	{
		Path legacyJar = Path.of(System.getenv("TRAFFICGATE_LEGACY_GATE_JAR"));
		assertThat(legacyJar).isRegularFile();
		try(var jar = new java.util.jar.JarFile(legacyJar.toFile()))
		{
			assertThat(jar.getEntry("BOOT-INF/classes/db/migration/V25__redis_blocked_guard.sql")).isNotNull();
			assertThat(jar.getEntry("BOOT-INF/classes/db/migration/V26__protect_recovery_transition.sql")).isNull();
		}
		String db = System.getenv().getOrDefault("TRAFFICGATE_POSTGRES_URL",
												 "jdbc:postgresql://127.0.0.1:5432/trafficgate");
		UUID routeId = UUID.randomUUID();
		jdbc.update("INSERT INTO target_guard (tenant_id,target_id,capacity) VALUES (?,?,1)", tenant, target);
		jdbc.update("INSERT INTO public_gate_route (tenant_id,target_id,route_id) VALUES (?,?,?)", tenant, target,
					routeId);
		String route = signer.issue(tenant, target, routeId, Instant.now().plusSeconds(600));
		try(RedisProxy currentRedis = new RedisProxy();
			RedisProxy legacyRedis = new RedisProxy())
		{
			List<String> currentOptions = List.of("--trafficgate.worker.auto-promote=false",
												  "--trafficgate.worker.preserve-on-redis-unavailable=true");
			List<String> legacyOptions = List.of("--spring.flyway.enabled=false",
												 "--trafficgate.worker.auto-promote=false",
												 "--trafficgate.worker.preserve-on-redis-unavailable=false");
			processes.add(startGate(0, currentRedis.port(), db, "protected-current", 500, 4, true, tenant, null, null,
									currentOptions));
			int currentPort = awaitGatePort(processes.get(0), "protected-current");
			await().atMost(30, TimeUnit.SECONDS).untilAsserted(() ->
															   {
																   assertThat(ready(currentPort, route)).isTrue();
																   assertThat(jdbc.queryForObject(
																		   "SELECT recovery_requires_recheck AND state='RUNNING' AND health_valid_until>clock_timestamp() FROM target_guard WHERE tenant_id=? AND target_id=?",
																		   Boolean.class, tenant, target)).isTrue();
															   });
			processes.add(startGate(0, legacyRedis.port(), db, "protected-v25", 500, 4, true, tenant, null, null,
									legacyOptions, legacyJar));
			int legacyPort = awaitGatePort(processes.get(1), "protected-v25");
			await().atMost(20, TimeUnit.SECONDS).untilAsserted(() -> assertThat(ready(legacyPort, route)).isTrue());
			Visitor first = visitor(currentPort, route), second = visitor(currentPort, route);
			UUID firstEntry = registerEventually(currentPort, route, first), secondEntry = registerEventually(
					currentPort, route, second);
			await().atMost(10, TimeUnit.SECONDS).untilAsserted(() -> assertThat(jdbc.queryForObject(
					"SELECT next_operation_sequence=applied_sequence FROM target_guard WHERE tenant_id=? AND target_id=?",
					Boolean.class, tenant, target)).isTrue());
			long originalEpoch = epoch();
			int originalRecoveryEvents = jdbc.queryForObject(
					"SELECT count(*) FROM queue_recovery_event WHERE tenant_id=? AND target_id=?", Integer.class,
					tenant, target);
			legacyRedis.block();
			Path legacyLog = Path.of("build/reports/trafficgate-load/protected-v25.log");
			await().atMost(15, TimeUnit.SECONDS).pollInterval(Duration.ofMillis(200)).untilAsserted(
					() -> assertThat(Files.readString(legacyLog)).contains(
							"failureType=DataIntegrityViolationException"));
			assertThat(processes).allMatch(Process::isAlive);
			assertThat(state()).isEqualTo("RUNNING");
			assertThat(epoch()).isEqualTo(originalEpoch);
			assertThat(statusIds("WAITING")).containsExactly(firstEntry, secondEntry);
			assertThat(
					jdbc.queryForObject("SELECT count(*) FROM queue_recovery_event WHERE tenant_id=? AND target_id=?",
										Integer.class, tenant, target)).isEqualTo(originalRecoveryEvents);
			assertThat(send(uri(currentPort, route, "/entries/me").header("Cookie", first.cookie()).GET()
									.build()).statusCode()).isEqualTo(200);
			currentRedis.block();
			await().atMost(15, TimeUnit.SECONDS).untilAsserted(() -> assertThat(state()).isEqualTo("REDIS_BLOCKED"));
			assertThat(epoch()).isEqualTo(originalEpoch);
			assertThat(statusIds("WAITING")).containsExactly(firstEntry, secondEntry);
			legacyRedis.unblock();
			currentRedis.unblock();
			await().atMost(20, TimeUnit.SECONDS).untilAsserted(() ->
															   {
																   assertThat(state()).isEqualTo("RUNNING");
																   assertThat(epoch()).isEqualTo(originalEpoch);
																   assertThat(statusIds("WAITING")).containsExactly(
																		   firstEntry, secondEntry);
																   assertThat(redis.opsForZSet()
																					  .range(QueueRedisKeys.of(tenant,
																											   target,
																											   originalEpoch)
																									 .waiting(), 0,
																							 -1)).containsExactly(
																		   firstEntry.toString(),
																		   secondEntry.toString());
																   assertThat(send(uri(currentPort, route,
																					   "/entries/me").header("Cookie",
																											 first.cookie())
																						   .GET()
																						   .build()).statusCode()).isEqualTo(
																		   200);
															   });
		}
	}

	/**
	 * 테넌트 보호가 개별 표시가 없는 대상을 실제 V25 Gate로부터 보호하는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	@EnabledIfEnvironmentVariable(named = "TRAFFICGATE_LEGACY_GATE_JAR", matches = ".+")
	void tenantBarrierProtectsUnarmedTargetAgainstRealV25Gate() throws Exception
	{
		Path legacyJar = Path.of(System.getenv("TRAFFICGATE_LEGACY_GATE_JAR"));
		try(var jar = new java.util.jar.JarFile(legacyJar.toFile()))
		{
			assertThat(jar.getEntry("BOOT-INF/classes/db/migration/V25__redis_blocked_guard.sql")).isNotNull();
			assertThat(jar.getEntry("BOOT-INF/classes/db/migration/V26__protect_recovery_transition.sql")).isNull();
		}
		String db = System.getenv().getOrDefault("TRAFFICGATE_POSTGRES_URL",
												 "jdbc:postgresql://127.0.0.1:5432/trafficgate");
		UUID routeId = UUID.randomUUID();
		jdbc.update("INSERT INTO target_guard (tenant_id,target_id,capacity) VALUES (?,?,1)", tenant, target);
		jdbc.update("INSERT INTO public_gate_route (tenant_id,target_id,route_id) VALUES (?,?,?)", tenant, target,
					routeId);
		String route = signer.issue(tenant, target, routeId, Instant.now().plusSeconds(600));
		try(RedisProxy proxy = new RedisProxy())
		{
			List<String> options = List.of("--spring.flyway.enabled=false", "--trafficgate.worker.auto-promote=false",
										   "--trafficgate.worker.preserve-on-redis-unavailable=false");
			processes.add(startGate(0, proxy.port(), db, "barrier-v25", 500, 4, true, tenant, null, null, options,
									legacyJar));
			int port = awaitGatePort(processes.get(0), "barrier-v25");
			await().atMost(30, TimeUnit.SECONDS).untilAsserted(() -> assertThat(ready(port, route)).isTrue());
			UUID first = registerEventually(port, route, visitor(port, route));
			UUID second = registerEventually(port, route, visitor(port, route));
			await().atMost(10, TimeUnit.SECONDS).untilAsserted(() -> assertThat(jdbc.queryForObject(
					"SELECT next_operation_sequence=applied_sequence FROM target_guard WHERE tenant_id=? AND target_id=?",
					Boolean.class, tenant, target)).isTrue());
			long originalEpoch = epoch();
			assertThat(jdbc.queryForObject(
					"SELECT recovery_requires_recheck FROM target_guard WHERE tenant_id=? AND target_id=?",
					Boolean.class, tenant, target)).isFalse();
			assertThat(jdbc.queryForObject("SELECT activate_tenant_recovery_policy(?,CAST(? AS uuid))", String.class,
										   tenant, UUID.randomUUID().toString())).isEqualTo("ACTIVATED");
			proxy.block();
			Path log = Path.of("build/reports/trafficgate-load/barrier-v25.log");
			await().atMost(15, TimeUnit.SECONDS).pollInterval(Duration.ofMillis(200)).untilAsserted(
					() -> assertThat(Files.readString(log)).contains("failureType=DataIntegrityViolationException"));
			assertThat(epoch()).isEqualTo(originalEpoch);
			assertThat(statusIds("WAITING")).containsExactly(first, second);
			assertThat(jdbc.queryForObject(
					"SELECT recovery_requires_recheck FROM target_guard WHERE tenant_id=? AND target_id=?",
					Boolean.class, tenant, target)).isFalse();
			proxy.unblock();
			await().atMost(20, TimeUnit.SECONDS).untilAsserted(() ->
															   {
																   assertThat(ready(port, route)).isTrue();
																   assertThat(redis.opsForZSet()
																					  .range(QueueRedisKeys.of(tenant,
																											   target,
																											   originalEpoch)
																									 .waiting(), 0,
																							 -1)).containsExactly(
																		   first.toString(), second.toString());
															   });
		}
		finally
		{
			if(!processes.isEmpty())
			{
				processes.get(0).destroyForcibly();
				processes.get(0).waitFor(5, TimeUnit.SECONDS);
			}
			jdbc.update("DELETE FROM tenant_recovery_policy_audit WHERE tenant_id=?", tenant);
			jdbc.update("DELETE FROM tenant_recovery_policy WHERE tenant_id=?", tenant);
		}
	}

	/**
	 * 진입 관측이 각 Gate에 국한되고 재시작 시 초기화되는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void ingressObservationsRemainLocalToEachGateAndResetOnRestart() throws Exception
	{
		String db = System.getenv().getOrDefault("TRAFFICGATE_POSTGRES_URL",
												 "jdbc:postgresql://127.0.0.1:5432/trafficgate");
		String primary = "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA", alternate = "AQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQE";
		UUID routeId = UUID.randomUUID();
		jdbc.update("INSERT INTO target_guard (tenant_id,target_id,capacity) VALUES (?,?,1)", tenant, target);
		jdbc.update("INSERT INTO public_gate_route (tenant_id,target_id,route_id) VALUES (?,?,?)", tenant, target,
					routeId);
		String route = signer.issue(tenant, target, routeId, Instant.now().plusSeconds(600));
		int first, second;
		try(ServerSocket reserved = new ServerSocket(0, 1, InetAddress.getByName("127.0.0.1")))
		{
			first = reserved.getLocalPort();
		}
		do
		{
			try(ServerSocket reserved = new ServerSocket(0, 1, InetAddress.getByName("127.0.0.1")))
			{
				second = reserved.getLocalPort();
			}
		}
		while(first == second);
		String firstOrigin = "http://127.0.0.1:" + first, secondOrigin = "http://127.0.0.1:" + second;
		List<String> options = List.of("--trafficgate.websocket.waiting-leases-enabled=true",
									   "--trafficgate.waiting-ingress.enabled=true",
									   "--trafficgate.waiting-ingress.token-hash=" + digest(primary),
									   "--trafficgate.waiting-ingress.alternate-token-hash=" + digest(alternate),
									   "--trafficgate.worker.auto-promote=false");
		try(RedisProxy proxy = new RedisProxy())
		{
			processes.add(startGate(first, proxy.port(), db, "ingress-metrics-a", 500, 4, true, tenant, firstOrigin,
									digest(primary), options));
			processes.add(startGate(second, proxy.port(), db, "ingress-metrics-b", 500, 4, true, tenant, secondOrigin,
									digest(primary), options));
			awaitGatePort(processes.get(0), "ingress-metrics-a");
			awaitGatePort(processes.get(1), "ingress-metrics-b");
			assertThat(send(uri(first, route, "/visitor").header("X-TrafficGate-Ingress-Token", primary).GET()
									.build()).statusCode()).isEqualTo(200);
			for(int i = 0; i < 2; i++)
			{
				assertThat(send(uri(second, route, "/visitor").header("X-TrafficGate-Ingress-Token", alternate).GET()
										.build()).statusCode()).isEqualTo(200);
			}
			var firstData = json.readTree(send(HttpRequest.newBuilder(
							URI.create(firstOrigin + "/api/v1/admin/waiting-ingress")).header("Authorization",
																							  "Bearer " + primary).GET()
													   .build()).body()).path("data").path("metrics");
			var secondData = json.readTree(send(HttpRequest.newBuilder(
							URI.create(secondOrigin + "/api/v1/admin/waiting-ingress")).header("Authorization",
																							   "Bearer " + primary).GET()
														.build()).body()).path("data").path("metrics");
			assertThat(firstData.path("primaryAccepted").asLong()).isEqualTo(1);
			assertThat(firstData.path("alternateAccepted").asLong()).isZero();
			assertThat(secondData.path("primaryAccepted").asLong()).isZero();
			assertThat(secondData.path("alternateAccepted").asLong()).isEqualTo(2);
			assertThat(firstData.path("observationId").asText()).isNotEqualTo(
					secondData.path("observationId").asText());
			processes.get(0).destroyForcibly();
			assertThat(processes.get(0).waitFor(5, TimeUnit.SECONDS)).isTrue();
			processes.add(
					startGate(first, proxy.port(), db, "ingress-metrics-restart", 500, 4, true, tenant, firstOrigin,
							  digest(primary), options));
			awaitGatePort(processes.get(2), "ingress-metrics-restart");
			var restarted = json.readTree(send(HttpRequest.newBuilder(
							URI.create(firstOrigin + "/api/v1/admin/waiting-ingress")).header("Authorization",
																							  "Bearer " + primary).GET()
													   .build()).body()).path("data").path("metrics");
			var untouched = json.readTree(send(HttpRequest.newBuilder(
							URI.create(secondOrigin + "/api/v1/admin/waiting-ingress")).header("Authorization",
																							   "Bearer " + primary).GET()
													   .build()).body()).path("data").path("metrics");
			assertThat(restarted.path("observationId").asText()).isNotEqualTo(firstData.path("observationId").asText());
			assertThat(restarted.path("primaryAccepted").asLong()).isZero();
			assertThat(restarted.path("alternateAccepted").asLong()).isZero();
			assertThat(untouched.path("observationId").asText()).isEqualTo(secondData.path("observationId").asText());
			assertThat(untouched.path("alternateAccepted").asLong()).isEqualTo(2);
		}
	}

	/**
	 * 단계적 키 교체 동안 두 Gate가 겹치는 진입 키를 허용하는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void twoGatesAcceptOverlappingIngressKeysDuringAStagedRotation() throws Exception
	{
		String db = System.getenv().getOrDefault("TRAFFICGATE_POSTGRES_URL",
												 "jdbc:postgresql://127.0.0.1:5432/trafficgate");
		String old = "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA", next = "AQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQE";
		UUID routeId = UUID.randomUUID();
		jdbc.update("INSERT INTO target_guard (tenant_id,target_id,capacity) VALUES (?,?,1)", tenant, target);
		jdbc.update("INSERT INTO public_gate_route (tenant_id,target_id,route_id) VALUES (?,?,?)", tenant, target,
					routeId);
		String route = signer.issue(tenant, target, routeId, Instant.now().plusSeconds(600));
		String common = "--trafficgate.waiting-ingress.token-hash=";
		try(RedisProxy proxy = new RedisProxy())
		{
			List<String> oldOnly = List.of("--trafficgate.websocket.waiting-leases-enabled=true",
										   "--trafficgate.waiting-ingress.enabled=true", common + digest(old),
										   "--trafficgate.worker.auto-promote=false");
			List<String> both = List.of("--trafficgate.websocket.waiting-leases-enabled=true",
										"--trafficgate.waiting-ingress.enabled=true", common + digest(old),
										"--trafficgate.waiting-ingress.alternate-token-hash=" + digest(next),
										"--trafficgate.worker.auto-promote=false");
			List<String> newOnly = List.of("--trafficgate.websocket.waiting-leases-enabled=true",
										   "--trafficgate.waiting-ingress.enabled=true", common + digest(next),
										   "--trafficgate.worker.auto-promote=false");
			processes.add(startGate(0, proxy.port(), db, "ingress-old", 500, 4, true, tenant, null, null, oldOnly));
			processes.add(startGate(0, proxy.port(), db, "ingress-both-a", 500, 4, true, tenant, null, null, both));
			int oldPort = awaitGatePort(processes.get(0), "ingress-old"), bothA = awaitGatePort(processes.get(1),
																								"ingress-both-a");
			for(int port : List.of(oldPort, bothA))
			{
				assertThat(send(uri(port, route, "/visitor").header("X-TrafficGate-Ingress-Token", old).GET()
										.build()).statusCode()).isEqualTo(200);
			}
			assertThat(send(uri(oldPort, route, "/visitor").header("X-TrafficGate-Ingress-Token", next).GET()
									.build()).statusCode()).isEqualTo(403);
			assertThat(send(uri(bothA, route, "/visitor").header("X-TrafficGate-Ingress-Token", next).GET()
									.build()).statusCode()).isEqualTo(200);
			processes.get(0).destroyForcibly();
			assertThat(processes.get(0).waitFor(5, TimeUnit.SECONDS)).isTrue();
			processes.add(startGate(0, proxy.port(), db, "ingress-both-b", 500, 4, true, tenant, null, null, both));
			int bothB = awaitGatePort(processes.get(2), "ingress-both-b");
			for(int port : List.of(bothA, bothB))
			{
				for(String token : List.of(old, next))
				{
					assertThat(send(uri(port, route, "/visitor").header("X-TrafficGate-Ingress-Token", token).GET()
											.build()).statusCode()).isEqualTo(200);
				}
			}
			processes.get(1).destroyForcibly();
			assertThat(processes.get(1).waitFor(5, TimeUnit.SECONDS)).isTrue();
			processes.add(startGate(0, proxy.port(), db, "ingress-new-a", 500, 4, true, tenant, null, null, newOnly));
			int newA = awaitGatePort(processes.get(3), "ingress-new-a");
			assertThat(send(uri(bothB, route, "/visitor").header("X-TrafficGate-Ingress-Token", next).GET()
									.build()).statusCode()).isEqualTo(200);
			assertThat(send(uri(newA, route, "/visitor").header("X-TrafficGate-Ingress-Token", old).GET()
									.build()).statusCode()).isEqualTo(403);
			processes.get(2).destroyForcibly();
			assertThat(processes.get(2).waitFor(5, TimeUnit.SECONDS)).isTrue();
			processes.add(startGate(0, proxy.port(), db, "ingress-new-b", 500, 4, true, tenant, null, null, newOnly));
			int newB = awaitGatePort(processes.get(4), "ingress-new-b");
			for(int port : List.of(newA, newB))
			{
				assertThat(send(uri(port, route, "/visitor").header("X-TrafficGate-Ingress-Token", next).GET()
										.build()).statusCode()).isEqualTo(200);
				assertThat(send(uri(port, route, "/visitor").header("X-TrafficGate-Ingress-Token", old).GET()
										.build()).statusCode()).isEqualTo(403);
			}
		}
	}

	/**
	 * 독립 보고 Gate의 설정과 중지된 Gate의 오래된 보고가 표시되는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void independentlyReportingGatesExposeSettingsAndStoppedGateBecomesStale() throws Exception
	{
		String db = System.getenv().getOrDefault("TRAFFICGATE_POSTGRES_URL",
												 "jdbc:postgresql://127.0.0.1:5432/trafficgate");
		String adminToken = "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
		int adminPort, firstAdminPort;
		try(ServerSocket reserved = new ServerSocket(0, 1, InetAddress.getByName("127.0.0.1")))
		{
			adminPort = reserved.getLocalPort();
		}
		do
		{
			try(ServerSocket reserved = new ServerSocket(0, 1, InetAddress.getByName("127.0.0.1")))
			{
				firstAdminPort = reserved.getLocalPort();
			}
		}
		while(firstAdminPort == adminPort);
		String origin = "http://127.0.0.1:" + adminPort;
		String firstOrigin = "http://127.0.0.1:" + firstAdminPort;
		try(RedisProxy proxy = new RedisProxy())
		{
			var firstOptions = List.of("--trafficgate.instance-report.enabled=true",
									   "--trafficgate.instance-report.tenant=" + tenant,
									   "--trafficgate.instance-report.slot=gate-a",
									   "--trafficgate.instance-report.expected-slots=old-setting",
									   "--trafficgate.worker.preserve-on-redis-unavailable=true",
									   "--trafficgate.worker.auto-promote=false",
									   "--trafficgate.websocket.waiting-leases-enabled=true");
			var secondOptions = List.of("--trafficgate.instance-report.enabled=true",
										"--trafficgate.instance-report.tenant=" + tenant,
										"--trafficgate.instance-report.slot=gate-b",
										"--trafficgate.instance-report.expected-slots=gate-a,gate-b",
										"--trafficgate.worker.preserve-on-redis-unavailable=false",
										"--trafficgate.worker.auto-promote=false",
										"--trafficgate.websocket.waiting-leases-enabled=false");
			processes.add(
					startGate(firstAdminPort, proxy.port(), db, "instance-report-1", 500, 4, true, tenant, firstOrigin,
							  digest(adminToken), firstOptions));
			processes.add(startGate(adminPort, proxy.port(), db, "instance-report-2", 500, 4, true, "", origin,
									digest(adminToken), secondOptions));
			awaitGatePort(processes.get(0), "instance-report-1");
			awaitGatePort(processes.get(1), "instance-report-2");
			var firstConfig = send(HttpRequest.newBuilder(
							URI.create(firstOrigin + "/api/v1/admin/gate-inventory/config")).header("Authorization",
																									"Bearer " + adminToken)
										   .GET().build());
			assertThat(json.readTree(firstConfig.body()).path("data").path("slots").get(0).asText()).isEqualTo(
					"old-setting");
			var save = send(HttpRequest.newBuilder(URI.create(origin + "/api/v1/admin/gate-inventory/config")).header(
							"Authorization", "Bearer " + adminToken).header("Origin", origin).header("Content-Type",
																									 "application/json")
									.PUT(HttpRequest.BodyPublishers.ofString(
											"{\"expectedVersion\":0,\"slots\":[\"gate-a\",\"gate-b\"]}")).build());
			assertThat(save.statusCode()).isEqualTo(200);
			for(String endpoint : List.of(firstOrigin, origin))
			{
				var config = send(HttpRequest.newBuilder(URI.create(endpoint + "/api/v1/admin/gate-inventory/config"))
										  .header("Authorization", "Bearer " + adminToken).GET().build());
				assertThat(config.statusCode()).isEqualTo(200);
				var shared = json.readTree(config.body()).path("data");
				assertThat(shared.path("source").asText()).isEqualTo("DATABASE");
				assertThat(shared.path("version").asInt()).isEqualTo(1);
				assertThat(shared.path("slots").get(0).asText()).isEqualTo("gate-a");
			}
			await().atMost(30, TimeUnit.SECONDS).untilAsserted(() ->
															   {
																   assertThat(jdbc.queryForObject(
																		   "SELECT count(*) FROM gate_instance_report WHERE tenant_id=? AND worker_started_at IS NOT NULL",
																		   Integer.class, tenant)).isEqualTo(2);
																   assertThat(jdbc.queryForObject(
																		   "SELECT count(*) FROM gate_instance_report WHERE tenant_id=? AND preserve_enabled AND worker_configured",
																		   Integer.class, tenant)).isEqualTo(1);
																   assertThat(jdbc.queryForObject(
																		   "SELECT count(*) FROM gate_instance_report WHERE tenant_id=? AND NOT preserve_enabled AND NOT worker_configured",
																		   Integer.class, tenant)).isEqualTo(1);
																   assertThat(jdbc.queryForObject(
																		   "SELECT waiting_leases_enabled FROM gate_instance_report WHERE tenant_id=? AND deployment_slot='gate-a'",
																		   Boolean.class, tenant)).isTrue();
																   assertThat(jdbc.queryForObject(
																		   "SELECT waiting_leases_enabled FROM gate_instance_report WHERE tenant_id=? AND deployment_slot='gate-b'",
																		   Boolean.class, tenant)).isFalse();
																   assertThat(jdbc.queryForObject(
																		   "SELECT count(*) FROM gate_instance_report WHERE tenant_id=? AND application_version='0.0.1-SNAPSHOT'",
																		   Integer.class, tenant)).isEqualTo(2);
																   var request = HttpRequest.newBuilder(URI.create(
																				   origin + "/api/v1/admin/gate-inventory"))
																		   .header("Authorization",
																				   "Bearer " + adminToken).GET()
																		   .build();
																   var response = send(request);
																   assertThat(response.statusCode()).isEqualTo(200);
																   var comparison = json.readTree(response.body()).path(
																		   "data");
																   assertThat(comparison.path("unexpectedRecentReports")
																					  .asInt()).isZero();
																   assertThat(comparison.path("slots").get(0)
																					  .path("recentReports")
																					  .asInt()).isEqualTo(1);
																   assertThat(comparison.path("slots").get(1)
																					  .path("recentReports")
																					  .asInt()).isEqualTo(1);
																   assertThat(comparison.path("slots").get(0)
																					  .path("recentWaitingLeasesDisabled")
																					  .asInt()).isZero();
																   assertThat(comparison.path("slots").get(1)
																					  .path("recentWaitingLeasesDisabled")
																					  .asInt()).isEqualTo(1);
																   assertThat(comparison.path("slots").get(0)
																					  .path("recentWaitingLeasesUnknown")
																					  .asInt()).isZero();
																   assertThat(comparison.path("slots").get(1)
																					  .path("recentWaitingLeasesUnknown")
																					  .asInt()).isZero();
															   });
			processes.get(0).destroyForcibly();
			assertThat(processes.get(0).waitFor(5, TimeUnit.SECONDS)).isTrue();
			await().atMost(45, TimeUnit.SECONDS).pollInterval(Duration.ofSeconds(1)).untilAsserted(() ->
																								   {
																									   var request = HttpRequest.newBuilder(
																													   URI.create(
																															   origin
																																	   + "/api/v1/admin/gate-instances"))
																											   .header("Authorization",
																													   "Bearer "
																															   + adminToken)
																											   .GET()
																											   .build();
																									   var response = send(
																											   request);
																									   assertThat(
																											   response.statusCode()).isEqualTo(
																											   200);
																									   var list = json.readTree(
																													   response.body())
																											   .path("data")
																											   .path("instances");
																									   assertThat(
																											   list.size()).isEqualTo(
																											   2);
																									   for(var instance : list)
																									   {
																										   if(instance.path(
																														   "preserveEnabled")
																												   .asBoolean())
																										   {
																											   assertThat(
																													   instance.path(
																																	   "recent")
																															   .asBoolean()).isFalse();
																										   }
																										   else
																										   {
																											   assertThat(
																													   instance.path(
																																	   "recent")
																															   .asBoolean()).isTrue();
																										   }
																									   }
																									   var inventory = send(
																											   HttpRequest.newBuilder(
																															   URI.create(
																																	   origin
																																			   + "/api/v1/admin/gate-inventory"))
																													   .header("Authorization",
																															   "Bearer "
																																	   + adminToken)
																													   .GET()
																													   .build());
																									   assertThat(
																											   inventory.statusCode()).isEqualTo(
																											   200);
																									   var slots = json.readTree(
																													   inventory.body())
																											   .path("data")
																											   .path("slots");
																									   assertThat(
																											   slots.get(
																															   0)
																													   .path("slot")
																													   .asText()).isEqualTo(
																											   "gate-a");
																									   assertThat(
																											   slots.get(
																															   0)
																													   .path("recentReports")
																													   .asInt()).isZero();
																									   assertThat(
																											   slots.get(
																															   1)
																													   .path("recentReports")
																													   .asInt()).isEqualTo(
																											   1);
																									   assertThat(
																											   slots.get(
																															   1)
																													   .path("recentWaitingLeasesDisabled")
																													   .asInt()).isEqualTo(
																											   1);
																								   });
		}
	}

	/**
	 * Redis 연결 장애가 두 Gate를 차단하고 투영이 유지되면 대기 순서가 보존되는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void redisOutageBlocksBothGatesThenKeepsWaitingOrderWhenProjectionIsIntact() throws Exception
	{
		String db = System.getenv().getOrDefault("TRAFFICGATE_POSTGRES_URL",
												 "jdbc:postgresql://127.0.0.1:5432/trafficgate");
		UUID routeId = UUID.randomUUID();
		jdbc.update("INSERT INTO target_guard (tenant_id,target_id,capacity) VALUES (?,?,1)", tenant, target);
		jdbc.update("INSERT INTO public_gate_route (tenant_id,target_id,route_id) VALUES (?,?,?)", tenant, target,
					routeId);
		String route = signer.issue(tenant, target, routeId, Instant.now().plusSeconds(600));
		List<String> options = List.of("--trafficgate.worker.auto-promote=false",
									   "--trafficgate.worker.preserve-on-redis-unavailable=true",
									   "--trafficgate.websocket.waiting-leases-enabled=true",
									   "--trafficgate.websocket.waiting-lease-renew-ms=1000",
									   "--trafficgate.websocket.update-ms=100");
		try(RedisProxy proxy = new RedisProxy())
		{
			processes.add(startGate(0, proxy.port(), db, "redis-pause-1", 500, 4, true, tenant, null, null, options));
			processes.add(startGate(0, proxy.port(), db, "redis-pause-2", 500, 4, true, tenant, null, null, options));
			int firstPort = awaitGatePort(processes.get(0), "redis-pause-1"), secondPort = awaitGatePort(
					processes.get(1), "redis-pause-2");
			await().atMost(30, TimeUnit.SECONDS).untilAsserted(() ->
															   {
																   assertThat(ready(firstPort, route)).isTrue();
																   assertThat(ready(secondPort, route)).isTrue();
															   });
			Visitor first = visitor(firstPort, route), second = visitor(secondPort, route);
			UUID firstEntry = registerEventually(firstPort, route, first), secondEntry = registerEventually(secondPort,
																											route,
																											second);
			await().atMost(10, TimeUnit.SECONDS).untilAsserted(() -> assertThat(jdbc.queryForObject(
					"SELECT state='RUNNING' AND next_operation_sequence=applied_sequence AND health_valid_until>clock_timestamp() FROM target_guard WHERE tenant_id=? AND target_id=?",
					Boolean.class, tenant, target)).isTrue());
			long originalEpoch = epoch();
			List<WebSocket> sockets = new ArrayList<>();
			try
			{
				for(int gatePort : List.of(firstPort, secondPort))
				{
					PresenceProbe probe = new PresenceProbe();
					WebSocket socket = http.newWebSocketBuilder().header("Origin", "https://gate.test").header("Cookie",
																											   first.cookie())
							.buildAsync(URI.create("ws://127.0.0.1:" + gatePort + "/api/v1/gates/" + route + "/ws"),
										probe).get(5, TimeUnit.SECONDS);
					sockets.add(socket);
					assertThat(probe.ready.get(5, TimeUnit.SECONDS)).contains("WAITING");
				}
				proxy.block();
				await().atMost(10, TimeUnit.SECONDS).untilAsserted(
						() -> assertThat(state()).isEqualTo("REDIS_BLOCKED"));
				Thread.sleep(6000);
				assertThat(state()).isEqualTo("REDIS_BLOCKED");
				assertThat(epoch()).isEqualTo(originalEpoch);
				assertThat(statusIds("WAITING")).containsExactly(firstEntry, secondEntry);
				for(int gatePort : List.of(firstPort, secondPort))
				{
					var response = send(uri(gatePort, route, "/entries/me").header("Cookie", first.cookie()).GET()
												.build());
					assertThat(response.statusCode()).isEqualTo(503);
				}
				proxy.unblock();
				await().atMost(20, TimeUnit.SECONDS).untilAsserted(() ->
																   {
																	   assertThat(state()).isEqualTo("RUNNING");
																	   assertThat(epoch()).isEqualTo(originalEpoch);
																	   assertThat(statusIds("WAITING")).containsExactly(
																			   firstEntry, secondEntry);
																	   assertThat(redis.opsForZSet()
																						  .range(QueueRedisKeys.of(
																												 tenant, target,
																												 originalEpoch)
																										 .waiting(), 0,
																								 -1)).containsExactly(
																			   firstEntry.toString(),
																			   secondEntry.toString());
																	   assertThat(send(uri(firstPort, route,
																						   "/entries/me").header(
																					   "Cookie", first.cookie()).GET()
																							   .build()).statusCode()).isEqualTo(
																			   200);
																	   assertThat(send(uri(secondPort, route,
																						   "/entries/me").header(
																					   "Cookie", second.cookie()).GET()
																							   .build()).statusCode()).isEqualTo(
																			   200);
																   });
			}
			finally
			{
				sockets.forEach(WebSocket::abort);
			}
		}
	}

	/**
	 * 대기 WebSocket이 장애마다 하나의 장애 알림과 복구 상태를 받는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void waitingSocketReceivesOneOutageEventPerIncidentAndAResumedStatus() throws Exception
	{
		String db = System.getenv().getOrDefault("TRAFFICGATE_POSTGRES_URL",
												 "jdbc:postgresql://127.0.0.1:5432/trafficgate");
		UUID routeId = UUID.randomUUID();
		jdbc.update("INSERT INTO target_guard (tenant_id,target_id,capacity) VALUES (?,?,1)", tenant, target);
		jdbc.update("INSERT INTO public_gate_route (tenant_id,target_id,route_id) VALUES (?,?,?)", tenant, target,
					routeId);
		jdbc.update(
				"INSERT INTO target_service_key (tenant_id,target_id,service_id,key_id,secret_hash) VALUES (?,?,?,?,?)",
				tenant, target, "load-service", "load-key", digest(SECRET));
		String route = signer.issue(tenant, target, routeId, Instant.now().plusSeconds(600));
		List<String> options = List.of("--trafficgate.worker.auto-promote=false",
									   "--trafficgate.worker.preserve-on-redis-unavailable=true",
									   "--trafficgate.websocket.update-ms=100");
		try(RedisProxy proxy = new RedisProxy())
		{
			processes.add(
					startGate(0, proxy.port(), db, "waiting-outage-1", 500, 4, true, tenant, null, null, options));
			processes.add(
					startGate(0, proxy.port(), db, "waiting-outage-2", 500, 4, true, tenant, null, null, options));
			int port = awaitGatePort(processes.get(0), "waiting-outage-1");
			int otherPort = awaitGatePort(processes.get(1), "waiting-outage-2");
			await().atMost(30, TimeUnit.SECONDS).untilAsserted(() ->
															   {
																   assertThat(ready(port, route)).isTrue();
																   assertThat(ready(otherPort, route)).isTrue();
															   });
			List<Visitor> visitors = new ArrayList<>();
			List<UUID> entries = new ArrayList<>();
			for(int i = 0; i < 16; i++)
			{
				Visitor visitor = visitor(port, route);
				visitors.add(visitor);
				entries.add(registerEventually(port, route, visitor));
			}
			await().atMost(10, TimeUnit.SECONDS).untilAsserted(() ->
															   {
																   assertThat(jdbc.queryForObject(
																		   "SELECT state='RUNNING' AND next_operation_sequence=applied_sequence AND health_valid_until>clock_timestamp() FROM target_guard WHERE tenant_id=? AND target_id=?",
																		   Boolean.class, tenant, target)).isTrue();
																   var status = send(uri(port, route,
																						 "/entries/me").header("Cookie",
																											   visitors.get(
																															   0)
																													   .cookie())
																							 .GET().build());
																   assertThat(status.statusCode()).isEqualTo(200);
																   assertThat(json.readTree(status.body()).path("data")
																					  .path("status")
																					  .asText()).isEqualTo("WAITING");
															   });
			List<QueueEventProbe> probes = new ArrayList<>();
			List<WebSocket> sockets = new ArrayList<>();
			try
			{
				for(int i = 0; i < visitors.size(); i++)
				{
					Visitor visitor = visitors.get(i);
					int socketPort = i % 2 == 0 ? port : otherPort;
					var probe = new QueueEventProbe();
					probes.add(probe);
					sockets.add(http.newWebSocketBuilder().header("Origin", "https://gate.test").header("Cookie",
																										visitor.cookie())
										.buildAsync(URI.create(
															"ws://127.0.0.1:" + socketPort + "/api/v1/gates/" + route + "/ws"),
													probe).get(5, TimeUnit.SECONDS));
				}
				for(int i = 0; i < probes.size(); i++)
				{
					var initial = json.readTree(probes.get(i).next(8));
					assertThat(initial.path("type").asText()).isEqualTo("QUEUE_STATUS");
					assertThat(initial.path("data").path("entryId").asText()).isEqualTo(entries.get(i).toString());
					assertThat(initial.path("data").path("position").asLong()).isEqualTo(i + 1L);
				}
				long initialEpoch = epoch();
				long outageStarted = System.nanoTime();
				for(int incident = 0; incident < 2; incident++)
				{
					proxy.block();
					for(var probe : probes)
					{
						assertThat(json.readTree(probe.next(15)).path("type").asText()).isEqualTo("UNAVAILABLE");
					}
					await().atMost(15, TimeUnit.SECONDS).untilAsserted(
							() -> assertThat(state()).isEqualTo("REDIS_BLOCKED"));
					Thread.sleep(1500);
					for(var probe : probes)
					{
						assertThat(probe.messages.poll()).isNull();
					}
					assertThat(epoch()).isEqualTo(initialEpoch);
					assertThat(statusIds("WAITING")).containsExactlyElementsOf(entries);
					proxy.unblock();
					for(int i = 0; i < probes.size(); i++)
					{
						var resumed = json.readTree(probes.get(i).next(20));
						assertThat(resumed.path("type").asText()).isEqualTo("QUEUE_STATUS");
						assertThat(resumed.path("data").path("entryId").asText()).isEqualTo(entries.get(i).toString());
						assertThat(resumed.path("data").path("position").asLong()).isEqualTo(i + 1L);
					}
					assertThat(epoch()).isEqualTo(initialEpoch);
				}
				long maxWarnings = 1 + TimeUnit.NANOSECONDS.toSeconds(System.nanoTime() - outageStarted) / 30;
				for(String logName : List.of("waiting-outage-1.log", "waiting-outage-2.log"))
				{
					var lines = Files.readAllLines(Path.of("build/reports/trafficgate-load/" + logName));
					var warnings = lines.stream().filter(
							line -> line.contains("Waiting websocket update temporarily unavailable")).toList();
					assertThat(warnings).isNotEmpty();
					assertThat(warnings.stream().filter(line -> line.contains("reason=redis_unavailable"))
									   .count()).isLessThanOrEqualTo(maxWarnings);
					assertThat(warnings.stream().filter(line -> line.contains("reason=target_health_unavailable"))
									   .count()).isLessThanOrEqualTo(maxWarnings);
					assertThat(warnings).allSatisfy(
							line -> assertThat(line).doesNotContain(tenant, target, SECRET, entries.get(0).toString()));
				}
				TenantContext.set(tenant);
				try
				{
					assertThat(coordinator.promoteNext(target)).contains(entries.get(0));
					coordinator.dispatchNext(target);
				}
				finally
				{
					TenantContext.clear();
				}
				var reserved = json.readTree(probes.get(0).next(10));
				assertThat(reserved.path("data").path("status").asText()).isEqualTo("RESERVED");
				claimAndExchange(port, route, visitors.get(0), entries.get(0));
				await().atMost(10, TimeUnit.SECONDS).untilAsserted(
						() -> assertThat(statusIds("ACTIVE")).containsExactly(entries.get(0)));
			}
			finally
			{
				sockets.forEach(WebSocket::abort);
			}
		}
	}

	/**
	 * 입장 기한 전 모든 Gate가 재시작해도 차단된 대기열이 유지되는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void blockedQueueSurvivesAllGateProcessesRestartingBeforeAdmissionExpires() throws Exception
	{
		exerciseBlockedRestart(EBlockedRestartScenario.UNEXPIRED);
	}

	/**
	 * 장애 중 기한이 지난 입장이 만료되고 재시작 후 대기열이 유지되는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void blockedQueueSurvivesRestartAndExpiresAdmissionThatTimedOutDuringOutage() throws Exception
	{
		exerciseBlockedRestart(EBlockedRestartScenario.EXPIRED);
	}

	/**
	 * 차단 중 재시작 후 Redis 메타데이터가 없으면 순번과 입장을 보존하며 차단하는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void blockedRestartKeepsMetadataLossFailClosed() throws Exception
	{
		exerciseBlockedRestart(EBlockedRestartScenario.METADATA_LOST);
	}

	/**
	 * Redis 차단 상태에서 Gate 재시작 시험 유형.
	 *
	 * @author changyeob lee(surisuri)
	 * @version 1.0 2026-11-04
	 */
	private enum EBlockedRestartScenario
	{
		/**
		 * 장애 중 기존 입장 기한이 유지되는 경우.
		 */
		UNEXPIRED,
		/**
		 * 장애 중 기존 입장 기한이 만료되는 경우.
		 */
		EXPIRED,
		/**
		 * 장애 중 Redis 메타데이터가 유실되는 경우.
		 */
		METADATA_LOST
	}

	/**
	 * 모든 Gate 프로세스 중단 후의 차단 상태와 대기 순서를 시나리오별로 확인한다.
	 *
	 * @param scenario 장애 중 기한 만료 또는 메타데이터 유실 조건
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	private void exerciseBlockedRestart(EBlockedRestartScenario scenario) throws Exception
	{
		boolean expiresDuringOutage = scenario == EBlockedRestartScenario.EXPIRED;
		boolean metadataLost = scenario == EBlockedRestartScenario.METADATA_LOST;
		String db = System.getenv().getOrDefault("TRAFFICGATE_POSTGRES_URL",
												 "jdbc:postgresql://127.0.0.1:5432/trafficgate");
		String name = switch(scenario)
		{
			case UNEXPIRED -> "restart-active";
			case EXPIRED -> "restart-expired";
			case METADATA_LOST -> "restart-metadata-loss";
		};
		UUID routeId = UUID.randomUUID();
		jdbc.update("INSERT INTO target_guard (tenant_id,target_id,capacity,use_seconds) VALUES (?,?,1,?)", tenant,
					target, expiresDuringOutage ? 20 : 1800);
		jdbc.update("INSERT INTO public_gate_route (tenant_id,target_id,route_id) VALUES (?,?,?)", tenant, target,
					routeId);
		jdbc.update(
				"INSERT INTO target_service_key (tenant_id,target_id,service_id,key_id,secret_hash) VALUES (?,?,?,?,?)",
				tenant, target, "load-service", "load-key", digest(SECRET));
		String route = signer.issue(tenant, target, routeId, Instant.now().plusSeconds(600));
		List<String> options = List.of("--trafficgate.worker.auto-promote=true",
									   "--trafficgate.worker.preserve-on-redis-unavailable=true",
									   "--trafficgate.websocket.update-ms=100");
		try(RedisProxy proxy = new RedisProxy())
		{
			processes.add(startGate(0, proxy.port(), db, name + "-1", 500, 4, true, tenant, null, null, options));
			processes.add(startGate(0, proxy.port(), db, name + "-2", 500, 4, true, tenant, null, null, options));
			int firstPort = awaitGatePort(processes.get(0), name + "-1");
			int secondPort = awaitGatePort(processes.get(1), name + "-2");
			await().atMost(30, TimeUnit.SECONDS).untilAsserted(() ->
															   {
																   assertThat(ready(firstPort, route)).isTrue();
																   assertThat(ready(secondPort, route)).isTrue();
															   });
			Visitor activeVisitor = visitor(firstPort, route), firstWaitingVisitor = visitor(firstPort,
																							 route), secondWaitingVisitor = visitor(
					secondPort, route);
			UUID active = registerEventually(firstPort, route, activeVisitor);
			await().atMost(10, TimeUnit.SECONDS).untilAsserted(
					() -> assertThat(statusIds("RESERVED")).containsExactly(active));
			claimAndExchange(firstPort, route, activeVisitor, active);
			UUID firstWaiting = registerEventually(firstPort, route, firstWaitingVisitor);
			UUID secondWaiting = registerEventually(secondPort, route, secondWaitingVisitor);
			await().atMost(10, TimeUnit.SECONDS).untilAsserted(() ->
															   {
																   assertThat(statusIds("ACTIVE")).containsExactly(
																		   active);
																   assertThat(statusIds("WAITING")).containsExactly(
																		   firstWaiting, secondWaiting);
																   assertThat(jdbc.queryForObject(
																		   "SELECT next_operation_sequence=applied_sequence FROM target_guard WHERE tenant_id=? AND target_id=?",
																		   Boolean.class, tenant, target)).isTrue();
															   });
			long initialEpoch = epoch();
			var deadline = jdbc.queryForObject(
					"SELECT active_until FROM queue_entry WHERE tenant_id=? AND target_id=? AND id=?",
					java.sql.Timestamp.class, tenant, target, active);
			int initialRecoveries = jdbc.queryForObject(
					"SELECT count(*) FROM queue_recovery_event WHERE tenant_id=? AND target_id=?", Integer.class,
					tenant, target);
			QueueRedisKeys keys = QueueRedisKeys.of(tenant, target, initialEpoch);
			assertThat(redis.opsForZSet().range(keys.waiting(), 0, -1)).containsExactly(firstWaiting.toString(),
																						secondWaiting.toString());
			WaitingProbe originalProbe = new WaitingProbe();
			WebSocket originalSocket = http.newWebSocketBuilder().header("Origin", "https://gate.test").header("Cookie",
																											   firstWaitingVisitor.cookie())
					.buildAsync(URI.create("ws://127.0.0.1:" + firstPort + "/api/v1/gates/" + route + "/ws"),
								originalProbe).get(5, TimeUnit.SECONDS);
			WebSocket replacementSocket = null;
			try
			{
				var firstEvent = json.readTree(originalProbe.ready.get(8, TimeUnit.SECONDS));
				assertThat(firstEvent.path("data").path("entryId").asText()).isEqualTo(firstWaiting.toString());
				assertThat(firstEvent.path("data").path("position").asLong()).isEqualTo(1);
				assertThat(jdbc.queryForObject(
						"SELECT clock_timestamp() < active_until FROM queue_entry WHERE tenant_id=? AND target_id=? AND id=?",
						Boolean.class, tenant, target, active)).isTrue();
				proxy.block();
				await().atMost(15, TimeUnit.SECONDS).untilAsserted(
						() -> assertThat(state()).isEqualTo("REDIS_BLOCKED"));
				for(int port : List.of(firstPort, secondPort))
				{
					assertThat(send(uri(port, route, "/entries/me").header("Cookie", firstWaitingVisitor.cookie()).GET()
											.build()).statusCode()).isEqualTo(503);
					assertThat(send(service(uri(port, route, "/target/admissions/" + active + "/verify")).POST(
							HttpRequest.BodyPublishers.noBody()).build()).statusCode()).isEqualTo(503);
				}
				assertThat(processes.get(0).destroyForcibly().waitFor(5, TimeUnit.SECONDS)).isTrue();
				assertThat(processes.get(1).destroyForcibly().waitFor(5, TimeUnit.SECONDS)).isTrue();
				originalSocket.abort();
				assertThat(state()).isEqualTo("REDIS_BLOCKED");
				assertThat(epoch()).isEqualTo(initialEpoch);
				assertThat(statusIds("ACTIVE")).containsExactly(active);
				assertThat(statusIds("WAITING")).containsExactly(firstWaiting, secondWaiting);
				if(metadataLost)
				{
					assertThat(redis.delete(keys.metadata())).isTrue();
				}
				long replacementStarted = System.nanoTime();
				processes.add(startGate(0, proxy.port(), db, name + "-replacement", 500, 4, true, tenant, null, null,
										options));
				int replacementPort = awaitGatePort(processes.get(2), name + "-replacement");
				assertThat(send(uri(replacementPort, route, "/entries/me").header("Cookie",
																				  firstWaitingVisitor.cookie()).GET()
										.build()).statusCode()).isEqualTo(503);
				assertThat(send(service(uri(replacementPort, route, "/target/admissions/" + active + "/verify")).POST(
						HttpRequest.BodyPublishers.noBody()).build()).statusCode()).isEqualTo(503);
				String replacementState = state();
				if(!"REDIS_BLOCKED".equals(replacementState))
				{
					var clock = jdbc.queryForMap("SELECT state,clock_previous_state, "
														 + "EXTRACT(EPOCH FROM (clock_blocked_at-clock_checked_at)) AS incident_gap_seconds, "
														 + "EXTRACT(EPOCH FROM (clock_timestamp()-clock_checked_at)) AS current_gap_seconds "
														 + "FROM target_guard WHERE tenant_id=? AND target_id=?",
												 tenant, target);
					throw new AssertionError("unexpected replacement state; clock=" + clock);
				}
				assertThat(epoch()).isEqualTo(initialEpoch);
				if(expiresDuringOutage)
				{
					await().atMost(30, TimeUnit.SECONDS).until(() -> Boolean.TRUE.equals(jdbc.queryForObject(
							"SELECT clock_timestamp() >= active_until FROM queue_entry WHERE tenant_id=? AND target_id=? AND id=?",
							Boolean.class, tenant, target, active)));
					assertThat(statusIds("ACTIVE")).containsExactly(active);
					assertThat(statusIds("WAITING")).containsExactly(firstWaiting, secondWaiting);
				}
				assertThat(jdbc.queryForObject(
						"SELECT active_until FROM queue_entry WHERE tenant_id=? AND target_id=? AND id=?",
						java.sql.Timestamp.class, tenant, target, active)).isEqualTo(deadline);
				assertThat(redis.opsForZSet().range(keys.waiting(), 0, -1)).containsExactly(firstWaiting.toString(),
																							secondWaiting.toString());
				Path replacementLog = Path.of("build/reports/trafficgate-load/" + name + "-replacement.log");
				await().atMost(8, TimeUnit.SECONDS).untilAsserted(
						() -> assertThat(Files.readString(replacementLog)).contains(
								"Queue blocked reconciliation unavailable"));
				long warningCount = Files.readAllLines(replacementLog).stream().filter(
						line -> line.contains("Queue blocked reconciliation unavailable")).count();
				long maxWarnings = 1 + TimeUnit.NANOSECONDS.toSeconds(System.nanoTime() - replacementStarted) / 30;
				assertThat(warningCount).isBetween(1L, maxWarnings);
				assertThat(Files.readAllLines(replacementLog)).noneMatch(
						line -> line.contains("Queue worker target processing failed") && line.contains(
								"QueueProjectionUnavailableException"));
				proxy.unblock();
				if(metadataLost)
				{
					await().atMost(25, TimeUnit.SECONDS).untilAsserted(() ->
																	   {
																		   assertThat(state()).isEqualTo(
																				   "REDIS_BLOCKED");
																		   assertThat(epoch()).isEqualTo(initialEpoch);
																		   assertThat(jdbc.queryForObject(
																				   "SELECT count(*) FROM queue_recovery_event WHERE tenant_id=? AND target_id=?",
																				   Integer.class, tenant,
																				   target)).isEqualTo(
																				   initialRecoveries);
																		   assertThat(
																				   statusIds("ACTIVE")).containsExactly(
																				   active);
																		   assertThat(statusIds(
																				   "WAITING")).containsExactly(
																				   firstWaiting, secondWaiting);
																		   assertThat(jdbc.queryForObject(
																				   "SELECT active_until FROM queue_entry WHERE tenant_id=? AND target_id=? AND id=?",
																				   java.sql.Timestamp.class, tenant,
																				   target, active)).isEqualTo(deadline);
																		   assertThat(redis.opsForZSet()
																							  .range(keys.waiting(), 0,
																									 -1)).containsExactly(
																				   firstWaiting.toString(),
																				   secondWaiting.toString());
																		   assertThat(redis.opsForHash().entries(
																				   keys.metadata())).isEmpty();
																		   assertThat(send(service(
																				   uri(replacementPort, route,
																					   "/target/admissions/" + active
																							   + "/verify")).POST(
																						   HttpRequest.BodyPublishers.noBody())
																								   .build()).statusCode()).isEqualTo(
																				   503);
																	   });
					return;
				}
				await().atMost(25, TimeUnit.SECONDS).untilAsserted(() ->
																   {
																	   assertThat(state()).isEqualTo("RUNNING");
																	   assertThat(epoch()).isEqualTo(initialEpoch);
																	   assertThat(jdbc.queryForObject(
																			   "SELECT count(*) FROM queue_recovery_event WHERE tenant_id=? AND target_id=?",
																			   Integer.class, tenant,
																			   target)).isEqualTo(initialRecoveries);
																   });
				if(!expiresDuringOutage)
				{
					assertThat(send(service(
							uri(replacementPort, route, "/target/admissions/" + active + "/verify")).POST(
							HttpRequest.BodyPublishers.noBody()).build()).statusCode()).isEqualTo(200);
					assertThat(jdbc.queryForObject(
							"SELECT active_until FROM queue_entry WHERE tenant_id=? AND target_id=? AND id=?",
							java.sql.Timestamp.class, tenant, target, active)).isEqualTo(deadline);
					assertThat(statusIds("WAITING")).containsExactly(firstWaiting, secondWaiting);
					WaitingProbe replacementProbe = new WaitingProbe();
					replacementSocket = http.newWebSocketBuilder().header("Origin", "https://gate.test").header(
							"Cookie", firstWaitingVisitor.cookie()).buildAsync(
							URI.create("ws://127.0.0.1:" + replacementPort + "/api/v1/gates/" + route + "/ws"),
							replacementProbe).get(5, TimeUnit.SECONDS);
					var event = json.readTree(replacementProbe.ready.get(8, TimeUnit.SECONDS));
					assertThat(event.path("data").path("entryId").asText()).isEqualTo(firstWaiting.toString());
					assertThat(event.path("data").path("position").asLong()).isEqualTo(1);
					assertThat(send(service(
							uri(replacementPort, route, "/target/admissions/" + active + "/release")).POST(
							HttpRequest.BodyPublishers.noBody()).build()).statusCode()).isEqualTo(200);
				}
				await().atMost(15, TimeUnit.SECONDS).untilAsserted(() ->
																   {
																	   assertThat(statusIds(
																			   expiresDuringOutage ? "EXPIRED"
																								   : "RELEASED")).contains(
																			   active);
																	   assertThat(
																			   statusIds("RESERVED")).containsExactly(
																			   firstWaiting);
																	   assertThat(statusIds("WAITING")).containsExactly(
																			   secondWaiting);
																	   assertThat(epoch()).isEqualTo(initialEpoch);
																   });
			}
			finally
			{
				originalSocket.abort();
				if(replacementSocket != null)
				{
					replacementSocket.abort();
				}
			}
		}
	}

	/**
	 * 한 Gate 프로세스가 종료돼도 대기 리스 정리가 동작하는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void waitingLeaseCleanupSurvivesOneGateProcessTerminating() throws Exception
	{
		String db = System.getenv().getOrDefault("TRAFFICGATE_POSTGRES_URL",
												 "jdbc:postgresql://127.0.0.1:5432/trafficgate");
		UUID routeId = UUID.randomUUID();
		jdbc.update("INSERT INTO target_guard (tenant_id,target_id,capacity) VALUES (?,?,1)", tenant, target);
		jdbc.update("INSERT INTO public_gate_route (tenant_id,target_id,route_id) VALUES (?,?,?)", tenant, target,
					routeId);
		String route = signer.issue(tenant, target, routeId, Instant.now().plusSeconds(600));
		List<String> options = List.of("--trafficgate.worker.auto-promote=false",
									   "--trafficgate.waiting-cleanup.enabled=true",
									   "--trafficgate.waiting-cleanup.delay-ms=1000",
									   "--trafficgate.websocket.waiting-leases-enabled=true",
									   "--trafficgate.websocket.waiting-lease-renew-ms=1000",
									   "--trafficgate.websocket.update-ms=100");
		try(RedisProxy proxy = new RedisProxy())
		{
			processes.add(
					startGate(0, proxy.port(), db, "waiting-cleanup-1", 500, 4, true, tenant, null, null, options));
			processes.add(
					startGate(0, proxy.port(), db, "waiting-cleanup-2", 500, 4, true, tenant, null, null, options));
			int firstPort = awaitGatePort(processes.get(0), "waiting-cleanup-1");
			int secondPort = awaitGatePort(processes.get(1), "waiting-cleanup-2");
			await().atMost(40, TimeUnit.SECONDS).untilAsserted(() ->
															   {
																   assertThat(state()).isEqualTo("RUNNING");
																   assertThat(ready(firstPort, route)).isTrue();
																   assertThat(ready(secondPort, route)).isTrue();
															   });
			Visitor owner = visitor(firstPort, route);
			UUID entry = registerEventually(firstPort, route, owner);
			// 등록 응답은 outbox 반영보다 먼저 올 수 있으므로 두 Gate가 조회할 수 있을 때 연결한다.
			await().atMost(10, TimeUnit.SECONDS).pollInterval(Duration.ofMillis(100)).untilAsserted(() ->
																									{
																										assertThat(
																												jdbc.queryForObject(
																														"SELECT state='RUNNING' AND next_operation_sequence=applied_sequence AND health_valid_until>clock_timestamp() FROM target_guard WHERE tenant_id=? AND target_id=?",
																														Boolean.class,
																														tenant,
																														target)).isTrue();
																										assertThat(
																												statusIds(
																														"WAITING")).containsExactly(
																												entry);
																									});
			PresenceProbe firstProbe = new PresenceProbe();
			WebSocket first = http.newWebSocketBuilder().header("Origin", "https://gate.test").header("Cookie",
																									  owner.cookie())
					.buildAsync(URI.create("ws://127.0.0.1:" + firstPort + "/api/v1/gates/" + route + "/ws"),
								firstProbe).get(5, TimeUnit.SECONDS);
			WebSocket second = null;
			try
			{
				assertThat(firstProbe.ready.get(5, TimeUnit.SECONDS)).contains("WAITING");
				UUID firstId = jdbc.queryForObject(
						"SELECT connection_id FROM waiting_connection WHERE tenant_id=? AND target_id=?", UUID.class,
						tenant, target);
				PresenceProbe otherProbe = new PresenceProbe();
				second = http.newWebSocketBuilder().header("Origin", "https://gate.test").header("Cookie",
																								 owner.cookie())
						.buildAsync(URI.create("ws://127.0.0.1:" + secondPort + "/api/v1/gates/" + route + "/ws"),
									otherProbe).get(5, TimeUnit.SECONDS);
				assertThat(otherProbe.ready.get(5, TimeUnit.SECONDS)).contains("WAITING");
				await().atMost(5, TimeUnit.SECONDS).untilAsserted(() -> assertThat(jdbc.queryForObject(
						"SELECT count(*) FROM waiting_connection WHERE tenant_id=? AND target_id=? AND closed_at IS NULL",
						Integer.class, tenant, target)).isEqualTo(2));
				processes.get(0).destroyForcibly().waitFor(5, TimeUnit.SECONDS);
				assertThat(processes.get(1).isAlive()).isTrue();
				// 실제 60초 경과를 기다리는 대신 종료된 프로세스의 리스만 기한이 지난 상태로 만든다.
				jdbc.update(
						"UPDATE waiting_connection SET lease_until=clock_timestamp()-interval '1 second' WHERE tenant_id=? AND target_id=? AND connection_id=?",
						tenant, target, firstId);
				await().atMost(10, TimeUnit.SECONDS).untilAsserted(() ->
																   {
																	   assertThat(jdbc.queryForObject(
																			   "SELECT count(*) FROM waiting_connection WHERE tenant_id=? AND target_id=? AND connection_id=?",
																			   Integer.class, tenant, target,
																			   firstId)).isZero();
																	   assertThat(jdbc.queryForObject(
																			   "SELECT count(*) FROM waiting_connection_checkpoint WHERE tenant_id=? AND target_id=? AND entry_id=?",
																			   Integer.class, tenant, target,
																			   entry)).isEqualTo(1);
																	   assertThat(jdbc.queryForObject(
																			   "SELECT count(*) FROM waiting_connection WHERE tenant_id=? AND target_id=? AND entry_id=? AND closed_at IS NULL AND lease_until>clock_timestamp()",
																			   Integer.class, tenant, target,
																			   entry)).isEqualTo(1);
																   });
				assertThat(statusIds("WAITING")).containsExactly(entry);
				assertThat(second.isOutputClosed()).isFalse();
			}
			finally
			{
				first.abort();
				if(second != null)
				{
					second.abort();
				}
			}
		}
	}

	/**
	 * 여러 대상의 정리가 Redis 장애 중 중지되고 복구 후 재개되는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	@EnabledIfEnvironmentVariable(named = "TRAFFICGATE_LOAD_TESTS", matches = "true")
	void cleanupAcrossManyTargetsStopsDuringRedisOutageAndResumes() throws Exception
	{
		int targetCount = boundedEnvironment("TRAFFICGATE_CLEANUP_LOAD_TARGETS", 40, 2, 200);
		int socketCount = boundedEnvironment("TRAFFICGATE_CLEANUP_LOAD_SOCKETS", 10, 1, 100);
		int outageSeconds = boundedEnvironment("TRAFFICGATE_CLEANUP_OUTAGE_SECONDS", 10, 8, 120);
		boolean preserve = "true".equals(System.getenv("TRAFFICGATE_PRESERVE_ON_REDIS_UNAVAILABLE"));
		String db = System.getenv().getOrDefault("TRAFFICGATE_POSTGRES_URL",
												 "jdbc:postgresql://127.0.0.1:5432/trafficgate");
		UUID routeId = UUID.randomUUID();
		var identity = new VisitorIdentity("AQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQE=");
		String token = identity.create();
		List<String> targets = new ArrayList<>();
		targets.add(target);
		for(int i = 1; i < targetCount; i++)
		{
			String name = "cleanup-" + String.format(Locale.ROOT, "%04d", i);
			targets.add(name);
			extraTargets.add(name);
		}
		Map<String, UUID> entries = new LinkedHashMap<>();
		for(String name : targets)
		{
			entries.put(name, UUID.randomUUID());
		}
		List<WebSocket> sockets = new ArrayList<>();
		List<WaitingProbe> waitingProbes = new ArrayList<>();
		Map<String, Object> report = new LinkedHashMap<>();
		report.put("target_count", targetCount);
		report.put("requested_websockets", socketCount);
		report.put("gate_processes", 2);
		report.put("cleanup_interval_ms", 1000);
		report.put("renewal_interval_ms", 1000);
		report.put("synthetic_expired_leases_per_target", 5);
		report.put("configured_outage_seconds", outageSeconds);
		report.put("preserve_on_redis_unavailable", preserve);
		report.put("phase", "setup");
		try
		{
			jdbc.batchUpdate(
					"INSERT INTO target_guard (tenant_id,target_id,capacity,next_queue_sequence,next_operation_sequence,applied_sequence) VALUES (?,?,1,1,1,1)",
					targets, 100, (statement, name) ->
					{
						statement.setString(1, tenant);
						statement.setString(2, name);
					});
			jdbc.update("INSERT INTO public_gate_route (tenant_id,target_id,route_id) VALUES (?,?,?)", tenant, target,
						routeId);
			jdbc.batchUpdate(
					"INSERT INTO queue_entry (id,tenant_id,target_id,visitor_id,status,queue_sequence,epoch,waiting_liveness_anchor_at) VALUES (?,?,?,?,'WAITING',1,1,clock_timestamp())",
					targets, 100, (statement, name) ->
					{
						statement.setObject(1, entries.get(name));
						statement.setString(2, tenant);
						statement.setString(3, name);
						statement.setString(4, name.equals(target) ? identity.identify(token, tenant, target)
																   : "synthetic-visitor");
					});
			List<String> initialRecords = new ArrayList<>();
			for(String name : targets)
			{
				for(int i = 0; i < 5; i++)
				{
					initialRecords.add(name);
				}
			}
			jdbc.batchUpdate(
					"INSERT INTO waiting_connection (tenant_id,target_id,entry_id,epoch,connection_id,lease_until,closed_at) VALUES (?,?,?,1,?,clock_timestamp()-interval '2 seconds',clock_timestamp()-interval '2 seconds')",
					initialRecords, 100, (statement, name) ->
					{
						statement.setString(1, tenant);
						statement.setString(2, name);
						statement.setObject(3, entries.get(name));
						statement.setObject(4, UUID.randomUUID());
					});
			for(String name : targets)
			{
				QueueRedisKeys keys = QueueRedisKeys.of(tenant, name, 1);
				redis.opsForHash().putAll(keys.metadata(),
										  Map.of("initialized", "1", "epoch", "1", "applied_sequence", "1",
												 "recovery_id", UUID.randomUUID().toString()));
				redis.opsForZSet().add(keys.waiting(), entries.get(name).toString(), 1);
			}
			jdbc.update(
					"UPDATE target_guard SET clock_checked_at=clock_timestamp(),health_valid_until=clock_timestamp()+interval '5 minutes' WHERE tenant_id=?",
					tenant);
			String route = signer.issue(tenant, target, routeId, Instant.now().plusSeconds(600));
			List<String> options = List.of("--trafficgate.worker.auto-promote=false",
										   "--trafficgate.waiting-cleanup.enabled=true",
										   "--trafficgate.waiting-cleanup.delay-ms=1000",
										   "--trafficgate.waiting-cleanup.targets-per-pass=8",
										   "--trafficgate.waiting-cleanup.records-per-target=20",
										   "--trafficgate.websocket.waiting-leases-enabled=true",
										   "--trafficgate.websocket.waiting-lease-renew-ms=1000",
										   "--trafficgate.websocket.update-ms=100",
										   "--logging.level.per.surisuri.trafficgate.interfaces.websocket.WaitingWebSocketHandler=DEBUG");
			try(RedisProxy proxy = new RedisProxy())
			{
				processes.add(
						startGate(0, proxy.port(), db, "cleanup-load-1", 2000, 4, true, tenant, null, null, options));
				processes.add(
						startGate(0, proxy.port(), db, "cleanup-load-2", 2000, 4, true, tenant, null, null, options));
				int first = awaitGatePort(processes.get(0), "cleanup-load-1");
				int second = awaitGatePort(processes.get(1), "cleanup-load-2");
				await().atMost(40, TimeUnit.SECONDS).untilAsserted(() ->
																   {
																	   assertThat(ready(first, route)).isTrue();
																	   assertThat(ready(second, route)).isTrue();
																   });
				report.put("phase", "connecting");
				for(int i = 0; i < socketCount; i++)
				{
					var probe = new WaitingProbe();
					waitingProbes.add(probe);
					WebSocket socket = http.newWebSocketBuilder().header("Origin", "https://gate.test").header("Cookie",
																											   "__Host-trafficgate-visitor="
																													   + token)
							.buildAsync(URI.create(
									"ws://127.0.0.1:" + (i % 2 == 0 ? first : second) + "/api/v1/gates/" + route
											+ "/ws"), probe).get(5, TimeUnit.SECONDS);
					sockets.add(socket);
					assertThat(probe.ready.get(5, TimeUnit.SECONDS)).contains("WAITING");
				}
				report.put("phase", "cleanup");
				report.put("checkpoints_before_measurement",
						   jdbc.queryForObject("SELECT count(*) FROM waiting_connection_checkpoint WHERE tenant_id=?",
											   Integer.class, tenant));
				report.put("closed_records_before_measurement", jdbc.queryForObject(
						"SELECT count(*) FROM waiting_connection WHERE tenant_id=? AND closed_at IS NOT NULL",
						Integer.class, tenant));
				long started = System.nanoTime();
				AtomicInteger maxLockWaiters = new AtomicInteger();
				await().atMost(40, TimeUnit.SECONDS).pollInterval(Duration.ofMillis(200)).untilAsserted(() ->
																										{
																											int lockWaiters = jdbc.queryForObject(
																													"SELECT count(*) FROM pg_stat_activity WHERE application_name IN ('trafficgate-cleanup-load-1','trafficgate-cleanup-load-2') AND wait_event_type='Lock'",
																													Integer.class);
																											maxLockWaiters.accumulateAndGet(
																													lockWaiters,
																													Math::max);
																											assertThat(
																													jdbc.queryForObject(
																															"SELECT count(*) FROM waiting_connection_checkpoint WHERE tenant_id=?",
																															Integer.class,
																															tenant)).isEqualTo(
																													targetCount);
																											assertThat(
																													jdbc.queryForObject(
																															"SELECT count(*) FROM waiting_connection WHERE tenant_id=? AND target_id=? AND closed_at IS NULL AND lease_until>clock_timestamp()",
																															Integer.class,
																															tenant,
																															target)).isEqualTo(
																													socketCount);
																											if(preserve)
																											{
																												assertThat(
																														jdbc.queryForObject(
																																"SELECT count(*) FROM target_guard WHERE tenant_id=? AND recovery_requires_recheck",
																																Integer.class,
																																tenant)).isEqualTo(
																														targetCount);
																											}
																										});
				report.put("cleanup_elapsed_ms", elapsed(started));
				report.put("maximum_sampled_lock_waiters", maxLockWaiters.get());
				report.put("open_websockets_before_outage",
						   sockets.stream().filter(socket -> !socket.isInputClosed()).count());
				assertThat(sockets.stream().filter(socket -> !socket.isInputClosed()).count()).isEqualTo(socketCount);
				assertThat(
						jdbc.queryForObject("SELECT count(*) FROM queue_entry WHERE tenant_id=? AND status='WAITING'",
											Integer.class, tenant)).isEqualTo(targetCount);
				int healthyBeforeOutage = jdbc.queryForObject(
						"SELECT count(*) FROM target_guard WHERE tenant_id=? AND state='RUNNING' AND health_valid_until>clock_timestamp()",
						Integer.class, tenant);
				report.put("healthy_targets_before_outage", healthyBeforeOutage);
				assertThat(healthyBeforeOutage).isEqualTo(targetCount);
				report.put("phase", "redis_outage");
				proxy.block();
				long outageStarted = System.nanoTime();
				Thread.sleep((outageSeconds - 3L) * 1000);
				assertThat(jdbc.queryForObject("SELECT count(*) FROM waiting_connection_checkpoint WHERE tenant_id=?",
											   Integer.class, tenant)).isEqualTo(targetCount);
				UUID outageConnection = UUID.randomUUID();
				jdbc.update(
						"INSERT INTO waiting_connection (tenant_id,target_id,entry_id,epoch,connection_id,lease_until,closed_at) VALUES (?,?,?,1,?,clock_timestamp()-interval '1 second',clock_timestamp()-interval '1 second')",
						tenant, target, entries.get(target), outageConnection);
				Thread.sleep(2500);
				assertThat(jdbc.queryForObject(
						"SELECT count(*) FROM waiting_connection WHERE tenant_id=? AND target_id=? AND connection_id=?",
						Integer.class, tenant, target, outageConnection)).isEqualTo(1);
				report.put("outage_probe_preserved", true);
				report.put("outage_duration_ms", elapsed(outageStarted));
				proxy.unblock();
				report.put("phase", "recovery");
				long recoveredAt = System.nanoTime();
				await().atMost(45, TimeUnit.SECONDS).pollInterval(Duration.ofMillis(200)).untilAsserted(() ->
																										{
																											assertThat(
																													jdbc.queryForObject(
																															"SELECT count(*) FROM target_guard WHERE tenant_id=? AND state='RUNNING' AND health_valid_until>clock_timestamp()",
																															Integer.class,
																															tenant)).isEqualTo(
																													targetCount);
																											assertThat(
																													jdbc.queryForObject(
																															"SELECT count(*) FROM waiting_connection WHERE tenant_id=? AND target_id=? AND connection_id=?",
																															Integer.class,
																															tenant,
																															target,
																															outageConnection)).isZero();
																										});
				report.put("recovery_elapsed_ms", elapsed(recoveredAt));
				report.put("waiting_after_recovery", jdbc.queryForObject(
						"SELECT count(*) FROM queue_entry WHERE tenant_id=? AND status='WAITING'", Integer.class,
						tenant));
				report.put("expired_after_recovery", jdbc.queryForObject(
						"SELECT count(*) FROM queue_entry WHERE tenant_id=? AND status='EXPIRED'", Integer.class,
						tenant));
				report.put("targets_with_new_epoch",
						   jdbc.queryForObject("SELECT count(*) FROM target_guard WHERE tenant_id=? AND epoch>1",
											   Integer.class, tenant));
				report.put("websockets_closed_after_recovery",
						   sockets.stream().filter(WebSocket::isInputClosed).count());
				report.put("websocket_close_codes", waitingProbes.stream().filter(probe -> probe.closeCode != null)
						.collect(java.util.stream.Collectors.groupingBy(probe -> probe.closeCode.toString(),
																		TreeMap::new,
																		java.util.stream.Collectors.counting())));
				report.put("websocket_errors", waitingProbes.stream().filter(probe -> probe.errorType != null).collect(
						java.util.stream.Collectors.groupingBy(probe -> probe.errorType, TreeMap::new,
															   java.util.stream.Collectors.counting())));
				report.put("server_close_causes_before_test_disconnect",
						   waitingCloseCauses("cleanup-load-1", "cleanup-load-2"));
				if(preserve)
				{
					assertThat(jdbc.queryForObject(
							"SELECT count(*) FROM queue_entry WHERE tenant_id=? AND status='WAITING'", Integer.class,
							tenant)).isEqualTo(targetCount);
					assertThat(jdbc.queryForObject("SELECT count(*) FROM target_guard WHERE tenant_id=? AND epoch>1",
												   Integer.class, tenant)).isZero();
					int protectedTargets = jdbc.queryForObject(
							"SELECT count(*) FROM target_guard WHERE tenant_id=? AND recovery_requires_recheck",
							Integer.class, tenant);
					report.put("protected_targets_after_recovery", protectedTargets);
					assertThat(protectedTargets).isEqualTo(targetCount);
					for(String name : targets)
					{
						assertThat(redis.opsForZSet()
										   .range(QueueRedisKeys.of(tenant, name, 1).waiting(), 0, -1)).containsExactly(
								entries.get(name).toString());
					}
					List<Integer> reconnectIndexes = new ArrayList<>();
					for(int i = 0; i < sockets.size(); i++)
					{
						if(sockets.get(i).isInputClosed())
						{
							reconnectIndexes.add(i);
						}
					}
					if(reconnectIndexes.isEmpty())
					{
						sockets.get(0).abort();
						reconnectIndexes.add(0);
					}
					List<WebSocket> replacements = new ArrayList<>();
					for(int index : reconnectIndexes)
					{
						var probe = new WaitingProbe();
						int gatePort = index % 2 == 0 ? first : second;
						WebSocket socket = http.newWebSocketBuilder().header("Origin", "https://gate.test").header(
								"Cookie", "__Host-trafficgate-visitor=" + token).buildAsync(
								URI.create("ws://127.0.0.1:" + gatePort + "/api/v1/gates/" + route + "/ws"), probe).get(
								5, TimeUnit.SECONDS);
						replacements.add(socket);
						assertThat(probe.ready.get(5, TimeUnit.SECONDS)).contains("WAITING",
																				  entries.get(target).toString(),
																				  "\"position\":1");
					}
					sockets.addAll(replacements);
					report.put("reconnected_websockets", replacements.size());
				}
				report.put("phase", "complete");
			}
		}
		catch(Exception |
			  AssertionError failure)
		{
			report.put("failure_type", failure.getClass().getSimpleName());
			throw failure;
		}
		finally
		{
			sockets.forEach(WebSocket::abort);
			Path output = Path.of("build/reports/trafficgate-waiting-cleanup-load/latest.json");
			Files.createDirectories(output.getParent());
			String result = json.writerWithDefaultPrettyPrinter().writeValueAsString(report);
			Files.writeString(output, result);
			Files.writeString(output.resolveSibling("run-" + UUID.randomUUID() + ".json"), result);
			System.out.println("WAITING_CLEANUP_LOAD " + json.writeValueAsString(report));
		}
	}

	/**
	 * 두 프로세스가 등록 중 승격을 처리하고 Redis 연결 장애에서 복구하는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void twoProcessesPromoteDuringArrivalsAndRecoverFromRedisDisconnect() throws Exception
	{
		String db = System.getenv().getOrDefault("TRAFFICGATE_POSTGRES_URL",
												 "jdbc:postgresql://127.0.0.1:5432/trafficgate");
		assertThat(db).matches("jdbc:postgresql://127\\.0\\.0\\.1:[0-9]{1,5}/[A-Za-z0-9_-]+");
		assertThat(System.getenv().getOrDefault("TRAFFICGATE_REDIS_HOST", "127.0.0.1")).isEqualTo("127.0.0.1");
		assertThat(Integer.parseInt(System.getenv().getOrDefault("TRAFFICGATE_REDIS_PORT", "6379"))).isBetween(1,
																											   65535);
		UUID routeId = UUID.randomUUID();
		jdbc.update("INSERT INTO target_guard (tenant_id,target_id,capacity) VALUES (?,?,10)", tenant, target);
		jdbc.update("INSERT INTO public_gate_route (tenant_id,target_id,route_id) VALUES (?,?,?)", tenant, target,
					routeId);
		jdbc.update(
				"INSERT INTO target_service_key (tenant_id,target_id,service_id,key_id,secret_hash) VALUES (?,?,?,?,?)",
				tenant, target, "load-service", "load-key", digest(SECRET));
		String route = signer.issue(tenant, target, routeId, Instant.now().plusSeconds(600));
		try(RedisProxy proxy = new RedisProxy())
		{
			processes.add(startGate(0, proxy.port(), db, "gate-1"));
			processes.add(startGate(0, proxy.port(), db, "gate-2"));
			int port1 = awaitGatePort(processes.get(0), "gate-1");
			int otherPort = awaitGatePort(processes.get(1), "gate-2");
			await().atMost(40, TimeUnit.SECONDS).pollInterval(Duration.ofMillis(200)).untilAsserted(() ->
																									{
																										assertThat(
																												processes).allMatch(
																												Process::isAlive);
																										assertThat(
																												state()).isEqualTo(
																												"RUNNING");
																										assertThat(
																												ready(port1,
																													  route)).isTrue();
																										assertThat(
																												ready(otherPort,
																													  route)).isTrue();
																									});
			Map<UUID, Visitor> people = new HashMap<>();
			for(int i = 0; i < 25; i++)
			{
				int port = i % 2 == 0 ? port1 : otherPort;
				Visitor visitor = visitor(port, route);
				people.put(registerEventually(port, route, visitor), visitor);
			}
			await().atMost(10, TimeUnit.SECONDS).untilAsserted(() -> assertThat(statusIds("RESERVED")).hasSize(10));
			List<UUID> first = List.copyOf(idsBySequence().subList(0, 10));
			assertThat(statusIds("RESERVED")).containsExactlyElementsOf(first);
			for(int i = 0; i < first.size(); i++)
			{
				claimAndExchange(i % 2 == 0 ? port1 : otherPort, route, people.get(first.get(i)), first.get(i));
			}
			// 최초 초기화가 끝나고 유효한 대기열이 만들어진 뒤 장애 직전 epoch를 기준으로 삼는다.
			long oldEpoch = epoch();
			assertThat(jdbc.queryForObject(
					"SELECT count(*) FROM queue_entry WHERE tenant_id=? AND target_id=? AND epoch=? AND status IN ('WAITING','RESERVED','ACTIVE')",
					Integer.class, tenant, target, oldEpoch)).isGreaterThan(0);
			List<Visitor> incoming = new ArrayList<>();
			for(int i = 0; i < 175; i++)
			{
				incoming.add(visitor(i % 2 == 0 ? port1 : otherPort, route));
			}
			List<Sample> results = Collections.synchronizedList(new ArrayList<>());
			ScheduledExecutorService executor = Executors.newScheduledThreadPool(2);
			AtomicInteger maxOccupied = new AtomicInteger(), violations = new AtomicInteger(), samples = new AtomicInteger();
			long started = System.nanoTime();
			try
			{
				executor.scheduleAtFixedRate(() ->
											 {
												 try
												 {
													 int count = occupied();
													 samples.incrementAndGet();
													 maxOccupied.accumulateAndGet(count, Math::max);
													 if(count > 10)
													 {
														 violations.incrementAndGet();
													 }
												 }
												 catch(Exception e)
												 {
													 violations.incrementAndGet();
												 }
											 }, 0, 100, TimeUnit.MILLISECONDS);
				Future<?> load = executor.submit(() ->
												 {
													 for(int i = 0; i < incoming.size(); i++)
													 {
														 try
														 {
															 long sleep = started + TimeUnit.MILLISECONDS.toNanos(
																	 i * 200L) - System.nanoTime();
															 if(sleep > 0)
															 {
																 TimeUnit.NANOSECONDS.sleep(sleep);
															 }
															 long requestStart = elapsed(started);
															 int status = register(i % 2 == 0 ? port1 : otherPort,
																				   route, incoming.get(i)).statusCode();
															 results.add(new Sample(requestStart, elapsed(started),
																					status));
														 }
														 catch(InterruptedException e)
														 {
															 Thread.currentThread().interrupt();
															 return;
														 }
														 catch(Exception e)
														 {
															 results.add(
																	 new Sample(elapsed(started), elapsed(started), 0));
														 }
													 }
												 });
				assertThat(send(service(uri(otherPort, route, "/target/admissions/" + first.get(0) + "/release")).POST(
						HttpRequest.BodyPublishers.noBody()).build()).statusCode()).isEqualTo(200);
				UUID next = idsBySequence().get(10);
				await().atMost(10, TimeUnit.SECONDS).untilAsserted(
						() -> assertThat(statusIds("RESERVED")).contains(next));
				assertThat(statusIds("RESERVED")).containsExactly(next);
				long remaining = TimeUnit.SECONDS.toMillis(8) - elapsed(started);
				if(remaining > 0)
				{
					Thread.sleep(remaining);
				}
				long faultAt = elapsed(started);
				proxy.block();
				await().atMost(15, TimeUnit.SECONDS).untilAsserted(
						() -> assertThat(state()).isEqualTo("REDIS_BLOCKED"));
				assertThat(register(port1, route, incoming.get(0)).statusCode()).isEqualTo(503);
				assertThat(register(otherPort, route, incoming.get(1)).statusCode()).isEqualTo(503);
				assertThat(send(service(uri(port1, route, "/target/admissions/" + first.get(1) + "/verify")).POST(
						HttpRequest.BodyPublishers.noBody()).build()).statusCode()).isEqualTo(503);
				Thread.sleep(4000);
				long restoreAt = elapsed(started);
				proxy.unblock();
				await().atMost(25, TimeUnit.SECONDS).untilAsserted(() ->
																   {
																	   String currentState = state();
																	   long currentEpoch = epoch();
																	   assertThat(currentState).isEqualTo("RUNNING");
																	   if(currentEpoch != oldEpoch)
																	   {
																		   throw new AssertionError(
																				   "Redis recovery changed the queue epoch: expected="
																						   + oldEpoch + ", current="
																						   + currentEpoch + ", state="
																						   + currentState + ", details="
																						   + recoveryDiagnostics());
																	   }
																   });
				long recoveredAt = elapsed(started);
				assertThat(jdbc.queryForObject(
						"SELECT count(*) FROM queue_entry WHERE tenant_id=? AND target_id=? AND epoch=? AND status IN ('WAITING','RESERVED','ACTIVE')",
						Integer.class, tenant, target, oldEpoch)).isGreaterThan(0);
				await().atMost(12, TimeUnit.SECONDS).untilAsserted(() ->
																   {
																	   List<UUID> reserved = statusIds("RESERVED");
																	   List<Map<String, Object>> eligibleHeads = jdbc.queryForList(
																			   "SELECT id,status FROM queue_entry WHERE tenant_id=? AND target_id=? AND epoch=? "
																					   + "AND status IN ('WAITING','RESERVED') ORDER BY queue_sequence LIMIT 1",
																			   tenant, target, oldEpoch);
																	   UUID fifoHead = eligibleHeads.isEmpty() ? null
																											   : (UUID) eligibleHeads.get(
																															   0)
																													   .get("id");
																	   String fifoHeadStatus =
																			   eligibleHeads.isEmpty() ? null
																									   : (String) eligibleHeads.get(
																											   0).get(
																											   "status");
																	   if(reserved.size() != 1 || !reserved.contains(
																			   fifoHead) || !"RESERVED".equals(
																			   fifoHeadStatus))
																	   {
																		   List<Map<String, Object>> entries = jdbc.queryForList(
																				   "SELECT id,queue_sequence,status,reserved_at,claim_until,claimed_at,exchange_until,active_until "
																						   + "FROM queue_entry WHERE tenant_id=? AND target_id=? AND epoch=? "
																						   + "ORDER BY queue_sequence",
																				   tenant, target, oldEpoch);
																		   throw new AssertionError(
																				   "reservation is not the FIFO eligible head: expected="
																						   + fifoHead + ", headStatus="
																						   + fifoHeadStatus
																						   + ", actual=" + reserved
																						   + ", occupied=" + occupied()
																						   + ", entries=" + entries);
																	   }
																   });
				UUID fifoHead = jdbc.queryForObject(
						"SELECT id FROM queue_entry WHERE tenant_id=? AND target_id=? AND epoch=? "
								+ "AND status IN ('WAITING','RESERVED') ORDER BY queue_sequence LIMIT 1", UUID.class,
						tenant, target, oldEpoch);
				String fifoHeadStatus = jdbc.queryForObject(
						"SELECT status FROM queue_entry WHERE tenant_id=? AND target_id=? AND id=?", String.class,
						tenant, target, fifoHead);
				List<UUID> reservedInSequence = jdbc.queryForList(
						"SELECT id FROM queue_entry WHERE tenant_id=? AND target_id=? AND epoch=? AND status='RESERVED' ORDER BY queue_sequence",
						UUID.class, tenant, target, oldEpoch);
				assertThat(fifoHeadStatus).isEqualTo("RESERVED");
				assertThat(reservedInSequence).containsExactly(fifoHead);
				load.get(50, TimeUnit.SECONDS);
				assertThat(violations.get()).isZero();
				assertThat(results).hasSize(175);
				assertThat(results.stream().filter(r -> r.startMs() >= faultAt && r.endMs() < restoreAt
						&& r.status() == 200)).isEmpty();
				assertThat(results.stream().anyMatch(r -> r.startMs() > recoveredAt && r.status() == 200)).isTrue();
				assertThat(processes).allMatch(Process::isAlive);
				long newEpoch = epoch();
				QueueRedisKeys keys = QueueRedisKeys.of(tenant, target, newEpoch);
				await().atMost(10, TimeUnit.SECONDS).untilAsserted(() ->
																   {
																	   List<String> waiting = jdbc.queryForList(
																			   "SELECT id::text FROM queue_entry WHERE tenant_id=? AND target_id=? AND epoch=? AND status='WAITING' ORDER BY queue_sequence",
																			   String.class, tenant, target, newEpoch);
																	   Set<String> projected = redis.opsForZSet().range(
																			   keys.waiting(), 0, -1);
																	   assertThat(projected).isNotNull();
																	   assertThat(new ArrayList<>(
																			   projected)).containsExactlyElementsOf(
																			   waiting);
																   });
				Map<Integer, Long> statuses = results.stream().collect(
						java.util.stream.Collectors.groupingBy(Sample::status, TreeMap::new,
															   java.util.stream.Collectors.counting()));
				Map<String, Object> report = Map.ofEntries(
						Map.entry("scenario", "two-process-arrivals-auto-promotion-redis-disconnect"),
						Map.entry("processes", 2), Map.entry("arrivals", 175), Map.entry("interval_ms", 200),
						Map.entry("elapsed_ms", elapsed(started)), Map.entry("responses", statuses),
						Map.entry("fault_at_ms", faultAt), Map.entry("restored_at_ms", restoreAt),
						Map.entry("recovered_at_ms", recoveredAt),
						Map.entry("maximum_occupied_sampled", maxOccupied.get()),
						Map.entry("capacity_samples", samples.get()), Map.entry("capacity", 10));
				Path file = Path.of("build/reports/trafficgate-load/multiprocess-latest.json");
				Files.createDirectories(file.getParent());
				Files.writeString(file, json.writerWithDefaultPrettyPrinter().writeValueAsString(report));
				System.out.println("TRAFFICGATE_MULTIPROCESS_RESULT " + json.writeValueAsString(report));
			}
			finally
			{
				executor.shutdownNow();
				executor.awaitTermination(5, TimeUnit.SECONDS);
			}
		}
	}

	/**
	 * 두 프로세스가 연결을 공유하고 한 Gate 종료 뒤 복구하는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void twoProcessesShareConnectionsAndRecoverAfterOneGateStops() throws Exception
	{
		String db = System.getenv().getOrDefault("TRAFFICGATE_POSTGRES_URL",
												 "jdbc:postgresql://127.0.0.1:5432/trafficgate");
		UUID routeId = UUID.randomUUID();
		jdbc.update(
				"INSERT INTO target_guard (tenant_id,target_id,capacity,presence_disconnect_enabled,presence_grace_seconds) VALUES (?,?,1,true,8)",
				tenant, target);
		jdbc.update("INSERT INTO public_gate_route (tenant_id,target_id,route_id,landing_url) VALUES (?,?,?,?)", tenant,
					target, routeId, "https://shop.example/landing");
		jdbc.update(
				"INSERT INTO target_service_key (tenant_id,target_id,service_id,key_id,secret_hash) VALUES (?,?,?,?,?)",
				tenant, target, "load-service", "load-key", digest(SECRET));
		String route = signer.issue(tenant, target, routeId, Instant.now().plusSeconds(600));
		try(RedisProxy proxy = new RedisProxy())
		{
			processes.add(startGate(0, proxy.port(), db, "presence-gate-1"));
			processes.add(startGate(0, proxy.port(), db, "presence-gate-2"));
			int firstPort = awaitGatePort(processes.get(0), "presence-gate-1");
			int otherPort = awaitGatePort(processes.get(1), "presence-gate-2");
			await().atMost(40, TimeUnit.SECONDS).untilAsserted(() ->
															   {
																   assertThat(processes).allMatch(Process::isAlive);
																   assertThat(state()).isEqualTo("RUNNING");
																   assertThat(ready(firstPort, route)).isTrue();
																   assertThat(ready(otherPort, route)).isTrue();
															   });
			Visitor visitor = visitor(firstPort, route);
			UUID first = registerEventually(firstPort, route, visitor);
			await().atMost(8, TimeUnit.SECONDS).untilAsserted(() -> assertThat(statusIds("RESERVED")).contains(first));
			claimAndExchange(firstPort, route, visitor, first);
			Visitor waiting = visitor(otherPort, route);
			UUID next = registerEventually(otherPort, route, waiting);
			await().atMost(8, TimeUnit.SECONDS).untilAsserted(() -> assertThat(statusIds("WAITING")).contains(next));
			HttpResponse<String> issued = null;
			for(int attempt = 0; attempt < 20; attempt++)
			{
				issued = send(service(
						uri(firstPort, route, "/target/admissions/" + first + "/presence-credential")).POST(
						HttpRequest.BodyPublishers.noBody()).build());
				if(issued.statusCode() == 200)
				{
					break;
				}
				Thread.sleep(100);
			}
			assertThat(issued.statusCode()).isEqualTo(200);
			String credential = json.readTree(issued.body()).path("data").path("credential").asText();
			var listenerA = new PresenceProbe();
			var listenerB = new PresenceProbe();
			WebSocket a = presenceSocket(firstPort, route, listenerA);
			WebSocket b = null;
			try
			{
				String auth = json.writeValueAsString(Map.of("type", "AUTH", "credential", credential));
				a.sendText(auth, true).get(5, TimeUnit.SECONDS);
				assertThat(listenerA.ready.get(8, TimeUnit.SECONDS)).contains("READY");
				UUID firstConnection = jdbc.queryForObject(
						"SELECT connection_id FROM presence_connection WHERE tenant_id=? AND target_id=? AND entry_id=?",
						UUID.class, tenant, target, first);
				b = presenceSocket(otherPort, route, listenerB);
				b.sendText(auth, true).get(5, TimeUnit.SECONDS);
				assertThat(listenerB.ready.get(8, TimeUnit.SECONDS)).contains("READY");
				assertThat(jdbc.queryForObject(
						"SELECT count(*) FROM presence_connection WHERE tenant_id=? AND target_id=? AND entry_id=?",
						Integer.class, tenant, target, first)).isEqualTo(2);
				UUID secondConnection = jdbc.queryForObject(
						"SELECT connection_id FROM presence_connection WHERE tenant_id=? AND target_id=? AND entry_id=? AND connection_id != ?",
						UUID.class, tenant, target, first, firstConnection);
				processes.get(0).destroyForcibly().waitFor(5, TimeUnit.SECONDS);
				jdbc.update(
						"UPDATE presence_connection SET lease_until=clock_timestamp() - interval '10 seconds' WHERE tenant_id=? AND target_id=? AND connection_id=?",
						tenant, target, firstConnection);
				jdbc.update(
						"UPDATE queue_entry SET presence_seen_at=clock_timestamp() - interval '20 seconds' WHERE tenant_id=? AND target_id=? AND id=?",
						tenant, target, first);
				Thread.sleep(1500);
				assertThat(statusIds("ACTIVE")).contains(first);
				assertThat(statusIds("WAITING")).contains(next);
				b.sendClose(WebSocket.NORMAL_CLOSURE, "done").get(5, TimeUnit.SECONDS);
				await().atMost(8, TimeUnit.SECONDS).untilAsserted(() -> assertThat(jdbc.queryForObject(
						"SELECT count(*) FROM presence_connection WHERE tenant_id=? AND target_id=? AND entry_id=? AND connection_id=?",
						Integer.class, tenant, target, first, secondConnection)).isZero());
				await().atMost(15, TimeUnit.SECONDS).untilAsserted(() ->
																   {
																	   assertThat(statusIds("EXPIRED")).contains(first);
																	   assertThat(statusIds("RESERVED")).contains(next);
																   });
			}
			finally
			{
				a.abort();
				if(b != null)
				{
					b.abort();
				}
			}
		}
	}

	/**
	 * 종료된 Gate의 리스가 기한까지 유지되고 재접속 입장이 보존되는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void crashedGateKeepsLeaseUntilActualDeadlineAndSurvivorPreservesReconnectedAdmission() throws Exception
	{
		String db = System.getenv().getOrDefault("TRAFFICGATE_POSTGRES_URL",
												 "jdbc:postgresql://127.0.0.1:5432/trafficgate");
		UUID routeId = UUID.randomUUID();
		jdbc.update(
				"INSERT INTO target_guard (tenant_id,target_id,capacity,presence_disconnect_enabled,presence_grace_seconds) VALUES (?,?,2,true,12)",
				tenant, target);
		jdbc.update("INSERT INTO public_gate_route (tenant_id,target_id,route_id,landing_url) VALUES (?,?,?,?)", tenant,
					target, routeId, "https://shop.example/landing");
		jdbc.update(
				"INSERT INTO target_service_key (tenant_id,target_id,service_id,key_id,secret_hash) VALUES (?,?,?,?,?)",
				tenant, target, "load-service", "load-key", digest(SECRET));
		String route = signer.issue(tenant, target, routeId, Instant.now().plusSeconds(600));
		try(RedisProxy proxy = new RedisProxy())
		{
			processes.add(startGate(0, proxy.port(), db, "crash-lease-gate-1"));
			processes.add(startGate(0, proxy.port(), db, "crash-lease-gate-2"));
			int firstPort = awaitGatePort(processes.get(0), "crash-lease-gate-1");
			int secondPort = awaitGatePort(processes.get(1), "crash-lease-gate-2");
			await().atMost(40, TimeUnit.SECONDS).untilAsserted(() ->
															   {
																   assertThat(processes).allMatch(Process::isAlive);
																   assertThat(state()).isEqualTo("RUNNING");
																   assertThat(ready(firstPort, route)).isTrue();
																   assertThat(ready(secondPort, route)).isTrue();
															   });
			Visitor firstVisitor = visitor(firstPort, route);
			UUID first = registerEventually(firstPort, route, firstVisitor);
			await().atMost(8, TimeUnit.SECONDS).untilAsserted(() -> assertThat(statusIds("RESERVED")).contains(first));
			claimAndExchange(firstPort, route, firstVisitor, first);
			var firstCredential = send(service(
					uri(firstPort, route, "/target/admissions/" + first + "/presence-credential")).POST(
					HttpRequest.BodyPublishers.noBody()).build());
			assertThat(firstCredential.statusCode()).isEqualTo(200);
			var firstProbe = new PresenceProbe();
			WebSocket firstSocket = presenceSocket(firstPort, route, firstProbe);
			WebSocket abandonedSocket = null, reconnectedSocket = null;
			try
			{
				firstSocket.sendText(json.writeValueAsString(Map.of("type", "AUTH", "credential", json.readTree(
						firstCredential.body()).path("data").path("credential").asText())), true).get(5,
																									  TimeUnit.SECONDS);
				assertThat(firstProbe.ready.get(8, TimeUnit.SECONDS)).contains("READY");
				Visitor secondVisitor = visitor(firstPort, route);
				UUID second = registerEventually(firstPort, route, secondVisitor);
				await().atMost(8, TimeUnit.SECONDS).untilAsserted(
						() -> assertThat(statusIds("RESERVED")).contains(second));
				claimAndExchange(firstPort, route, secondVisitor, second);
				var secondCredential = send(service(
						uri(firstPort, route, "/target/admissions/" + second + "/presence-credential")).POST(
						HttpRequest.BodyPublishers.noBody()).build());
				assertThat(secondCredential.statusCode()).isEqualTo(200);
				var abandonedProbe = new PresenceProbe();
				abandonedSocket = presenceSocket(firstPort, route, abandonedProbe);
				abandonedSocket.sendText(json.writeValueAsString(Map.of("type", "AUTH", "credential", json.readTree(
						secondCredential.body()).path("data").path("credential").asText())), true).get(5,
																									   TimeUnit.SECONDS);
				assertThat(abandonedProbe.ready.get(8, TimeUnit.SECONDS)).contains("READY");
				Visitor waitingVisitor = visitor(secondPort, route), laterVisitor = visitor(secondPort, route);
				UUID next = registerEventually(secondPort, route, waitingVisitor);
				UUID later = registerEventually(secondPort, route, laterVisitor);
				await().atMost(8, TimeUnit.SECONDS).untilAsserted(
						() -> assertThat(statusIds("WAITING")).containsExactly(next, later));
				// DB 대기 등록만으로 Redis 반영 완료를 뜻하지 않으므로 장애 직전 동기화가 끝날 때까지 기다린다.
				await().atMost(10, TimeUnit.SECONDS).pollInterval(Duration.ofMillis(100)).untilAsserted(() ->
																										{
																											var guard = jdbc.queryForMap(
																													"SELECT epoch,next_operation_sequence,applied_sequence,health_valid_until > clock_timestamp() AS healthy FROM target_guard WHERE tenant_id=? AND target_id=?",
																													tenant,
																													target);
																											long currentEpoch = ((Number) guard.get(
																													"epoch")).longValue();
																											long applied = ((Number) guard.get(
																													"applied_sequence")).longValue();
																											assertThat(
																													guard.get(
																															"healthy")).isEqualTo(
																													true);
																											assertThat(
																													((Number) guard.get(
																															"next_operation_sequence")).longValue()).isEqualTo(
																													applied);
																											QueueRedisKeys keys = QueueRedisKeys.of(
																													tenant,
																													target,
																													currentEpoch);
																											assertThat(
																													redis.opsForHash()
																															.get(keys.metadata(),
																																 "applied_sequence")).isEqualTo(
																													Long.toString(
																															applied));
																										});
				UUID oldFirstConnection = jdbc.queryForObject(
						"SELECT connection_id FROM presence_connection WHERE tenant_id=? AND target_id=? AND entry_id=?",
						UUID.class, tenant, target, first);
				UUID abandonedConnection = jdbc.queryForObject(
						"SELECT connection_id FROM presence_connection WHERE tenant_id=? AND target_id=? AND entry_id=?",
						UUID.class, tenant, target, second);
				assertThat(processes.get(0).destroyForcibly().waitFor(5, TimeUnit.SECONDS)).isTrue();
				var stoppedAt = jdbc.queryForObject("SELECT clock_timestamp()", java.sql.Timestamp.class).toInstant();
				var firstLeaseUntil = jdbc.queryForObject(
						"SELECT lease_until FROM presence_connection WHERE tenant_id=? AND target_id=? AND entry_id=? AND connection_id=?",
						java.sql.Timestamp.class, tenant, target, first, oldFirstConnection).toInstant();
				var leaseUntil = jdbc.queryForObject(
						"SELECT lease_until FROM presence_connection WHERE tenant_id=? AND target_id=? AND entry_id=? AND connection_id=?",
						java.sql.Timestamp.class, tenant, target, second, abandonedConnection).toInstant();
				Instant cutoff = leaseUntil.plusSeconds(12);
				assertThat(cutoff).isAfter(stoppedAt.plusSeconds(1));
				var replacementCredential = send(service(
						uri(secondPort, route, "/target/admissions/" + first + "/presence-credential")).POST(
						HttpRequest.BodyPublishers.noBody()).build());
				if(replacementCredential.statusCode() != 200)
				{
					var diagnostic = jdbc.queryForMap(
							"SELECT state,epoch,next_operation_sequence,applied_sequence,health_valid_until > clock_timestamp() AS healthy, "
									+ "clock_timestamp() BETWEEN clock_checked_at - interval '1 second' AND clock_checked_at + interval '15 seconds' AS clock_valid "
									+ "FROM target_guard WHERE tenant_id=? AND target_id=?", tenant, target);
					long currentEpoch = ((Number) diagnostic.get("epoch")).longValue();
					QueueRedisKeys keys = QueueRedisKeys.of(tenant, target, currentEpoch);
					System.out.println(
							"TRAFFICGATE_FAILOVER_DIAGNOSTIC response=" + replacementCredential.statusCode() + " db="
									+ diagnostic + " redis_initialized=" + redis.opsForHash()
									.get(keys.metadata(), "initialized") + " redis_epoch=" + redis.opsForHash()
									.get(keys.metadata(), "epoch") + " redis_applied=" + redis.opsForHash()
									.get(keys.metadata(), "applied_sequence"));
				}
				assertThat(replacementCredential.statusCode()).isEqualTo(200);
				var resumedProbe = new PresenceProbe();
				reconnectedSocket = presenceSocket(secondPort, route, resumedProbe);
				reconnectedSocket.sendText(json.writeValueAsString(Map.of("type", "AUTH", "credential", json.readTree(
						replacementCredential.body()).path("data").path("credential").asText())), true).get(5,
																											TimeUnit.SECONDS);
				assertThat(resumedProbe.ready.get(8, TimeUnit.SECONDS)).contains("READY");
				int samples = 0;
				long observationStarted = System.nanoTime();
				while(Boolean.TRUE.equals(
						jdbc.queryForObject("SELECT clock_timestamp() < CAST(? AS timestamptz)", Boolean.class,
											java.sql.Timestamp.from(cutoff))))
				{
					if(System.nanoTime() - observationStarted > TimeUnit.SECONDS.toNanos(70))
					{
						throw new AssertionError("lease observation timed out");
					}
					Boolean safe = jdbc.queryForObject(
							"SELECT CASE WHEN clock_timestamp() < CAST(? AS timestamptz) THEN "
									+ "(SELECT count(*) FROM queue_entry WHERE tenant_id=? AND target_id=? AND id IN (?,?) AND status='ACTIVE') = 2 AND "
									+ "(SELECT count(*) FROM queue_entry WHERE tenant_id=? AND target_id=? AND id IN (?,?) AND status='WAITING') = 2 ELSE true END",
							Boolean.class, java.sql.Timestamp.from(cutoff), tenant, target, first, second, tenant,
							target, next, later);
					assertThat(safe).isTrue();
					samples++;
					Thread.sleep(250);
				}
				assertThat(samples).isGreaterThan(1);
				await().atMost(15, TimeUnit.SECONDS).pollInterval(Duration.ofMillis(200)).untilAsserted(() ->
																										{
																											assertThat(
																													statusIds(
																															"EXPIRED")).contains(
																													second);
																											assertThat(
																													statusIds(
																															"ACTIVE")).contains(
																													first);
																											assertThat(
																													statusIds(
																															"RESERVED")).containsExactly(
																													next);
																											assertThat(
																													statusIds(
																															"WAITING")).containsExactly(
																													later);
																										});
				Instant firstCutoff = firstLeaseUntil.plusSeconds(12);
				await().atMost(15, TimeUnit.SECONDS).pollInterval(Duration.ofMillis(200)).until(
						() -> Boolean.TRUE.equals(
								jdbc.queryForObject("SELECT clock_timestamp() >= CAST(? AS timestamptz)", Boolean.class,
													java.sql.Timestamp.from(firstCutoff))));
				assertThat(statusIds("ACTIVE")).contains(first);
				assertThat(statusIds("RESERVED")).containsExactly(next);
				assertThat(statusIds("WAITING")).containsExactly(later);
				assertThat(jdbc.queryForObject(
						"SELECT count(*) FROM presence_connection WHERE tenant_id=? AND target_id=? AND entry_id=? AND connection_id<>? AND lease_until>clock_timestamp()",
						Integer.class, tenant, target, first, oldFirstConnection)).isEqualTo(1);
				assertThat(occupied()).isEqualTo(2);
				var observedAt = jdbc.queryForObject("SELECT clock_timestamp()", java.sql.Timestamp.class).toInstant();
				System.out.println(
						"TRAFFICGATE_CRASH_LEASE_RESULT lease_remaining_ms=" + Duration.between(stoppedAt, leaseUntil)
								.toMillis() + " first_lease_remaining_ms=" + Duration.between(stoppedAt,
																							  firstLeaseUntil)
								.toMillis() + " grace_ms=12000 after_cutoff_ms=" + Duration.between(cutoff, observedAt)
								.toMillis() + " pre_cutoff_samples=" + samples);
			}
			finally
			{
				firstSocket.abort();
				if(abandonedSocket != null)
				{
					abandonedSocket.abort();
				}
				if(reconnectedSocket != null)
				{
					reconnectedSocket.abort();
				}
			}
		}
	}

	/**
	 * 후순위 유실 상태가 두 Gate와 재시작 후에도 차단되는지 검증한다.
	 *
	 * @throws Exception 독립 Gate 실행 또는 검증에 실패했을 때
	 */
	@Test
	void followerLossRemainsBlockedAcrossTwoGatesAndRestart() throws Exception
	{
		String db = System.getenv().getOrDefault("TRAFFICGATE_POSTGRES_URL",
												 "jdbc:postgresql://127.0.0.1:5432/trafficgate");
		jdbc.update("INSERT INTO target_guard (tenant_id,target_id,capacity) VALUES (?,?,1)", tenant, target);
		localWorker.runTenantOnce(tenant);
		long before = epoch();
		UUID first, second;
		TenantContext.set(tenant);
		try
		{
			first = coordinator.register(target, "first");
			coordinator.dispatchNext(target);
			second = coordinator.register(target, "second");
			coordinator.dispatchNext(target);
			assertThat(queueRecovery.blockRedis(target, before)).isTrue();
		}
		finally
		{
			TenantContext.clear();
		}
		redis.opsForZSet().remove(QueueRedisKeys.of(tenant, target, before).waiting(), second.toString());
		try(RedisProxy proxy = new RedisProxy())
		{
			var options = List.of("--trafficgate.worker.auto-promote=false",
								  "--trafficgate.worker.preserve-on-redis-unavailable=true");
			processes.add(startGate(0, proxy.port(), db, "redis-loss-1", 500, 4, true, tenant, null, null, options));
			processes.add(startGate(0, proxy.port(), db, "redis-loss-2", 500, 4, true, tenant, null, null, options));
			awaitGatePort(processes.get(0), "redis-loss-1");
			awaitGatePort(processes.get(1), "redis-loss-2");
			assertThat(processes.get(0).destroyForcibly().waitFor(5, TimeUnit.SECONDS)).isTrue();
			processes.add(
					startGate(0, proxy.port(), db, "redis-loss-restart", 500, 4, true, tenant, null, null, options));
			awaitGatePort(processes.get(2), "redis-loss-restart");
			Thread.sleep(1500);
			assertThat(state()).isEqualTo("REDIS_BLOCKED");
			assertThat(epoch()).isEqualTo(before);
			assertThat(jdbc.queryForObject("SELECT count(*) FROM queue_entry WHERE id IN (?,?) AND status='WAITING'",
										   Integer.class, first, second)).isEqualTo(2);
		}
	}

	/**
	 * 시각 재개가 호출자 트랜잭션 롤백과 Gate 재시작에도 pending 작업을 커밋한다.
	 *
	 * @throws Exception 독립 Gate 실행 또는 검증에 실패했을 때
	 */
	@Test
	void clockResumeCommitsPendingOperationAcrossGateRestart() throws Exception
	{
		String db = System.getenv().getOrDefault("TRAFFICGATE_POSTGRES_URL",
												 "jdbc:postgresql://127.0.0.1:5432/trafficgate");
		jdbc.update("INSERT INTO target_guard (tenant_id,target_id,capacity) VALUES (?,?,1)", tenant, target);
		localWorker.runTenantOnce(tenant);
		long before = epoch();
		TenantContext.set(tenant);
		UUID first;
		try
		{
			first = coordinator.register(target, "synthetic-waiter");
		}
		finally
		{
			TenantContext.clear();
		}
		jdbc.update(
				"UPDATE target_guard SET clock_checked_at=clock_timestamp()-interval '130 seconds' WHERE tenant_id=? AND target_id=?",
				tenant, target);
		localWorker.runTenantOnce(tenant);
		UUID incident = jdbc.queryForObject(
				"SELECT clock_incident_id FROM target_guard WHERE tenant_id=? AND target_id=?", UUID.class, tenant,
				target);
		TenantContext.set(tenant);
		try
		{
			transactions.executeWithoutResult(status ->
											  {
												  clockSafety.resume(target, incident);
												  status.setRollbackOnly();
											  });
		}
		finally
		{
			TenantContext.clear();
		}
		// ClockSafetyService owns REQUIRES_NEW transactions; an enclosing rollback does not undo its commit.
		assertThat(state()).isEqualTo("RUNNING");
		assertThat(epoch()).isEqualTo(before);
		try(RedisProxy proxy = new RedisProxy())
		{
			var options = List.of("--trafficgate.worker.auto-promote=false",
								  "--trafficgate.worker.preserve-on-redis-unavailable=true");
			processes.add(startGate(0, proxy.port(), db, "clock-pending-1", 500, 4, true, tenant, null, null, options));
			processes.add(startGate(0, proxy.port(), db, "clock-pending-2", 500, 4, true, tenant, null, null, options));
			awaitGatePort(processes.get(0), "clock-pending-1");
			awaitGatePort(processes.get(1), "clock-pending-2");
			assertThat(processes.get(0).destroyForcibly().waitFor(5, TimeUnit.SECONDS)).isTrue();
			processes.add(
					startGate(0, proxy.port(), db, "clock-pending-restart", 500, 4, true, tenant, null, null, options));
			awaitGatePort(processes.get(2), "clock-pending-restart");
			assertThat(state()).isEqualTo("RUNNING");
			assertThat(epoch()).isEqualTo(before);
			assertThat(redis.opsForZSet()
							   .range(QueueRedisKeys.of(tenant, target, before).waiting(), 0, -1)).containsExactly(
					first.toString());
			assertThat(
					jdbc.queryForObject("SELECT count(*) FROM clock_recovery_event WHERE tenant_id=? AND target_id=?",
										Integer.class, tenant, target)).isEqualTo(1);
		}
	}

	/**
	 * 두 Gate가 같은 시각 사고를 차단·재개하면서 대기열을 유지하는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void twoGateProcessesBlockAndResumeTheSameClockIncidentWithoutLosingTheQueue() throws Exception
	{
		String db = System.getenv().getOrDefault("TRAFFICGATE_POSTGRES_URL",
												 "jdbc:postgresql://127.0.0.1:5432/trafficgate");
		UUID routeId = UUID.randomUUID();
		jdbc.update("INSERT INTO target_guard (tenant_id,target_id,capacity) VALUES (?,?,1)", tenant, target);
		jdbc.update("INSERT INTO public_gate_route (tenant_id,target_id,route_id,landing_url) VALUES (?,?,?,?)", tenant,
					target, routeId, "https://shop.example/landing");
		jdbc.update(
				"INSERT INTO target_service_key (tenant_id,target_id,service_id,key_id,secret_hash) VALUES (?,?,?,?,?)",
				tenant, target, "load-service", "load-key", digest(SECRET));
		String route = signer.issue(tenant, target, routeId, Instant.now().plusSeconds(600));
		try(RedisProxy proxy = new RedisProxy())
		{
			processes.add(startGate(0, proxy.port(), db, "clock-gate-1"));
			processes.add(startGate(0, proxy.port(), db, "clock-gate-2"));
			int firstPort = awaitGatePort(processes.get(0), "clock-gate-1");
			int otherPort = awaitGatePort(processes.get(1), "clock-gate-2");
			await().atMost(40, TimeUnit.SECONDS).untilAsserted(() ->
															   {
																   assertThat(processes).allMatch(Process::isAlive);
																   assertThat(ready(firstPort, route)).isTrue();
																   assertThat(ready(otherPort, route)).isTrue();
															   });
			Visitor activeVisitor = visitor(firstPort, route), waitingVisitor = visitor(otherPort, route);
			UUID first = registerEventually(firstPort, route, activeVisitor);
			await().atMost(8, TimeUnit.SECONDS).untilAsserted(() -> assertThat(statusIds("RESERVED")).contains(first));
			claimAndExchange(firstPort, route, activeVisitor, first);
			UUID waiting = registerEventually(otherPort, route, waitingVisitor);
			await().atMost(8, TimeUnit.SECONDS).untilAsserted(() -> assertThat(statusIds("WAITING")).contains(waiting));
			long previousEpoch = epoch();
			transactions.executeWithoutResult(status ->
											  {
												  jdbc.queryForObject(
														  "SELECT epoch FROM target_guard WHERE tenant_id=? AND target_id=? FOR UPDATE",
														  Long.class, tenant, target);
												  jdbc.update(
														  "UPDATE target_guard SET clock_checked_at=clock_timestamp()-interval '130 seconds' WHERE tenant_id=? AND target_id=?",
														  tenant, target);
												  jdbc.update(
														  "UPDATE queue_entry SET active_until=clock_timestamp()-interval '5 seconds' WHERE tenant_id=? AND target_id=? AND id=?",
														  tenant, target, first);
											  });
			await().atMost(8, TimeUnit.SECONDS).untilAsserted(() -> assertThat(state()).isEqualTo("TIME_BLOCKED"));
			for(int port : List.of(firstPort, otherPort))
			{
				assertThat(send(service(uri(port, route, "/target/admissions/" + first + "/verify")).POST(
						HttpRequest.BodyPublishers.noBody()).build()).statusCode()).isEqualTo(503);
				assertThat(register(port, route, waitingVisitor).statusCode()).isEqualTo(503);
			}
			assertThat(statusIds("ACTIVE")).containsExactly(first);
			assertThat(statusIds("WAITING")).containsExactly(waiting);
			assertThat(epoch()).isEqualTo(previousEpoch);
			var deadline = jdbc.queryForObject(
					"SELECT active_until FROM queue_entry WHERE tenant_id=? AND target_id=? AND id=?",
					java.sql.Timestamp.class, tenant, target, first);
			UUID incident = jdbc.queryForObject(
					"SELECT clock_incident_id FROM target_guard WHERE tenant_id=? AND target_id=?", UUID.class, tenant,
					target);
			TenantContext.set(tenant);
			try
			{
				resumeClockWithDiagnostics(incident);
			}
			finally
			{
				TenantContext.clear();
			}
			await().atMost(10, TimeUnit.SECONDS).untilAsserted(() ->
															   {
																   assertThat(state()).isEqualTo("RUNNING");
																   assertThat(statusIds("EXPIRED")).contains(first);
																   assertThat(statusIds("RESERVED")).contains(waiting);
															   });
			for(int port : List.of(firstPort, otherPort))
			{
				assertThat(send(service(uri(port, route, "/target/admissions/" + first + "/verify")).POST(
						HttpRequest.BodyPublishers.noBody()).build()).statusCode()).isEqualTo(403);
			}
			assertThat(jdbc.queryForObject(
					"SELECT active_until FROM queue_entry WHERE tenant_id=? AND target_id=? AND id=?",
					java.sql.Timestamp.class, tenant, target, first)).isEqualTo(deadline);
			assertThat(epoch()).isEqualTo(previousEpoch);
		}
	}

	/**
	 * 시각 재개 실패 시 격리 시험의 상태·시간·outbox를 기록하고 원래 실패를 유지한다.
	 *
	 * @param incident 재개할 사고 식별자
	 */
	private void resumeClockWithDiagnostics(UUID incident)
	{
		try
		{
			clockSafety.resume(target, incident);
		}
		catch(AdminRequestException failure)
		{
			var details = new TreeMap<String, Object>();
			details.put("host_now", Instant.now());
			details.put("reason", failure.reason());
			try
			{
				details.putAll(jdbc.queryForMap(
						"SELECT state,epoch,clock_previous_state,clock_checked_at,clock_blocked_at, "
								+ "clock_timestamp() AS db_now,clock_incident_id=? AS same_incident,next_operation_sequence,applied_sequence, "
								+ "(SELECT count(*) FROM queue_outbox o WHERE o.tenant_id=g.tenant_id AND o.target_id=g.target_id AND o.epoch=g.epoch AND o.state='PENDING') AS pending, "
								+ "(SELECT count(*) FROM queue_entry e WHERE e.tenant_id=g.tenant_id AND e.target_id=g.target_id AND e.epoch=g.epoch AND e.status='WAITING') AS db_waiting_count, "
								+ "(SELECT id::text FROM queue_entry e WHERE e.tenant_id=g.tenant_id AND e.target_id=g.target_id AND e.epoch=g.epoch AND e.status='WAITING' ORDER BY queue_sequence LIMIT 1) AS db_head "
								+ "FROM target_guard g WHERE tenant_id=? AND target_id=?", incident, tenant, target));
				long currentEpoch = ((Number) details.get("epoch")).longValue();
				var keys = QueueRedisKeys.of(tenant, target, currentEpoch);
				details.put("redis_epoch", redis.opsForHash().get(keys.metadata(), "epoch"));
				details.put("redis_applied", redis.opsForHash().get(keys.metadata(), "applied_sequence"));
				details.put("redis_waiting_count", redis.opsForZSet().zCard(keys.waiting()));
				details.put("redis_head", redis.opsForZSet().range(keys.waiting(), 0, 0));
			}
			catch(RuntimeException diagnosticFailure)
			{
				failure.addSuppressed(diagnosticFailure);
			}
			throw new AssertionError("Clock resume rejected: " + details, failure);
		}
	}

	/**
	 * 합성 미래 사고의 거부가 진단 값과 함께 보존되는지 검증한다.
	 */
	@Test
	void clockResumeFailureReportsStateAndClockEvidence()
	{
		jdbc.update("INSERT INTO target_guard (tenant_id,target_id,capacity) VALUES (?,?,1)", tenant, target);
		localWorker.runTenantOnce(tenant);
		jdbc.update(
				"UPDATE target_guard SET clock_checked_at=clock_timestamp()-interval '130 seconds' WHERE tenant_id=? AND target_id=?",
				tenant, target);
		localWorker.runTenantOnce(tenant);
		jdbc.update(
				"UPDATE target_guard SET clock_blocked_at=clock_timestamp()+interval '1 hour' WHERE tenant_id=? AND target_id=?",
				tenant, target);
		UUID incident = jdbc.queryForObject(
				"SELECT clock_incident_id FROM target_guard WHERE tenant_id=? AND target_id=?", UUID.class, tenant,
				target);
		TenantContext.set(tenant);
		try
		{
			org.assertj.core.api.Assertions.assertThatThrownBy(() -> resumeClockWithDiagnostics(incident)).isInstanceOf(
							AssertionError.class).hasMessageContaining("TIME_BLOCKED").hasMessageContaining("db_now")
					.hasMessageContaining("host_now");
		}
		finally
		{
			TenantContext.clear();
		}
	}

	/**
	 * 두 Gate가 여러 대상을 감시하면서 WebSocket을 유지하는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	@EnabledIfEnvironmentVariable(named = "TRAFFICGATE_LOAD_TESTS", matches = "true")
	void twoGateProcessesMaintainWebSocketsWhileMonitoringManyTargets() throws Exception
	{
		int targetCount = boundedEnvironment("TRAFFICGATE_MULTI_LOAD_TARGETS", 100, 2, 1000);
		int connectionCount = boundedEnvironment("TRAFFICGATE_MULTI_LOAD_CONNECTIONS", 100, 10, 1000);
		int seconds = boundedEnvironment("TRAFFICGATE_MULTI_LOAD_SECONDS", 30, 25, 600);
		int schedulerThreads = boundedEnvironment("TRAFFICGATE_MULTI_LOAD_SCHEDULER_THREADS", 4, 1, 8);
		String monitorOption = System.getenv().getOrDefault("TRAFFICGATE_MULTI_LOAD_HEALTH_MONITOR", "true");
		if(!List.of("true", "false").contains(monitorOption))
		{
			throw new IllegalArgumentException("invalid health monitor option");
		}
		boolean healthMonitor = Boolean.parseBoolean(monitorOption);
		String fillOption = System.getenv().getOrDefault("TRAFFICGATE_MULTI_LOAD_FILL_TARGETS", "false");
		if(!List.of("true", "false").contains(fillOption))
		{
			throw new IllegalArgumentException("invalid target fill option");
		}
		boolean fillTargets = Boolean.parseBoolean(fillOption);
		Map<String, Object> report = new LinkedHashMap<>();
		report.put("target_count", targetCount);
		report.put("connections_requested", connectionCount);
		report.put("observation_seconds", seconds);
		report.put("gate_processes", 2);
		report.put("scheduler_threads", schedulerThreads);
		report.put("health_monitor_enabled", healthMonitor);
		report.put("other_targets_active_and_waiting", fillTargets);
		report.put("phase", "setup");
		List<WebSocket> sockets = new ArrayList<>();
		List<LoadPresenceProbe> probes = new ArrayList<>();
		try
		{
			UUID routeId = UUID.randomUUID();
			jdbc.update(
					"INSERT INTO target_guard (tenant_id,target_id,capacity,presence_disconnect_enabled,presence_grace_seconds,next_queue_sequence,next_operation_sequence,applied_sequence) VALUES (?,?,?,true,30,?,2,2)",
					tenant, target, connectionCount, connectionCount);
			jdbc.update("INSERT INTO public_gate_route (tenant_id,target_id,route_id,landing_url) VALUES (?,?,?,?)",
						tenant, target, routeId, "https://shop.example/landing");
			List<UUID> entries = new ArrayList<>();
			for(int i = 0; i < connectionCount; i++)
			{
				entries.add(UUID.randomUUID());
			}
			AtomicInteger sequence = new AtomicInteger();
			jdbc.batchUpdate(
					"INSERT INTO queue_entry (id,tenant_id,target_id,visitor_id,status,queue_sequence,epoch,active_until,presence_grace_seconds,presence_seen_at) VALUES (?,?,?,?,'ACTIVE',?,1,clock_timestamp()+interval '15 minutes',300,clock_timestamp())",
					entries, 100, (statement, entry) ->
					{
						int n = sequence.incrementAndGet();
						statement.setObject(1, entry);
						statement.setString(2, tenant);
						statement.setString(3, target);
						statement.setString(4, "visitor-" + n);
						statement.setInt(5, n);
					});
			for(int i = 1; i < targetCount; i++)
			{
				extraTargets.add("load-target-" + String.format(Locale.ROOT, "%06d", i));
			}
			jdbc.batchUpdate("INSERT INTO target_guard (tenant_id,target_id,capacity) VALUES (?,?,10)", extraTargets,
							 100, (statement, name) ->
							 {
								 statement.setString(1, tenant);
								 statement.setString(2, name);
							 });
			Map<String, UUID> waitingIds = new HashMap<>();
			if(fillTargets)
			{
				for(String name : extraTargets)
				{
					waitingIds.put(name, UUID.randomUUID());
				}
				jdbc.batchUpdate(
						"INSERT INTO queue_entry (id,tenant_id,target_id,visitor_id,status,queue_sequence,epoch,active_until) VALUES (?,?,?,'active','ACTIVE',1,1,clock_timestamp()+interval '15 minutes')",
						extraTargets, 100, (statement, name) ->
						{
							statement.setObject(1, UUID.randomUUID());
							statement.setString(2, tenant);
							statement.setString(3, name);
						});
				jdbc.batchUpdate(
						"INSERT INTO queue_entry (id,tenant_id,target_id,visitor_id,status,queue_sequence,epoch) VALUES (?,?,?,'waiting','WAITING',2,1)",
						extraTargets, 100, (statement, name) ->
						{
							statement.setObject(1, waitingIds.get(name));
							statement.setString(2, tenant);
							statement.setString(3, name);
						});
				jdbc.batchUpdate(
						"UPDATE target_guard SET capacity=1,next_queue_sequence=2,next_operation_sequence=3,applied_sequence=3 WHERE tenant_id=? AND target_id=?",
						extraTargets, 100, (statement, name) ->
						{
							statement.setString(1, tenant);
							statement.setString(2, name);
						});
			}
			List<String> allTargets = new ArrayList<>(extraTargets);
			allTargets.add(target);
			for(String name : allTargets)
			{
				QueueRedisKeys keys = QueueRedisKeys.of(tenant, name, 1);
				redis.opsForHash().putAll(keys.metadata(), Map.of("initialized", "1", "epoch", "1", "applied_sequence",
																  name.equals(target) ? "2" : fillTargets ? "3" : "0",
																  "recovery_id", UUID.randomUUID().toString()));
				if(fillTargets && !name.equals(target))
				{
					redis.opsForZSet().add(keys.waiting(), waitingIds.get(name).toString(), 2);
				}
			}
			jdbc.update(
					"UPDATE target_guard SET clock_checked_at=clock_timestamp(), health_valid_until=clock_timestamp()+interval '30 seconds' WHERE tenant_id=?",
					tenant);
			String db = System.getenv().getOrDefault("TRAFFICGATE_POSTGRES_URL",
													 "jdbc:postgresql://127.0.0.1:5432/trafficgate");
			String route = signer.issue(tenant, target, routeId, Instant.now().plusSeconds(900));
			try(RedisProxy proxy = new RedisProxy())
			{
				processes.add(
						startGate(0, proxy.port(), db, "multi-load-gate-1", 2000, schedulerThreads, healthMonitor));
				processes.add(
						startGate(0, proxy.port(), db, "multi-load-gate-2", 2000, schedulerThreads, healthMonitor));
				int first = awaitGatePort(processes.get(0), "multi-load-gate-1");
				int other = awaitGatePort(processes.get(1), "multi-load-gate-2");
				await().atMost(60, TimeUnit.SECONDS).untilAsserted(() ->
																   {
																	   assertThat(processes).allMatch(Process::isAlive);
																	   assertThat(ready(first, route)).isTrue();
																	   assertThat(ready(other, route)).isTrue();
																   });
				report.put("phase", "opening");
				long startedOpening = System.nanoTime();
				GateRoute gateRoute = new GateRoute(tenant, target, routeId);
				for(int i = 0; i < entries.size(); i++)
				{
					LoadPresenceProbe probe = new LoadPresenceProbe();
					probes.add(probe);
					WebSocket socket = presenceSocket(i % 2 == 0 ? first : other, route, probe);
					sockets.add(socket);
					String credential = credentials.issue(gateRoute, entries.get(i), 1, "https://shop.example",
														  Instant.now().plusSeconds(900)).credential();
					socket.sendText(json.writeValueAsString(Map.of("type", "AUTH", "credential", credential)), true)
							.get(8, TimeUnit.SECONDS);
					assertThat(probe.ready.get(8, TimeUnit.SECONDS)).contains("READY");
					report.put("connections_ready", sockets.size());
				}
				report.put("opening_ms", elapsed(startedOpening));
				jdbc.update("UPDATE queue_entry SET presence_grace_seconds=8 WHERE tenant_id=? AND target_id=?", tenant,
							target);
				report.put("phase", "observing");
				report.put("observation_started_utc", Instant.now().toString());
				Map<UUID, Instant> previousLeases = new HashMap<>();
				Set<UUID> renewed = new HashSet<>();
				List<Map<String, Long>> clockEvents = new ArrayList<>();
				List<Map<String, Object>> timeline = new ArrayList<>();
				report.put("timeline", timeline);
				long started = System.nanoTime(), previousElapsed = -1;
				Instant previousDb = null, previousHost = null;
				int samples = 0, minLive = connectionCount, maxUnhealthy = 0, maxChanged = 0;
				long maxGap = 0;
				do
				{
					long queryStarted = System.nanoTime();
					Map<String, Object> sample = jdbc.queryForMap(
							"SELECT clock_timestamp() AS db_now, count(*) FILTER (WHERE state != 'RUNNING' OR epoch != 1) AS changed, count(*) FILTER (WHERE state='RUNNING' AND (health_valid_until IS NULL OR health_valid_until<=clock_timestamp() OR clock_timestamp() NOT BETWEEN clock_checked_at-interval '1 second' AND clock_checked_at+interval '15 seconds')) AS unhealthy, COALESCE(max(EXTRACT(EPOCH FROM (clock_timestamp()-clock_checked_at))*1000) FILTER (WHERE state='RUNNING'),0)::bigint AS gap FROM target_guard WHERE tenant_id=?",
							tenant);
					Instant dbNow = ((java.sql.Timestamp) sample.get("db_now")).toInstant(), hostNow = Instant.now();
					long nowElapsed = elapsed(started), queryMs = elapsed(queryStarted);
					if(previousDb != null)
					{
						long elapsedGap = nowElapsed - previousElapsed, dbGap = Duration.between(previousDb, dbNow)
								.toMillis(), hostGap = Duration.between(previousHost, hostNow).toMillis();
						if(PresenceLoadClock.hasDiscontinuity(elapsedGap, dbGap, hostGap))
						{
							clockEvents.add(
									Map.of("elapsed_gap_ms", elapsedGap, "db_gap_ms", dbGap, "host_gap_ms", hostGap,
										   "query_ms", queryMs));
						}
					}
					long offset = Duration.between(dbNow, hostNow).toMillis();
					if(PresenceLoadClock.hasOffset(offset))
					{
						clockEvents.add(Map.of("offset_ms", offset, "query_ms", queryMs));
					}
					previousDb = dbNow;
					previousHost = hostNow;
					previousElapsed = nowElapsed;
					var leases = jdbc.query(
							"SELECT connection_id,lease_until FROM presence_connection WHERE tenant_id=? AND target_id=? AND lease_until>clock_timestamp()",
							(rs, row) -> Map.entry(rs.getObject(1, UUID.class), rs.getTimestamp(2).toInstant()), tenant,
							target);
					minLive = Math.min(minLive, leases.size());
					for(var lease : leases)
					{
						Instant old = previousLeases.put(lease.getKey(), lease.getValue());
						if(old != null && lease.getValue().isAfter(old))
						{
							renewed.add(lease.getKey());
						}
					}
					maxUnhealthy = Math.max(maxUnhealthy, ((Number) sample.get("unhealthy")).intValue());
					maxChanged = Math.max(maxChanged, ((Number) sample.get("changed")).intValue());
					maxGap = Math.max(maxGap, ((Number) sample.get("gap")).longValue());
					Map<String, Object> hot = jdbc.queryForMap(
							"SELECT state, epoch, COALESCE(health_valid_until > clock_timestamp(), false) AS healthy, COALESCE(EXTRACT(EPOCH FROM (clock_timestamp()-clock_checked_at))*1000,0)::bigint AS clock_gap_ms, (SELECT count(*) FROM queue_entry e WHERE e.tenant_id=g.tenant_id AND e.target_id=g.target_id AND e.status='ACTIVE') AS active FROM target_guard g WHERE tenant_id=? AND target_id=?",
							tenant, target);
					int lockWaiters = jdbc.queryForObject(
							"SELECT count(*) FROM pg_stat_activity WHERE application_name IN ('trafficgate-multi-load-gate-1','trafficgate-multi-load-gate-2') AND wait_event_type='Lock'",
							Integer.class);
					timeline.add(Map.of("elapsed_ms", nowElapsed, "hot_state", hot.get("state"), "hot_epoch",
										hot.get("epoch"), "hot_healthy", hot.get("healthy"), "hot_clock_gap_ms",
										hot.get("clock_gap_ms"), "active", hot.get("active"), "live_leases",
										leases.size(), "lock_waiters", lockWaiters, "closed",
										probes.stream().filter(p -> p.closed.isDone()).count()));
					report.put("samples", ++samples);
					report.put("min_live_leases", minLive);
					report.put("renewed_connections", renewed.size());
					report.put("max_unhealthy_targets", maxUnhealthy);
					report.put("max_changed_targets", maxChanged);
					report.put("max_clock_gap_ms", maxGap);
					report.put("unexpected_closed", probes.stream().filter(p -> p.closed.isDone()).count());
					report.put("clock_events", clockEvents);
					Thread.sleep(500);
				}
				while(elapsed(started) < seconds * 1000L);
				report.put("phase", "assertions");
				report.put("final_active", statusIds("ACTIVE").size());
				int otherActive = jdbc.queryForObject(
						"SELECT count(*) FROM queue_entry WHERE tenant_id=? AND target_id != ? AND status='ACTIVE'",
						Integer.class, tenant, target);
				int otherWaiting = jdbc.queryForObject(
						"SELECT count(*) FROM queue_entry WHERE tenant_id=? AND target_id != ? AND status='WAITING'",
						Integer.class, tenant, target);
				report.put("other_active", otherActive);
				report.put("other_waiting", otherWaiting);
				int queueMismatches = 0;
				if(fillTargets)
				{
					for(String name : extraTargets)
					{
						var actual = redis.opsForZSet().range(QueueRedisKeys.of(tenant, name, 1).waiting(), 0, -1);
						if(!Set.of(waitingIds.get(name).toString()).equals(actual))
						{
							queueMismatches++;
						}
					}
				}
				report.put("other_waiting_redis_mismatches", queueMismatches);
				assertThat(processes).allMatch(Process::isAlive);
				assertThat(clockEvents).isEmpty();
				assertThat(maxChanged).isZero();
				assertThat(maxUnhealthy).isZero();
				assertThat(minLive).isEqualTo(connectionCount);
				assertThat(renewed).hasSize(connectionCount);
				assertThat(probes.stream().filter(p -> p.closed.isDone()).count()).isZero();
				assertThat(statusIds("ACTIVE")).hasSize(connectionCount);
				assertThat(otherActive).isEqualTo(fillTargets ? targetCount - 1 : 0);
				assertThat(otherWaiting).isEqualTo(fillTargets ? targetCount - 1 : 0);
				assertThat(queueMismatches).isZero();
				report.put("phase", "complete");
			}
		}
		catch(Exception |
			  AssertionError failure)
		{
			report.put("failure_type", failure.getClass().getSimpleName());
			throw failure;
		}
		finally
		{
			report.put("connections_opened", sockets.size());
			report.put("close_codes", probes.stream().filter(p -> p.closeCode != null).collect(
					java.util.stream.Collectors.groupingBy(p -> p.closeCode.toString(), TreeMap::new,
														   java.util.stream.Collectors.counting())));
			report.put("socket_errors", probes.stream().filter(p -> p.errorType != null).collect(
					java.util.stream.Collectors.groupingBy(p -> p.errorType, TreeMap::new,
														   java.util.stream.Collectors.counting())));
			sockets.forEach(WebSocket::abort);
			Path output = Path.of("build/reports/trafficgate-multiprocess-presence-load/latest.json");
			Files.createDirectories(output.getParent());
			String result = json.writerWithDefaultPrettyPrinter().writeValueAsString(report);
			Files.writeString(output, result);
			Files.writeString(output.resolveSibling("run-" + UUID.randomUUID() + ".json"), result);
			System.out.println("MULTIPROCESS_PRESENCE_LOAD " + json.writeValueAsString(report));
		}
	}

	/**
	 * 잠금과 입장 연결 부하 중 여러 테넌트가 격리되는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	@EnabledIfEnvironmentVariable(named = "TRAFFICGATE_MULTITENANT_LOAD_TESTS", matches = "true")
	void multipleTenantsRemainIsolatedDuringLockAndPresenceLoad() throws Exception
	{
		int tenantCount = boundedEnvironment("TRAFFICGATE_MULTITENANT_LOAD_TENANTS", 8, 2, 64);
		int targetCount = boundedEnvironment("TRAFFICGATE_MULTITENANT_LOAD_TARGETS", 200, 4, 1000);
		int connectionCount = boundedEnvironment("TRAFFICGATE_MULTITENANT_LOAD_CONNECTIONS", 100, 10, 1000);
		int seconds = boundedEnvironment("TRAFFICGATE_MULTITENANT_LOAD_SECONDS", 30, 25, 300);
		if(targetCount / 2 < tenantCount)
		{
			throw new IllegalArgumentException("target count must be at least twice tenant count");
		}
		Map<String, Object> report = new LinkedHashMap<>();
		report.put("tenants", tenantCount);
		report.put("targets", targetCount);
		report.put("connections_requested", connectionCount);
		report.put("observation_seconds", seconds);
		report.put("lock_seconds", 8);
		report.put("phase", "setup");
		List<WebSocket> sockets = new ArrayList<>();
		List<LoadPresenceProbe> probes = new ArrayList<>();
		List<LoadTarget> fixtures = new ArrayList<>();
		try
		{
			for(int i = 1; i < tenantCount; i++)
			{
				additionalTenants.add("tenant-load-" + UUID.randomUUID());
			}
			List<String> owners = new ArrayList<>();
			owners.add(tenant);
			owners.addAll(additionalTenants);
			Map<String, Integer> positions = new HashMap<>();
			for(int i = 1; i < targetCount; i++)
			{
				String owner = i < targetCount / 2 ? tenant : owners.get(1 + (i - targetCount / 2) % (tenantCount - 1));
				int position = positions.merge(owner, 1, Integer::sum);
				String name = "target-" + String.format(Locale.ROOT, "%06d", position);
				fixtures.add(new LoadTarget(owner, name, UUID.randomUUID()));
				if(owner.equals(tenant))
				{
					extraTargets.add(name);
				}
			}
			LoadTarget locked = fixtures.get(0);
			UUID routeId = UUID.randomUUID();
			jdbc.update(
					"INSERT INTO target_guard (tenant_id,target_id,capacity,presence_disconnect_enabled,presence_grace_seconds,next_queue_sequence,next_operation_sequence,applied_sequence) VALUES (?,?,?,true,30,?,2,2)",
					tenant, target, connectionCount, connectionCount);
			jdbc.update("INSERT INTO public_gate_route (tenant_id,target_id,route_id,landing_url) VALUES (?,?,?,?)",
						tenant, target, routeId, "https://shop.example/landing");
			List<UUID> entries = new ArrayList<>();
			for(int i = 0; i < connectionCount; i++)
			{
				entries.add(UUID.randomUUID());
			}
			AtomicInteger sequence = new AtomicInteger();
			jdbc.batchUpdate(
					"INSERT INTO queue_entry (id,tenant_id,target_id,visitor_id,status,queue_sequence,epoch,active_until,presence_grace_seconds,presence_seen_at) VALUES (?,?,?,?,'ACTIVE',?,1,clock_timestamp()+interval '15 minutes',300,clock_timestamp())",
					entries, 100, (statement, entry) ->
					{
						int n = sequence.incrementAndGet();
						statement.setObject(1, entry);
						statement.setString(2, tenant);
						statement.setString(3, target);
						statement.setString(4, "visitor-" + n);
						statement.setInt(5, n);
					});
			jdbc.batchUpdate(
					"INSERT INTO target_guard (tenant_id,target_id,capacity,next_queue_sequence,next_operation_sequence,applied_sequence) VALUES (?,?,1,2,3,3)",
					fixtures, 100, (statement, item) ->
					{
						statement.setString(1, item.owner());
						statement.setString(2, item.target());
					});
			jdbc.batchUpdate(
					"INSERT INTO queue_entry (id,tenant_id,target_id,visitor_id,status,queue_sequence,epoch,active_until) VALUES (?,?,?,'active','ACTIVE',1,1,clock_timestamp()+interval '15 minutes')",
					fixtures, 100, (statement, item) ->
					{
						statement.setObject(1, UUID.randomUUID());
						statement.setString(2, item.owner());
						statement.setString(3, item.target());
					});
			jdbc.batchUpdate(
					"INSERT INTO queue_entry (id,tenant_id,target_id,visitor_id,status,queue_sequence,epoch) VALUES (?,?,?,'waiting','WAITING',2,1)",
					fixtures, 100, (statement, item) ->
					{
						statement.setObject(1, item.waiting());
						statement.setString(2, item.owner());
						statement.setString(3, item.target());
					});
			QueueRedisKeys rootKeys = QueueRedisKeys.of(tenant, target, 1);
			redis.opsForHash().putAll(rootKeys.metadata(),
									  Map.of("initialized", "1", "epoch", "1", "applied_sequence", "2", "recovery_id",
											 UUID.randomUUID().toString()));
			for(LoadTarget item : fixtures)
			{
				QueueRedisKeys keys = QueueRedisKeys.of(item.owner(), item.target(), 1);
				redis.opsForHash().putAll(keys.metadata(),
										  Map.of("initialized", "1", "epoch", "1", "applied_sequence", "3",
												 "recovery_id", UUID.randomUUID().toString()));
				redis.opsForZSet().add(keys.waiting(), item.waiting().toString(), 2);
			}
			for(String owner : owners)
			{
				jdbc.update(
						"UPDATE target_guard SET clock_checked_at=clock_timestamp(), health_valid_until=clock_timestamp()+interval '30 seconds' WHERE tenant_id=?",
						owner);
			}
			String db = System.getenv().getOrDefault("TRAFFICGATE_POSTGRES_URL",
													 "jdbc:postgresql://127.0.0.1:5432/trafficgate");
			String route = signer.issue(tenant, target, routeId, Instant.now().plusSeconds(900));
			try(RedisProxy proxy = new RedisProxy())
			{
				String configuredTenants = String.join(",", owners);
				report.put("phase", "starting_gates");
				processes.add(startGate(0, proxy.port(), db, "tenant-load-gate-1", 2000, 4, true, configuredTenants));
				processes.add(startGate(0, proxy.port(), db, "tenant-load-gate-2", 2000, 4, true, configuredTenants));
				int first = awaitGatePort(processes.get(0), "tenant-load-gate-1");
				int other = awaitGatePort(processes.get(1), "tenant-load-gate-2");
				await().atMost(60, TimeUnit.SECONDS).untilAsserted(() ->
																   {
																	   assertThat(processes).allMatch(Process::isAlive);
																	   assertThat(ready(first, route)).isTrue();
																	   assertThat(ready(other, route)).isTrue();
																   });
				report.put("phase", "opening");
				GateRoute gateRoute = new GateRoute(tenant, target, routeId);
				long opening = System.nanoTime();
				for(int i = 0; i < entries.size(); i++)
				{
					LoadPresenceProbe probe = new LoadPresenceProbe();
					probes.add(probe);
					WebSocket socket = presenceSocket(i % 2 == 0 ? first : other, route, probe);
					sockets.add(socket);
					String credential = credentials.issue(gateRoute, entries.get(i), 1, "https://shop.example",
														  Instant.now().plusSeconds(900)).credential();
					socket.sendText(json.writeValueAsString(Map.of("type", "AUTH", "credential", credential)), true)
							.get(8, TimeUnit.SECONDS);
					assertThat(probe.ready.get(8, TimeUnit.SECONDS)).contains("READY");
					report.put("connections_ready", sockets.size());
				}
				report.put("opening_ms", elapsed(opening));
				jdbc.update("UPDATE queue_entry SET presence_grace_seconds=8 WHERE tenant_id=? AND target_id=?", tenant,
							target);
				report.put("phase", "observing");
				Instant observedAt = Instant.now();
				report.put("observation_started_utc", observedAt.toString());
				Map<UUID, Instant> previousLeases = new HashMap<>();
				Set<UUID> renewed = new HashSet<>();
				Map<String, Integer> tenantUnhealthy = new LinkedHashMap<>();
				for(int i = 0; i < owners.size(); i++)
				{
					tenantUnhealthy.put("tenant-" + i, 0);
				}
				List<Map<String, Long>> clockEvents = new ArrayList<>();
				int samples = 0, minLive = connectionCount, maxUnhealthy = 0, maxOtherUnhealthy = 0, maxChanged = 0;
				long maxGap = 0, previousElapsed = -1;
				Instant previousDb = null, previousHost = null;
				java.sql.Timestamp observedFrom = jdbc.queryForObject("SELECT clock_timestamp()",
																	  java.sql.Timestamp.class);
				try(var lock = jdbc.getDataSource().getConnection())
				{
					lock.setAutoCommit(false);
					try(var statement = lock.prepareStatement(
							"SELECT target_id FROM target_guard WHERE tenant_id=? AND target_id=? FOR UPDATE"))
					{
						statement.setString(1, locked.owner());
						statement.setString(2, locked.target());
						statement.executeQuery().close();
					}
					boolean lockHeld = true;
					long started = System.nanoTime();
					do
					{
						long sampleStarted = System.nanoTime();
						long current = elapsed(started);
						if(lockHeld && current >= 8000)
						{
							lock.rollback();
							lockHeld = false;
						}
						List<TenantSample> rows = tenantSamples(owners, locked);
						assertThat(rows).hasSize(tenantCount);
						Instant dbTime = rows.get(0).dbTime(), hostTime = Instant.now();
						long currentElapsed = elapsed(started), queryMs = elapsed(sampleStarted);
						if(previousDb != null)
						{
							long elapsedGap = currentElapsed - previousElapsed, dbGap = Duration.between(previousDb,
																										 dbTime)
									.toMillis(), hostGap = Duration.between(previousHost, hostTime).toMillis();
							if(PresenceLoadClock.hasDiscontinuity(elapsedGap, dbGap, hostGap))
							{
								clockEvents.add(
										Map.of("elapsed_gap_ms", elapsedGap, "db_gap_ms", dbGap, "host_gap_ms", hostGap,
											   "query_ms", queryMs));
							}
						}
						long offset = Duration.between(dbTime, hostTime).toMillis();
						if(PresenceLoadClock.hasOffset(offset))
						{
							clockEvents.add(Map.of("offset_ms", offset, "query_ms", queryMs));
						}
						previousDb = dbTime;
						previousHost = hostTime;
						previousElapsed = currentElapsed;
						int unhealthy = 0, otherUnhealthy = 0, changed = 0;
						for(TenantSample row : rows)
						{
							int index = owners.indexOf(row.owner());
							tenantUnhealthy.merge("tenant-" + index, row.unhealthy(), Math::max);
							unhealthy += row.unhealthy();
							if(index != 0)
							{
								otherUnhealthy += row.unhealthy();
							}
							changed += row.changed();
							maxGap = Math.max(maxGap, row.maxGapMillis());
						}
						maxUnhealthy = Math.max(maxUnhealthy, unhealthy);
						maxOtherUnhealthy = Math.max(maxOtherUnhealthy, otherUnhealthy);
						maxChanged = Math.max(maxChanged, changed);
						var leases = jdbc.query(
								"SELECT connection_id,lease_until FROM presence_connection WHERE tenant_id=? AND target_id=? AND lease_until>clock_timestamp()",
								(rs, row) -> Map.entry(rs.getObject(1, UUID.class), rs.getTimestamp(2).toInstant()),
								tenant, target);
						minLive = Math.min(minLive, leases.size());
						for(var lease : leases)
						{
							Instant old = previousLeases.put(lease.getKey(), lease.getValue());
							if(old != null && lease.getValue().isAfter(old))
							{
								renewed.add(lease.getKey());
							}
						}
						report.put("samples", ++samples);
						report.put("min_live_leases", minLive);
						report.put("renewed_connections", renewed.size());
						report.put("max_unhealthy", maxUnhealthy);
						report.put("max_other_tenant_unhealthy", maxOtherUnhealthy);
						report.put("max_unhealthy_by_tenant", tenantUnhealthy);
						report.put("max_changed", maxChanged);
						report.put("max_clock_gap_ms", maxGap);
						report.put("clock_events", clockEvents);
						report.put("lock_released", !lockHeld);
						report.put("unexpected_closed", probes.stream().filter(p -> p.closed.isDone()).count());
						Thread.sleep(500);
					}
					while(elapsed(started) < seconds * 1000L);
					if(lockHeld)
					{
						lock.rollback();
					}
				}
				Instant observedUntil = Instant.now();
				report.put("observation_ended_utc", observedUntil.toString());
				report.put("monitor_saturation_warnings",
						   countGateWarnings("Health monitor work capacity is full", observedAt, observedUntil));
				report.put("monitor_failure_warnings",
						   countGateWarnings("Health monitor check failed", observedAt, observedUntil));
				report.put("worker_failure_warnings",
						   countGateWarnings("Queue worker target processing failed", observedAt, observedUntil));
				report.put("monitor_metric_snapshots", readGateMetrics(observedAt, observedUntil));
				report.put("phase", "assertions");
				int active = 0, waiting = 0, redisMismatch = 0, checkedAfterStart = 0, finalChanged = 0;
				for(String owner : owners)
				{
					active += jdbc.queryForObject(
							"SELECT count(*) FROM queue_entry WHERE tenant_id=? AND status='ACTIVE'", Integer.class,
							owner);
					waiting += jdbc.queryForObject(
							"SELECT count(*) FROM queue_entry WHERE tenant_id=? AND status='WAITING'", Integer.class,
							owner);
					checkedAfterStart += jdbc.queryForObject(
							"SELECT count(*) FROM target_guard WHERE tenant_id=? AND clock_checked_at>?", Integer.class,
							owner, observedFrom);
					finalChanged += jdbc.queryForObject(
							"SELECT count(*) FROM target_guard WHERE tenant_id=? AND (state != 'RUNNING' OR epoch != 1)",
							Integer.class, owner);
				}
				for(LoadTarget item : fixtures)
				{
					var actual = redis.opsForZSet().range(QueueRedisKeys.of(item.owner(), item.target(), 1).waiting(),
														  0, -1);
					if(!Set.of(item.waiting().toString()).equals(actual))
					{
						redisMismatch++;
					}
				}
				boolean lockedRecovered = Boolean.TRUE.equals(jdbc.queryForObject(
						"SELECT state='RUNNING' AND health_valid_until>clock_timestamp() AND clock_checked_at>? FROM target_guard WHERE tenant_id=? AND target_id=?",
						Boolean.class, java.sql.Timestamp.from(observedFrom.toInstant().plusSeconds(8)), locked.owner(),
						locked.target()));
				report.put("final_active", active);
				report.put("final_waiting", waiting);
				report.put("redis_mismatches", redisMismatch);
				report.put("checked_after_start", checkedAfterStart);
				report.put("locked_target_recovered", lockedRecovered);
				report.put("final_changed", finalChanged);
				assertThat(processes).allMatch(Process::isAlive);
				assertThat(clockEvents).isEmpty();
				assertThat(maxChanged).isZero();
				assertThat(maxUnhealthy).isZero();
				assertThat(minLive).isEqualTo(connectionCount);
				assertThat(renewed).hasSize(connectionCount);
				assertThat(probes.stream().filter(probe -> probe.closed.isDone()).count()).isZero();
				assertThat(active).isEqualTo(connectionCount + targetCount - 1);
				assertThat(waiting).isEqualTo(targetCount - 1);
				assertThat(checkedAfterStart).isEqualTo(targetCount);
				assertThat(lockedRecovered).isTrue();
				assertThat(finalChanged).isZero();
				assertThat(redisMismatch).isZero();
				report.put("phase", "complete");
			}
		}
		catch(Exception |
			  AssertionError failure)
		{
			report.put("failure_type", failure.getClass().getSimpleName());
			throw failure;
		}
		finally
		{
			report.put("connections_opened", sockets.size());
			report.put("gate_process_states",
					   processes.stream().map(process -> process.isAlive() ? "running" : "exit_" + process.exitValue())
							   .toList());
			report.put("close_codes", probes.stream().filter(probe -> probe.closeCode != null).collect(
					java.util.stream.Collectors.groupingBy(probe -> probe.closeCode.toString(), TreeMap::new,
														   java.util.stream.Collectors.counting())));
			sockets.forEach(WebSocket::abort);
			Path output = Path.of("build/reports/trafficgate-multitenant-load/latest.json");
			Files.createDirectories(output.getParent());
			String result = json.writerWithDefaultPrettyPrinter().writeValueAsString(report);
			Files.writeString(output, result);
			Files.writeString(output.resolveSibling("run-" + UUID.randomUUID() + ".json"), result);
			System.out.println("MULTITENANT_LOAD " + json.writeValueAsString(report));
		}
	}

	/**
	 * 여러 테넌트의 대상 건강 상태를 관찰한다.
	 *
	 * @param owners 조회할 테넌트 목록
	 * @param locked 시험에서 잠근 대상
	 * @return 테넌트별 관찰값
	 */
	private List<TenantSample> tenantSamples(List<String> owners, LoadTarget locked)
	{
		String sql =
				"WITH scoped AS (SELECT *, (tenant_id=? AND target_id=?) AS test_locked FROM target_guard WHERE tenant_id=ANY(?)) "
						+ "SELECT tenant_id,clock_timestamp() AS db_now, count(*) FILTER (WHERE NOT test_locked AND state='RUNNING' AND (health_valid_until IS NULL OR health_valid_until<=clock_timestamp() OR clock_timestamp() NOT BETWEEN clock_checked_at-interval '1 second' AND clock_checked_at+interval '15 seconds')) AS unhealthy, "
						+ "count(*) FILTER (WHERE state != 'RUNNING' OR epoch != 1) AS changed, COALESCE(max(EXTRACT(EPOCH FROM (clock_timestamp()-clock_checked_at))*1000) FILTER (WHERE NOT test_locked AND state='RUNNING'),0)::bigint AS gap FROM scoped GROUP BY tenant_id";
		return jdbc.query(connection ->
						  {
							  var statement = connection.prepareStatement(sql);
							  statement.setString(1, locked.owner());
							  statement.setString(2, locked.target());
							  statement.setArray(3, connection.createArrayOf("text", owners.toArray()));
							  return statement;
						  }, (rs, row) -> new TenantSample(rs.getString("tenant_id"),
														   rs.getTimestamp("db_now").toInstant(),
														   rs.getInt("unhealthy"), rs.getInt("changed"),
														   rs.getLong("gap")));
	}

	/**
	 * 다중 테넌트 부하 시험의 대상.
	 *
	 * @param owner   테넌트 식별자
	 * @param target  대상 식별자
	 * @param waiting 대기 항목 식별자
	 * @author changyeob lee(surisuri)
	 * @version 1.0 2026-11-04
	 */
	private record LoadTarget(String owner, String target, UUID waiting)
	{
	}

	/**
	 * 테넌트별 대상 건강 관찰값.
	 *
	 * @param owner        테넌트 식별자
	 * @param dbTime       DB 관찰 시각
	 * @param unhealthy    건강 기한이 지난 대상 수
	 * @param changed      상태가 변경된 대상 수
	 * @param maxGapMillis 관찰된 최대 간격(밀리초)
	 * @author changyeob lee(surisuri)
	 * @version 1.0 2026-11-04
	 */
	private record TenantSample(String owner, Instant dbTime, int unhealthy, int changed, long maxGapMillis)
	{
	}

	/**
	 * Gate 로그에서 실제 수신 포트가 나타날 때까지 기다린다.
	 *
	 * @param process 시작된 Gate 프로세스
	 * @param name    Gate 로그 이름
	 * @return Gate 수신 포트
	 */
	private int awaitGatePort(Process process, String name)
	{
		Path log = Path.of("build/reports/trafficgate-load", name + ".log");
		AtomicInteger port = new AtomicInteger();
		await().atMost(40, TimeUnit.SECONDS).pollInterval(Duration.ofMillis(100)).until(() ->
																						{
																							if(!process.isAlive())
																							{
																								throw new IllegalStateException(
																										"test gate exited before startup");
																							}
																							if(!Files.exists(log))
																							{
																								return false;
																							}
																							var match = java.util.regex.Pattern.compile(
																											"Tomcat started on port ([0-9]+) \\(http\\)")
																									.matcher(
																											Files.readString(
																													log));
																							if(!match.find())
																							{
																								return false;
																							}
																							port.set(Integer.parseInt(
																									match.group(1)));
																							return true;
																						});
		return port.get();
	}

	/**
	 * Gate 로그의 대기 연결 종료 유형을 집계한다.
	 *
	 * @param names 조회할 Gate 로그 이름
	 * @return 종료 유형별 횟수
	 * @throws IOException 로그를 읽지 못했을 때
	 */
	private Map<String, Long> waitingCloseCauses(String... names) throws IOException
	{
		Map<String, Long> causes = new TreeMap<>();
		var pattern = java.util.regex.Pattern.compile("Waiting websocket closed: eventId=[^,]+, cause=([a-z_]+)");
		for(String name : names)
		{
			try(var lines = Files.lines(Path.of("build/reports/trafficgate-load", name + ".log")))
			{
				lines.forEach(line ->
							  {
								  var match = pattern.matcher(line);
								  if(match.find())
								  {
									  causes.merge(match.group(1), 1L, Long::sum);
								  }
							  });
			}
		}
		return causes;
	}

	/**
	 * 지정한 구간의 Gate 경고를 집계한다.
	 *
	 * @param marker 찾을 경고 문자열
	 * @param from   구간 시작 시각
	 * @param until  구간 종료 시각
	 * @return 일치하는 경고 수
	 * @throws IOException 로그를 읽지 못했을 때
	 */
	private long countGateWarnings(String marker, Instant from, Instant until) throws IOException
	{
		long total = 0;
		for(String name : List.of("tenant-load-gate-1", "tenant-load-gate-2"))
		{
			try(var lines = Files.lines(Path.of("build/reports/trafficgate-load", name + ".log")))
			{
				total += lines.filter(line -> line.contains(marker)).filter(line ->
																			{
																				int end = line.indexOf(' ');
																				if(end <= 0)
																				{
																					return false;
																				}
																				try
																				{
																					Instant instant = java.time.OffsetDateTime.parse(
																									line.substring(0, end))
																							.toInstant();
																					return !instant.isBefore(from)
																							&& !instant.isAfter(until);
																				}
																				catch(java.time.format.DateTimeParseException ignored)
																				{
																					return false;
																				}
																			}).count();
			}
		}
		return total;
	}

	/**
	 * 지정한 구간의 Gate 건강 모니터 지표를 읽는다.
	 *
	 * @param from  구간 시작 시각
	 * @param until 구간 종료 시각
	 * @return 관찰된 Gate 지표 목록
	 * @throws IOException 로그를 읽지 못했을 때
	 */
	private List<Map<String, Object>> readGateMetrics(Instant from, Instant until) throws IOException
	{
		List<Map<String, Object>> result = new ArrayList<>();
		var pattern = java.util.regex.Pattern.compile(
				"(?:^|, )(capacity|pending|running|peakPending|submitted|completed|refreshed|notRefreshed|clockSkipped|failed|dispatchFailures|rejected|cancelled|duplicates|saturationEvents|saturationMillis|currentSaturationMillis)=([0-9]+)");
		List<String> names = List.of("tenant-load-gate-1", "tenant-load-gate-2");
		for(int i = 0; i < names.size(); i++)
		{
			int gate = i + 1;
			try(var lines = Files.lines(Path.of("build/reports/trafficgate-load", names.get(i) + ".log")))
			{
				lines.filter(line -> line.contains("Health monitor metrics: phase=periodic")).forEach(line ->
																									  {
																										  int end = line.indexOf(
																												  ' ');
																										  if(end <= 0)
																										  {
																											  return;
																										  }
																										  try
																										  {
																											  Instant time = java.time.OffsetDateTime.parse(
																															  line.substring(
																																	  0,
																																	  end))
																													  .toInstant();
																											  if(time.isBefore(
																													  from)
																													  || time.isAfter(
																													  until))
																											  {
																												  return;
																											  }
																											  Map<String, Object> item = new LinkedHashMap<>();
																											  item.put(
																													  "gate",
																													  gate);
																											  item.put(
																													  "time",
																													  time.toString());
																											  var match = pattern.matcher(
																													  line);
																											  while(match.find())
																											  {
																												  item.put(
																														  match.group(
																																  1),
																														  Long.parseLong(
																																  match.group(
																																		  2)));
																											  }
																											  result.add(
																													  item);
																										  }
																										  catch(java.time.format.DateTimeParseException ignored)
																										  {
																										  }
																									  });
			}
		}
		return result;
	}

	/**
	 * 환경 변수의 정수 값이 허용 범위인지 검사한다.
	 *
	 * @param name     환경 변수 이름
	 * @param fallback 설정이 없을 때의 기본값
	 * @param minimum  허용 최솟값
	 * @param maximum  허용 최댓값
	 * @return 검증된 정수 값
	 */
	private static int boundedEnvironment(String name, int fallback, int minimum, int maximum)
	{
		int value = Integer.parseInt(System.getenv().getOrDefault(name, Integer.toString(fallback)));
		if(value < minimum || value > maximum)
		{
			throw new IllegalArgumentException(name + " must be " + minimum + ".." + maximum);
		}
		return value;
	}

	/**
	 * 지정한 설정으로 독립 Gate 프로세스를 시작한다.
	 *
	 * @param port      Gate 수신 포트
	 * @param redisPort Redis 또는 시험 프록시 포트
	 * @param db        시험용 PostgreSQL 주소
	 * @param name      Gate 로그 이름
	 * @return 시작된 Gate 프로세스
	 * @throws Exception 프로세스를 시작하지 못했을 때
	 */
	private Process startGate(int port, int redisPort, String db, String name) throws Exception
	{
		return startGate(port, redisPort, db, name, 500, 4, true);
	}

	/**
	 * 지정한 설정으로 독립 Gate 프로세스를 시작한다.
	 *
	 * @param port             Gate 수신 포트
	 * @param redisPort        Redis 또는 시험 프록시 포트
	 * @param db               시험용 PostgreSQL 주소
	 * @param name             Gate 로그 이름
	 * @param delayMs          작업자 실행 간격(밀리초)
	 * @param schedulerThreads 스케줄러 스레드 수
	 * @param healthMonitor    독립 건강 모니터 사용 여부
	 * @return 시작된 Gate 프로세스
	 * @throws Exception 프로세스를 시작하지 못했을 때
	 */
	private Process startGate(int port, int redisPort, String db, String name, int delayMs, int schedulerThreads,
							  boolean healthMonitor) throws Exception
	{
		return startGate(port, redisPort, db, name, delayMs, schedulerThreads, healthMonitor, tenant);
	}

	/**
	 * 지정한 설정으로 독립 Gate 프로세스를 시작한다.
	 *
	 * @param port              Gate 수신 포트
	 * @param redisPort         Redis 또는 시험 프록시 포트
	 * @param db                시험용 PostgreSQL 주소
	 * @param name              Gate 로그 이름
	 * @param delayMs           작업자 실행 간격(밀리초)
	 * @param schedulerThreads  스케줄러 스레드 수
	 * @param healthMonitor     독립 건강 모니터 사용 여부
	 * @param configuredTenants 작업자가 처리할 테넌트 설정
	 * @return 시작된 Gate 프로세스
	 * @throws Exception 프로세스를 시작하지 못했을 때
	 */
	private Process startGate(int port, int redisPort, String db, String name, int delayMs, int schedulerThreads,
							  boolean healthMonitor, String configuredTenants) throws Exception
	{
		return startGate(port, redisPort, db, name, delayMs, schedulerThreads, healthMonitor, configuredTenants, null,
						 null);
	}

	/**
	 * 지정한 설정으로 독립 Gate 프로세스를 시작한다.
	 *
	 * @param port              Gate 수신 포트
	 * @param redisPort         Redis 또는 시험 프록시 포트
	 * @param db                시험용 PostgreSQL 주소
	 * @param name              Gate 로그 이름
	 * @param delayMs           작업자 실행 간격(밀리초)
	 * @param schedulerThreads  스케줄러 스레드 수
	 * @param healthMonitor     독립 건강 모니터 사용 여부
	 * @param configuredTenants 작업자가 처리할 테넌트 설정
	 * @param adminOrigin       관리자 요청 origin, 없으면 null
	 * @param adminTokenHash    관리자 토큰 해시, 없으면 null
	 * @return 시작된 Gate 프로세스
	 * @throws Exception 프로세스를 시작하지 못했을 때
	 */
	private Process startGate(int port, int redisPort, String db, String name, int delayMs, int schedulerThreads,
							  boolean healthMonitor, String configuredTenants, String adminOrigin,
							  String adminTokenHash) throws Exception
	{
		return startGate(port, redisPort, db, name, delayMs, schedulerThreads, healthMonitor, configuredTenants,
						 adminOrigin, adminTokenHash, List.of());
	}

	/**
	 * 지정한 설정으로 독립 Gate 프로세스를 시작한다.
	 *
	 * @param port              Gate 수신 포트
	 * @param redisPort         Redis 또는 시험 프록시 포트
	 * @param db                시험용 PostgreSQL 주소
	 * @param name              Gate 로그 이름
	 * @param delayMs           작업자 실행 간격(밀리초)
	 * @param schedulerThreads  스케줄러 스레드 수
	 * @param healthMonitor     독립 건강 모니터 사용 여부
	 * @param configuredTenants 작업자가 처리할 테넌트 설정
	 * @param adminOrigin       관리자 요청 origin, 없으면 null
	 * @param adminTokenHash    관리자 토큰 해시, 없으면 null
	 * @param options           추가 실행 설정
	 * @return 시작된 Gate 프로세스
	 * @throws Exception 프로세스를 시작하지 못했을 때
	 */
	private Process startGate(int port, int redisPort, String db, String name, int delayMs, int schedulerThreads,
							  boolean healthMonitor, String configuredTenants, String adminOrigin,
							  String adminTokenHash, List<String> options) throws Exception
	{
		return startGate(port, redisPort, db, name, delayMs, schedulerThreads, healthMonitor, configuredTenants,
						 adminOrigin, adminTokenHash, options, null);
	}

	/**
	 * 지정한 설정으로 독립 Gate 프로세스를 시작한다.
	 *
	 * @param port              Gate 수신 포트
	 * @param redisPort         Redis 또는 시험 프록시 포트
	 * @param db                시험용 PostgreSQL 주소
	 * @param name              Gate 로그 이름
	 * @param delayMs           작업자 실행 간격(밀리초)
	 * @param schedulerThreads  스케줄러 스레드 수
	 * @param healthMonitor     독립 건강 모니터 사용 여부
	 * @param configuredTenants 작업자가 처리할 테넌트 설정
	 * @param adminOrigin       관리자 요청 origin, 없으면 null
	 * @param adminTokenHash    관리자 토큰 해시, 없으면 null
	 * @param options           추가 실행 설정
	 * @param legacyJar         구버전 실행 파일, 없으면 현재 빌드
	 * @return 시작된 Gate 프로세스
	 * @throws Exception 프로세스를 시작하지 못했을 때
	 */
	private Process startGate(int port, int redisPort, String db, String name, int delayMs, int schedulerThreads,
							  boolean healthMonitor, String configuredTenants, String adminOrigin,
							  String adminTokenHash, List<String> options, Path legacyJar) throws Exception
	{
		Path jar = legacyJar == null ? Path.of("build/libs/trafficgate-0.0.1-SNAPSHOT.jar").toAbsolutePath()
									 : legacyJar.toAbsolutePath();
		assertThat(jar).exists();
		Path logs = Path.of("build/reports/trafficgate-load");
		Files.createDirectories(logs);
		List<String> args = new ArrayList<>(
				List.of(Path.of(System.getProperty("java.home"), "bin", "java").toString(), "-jar", jar.toString(),
						"--server.port=" + port, "--server.address=127.0.0.1", "--spring.datasource.url=" + db,
						"--spring.data.redis.host=127.0.0.1", "--spring.data.redis.port=" + redisPort,
						"--spring.data.redis.url=redis://127.0.0.1:" + redisPort,
						"--trafficgate.public.origin=" + (adminOrigin == null ? "https://gate.test" : adminOrigin),
						"--trafficgate.public.route-key-id=load-key",
						"--trafficgate.public.route-signing-key=AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=",
						"--trafficgate.public.visitor-hmac-key=AQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQE=",
						"--trafficgate.security.code-encryption-key=AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=",
						"--trafficgate.security.presence-signing-key=AQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQE=",
						"--trafficgate.public.rate-limit-per-client=20000",
						"--trafficgate.public.rate-limit-per-tenant=20000", "--trafficgate.target.require-https=false",
						"--trafficgate.worker.health-validity-seconds=5", "--trafficgate.worker.delay-ms=" + delayMs,
						"--trafficgate.worker.tenants=" + configuredTenants,
						"--spring.task.scheduling.pool.size=" + schedulerThreads,
						"--trafficgate.health-monitor.enabled=" + healthMonitor,
						"--spring.datasource.hikari.data-source-properties.ApplicationName=trafficgate-" + name));
		if(adminOrigin != null)
		{
			args.add("--trafficgate.admin.enabled=true");
			args.add("--trafficgate.admin.tenant=" + tenant);
			args.add("--trafficgate.admin.token-hash=" + adminTokenHash);
		}
		if(options.stream().noneMatch(option -> option.startsWith("--trafficgate.worker.auto-promote=")))
		{
			args.add("--trafficgate.worker.auto-promote=true");
		}
		args.addAll(options);
		ProcessBuilder b = new ProcessBuilder(args);
		return b.redirectErrorStream(true).redirectOutput(logs.resolve(name + ".log").toFile()).start();
	}

	/**
	 * Gate 방문자 API의 준비 여부를 확인한다.
	 *
	 * @param port  Gate 수신 포트
	 * @param route 공개 경로 토큰
	 * @return 방문자 API가 HTTP 200이면 true
	 */
	private boolean ready(int port, String route)
	{
		try
		{
			return send(uri(port, route, "/visitor").GET().build()).statusCode() == 200;
		}
		catch(Exception e)
		{
			return false;
		}
	}

	/**
	 * Gate에서 시험용 방문자와 CSRF 자격을 발급받는다.
	 *
	 * @param port  Gate 수신 포트
	 * @param route 공개 경로 토큰
	 * @return 발급된 방문자 자격
	 * @throws Exception 요청 또는 응답 검증에 실패했을 때
	 */
	private Visitor visitor(int port, String route) throws Exception
	{
		var r = send(uri(port, route, "/visitor").GET().build());
		assertThat(r.statusCode()).isEqualTo(200);
		String cookie = r.headers().allValues("Set-Cookie").stream().filter(
				v -> v.startsWith("__Host-trafficgate-visitor=")).findFirst().orElseThrow().split(";", 2)[0];
		String csrf = r.headers().allValues("Set-Cookie").stream().filter(v -> v.startsWith("__Host-trafficgate-csrf="))
				.findFirst().orElseThrow().split(";", 2)[0];
		return new Visitor(cookie, csrf, json.readTree(r.body()).path("data").path("csrfToken").asText());
	}

	/**
	 * 제한된 횟수만큼 재시도해 방문자를 대기열에 등록한다.
	 *
	 * @param port    Gate 수신 포트
	 * @param route   공개 경로 토큰
	 * @param visitor 등록할 방문자 자격
	 * @return 등록된 대기 항목 식별자
	 * @throws Exception 요청 또는 응답 검증에 실패했을 때
	 */
	private UUID registerEventually(int port, String route, Visitor visitor) throws Exception
	{
		Map<Integer, Integer> statuses = new TreeMap<>();
		for(int i = 0; i < 10; i++)
		{
			var r = register(port, route, visitor);
			statuses.merge(r.statusCode(), 1, Integer::sum);
			if(r.statusCode() == 200)
			{
				return UUID.fromString(json.readTree(r.body()).path("data").path("entryId").asText());
			}
			Thread.sleep(100);
		}
		var clock = jdbc.queryForMap("SELECT state,clock_previous_state, "
											 + "EXTRACT(EPOCH FROM (clock_blocked_at-clock_checked_at)) AS incident_gap_seconds, "
											 + "EXTRACT(EPOCH FROM (clock_timestamp()-clock_checked_at)) AS current_gap_seconds "
											 + "FROM target_guard WHERE tenant_id=? AND target_id=?", tenant, target);
		throw new AssertionError("registration failed; statuses=" + statuses + "; clock=" + clock);
	}

	/**
	 * 방문자를 대기열에 등록하는 요청을 보낸다.
	 *
	 * @param port  Gate 수신 포트
	 * @param route 공개 경로 토큰
	 * @param v     등록할 방문자 자격
	 * @return HTTP 응답
	 * @throws Exception 요청에 실패했을 때
	 */
	private HttpResponse<String> register(int port, String route, Visitor v) throws Exception
	{
		return send(uri(port, route, "/entries").header("Origin", "https://gate.test").header("Cookie",
																							  v.cookie() + "; "
																									  + v.csrfCookie())
							.header("X-XSRF-TOKEN", v.csrf()).POST(HttpRequest.BodyPublishers.noBody()).build());
	}

	/**
	 * 예약을 수락하고 발급된 입장 코드를 교환한다.
	 *
	 * @param port  Gate 수신 포트
	 * @param route 공개 경로 토큰
	 * @param v     방문자 자격
	 * @param id    대기 항목 식별자
	 * @return 교환한 입장 코드
	 * @throws Exception 요청 또는 응답 검증에 실패했을 때
	 */
	private String claimAndExchange(int port, String route, Visitor v, UUID id) throws Exception
	{
		HttpResponse<String> claimed = null;
		for(int i = 0; i < 20; i++)
		{
			claimed = send(uri(port, route, "/admissions/" + id + "/claim").header("Origin", "https://gate.test")
								   .header("Cookie", v.cookie() + "; " + v.csrfCookie()).header("X-XSRF-TOKEN",
																								v.csrf()).header(
							"Idempotency-Key", "claim-" + id).POST(HttpRequest.BodyPublishers.noBody()).build());
			if(claimed.statusCode() == 200)
			{
				break;
			}
			Thread.sleep(100);
		}
		assertThat(claimed.statusCode()).isEqualTo(200);
		String code = json.readTree(claimed.body()).path("data").path("code").asText();
		var response = send(service(uri(port, route, "/target/codes/exchange")).header("Content-Type",
																					   "application/json").header(
				"Idempotency-Key", "exchange-" + id).POST(HttpRequest.BodyPublishers.ofString(
				json.writeValueAsString(Map.of("code", code)))).build());
		assertThat(response.statusCode()).isEqualTo(200);
		return code;
	}

	/**
	 * 시험용 Gate API 요청을 구성한다.
	 *
	 * @param port   Gate 수신 포트
	 * @param route  공개 경로 토큰
	 * @param suffix Gate API 경로 접미사
	 * @return HTTP 요청 빌더
	 */
	private HttpRequest.Builder uri(int port, String route, String suffix)
	{
		return HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + "/api/v1/gates/" + route + suffix))
				.timeout(Duration.ofSeconds(4));
	}

	/**
	 * 기본 시험용 대상 서비스 인증 헤더를 설정한다.
	 *
	 * @param b HTTP 요청 빌더
	 * @return 인증 헤더가 추가된 빌더
	 */
	private HttpRequest.Builder service(HttpRequest.Builder b)
	{
		return service(b, "load-key", SECRET);
	}

	/**
	 * 지정된 시험용 대상 서비스 인증 헤더를 설정한다.
	 *
	 * @param b      HTTP 요청 빌더
	 * @param keyId  시험용 서비스 키 식별자
	 * @param secret 시험용 서비스 비밀
	 * @return 인증 헤더가 추가된 빌더
	 */
	private HttpRequest.Builder service(HttpRequest.Builder b, String keyId, String secret)
	{
		return b.header("Authorization", "Bearer " + secret).header("X-TrafficGate-Service", "load-service").header(
				"X-TrafficGate-Key-Id", keyId);
	}

	/**
	 * HTTP 요청을 실행하고 문자열 응답을 받는다.
	 *
	 * @param request 실행할 HTTP 요청
	 * @return HTTP 응답
	 * @throws Exception 요청에 실패했을 때
	 */
	private HttpResponse<String> send(HttpRequest request) throws Exception
	{
		return http.send(request, HttpResponse.BodyHandlers.ofString());
	}

	/**
	 * 현재 시험 대상의 상태를 조회한다.
	 *
	 * @return DB에 저장된 대상 상태
	 */
	private String state()
	{
		return jdbc.queryForObject("SELECT state FROM target_guard WHERE tenant_id=? AND target_id=?", String.class,
								   tenant, target);
	}

	/**
	 * 현재 시험 대상의 대기열 세대를 조회한다.
	 *
	 * @return DB에 저장된 대기열 세대
	 */
	private long epoch()
	{
		return jdbc.queryForObject("SELECT epoch FROM target_guard WHERE tenant_id=? AND target_id=?", Long.class,
								   tenant, target);
	}

	/**
	 * Redis 복구 시험에서 세대가 바뀐 경우 상태 전이 근거를 함께 수집한다.
	 *
	 * @return 대상 guard, 세대별 queue/outbox 집계와 복구 사건
	 */
	private Map<String, Object> recoveryDiagnostics()
	{
		Map<String, Object> details = new TreeMap<>();
		try
		{
			details.put("guard", jdbc.queryForMap(
					"SELECT state,epoch,next_queue_sequence,next_operation_sequence,applied_sequence,clock_checked_at,clock_blocked_at,clock_incident_id FROM target_guard WHERE tenant_id=? AND target_id=?",
					tenant, target));
			details.put("entries", jdbc.queryForList(
					"SELECT epoch,status,count(*) AS count FROM queue_entry WHERE tenant_id=? AND target_id=? GROUP BY epoch,status ORDER BY epoch,status",
					tenant, target));
			details.put("outbox", jdbc.queryForList(
					"SELECT epoch,state,count(*) AS count FROM queue_outbox WHERE tenant_id=? AND target_id=? GROUP BY epoch,state ORDER BY epoch,state",
					tenant, target));
			details.put("recovery_events", jdbc.queryForList(
					"SELECT observed_epoch,observed_at FROM queue_recovery_event WHERE tenant_id=? AND target_id=? ORDER BY observed_at",
					tenant, target));
			details.put("clock_events", jdbc.queryForList(
					"SELECT checked_at,blocked_at,resumed_at,previous_state,shifted_millis FROM clock_recovery_event WHERE tenant_id=? AND target_id=? ORDER BY checked_at",
					tenant, target));
			details.put("db_now", jdbc.queryForObject("SELECT clock_timestamp()", java.sql.Timestamp.class));
		}
		catch(RuntimeException exception)
		{
			details.put("diagnostic_failure", exception.getClass().getSimpleName());
		}
		return details;
	}

	/**
	 * 예약 또는 입장 중인 항목 수를 조회한다.
	 *
	 * @return 정원을 점유한 항목 수
	 */
	private int occupied()
	{
		return jdbc.queryForObject(
				"SELECT count(*) FROM queue_entry WHERE tenant_id=? AND target_id=? AND status IN ('RESERVED','ACTIVE')",
				Integer.class, tenant, target);
	}

	/**
	 * 시험 대상의 항목을 대기 순서로 조회한다.
	 *
	 * @return 대기 순서대로 정렬된 항목 식별자
	 */
	private List<UUID> idsBySequence()
	{
		return jdbc.queryForList("SELECT id FROM queue_entry WHERE tenant_id=? AND target_id=? ORDER BY queue_sequence",
								 UUID.class, tenant, target);
	}

	/**
	 * 지정한 상태의 항목을 대기 순서로 조회한다.
	 *
	 * @param status 조회할 상태 이름
	 * @return 대기 순서대로 정렬된 항목 식별자
	 */
	private List<UUID> statusIds(String status)
	{
		return jdbc.queryForList(
				"SELECT id FROM queue_entry WHERE tenant_id=? AND target_id=? AND status=? ORDER BY queue_sequence",
				UUID.class, tenant, target, status);
	}

	/**
	 * 시험용 문자열의 SHA-256 해시를 계산한다.
	 *
	 * @param s 해시할 문자열
	 * @return 16진수 해시
	 * @throws Exception 해시 계산에 실패했을 때
	 */
	private static String digest(String s) throws Exception
	{
		return HexFormat.of().formatHex(
				MessageDigest.getInstance("SHA-256").digest(s.getBytes(StandardCharsets.UTF_8)));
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
	 * 대상 입장 WebSocket에 연결한다.
	 *
	 * @param port     Gate 수신 포트
	 * @param route    공개 경로 토큰
	 * @param listener WebSocket 이벤트 관찰자
	 * @return 열린 WebSocket
	 * @throws Exception 연결에 실패했을 때
	 */
	private WebSocket presenceSocket(int port, String route, WebSocket.Listener listener) throws Exception
	{
		return http.newWebSocketBuilder().header("Origin", "https://shop.example").buildAsync(
				URI.create("ws://127.0.0.1:" + port + "/api/v1/gates/" + route + "/presence"), listener).get(8,
																											 TimeUnit.SECONDS);
	}

	/**
	 * 입장 WebSocket 연결 관찰자.
	 *
	 * @author changyeob lee(surisuri)
	 * @version 1.0 2026-11-04
	 */
	private static final class PresenceProbe implements WebSocket.Listener
	{
		/**
		 * 연결 준비 결과를 전달할 비동기 값.
		 */
		final CompletableFuture<String> ready = new CompletableFuture<>();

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
			if(last)
			{
				ready.complete(data.toString());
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
		public void onError(WebSocket socket, Throwable error)
		{
			ready.completeExceptionally(error);
		}
	}

	/**
	 * 대기 WebSocket 연결 관찰자.
	 *
	 * @author changyeob lee(surisuri)
	 * @version 1.0 2026-11-04
	 */
	private static final class WaitingProbe implements WebSocket.Listener
	{
		/**
		 * 연결 준비 결과를 전달할 비동기 값.
		 */
		final CompletableFuture<String> ready = new CompletableFuture<>();
		/**
		 * 관찰된 WebSocket 종료 코드.
		 */
		volatile Integer closeCode;
		/**
		 * 관찰된 오류의 유형.
		 */
		volatile String errorType;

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
			if(last)
			{
				ready.complete(data.toString());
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
			return null;
		}

		/**
		 * {@inheritDoc}
		 */
		@Override
		public void onError(WebSocket socket, Throwable error)
		{
			errorType = error.getClass().getSimpleName();
			ready.completeExceptionally(error);
		}
	}

	/**
	 * 대기열 이벤트를 수집하는 WebSocket 관찰자.
	 *
	 * @author changyeob lee(surisuri)
	 * @version 1.0 2026-11-04
	 */
	private static final class QueueEventProbe implements WebSocket.Listener
	{
		/**
		 * 수신한 WebSocket 메시지 대기열.
		 */
		final BlockingQueue<String> messages = new LinkedBlockingQueue<>();
		/**
		 * 분할 수신된 WebSocket 메시지 조각.
		 */
		final StringBuilder fragments = new StringBuilder();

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
				messages.add(fragments.toString());
				fragments.setLength(0);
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
		 * 다음 대기열 이벤트를 제한된 시간 동안 기다린다.
		 *
		 * @param seconds 최대 대기 시간(초)
		 * @return 수신한 이벤트
		 * @throws InterruptedException 대기 중 중단됐을 때
		 */
		String next(int seconds) throws InterruptedException
		{
			String result = messages.poll(seconds, TimeUnit.SECONDS);
			if(result == null)
			{
				throw new AssertionError("timed out waiting for a queue event");
			}
			return result;
		}
	}

	/**
	 * 입장 연결 부하 시험의 WebSocket 관찰자.
	 *
	 * @author changyeob lee(surisuri)
	 * @version 1.0 2026-11-04
	 */
	private static final class LoadPresenceProbe implements WebSocket.Listener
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
			if(last && data.toString().contains("READY"))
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
			closed.complete(code);
			ready.completeExceptionally(new IllegalStateException("closed before READY"));
			return null;
		}

		/**
		 * {@inheritDoc}
		 */
		@Override
		public void onError(WebSocket socket, Throwable error)
		{
			errorType = error.getClass().getSimpleName();
			closed.completeExceptionally(error);
			ready.completeExceptionally(error);
		}
	}

	/**
	 * 다중 프로세스 시험의 방문자 자격.
	 *
	 * @param cookie     방문자 쿠키
	 * @param csrfCookie CSRF 쿠키
	 * @param csrf       CSRF 토큰
	 * @author changyeob lee(surisuri)
	 * @version 1.0 2026-11-04
	 */
	private record Visitor(String cookie, String csrfCookie, String csrf)
	{
	}

	/**
	 * 부하 시험의 HTTP 응답 측정값.
	 *
	 * @param startMs 요청 시작 시각(밀리초)
	 * @param endMs   요청 종료 시각(밀리초)
	 * @param status  HTTP 상태
	 * @author changyeob lee(surisuri)
	 * @version 1.0 2026-11-04
	 */
	private record Sample(long startMs, long endMs, int status)
	{
	}

	/**
	 * Redis 연결 차단을 재현하는 로컬 시험 프록시.
	 *
	 * @author changyeob lee(surisuri)
	 * @version 1.0 2026-11-04
	 */
	static final class RedisProxy implements AutoCloseable
	{
		/**
		 * Redis 프록시의 로컬 수신 소켓.
		 */
		private final ServerSocket listener;
		/**
		 * Redis 프록시 작업 스레드 실행기.
		 */
		private final ExecutorService threads = Executors.newCachedThreadPool();
		/**
		 * 시험에서 연 WebSocket 목록.
		 */
		private final Set<Socket> sockets = ConcurrentHashMap.newKeySet();
		/**
		 * Redis 프록시의 연결 차단 상태.
		 */
		private final AtomicBoolean blocked = new AtomicBoolean();

		/**
		 * 로컬 Redis에 연결하는 시험 프록시를 시작한다.
		 *
		 * @throws IOException 리스너를 열지 못했을 때
		 */
		RedisProxy() throws IOException
		{
			listener = new ServerSocket(0, 50, InetAddress.getByName("127.0.0.1"));
			threads.submit(() ->
						   {
							   while(!listener.isClosed())
							   {
								   try
								   {
									   Socket incoming = listener.accept();
									   if(blocked.get())
									   {
										   incoming.close();
										   continue;
									   }
									   Socket outgoing = new Socket("127.0.0.1", Integer.parseInt(
											   System.getenv().getOrDefault("TRAFFICGATE_REDIS_PORT", "6379")));
									   sockets.add(incoming);
									   sockets.add(outgoing);
									   if(blocked.get())
									   {
										   closeSocket(incoming);
										   closeSocket(outgoing);
										   continue;
									   }
									   threads.submit(() -> copy(incoming, outgoing));
									   threads.submit(() -> copy(outgoing, incoming));
								   }
								   catch(IOException ignored)
								   {
								   }
							   }
						   });
		}

		/**
		 * 프록시의 로컬 수신 포트를 조회한다.
		 *
		 * @return 프록시 수신 포트
		 */
		int port()
		{
			return listener.getLocalPort();
		}

		/**
		 * 프록시 연결을 차단하고 기존 연결을 닫는다.
		 */
		void block()
		{
			blocked.set(true);
			sockets.forEach(RedisProxy::closeSocket);
		}

		/**
		 * 프록시의 새 연결을 다시 허용한다.
		 */
		void unblock()
		{
			blocked.set(false);
		}

		/**
		 * 두 프록시 소켓 사이에 데이터를 전달하고 종료 시 정리한다.
		 *
		 * @param a 읽을 소켓
		 * @param b 쓸 소켓
		 */
		private void copy(Socket a, Socket b)
		{
			try
			{
				a.getInputStream().transferTo(b.getOutputStream());
			}
			catch(IOException ignored)
			{
			}
			finally
			{
				closeSocket(a);
				closeSocket(b);
				sockets.remove(a);
				sockets.remove(b);
			}
		}

		/**
		 * 시험용 소켓을 닫는다.
		 *
		 * @param s 닫을 소켓
		 */
		private static void closeSocket(Socket s)
		{
			try
			{
				s.close();
			}
			catch(IOException ignored)
			{
			}
		}

		/**
		 * 프록시 리스너와 연결 및 작업 스레드를 종료한다.
		 *
		 * @throws Exception 리스너 종료 또는 스레드 대기에 실패했을 때
		 */
		@Override
		public void close() throws Exception
		{
			listener.close();
			block();
			threads.shutdownNow();
			threads.awaitTermination(5, TimeUnit.SECONDS);
		}
	}
}
