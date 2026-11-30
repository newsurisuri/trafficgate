/*
 * @(#)AdminRegistrationLoadIntegrationTest.java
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
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import per.surisuri.trafficgate.application.queue.QueueCoordinator;
import per.surisuri.trafficgate.common.tenant.TenantContext;
import per.surisuri.trafficgate.external.redis.QueueRedisKeys;
import per.surisuri.trafficgate.external.security.GateRouteSigner;
import tools.jackson.databind.ObjectMapper;

import java.net.ServerSocket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 실제 로컬 HTTP 등록과 관리자 집계의 동시 실행을 측정한다.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-07
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.DEFINED_PORT, properties = {"trafficgate.admin.enabled=true", "trafficgate.worker.tenants=", "trafficgate.worker.auto-promote=false", "trafficgate.health-monitor.enabled=false", "trafficgate.public.allow-local-destination=true", "trafficgate.public.route-key-id=load-key", "trafficgate.public.route-signing-key=AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=", "trafficgate.public.visitor-hmac-key=AQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQE=", "trafficgate.public.rate-limit-per-tenant=20000", "trafficgate.public.rate-limit-per-client=20000"})
@EnabledIfEnvironmentVariable(named = "TRAFFICGATE_INTEGRATION_TESTS", matches = "true")
@EnabledIfEnvironmentVariable(named = "TRAFFICGATE_ADMIN_REGISTRATION_LOAD_TESTS", matches = "true")
class AdminRegistrationLoadIntegrationTest
{
	/**
	 * 시험용 Gate 수신 포트.
	 */
	private static final int PORT = freePort();
	/**
	 * 시험에서 준비할 대상 수.
	 */
	private static final int TARGETS = 20;
	/**
	 * 대상별로 준비할 대기 항목 수.
	 */
	private static final int WAITING = 5000;
	/**
	 * 등록 부하에 사용할 방문자 수.
	 */
	private static final int VISITORS = 100;
	/**
	 * 시험에서 사용하는 가상의 테넌트 식별자.
	 */
	private static final String TENANT = "admin-registration-load-" + UUID.randomUUID();
	/**
	 * 시험에 사용하는 가상의 토큰.
	 */
	private static final String TOKEN = "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
	/**
	 * 시험 요청에 사용할 origin.
	 */
	private static final String ORIGIN = "http://127.0.0.1:" + PORT;
	/**
	 * 시험에 사용할 대상 목록.
	 */
	private final List<String> targets = java.util.stream.IntStream.range(0, TARGETS).mapToObj(i -> "load-target-"
			+ i).toList();
	/**
	 * 시험용 HTTP 및 WebSocket 클라이언트.
	 */
	private final HttpClient client = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build();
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
	 * 대기열 등록·조회·승격 조정자.
	 */
	@Autowired
	QueueCoordinator coordinator;
	/**
	 * 시험 요청과 응답의 JSON 처리기.
	 */
	@Autowired
	ObjectMapper json;

	/**
	 * 관리자 조회와 등록 부하 시험의 동적 설정을 등록한다.
	 *
	 * @param registry 동적 속성 등록기
	 */
	@DynamicPropertySource
	static void properties(DynamicPropertyRegistry registry)
	{
		String db = System.getenv().getOrDefault("TRAFFICGATE_POSTGRES_URL", "jdbc:postgresql://127.0.0.1:5432/trafficgate");
		String redis = System.getenv().getOrDefault("TRAFFICGATE_REDIS_HOST", "127.0.0.1");
		String redisPort = System.getenv().getOrDefault("TRAFFICGATE_REDIS_PORT", "6379");
		if(!db.matches("jdbc:postgresql://127\\.0\\.0\\.1:[0-9]{1,5}/[A-Za-z0-9_-]+") || !redis.equals("127.0.0.1"))
		{
			throw new IllegalStateException("load test requires local PostgreSQL and Redis");
		}
		if(!redisPort.matches("[0-9]{1,5}") || Integer.parseInt(redisPort) < 1 || Integer.parseInt(redisPort) > 65535)
		{
			throw new IllegalStateException("invalid local Redis port");
		}
		registry.add("spring.datasource.url", () -> db);
		registry.add("spring.data.redis.host", () -> redis);
		registry.add("spring.data.redis.url", () -> "redis://127.0.0.1:" + redisPort);
		registry.add("server.port", () -> PORT);
		registry.add("trafficgate.public.origin", () -> ORIGIN);
		registry.add("trafficgate.admin.tenant", () -> TENANT);
		registry.add("trafficgate.admin.token-hash", () -> digest(TOKEN));
	}

	/**
	 * 시험 대상과 저장소 자료를 정리한다.
	 */
	@AfterEach
	void cleanup()
	{
		TenantContext.clear();
		jdbc.update("DELETE FROM queue_outbox WHERE tenant_id=?", TENANT);
		jdbc.update("DELETE FROM queue_entry WHERE tenant_id=?", TENANT);
		jdbc.update("DELETE FROM public_gate_route WHERE tenant_id=?", TENANT);
		jdbc.update("DELETE FROM target_guard WHERE tenant_id=?", TENANT);
		for(String target : targets.subList(0, 4))
		{
			var keys = QueueRedisKeys.of(TENANT, target, 2);
			redis.delete(List.of(keys.metadata(), keys.waiting()));
		}
		redis.delete(List.of(
				"trafficgate:admin-rate:{" + digest(TENANT) + "}:client:" + digest("127.0.0.1"),
				"trafficgate:rate:{" + digest(TENANT) + "}:tenant",
				"trafficgate:rate:{" + digest(TENANT) + "}:client:" + digest("127.0.0.1")));
	}

	/**
	 * 관리자 조회 유무에 따른 실제 등록 부하를 측정한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void measuresActualRegistrationWithAndWithoutAdminReads() throws Exception
	{
		var routes = new ArrayList<String>();
		for(int i = 0; i < TARGETS; i++)
		{
			String target = targets.get(i);
			UUID route = UUID.randomUUID();
			jdbc.update("INSERT INTO target_guard (tenant_id,target_id,capacity,next_queue_sequence,epoch) VALUES (?,?,10,?,2)", TENANT, target, WAITING);
			jdbc.update("INSERT INTO public_gate_route (tenant_id,target_id,route_id,landing_url) VALUES (?,?,?,'http://127.0.0.1:8787/landing')", TENANT, target, route);
			jdbc.update("INSERT INTO queue_entry (id,tenant_id,target_id,visitor_id,status,queue_sequence,epoch) "
					            + "SELECT gen_random_uuid(),?,?, 'fixture-' || n, CASE WHEN n<=? THEN 'WAITING' ELSE 'RELEASED' END, "
					            + "n,CASE WHEN n<=? THEN 2 ELSE 1 END FROM generate_series(1,?) n", TENANT, target, WAITING, WAITING,
			            WAITING * 2);
			if(i < 4)
			{
				var keys = QueueRedisKeys.of(TENANT, target, 2);
				redis.opsForHash().putAll(keys.metadata(), Map.of("initialized", "1", "epoch", "2", "applied_sequence", "0"));
				List<org.springframework.data.redis.core.ZSetOperations.TypedTuple<String>> entries = jdbc.query("SELECT id::text,queue_sequence FROM queue_entry WHERE tenant_id=? AND target_id=? AND status='WAITING' ORDER BY queue_sequence", (rs, row) -> new org.springframework.data.redis.core.DefaultTypedTuple<>(rs.getString(1), rs.getDouble(2)), TENANT, target);
				assertThat(redis.opsForZSet().add(keys.waiting(), new java.util.LinkedHashSet<>(entries))).isEqualTo(WAITING);
				routes.add(signer.issue(TENANT, target, route, Instant.now().plusSeconds(600)));
			}
		}
		var visitors = new ArrayList<List<Visitor>>();
		for(String route : routes)
		{
			var group = new ArrayList<Visitor>();
			for(int i = 0; i < VISITORS; i++)
			{
				group.add(visitor(route));
			}
			visitors.add(group);
		}
		var rounds = new ArrayList<Map<String, Object>>();
		for(int i = 0; i < 4; i++)
		{
			boolean admin = i == 1 || i == 2;
			jdbc.update("UPDATE target_guard SET health_valid_until=clock_timestamp()+interval '120 seconds', clock_checked_at=clock_timestamp() WHERE tenant_id=? AND target_id=?", TENANT, targets.get(i));
			rounds.add(runRound(i, routes.get(i), visitors.get(i), admin));
		}
		var report = new LinkedHashMap<String, Object>();
		report.put("measuredAt", Instant.now().toString());
		report.put("targets", TARGETS);
		report.put("waitingPerTargetInitially", WAITING);
		report.put("releasedPerTarget", WAITING);
		report.put("visitorsPerRound", VISITORS);
		report.put("rounds", rounds);
		Path output = Path.of("build/reports/trafficgate-admin-registration-load/latest.json");
		Files.createDirectories(output.getParent());
		json.writerWithDefaultPrettyPrinter().writeValue(output.toFile(), report);
	}

	/**
	 * 지정한 조건으로 등록 부하를 한 차례 실행한다.
	 *
	 * @param targetIndex 대상 인덱스
	 * @param route       공개 경로 토큰
	 * @param visitors    시험용 방문자 목록
	 * @param withAdmin   관리자 조회 동시 실행 여부
	 * @return 부하 시험 결과
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	private Map<String, Object> runRound(int targetIndex, String route, List<Visitor> visitors, boolean withAdmin)
			throws Exception
	{
		var pool = Executors.newFixedThreadPool(VISITORS + (withAdmin ? 1 : 0));
		var ready = new CountDownLatch(VISITORS + (withAdmin ? 1 : 0));
		var start = new CountDownLatch(1);
		var registrationsDone = new CountDownLatch(VISITORS);
		try
		{
			var futures = new ArrayList<java.util.concurrent.Future<Timed>>();
			for(Visitor visitor : visitors)
			{
				futures.add(pool.submit(() ->
										{
											ready.countDown();
											if(!start.await(10, TimeUnit.SECONDS))
											{
												throw new IllegalStateException("start timeout");
											}
											try
											{
												return register(route, visitor);
											}
											finally
											{
												registrationsDone.countDown();
											}
										}));
			}
			java.util.concurrent.Future<List<Timed>> admin = withAdmin ? pool.submit(() ->
																					 {
																						 ready.countDown();
																						 if(!start.await(10, TimeUnit.SECONDS))
																						 {
																							 throw new IllegalStateException("start timeout");
																						 }
																						 var reads = new ArrayList<Timed>();
																						 do
																						 {
																							 reads.add(adminStatus());
																							 if(registrationsDone.getCount()
																									 == 0
																									 || reads.size() >= 50)
																							 {
																								 break;
																							 }
																							 Thread.sleep(100);
																						 }
				                                                                         while(true);
																						 return reads;
																					 }) : null;
			assertThat(ready.await(10, TimeUnit.SECONDS)).isTrue();
			long begun = System.nanoTime();
			start.countDown();
			var responses = new ArrayList<Timed>();
			for(var future : futures)
			{
				responses.add(future.get(30, TimeUnit.SECONDS));
			}
			long elapsed = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - begun);
			var adminReads = admin == null ? List.<Timed>of() : admin.get(30, TimeUnit.SECONDS);
			assertThat(responses).allSatisfy(result -> assertThat(result.status()).isIn(200, 429, 503));
			long accepted = responses.stream().filter(result -> result.status() == 200).count();
			assertThat(accepted).isGreaterThan(0);
			if(withAdmin)
			{
				assertThat(adminReads).isNotEmpty();
				assertThat(adminReads).allSatisfy(result -> assertThat(result.status()).isEqualTo(200));
			}
			synchronizeAndCheck(targets.get(targetIndex), accepted);
			long overlapping = adminReads.stream().filter(read -> responses.stream().anyMatch(registration ->
					                                                                                  read.start()
							                                                                                  < registration.end()
							                                                                                  &&
							                                                                                  registration.start()
									                                                                                  < read.end())).count();
			if(withAdmin)
			{
				assertThat(overlapping).isPositive();
			}
			var result = new LinkedHashMap<String, Object>();
			result.put("adminReadsEnabled", withAdmin);
			result.put("registrationResponses", statusCounts(responses));
			result.put("registrationMillis", statistics(responses));
			result.put("elapsedMillis", elapsed);
			result.put("adminReadCount", adminReads.size());
			result.put("adminReadsOverlappingRegistrations", overlapping);
			if(!adminReads.isEmpty())
			{
				result.put("adminResponses", statusCounts(adminReads));
				result.put("adminMillis", statistics(adminReads));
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
	 * 대기열 투영을 동기화하고 등록 결과를 확인한다.
	 *
	 * @param target   대상 식별자
	 * @param accepted 성공한 등록 수
	 */
	private void synchronizeAndCheck(String target, long accepted)
	{
		TenantContext.set(TENANT);
		try
		{
			while(coordinator.dispatchNext(target))
			{
			}
		}
		finally
		{
			TenantContext.clear();
		}
		List<String> database = jdbc.query("SELECT id::text FROM queue_entry WHERE tenant_id=? AND target_id=? AND epoch=2 AND status='WAITING' ORDER BY queue_sequence", (rs, row) -> rs.getString(1), TENANT, target);
		assertThat(database).hasSize((int) (WAITING + accepted));
		var redisItems = redis.opsForZSet().range(QueueRedisKeys.of(TENANT, target, 2).waiting(), 0, -1);
		assertThat(redisItems).isNotNull();
		assertThat(new ArrayList<>(redisItems)).containsExactlyElementsOf(database);
		assertThat(jdbc.queryForObject("SELECT count(*) FROM (SELECT queue_sequence,row_number() OVER (ORDER BY queue_sequence) AS expected FROM queue_entry WHERE tenant_id=? AND target_id=? AND epoch=2 AND status='WAITING') q WHERE queue_sequence<>expected", Long.class, TENANT, target)).isZero();
		assertThat(jdbc.queryForObject("SELECT next_operation_sequence=applied_sequence FROM target_guard WHERE tenant_id=? AND target_id=?", Boolean.class, TENANT, target)).isTrue();
	}

	/**
	 * 방문자와 CSRF 자격을 발급받는다.
	 *
	 * @param route 공개 경로 토큰
	 * @return 발급된 방문자 자격
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	private Visitor visitor(String route) throws Exception
	{
		var response = client.send(HttpRequest.newBuilder(uri(route, "/visitor")).GET().build(), HttpResponse.BodyHandlers.ofString());
		assertThat(response.statusCode()).isEqualTo(200);
		String visitor = cookie(response, "__Host-trafficgate-visitor="), csrf = cookie(response, "__Host-trafficgate-csrf=");
		return new Visitor(visitor, csrf, json.readTree(response.body()).path("data").path("csrfToken").asText());
	}

	/**
	 * 응답에서 지정한 쿠키를 찾는다.
	 *
	 * @param response HTTP 응답
	 * @param prefix   찾을 쿠키 이름 접두사
	 * @return 쿠키 헤더 값
	 */
	private static String cookie(HttpResponse<?> response, String prefix)
	{
		return response.headers().allValues("Set-Cookie").stream().filter(value -> value.startsWith(prefix)).findFirst().orElseThrow().split(";", 2)[0];
	}

	/**
	 * 방문자의 등록 요청을 측정한다.
	 *
	 * @param route   공개 경로 토큰
	 * @param visitor 방문자 자격
	 * @return 요청 측정값
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	private Timed register(String route, Visitor visitor) throws Exception
	{
		return timed(HttpRequest.newBuilder(uri(route, "/entries")).header("Origin", ORIGIN).header("Cookie",
		                                                                                            visitor.visitor()
				                                                                                            + "; "
				                                                                                            + visitor.csrfCookie()).header("X-XSRF-TOKEN", visitor.csrf()).POST(HttpRequest.BodyPublishers.noBody()).build());
	}

	/**
	 * 관리자 상태 조회 요청을 측정한다.
	 *
	 * @return 요청 측정값
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	private Timed adminStatus() throws Exception
	{
		String query = String.join("&", targets.stream().map(target -> "targetId=" + target).toList());
		var request = HttpRequest.newBuilder(URI.create(
				ORIGIN + "/api/v1/admin/queue-status?" + query)).header("Authorization",
		                                                                "Bearer " + TOKEN).GET().build();
		long start = System.nanoTime();
		var response = client.send(request, HttpResponse.BodyHandlers.ofString());
		long end = System.nanoTime();
		if(response.statusCode() == 200)
		{
			var rows = json.readTree(response.body()).path("data");
			assertThat(rows.size()).isEqualTo(TARGETS);
			var returned = new java.util.HashSet<String>();
			for(var row : rows)
			{
				assertThat(returned.add(row.path("targetId").asText())).isTrue();
				assertThat(row.path("waiting").asLong()).isBetween((long) WAITING, WAITING + (long) VISITORS);
				assertThat(row.path("reserved").asLong()).isZero();
				assertThat(row.path("active").asLong()).isZero();
			}
			assertThat(returned).containsExactlyInAnyOrderElementsOf(targets);
		}
		return new Timed(response.statusCode(), start, end);
	}

	/**
	 * HTTP 요청의 소요 시간을 측정한다.
	 *
	 * @param request 실행할 HTTP 요청
	 * @return 요청 측정값
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	private Timed timed(HttpRequest request) throws Exception
	{
		long start = System.nanoTime();
		int status = client.send(request, HttpResponse.BodyHandlers.discarding()).statusCode();
		return new Timed(status, start, System.nanoTime());
	}

	/**
	 * 측정값을 HTTP 상태별로 집계한다.
	 *
	 * @param rows 측정된 응답 목록
	 * @return 상태별 요청 수
	 */
	private static Map<Integer, Long> statusCounts(List<Timed> rows)
	{
		return rows.stream().collect(java.util.stream.Collectors.groupingBy(Timed::status, java.util.TreeMap::new, java.util.stream.Collectors.counting()));
	}

	/**
	 * 측정된 요청의 소요 시간 통계를 계산한다.
	 *
	 * @param rows 측정된 응답 목록
	 * @return 요청 통계
	 */
	private static Map<String, Object> statistics(List<Timed> rows)
	{
		var values = rows.stream().map(row -> (row.end() - row.start()) / 1_000_000.0).sorted().toList();
		return Map.of("samples", values.size(), "p50", values.get((values.size() - 1) / 2), "p95", values.get(
				(int) Math.ceil(values.size() * .95) - 1), "max", values.get(values.size() - 1));
	}

	/**
	 * 시험용 Gate API 주소를 만든다.
	 *
	 * @param route  공개 경로 토큰
	 * @param suffix Gate API 경로 접미사
	 * @return 구성된 URI
	 */
	private static URI uri(String route, String suffix)
	{
		return URI.create(ORIGIN + "/api/v1/gates/" + route + suffix);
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
	 * 로컬 시험용 빈 포트를 조회한다.
	 *
	 * @return 할당 후 해제된 포트
	 */
	private static int freePort()
	{
		try(var socket = new ServerSocket(0))
		{
			return socket.getLocalPort();
		}
		catch(java.io.IOException exception)
		{
			throw new IllegalStateException(exception);
		}
	}

	/**
	 * 등록 부하 시험의 방문자 자격.
	 *
	 * @param visitor    방문자 쿠키
	 * @param csrfCookie CSRF 쿠키
	 * @param csrf       CSRF 토큰
	 * @author changyeob lee(surisuri)
	 * @version 1.0 2026-11-07
	 */
	private record Visitor(String visitor,
	                       String csrfCookie,
	                       String csrf)
	{
	}

	/**
	 * 등록 부하 시험의 응답 측정값.
	 *
	 * @param status HTTP 상태
	 * @param start  요청 시작 시각
	 * @param end    요청 종료 시각
	 * @author changyeob lee(surisuri)
	 * @version 1.0 2026-11-07
	 */
	private record Timed(int status,
	                     long start,
	                     long end)
	{
	}
}
