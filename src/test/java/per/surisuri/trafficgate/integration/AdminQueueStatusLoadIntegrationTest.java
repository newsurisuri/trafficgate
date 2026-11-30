/*
 * @(#)AdminQueueStatusLoadIntegrationTest.java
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

import org.apache.ibatis.session.SqlSessionFactory;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.jdbc.core.ConnectionCallback;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.servlet.MockMvc;
import tools.jackson.databind.ObjectMapper;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;

/**
 * 로컬 DB에서 관리자 집계와 합성 쓰기의 비용을 측정한다.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-06
 */
@SpringBootTest(properties = {"trafficgate.admin.enabled=true", "trafficgate.public.origin=http://127.0.0.1:7777", "trafficgate.worker.tenants=", "trafficgate.health-monitor.enabled=false", "trafficgate.worker.auto-promote=false"})
@AutoConfigureMockMvc
@EnabledIfEnvironmentVariable(named = "TRAFFICGATE_INTEGRATION_TESTS", matches = "true")
@EnabledIfEnvironmentVariable(named = "TRAFFICGATE_ADMIN_QUEUE_LOAD_TESTS", matches = "true")
class AdminQueueStatusLoadIntegrationTest
{
	/**
	 * 시험에서 사용하는 가상의 테넌트 식별자.
	 */
	private static final String TENANT = "admin-queue-load-" + UUID.randomUUID();
	/**
	 * 시험에 사용하는 가상의 토큰.
	 */
	private static final String TOKEN = "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
	/**
	 * 부하 시험 대상 수.
	 */
	private static final int TARGETS = 20;
	/**
	 * 상태별로 준비할 대기 항목 수.
	 */
	private static final int PER_STATUS = 5000;
	/**
	 * 시험에서 실행할 쓰기 수.
	 */
	private static final int WRITES = 100;
	/**
	 * 시험에서 수집할 표본 수.
	 */
	private static final int SAMPLES = 20;
	/**
	 * 관리자 대기 상태 부하 시험에서 조회할 대상 목록.
	 */
	private final List<String> targets = java.util.stream.IntStream.range(0, TARGETS).mapToObj(i -> "load-target-"
			+ i).toList();

	/**
	 * 관리자 대기 상태 부하 시험의 동적 설정을 등록한다.
	 *
	 * @param registry 동적 속성 등록기
	 */
	@DynamicPropertySource
	static void properties(DynamicPropertyRegistry registry)
	{
		String db = System.getenv().getOrDefault("TRAFFICGATE_POSTGRES_URL", "jdbc:postgresql://127.0.0.1:5432/trafficgate");
		String redis = System.getenv().getOrDefault("TRAFFICGATE_REDIS_HOST", "127.0.0.1");
		if(!db.matches("jdbc:postgresql://127\\.0\\.0\\.1:[0-9]{1,5}/[A-Za-z0-9_-]+") || !redis.equals("127.0.0.1"))
		{
			throw new IllegalStateException("load test requires local PostgreSQL and Redis");
		}
		registry.add("trafficgate.admin.tenant", () -> TENANT);
		registry.add("trafficgate.admin.token-hash", () -> digest(TOKEN));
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
	 * HTTP API를 검증할 시험 클라이언트.
	 */
	@Autowired
	MockMvc mvc;
	/**
	 * 시험 요청과 응답의 JSON 처리기.
	 */
	@Autowired
	ObjectMapper json;
	/**
	 * 시험용 MyBatis 세션 팩토리.
	 */
	@Autowired
	SqlSessionFactory mybatis;

	/**
	 * 시험 대상과 저장소 자료를 정리한다.
	 */
	@AfterEach
	void cleanup()
	{
		jdbc.update("DELETE FROM queue_entry WHERE tenant_id=?", TENANT);
		jdbc.update("DELETE FROM public_gate_route WHERE tenant_id=?", TENANT);
		jdbc.update("DELETE FROM target_guard WHERE tenant_id=?", TENANT);
		redis.delete("trafficgate:admin-rate:{" + digest(TENANT) + "}:client:" + digest("127.0.0.1"));
	}

	/**
	 * 관리자 대기 상태 조회와 합성 동시 쓰기 부하를 측정한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void measuresQueueStatusAndConcurrentSyntheticWrites() throws Exception
	{
		for(String target : targets)
		{
			jdbc.update("INSERT INTO target_guard (tenant_id,target_id,capacity) VALUES (?,?,10)", TENANT, target);
			jdbc.update("INSERT INTO public_gate_route (tenant_id,target_id,route_id) VALUES (?,?,?)", TENANT, target, UUID.randomUUID());
			jdbc.update("INSERT INTO queue_entry (id,tenant_id,target_id,visitor_id,status,queue_sequence,epoch) "
					            + "SELECT gen_random_uuid(),?,?, 'fixture-' || n, CASE WHEN n<=? THEN 'WAITING' ELSE 'RELEASED' END,n,1 "
					            + "FROM generate_series(1,?) n", TENANT, target, PER_STATUS, 2 * PER_STATUS);
		}
		var comparison = compareQueries();
		for(int i = 0; i < 3; i++)
		{
			readStatus();
		}
		var baselineReads = new ArrayList<Long>();
		for(int i = 0; i < SAMPLES; i++)
		{
			baselineReads.add(timed(this::readStatus));
		}
		var baselineWrites = writeEntries(0);

		CountDownLatch ready = new CountDownLatch(2), start = new CountDownLatch(1);
		var executor = Executors.newFixedThreadPool(2);
		TimedBatch concurrentReads, concurrentWrites;
		long elapsed;
		try
		{
			var reads = executor.submit(() ->
										{
											ready.countDown();
											if(!start.await(10, TimeUnit.SECONDS))
											{
												throw new IllegalStateException("start timeout");
											}
											long begun = System.nanoTime();
											var samples = new ArrayList<Long>();
											for(int i = 0; i < SAMPLES; i++)
											{
												samples.add(timed(this::readStatus));
											}
											return new TimedBatch(samples, begun, System.nanoTime());
										});
			var writes = executor.submit(() ->
										 {
											 ready.countDown();
											 if(!start.await(10, TimeUnit.SECONDS))
											 {
												 throw new IllegalStateException("start timeout");
											 }
											 long begun = System.nanoTime();
											 var samples = writeEntries(WRITES);
											 return new TimedBatch(samples, begun, System.nanoTime());
										 });
			assertThat(ready.await(10, TimeUnit.SECONDS)).isTrue();
			long begun = System.nanoTime();
			start.countDown();
			concurrentReads = reads.get(60, TimeUnit.SECONDS);
			concurrentWrites = writes.get(60, TimeUnit.SECONDS);
			elapsed = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - begun);
		}
		finally
		{
			start.countDown();
			executor.shutdownNow();
			assertThat(executor.awaitTermination(10, TimeUnit.SECONDS)).isTrue();
		}
		var finalRows = readStatus();
		assertThat(finalRows.get(0).path("waiting").asLong()).isEqualTo(PER_STATUS + 2L * WRITES);

		var result = new LinkedHashMap<String, Object>();
		result.put("measuredAt", java.time.Instant.now().toString());
		result.put("postgresVersion", jdbc.queryForObject("SHOW server_version", String.class));
		result.put("targets", TARGETS);
		result.put("waitingPerTargetInitially", PER_STATUS);
		result.put("releasedPerTarget", PER_STATUS);
		result.put("httpMode", "MockMvc");
		result.put("pairedJdbcComparisonMillis", comparison);
		result.put("baselineReadMillis", statistics(baselineReads));
		result.put("baselineWriteMillis", statistics(baselineWrites));
		result.put("concurrentReadMillis", statistics(concurrentReads.samples()));
		result.put("concurrentWriteMillis", statistics(concurrentWrites.samples()));
		result.put("concurrentElapsedMillis", elapsed);
		result.put("concurrentBatchOverlapMillis", TimeUnit.NANOSECONDS.toMillis(Math.max(0,
		                                                                                  Math.min(concurrentReads.end(), concurrentWrites.end())
				                                                                                  - Math.max(concurrentReads.start(), concurrentWrites.start()))));
		var customPlan = explain("force_custom_plan");
		var genericPlan = explain("force_generic_plan");
		result.put("customPlan", customPlan);
		result.put("genericPlan", genericPlan);
		Path output = Path.of("build/reports/trafficgate-admin-queue-load/latest.json");
		Files.createDirectories(output.getParent());
		json.writerWithDefaultPrettyPrinter().writeValue(output.toFile(), result);
		for(var plan : List.of(customPlan, genericPlan))
		{
			@SuppressWarnings("unchecked") var nodes = (List<java.util.Map<String, Object>>) plan.get("nodes");
			var routeNodes = nodes.stream().filter(node -> "public_gate_route".equals(node.get("Relation Name"))).toList();
			assertThat(routeNodes).isNotEmpty();
			assertThat(routeNodes).allSatisfy(node -> assertThat(((Number) node.get("Actual Loops")).longValue()).isLessThanOrEqualTo(TARGETS));
		}
	}

	/**
	 * 관리자 대기 상태를 조회하고 응답을 확인한다.
	 *
	 * @return 조회된 대기 상태 JSON
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	private tools.jackson.databind.JsonNode readStatus() throws Exception
	{
		var response = mvc.perform(get("/api/v1/admin/queue-status").header("Authorization", "Bearer "
				+ TOKEN).param("targetId", targets.toArray(String[]::new))).andReturn().getResponse();
		assertThat(response.getStatus()).isEqualTo(200);
		var rows = json.readTree(response.getContentAsString()).path("data");
		assertThat(rows.size()).isEqualTo(TARGETS);
		for(var row : rows)
		{
			if(row.path("targetId").asText().equals(targets.get(0)))
			{
				assertThat(row.path("waiting").asLong()).isBetween((long) PER_STATUS, PER_STATUS + 2L * WRITES);
			}
			else
			{
				assertThat(row.path("waiting").asLong()).isEqualTo(PER_STATUS);
			}
			assertThat(row.path("reserved").asLong()).isZero();
			assertThat(row.path("active").asLong()).isZero();
		}
		return rows;
	}

	/**
	 * 합성 대기 항목을 쓰고 소요 시간을 측정한다.
	 *
	 * @param offset 추가할 항목의 순번 시작값
	 * @return 측정된 소요 시간 목록
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	private List<Long> writeEntries(int offset) throws Exception
	{
		var samples = new ArrayList<Long>();
		for(int i = 1; i <= WRITES; i++)
		{
			int sequence = 2 * PER_STATUS + offset + i;
			samples.add(timed(() -> jdbc.update("INSERT INTO queue_entry (id,tenant_id,target_id,visitor_id,status,queue_sequence,epoch) VALUES (?,?,?,?,'WAITING',?,1)", UUID.randomUUID(), TENANT, targets.get(0),
			                                    "write-" + sequence, sequence)));
		}
		return samples;
	}

	/**
	 * 지정한 작업의 소요 시간을 측정한다.
	 *
	 * @param action 측정할 작업
	 * @return 경과 시간
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	private static long timed(Callable<?> action) throws Exception
	{
		long start = System.nanoTime();
		action.call();
		return TimeUnit.NANOSECONDS.toMicros(System.nanoTime() - start);
	}

	/**
	 * 관리자 조회 묶음의 소요 시간과 측정 구간.
	 *
	 * @param samples 요청별 소요 시간
	 * @param start   측정 시작 시각
	 * @param end     측정 종료 시각
	 * @author changyeob lee(surisuri)
	 * @version 1.0 2026-11-06
	 */
	private record TimedBatch(List<Long> samples,
	                          long start,
	                          long end)
	{
	}

	/**
	 * 실행할 SQL과 바인딩 인자.
	 *
	 * @param sql       실행할 SQL
	 * @param arguments 바인딩 인자
	 * @author changyeob lee(surisuri)
	 * @version 1.0 2026-11-06
	 */
	private record BoundQuery(String sql,
	                          Object[] arguments)
	{
	}

	/**
	 * 대기 상태 조회에 사용할 SQL과 인자를 만든다.
	 *
	 * @return SQL과 바인딩 인자
	 */
	private BoundQuery query()
	{
		var params = java.util.Map.of("tenant", TENANT, "targetIds", targets);
		var bound = mybatis.getConfiguration().getMappedStatement("per.surisuri.trafficgate.external.repository.AdminTargetMapper.listQueueStatusesFor").getBoundSql(params);
		var arguments = new ArrayList<Object>();
		for(var mapping : bound.getParameterMappings())
		{
			String property = mapping.getProperty();
			arguments.add(bound.hasAdditionalParameter(property) ? bound.getAdditionalParameter(property)
			                                                     : params.get(property));
		}
		return new BoundQuery(bound.getSql(), arguments.toArray());
	}

	/**
	 * 대기 상태 조회 방법의 측정값을 비교한다.
	 *
	 * @return 조회 비교 결과
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	private java.util.Map<String, Object> compareQueries() throws Exception
	{
		var current = query();
		String placeholders = String.join(",", java.util.Collections.nCopies(TARGETS, "?"));
		String original = "SELECT g.target_id, count(e.id) FILTER (WHERE e.status='WAITING') AS waiting, "
				+ "count(e.id) FILTER (WHERE e.status='RESERVED') AS reserved, count(e.id) FILTER (WHERE e.status='ACTIVE') AS active "
				+ "FROM target_guard g LEFT JOIN queue_entry e ON e.tenant_id=g.tenant_id AND e.target_id=g.target_id "
				+ "AND e.epoch=g.epoch AND e.status IN ('WAITING','RESERVED','ACTIVE') "
				+ "WHERE g.tenant_id=? AND g.target_id IN (" + placeholders + ") "
				+ "AND EXISTS (SELECT 1 FROM public_gate_route r WHERE r.tenant_id=g.tenant_id AND r.target_id=g.target_id AND r.active=true) "
				+ "GROUP BY g.target_id ORDER BY g.target_id";
		var params = new ArrayList<Object>();
		params.add(TENANT);
		params.addAll(targets);
		var old = new BoundQuery(original, params.toArray());
		assertThat(jdbc.queryForList(current.sql(), current.arguments())).isEqualTo(jdbc.queryForList(old.sql(), old.arguments()));
		var oldSamples = new ArrayList<Long>();
		var newSamples = new ArrayList<Long>();
		for(int i = 0; i < 10; i++)
		{
			if(i % 2 == 0)
			{
				oldSamples.add(queryTime(old));
				newSamples.add(queryTime(current));
			}
			else
			{
				newSamples.add(queryTime(current));
				oldSamples.add(queryTime(old));
			}
		}
		return java.util.Map.of("original", statistics(oldSamples), "current", statistics(newSamples));
	}

	/**
	 * 지정한 SQL 조회의 소요 시간을 측정한다.
	 *
	 * @param query 실행할 SQL과 인자
	 * @return 조회 소요 시간
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	private long queryTime(BoundQuery query) throws Exception
	{
		return timed(() -> jdbc.queryForList(query.sql(), query.arguments()));
	}

	/**
	 * 지정한 계획 모드에서 SQL 실행 계획을 측정한다.
	 *
	 * @param mode 시험 또는 실행 계획 모드
	 * @return 실행 계획 결과
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	private java.util.Map<String, Object> explain(String mode) throws Exception
	{
		var query = query();
		String explainSql = "EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) " + query.sql();
		String planJson = jdbc.execute((ConnectionCallback<String>) connection ->
		{
			boolean autoCommit = connection.getAutoCommit();
			connection.setAutoCommit(false);
			try(var setting = connection.createStatement())
			{
				setting.execute("SET LOCAL plan_cache_mode = " + mode);
				try(var statement = connection.prepareStatement(explainSql))
				{
					for(int i = 0; i < query.arguments().length; i++)
					{
						statement.setObject(i + 1, query.arguments()[i]);
					}
					String last = null;
					for(int i = 0; i < 7; i++)
					{
						try(var rows = statement.executeQuery())
						{
							if(!rows.next())
							{
								throw new java.sql.SQLException("missing plan");
							}
							last = rows.getString(1);
						}
					}
					return last;
				}
			}
			finally
			{
				connection.rollback();
				connection.setAutoCommit(autoCommit);
			}
		});
		var root = json.readTree(planJson).get(0);
		var nodes = new ArrayList<java.util.Map<String, Object>>();
		collectPlan(root.path("Plan"), nodes);
		return java.util.Map.of("planningMillis", root.path("Planning Time").asDouble(), "executionMillis", root.path("Execution Time").asDouble(), "nodes", nodes);
	}

	/**
	 * 실행 계획 트리의 노드를 수집한다.
	 *
	 * @param node  조회할 실행 계획 노드
	 * @param nodes 수집할 계획 노드 목록
	 */
	private static void collectPlan(tools.jackson.databind.JsonNode node, List<java.util.Map<String, Object>> nodes)
	{
		var safe = new LinkedHashMap<String, Object>();
		for(String name : List.of("Node Type", "Relation Name", "Index Name", "Actual Rows", "Actual Loops", "Shared Hit Blocks", "Shared Read Blocks", "Heap Fetches"))
		{
			if(node.has(name))
			{
				safe.put(name, node.get(name).isNumber() ? node.get(name).numberValue() : node.get(name).asText());
			}
		}
		nodes.add(safe);
		for(var child : node.path("Plans"))
		{
			collectPlan(child, nodes);
		}
	}

	/**
	 * 측정값의 통계를 계산한다.
	 *
	 * @param microseconds 마이크로초 단위 측정값
	 * @return 계산된 통계
	 */
	private static java.util.Map<String, Object> statistics(List<Long> microseconds)
	{
		var sorted = microseconds.stream().sorted().toList();
		return java.util.Map.of("samples", sorted.size(), "p50",
		                        sorted.get((sorted.size() - 1) / 2) / 1000.0, "p95",
		                        sorted.get((int) Math.ceil(sorted.size() * .95) - 1) / 1000.0, "max",
		                        sorted.get(sorted.size() - 1) / 1000.0);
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
}
