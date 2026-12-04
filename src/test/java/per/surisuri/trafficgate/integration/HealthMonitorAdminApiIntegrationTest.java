/*
 * @(#)HealthMonitorAdminApiIntegrationTest.java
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
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.servlet.MockMvc;
import per.surisuri.trafficgate.application.queue.QueueHealthMonitor;
import per.surisuri.trafficgate.application.queue.QueueWorker;
import per.surisuri.trafficgate.common.tenant.TenantContext;
import per.surisuri.trafficgate.external.redis.QueueRedisKeys;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.HexFormat;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/**
 * 단일 테넌트 로컬 관리자만 해당 Gate 집계를 조회할 수 있다.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-05
 */
@SpringBootTest(properties = {"trafficgate.admin.enabled=true", "trafficgate.public.origin=http://127.0.0.1:7777", "trafficgate.health-monitor.enabled=false", "trafficgate.worker.delay-ms=3600000", "trafficgate.worker.initial-delay-ms=3600000", "spring.datasource.hikari.minimum-idle=0", "spring.datasource.hikari.maximum-pool-size=4"})
@AutoConfigureMockMvc
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
@EnabledIfEnvironmentVariable(named = "TRAFFICGATE_INTEGRATION_TESTS", matches = "true")
class HealthMonitorAdminApiIntegrationTest
{
	/**
	 * 시험에서 사용하는 가상의 테넌트 식별자.
	 */
	private static final String TENANT = "health-admin-" + UUID.randomUUID();
	/**
	 * 시험 대상 식별자.
	 */
	private static final String TARGET = "target";
	/**
	 * 시험에 사용하는 가상의 토큰.
	 */
	private static final String TOKEN = "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";

	/**
	 * 시험용 관리자와 연결 설정을 등록한다.
	 *
	 * @param registry 동적 속성 등록기
	 */
	@DynamicPropertySource
	static void properties(DynamicPropertyRegistry registry)
	{
		registry.add("trafficgate.admin.tenant", () -> TENANT);
		registry.add("trafficgate.admin.token-hash", () -> digest(TOKEN));
		registry.add("trafficgate.worker.tenants", () -> TENANT);
	}

	/**
	 * HTTP API를 검증할 시험 클라이언트.
	 */
	@Autowired
	MockMvc mvc;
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
	 * 독립 대기열 건강 확인 모니터.
	 */
	@Autowired
	QueueHealthMonitor monitor;

	/**
	 * 시험 자료와 테넌트 문맥을 정리한다.
	 */
	@AfterEach
	void cleanup()
	{
		for(long epoch = 1; epoch <= 8; epoch++)
		{
			QueueRedisKeys keys = QueueRedisKeys.of(TENANT, TARGET, epoch);
			redis.delete(List.of(keys.metadata(), keys.waiting()));
		}
		jdbc.update("DELETE FROM queue_recovery_event WHERE tenant_id=?", TENANT);
		jdbc.update("DELETE FROM clock_recovery_event WHERE tenant_id=?", TENANT);
		jdbc.update("DELETE FROM queue_outbox WHERE tenant_id=?", TENANT);
		jdbc.update("DELETE FROM queue_entry WHERE tenant_id=?", TENANT);
		jdbc.update("DELETE FROM target_guard WHERE tenant_id=?", TENANT);
		redis.delete("trafficgate:admin-rate:{" + digest(TENANT) + "}:client:" + digest("127.0.0.1"));
		TenantContext.clear();
	}

	/**
	 * 인가된 전용 테넌트가 로컬 프로세스 지표만 조회하는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void authorizedDedicatedTenantSeesOnlyLocalProcessCounters() throws Exception
	{
		jdbc.update("INSERT INTO target_guard (tenant_id,target_id,capacity) VALUES (?,?,1)", TENANT, TARGET);
		worker.runTenantOnce(TENANT);
		jdbc.update("UPDATE target_guard SET health_valid_until=clock_timestamp()-interval '1 second' WHERE tenant_id=? AND target_id=?", TENANT, TARGET);
		monitor.runOnce();
		await().atMost(5, TimeUnit.SECONDS).untilAsserted(() ->
														  {
															  TenantContext.set(TENANT);
															  try
															  {
																  assertThat(monitor.forCurrentAdmin().metrics()
						                                                             .completed()).isGreaterThanOrEqualTo(1);
															  }
															  finally
															  {
																  TenantContext.clear();
															  }
														  });
		mvc.perform(get("/api/v1/admin/health-monitor")).andExpect(status().isUnauthorized());
		mvc.perform(get("/api/v1/admin/health-monitor").header("Authorization", "Bearer " + TOKEN).with(request ->
																										{
																											request.setRemoteAddr("203.0.113.7");
																											return request;
																										}))
				.andExpect(status().isForbidden());
		mvc.perform(get("/api/v1/admin/health-monitor?tenantId=other-tenant").header("Authorization",
		                                                                             "Bearer " + TOKEN))
				.andExpect(status().isOk()).andExpect(jsonPath("$.success").value(true))
				.andExpect(jsonPath("$.data.available").value(true))
				.andExpect(jsonPath("$.data.metrics.capacity").value(128))
				.andExpect(jsonPath("$.data.metrics.completed").value(1))
				.andExpect(jsonPath("$.data.metrics.refreshed").value(1))
				.andExpect(jsonPath("$.data.metrics.instanceId").isNotEmpty())
				.andExpect(jsonPath("$.data.metrics.since").isNotEmpty());
		assertThat(jdbc.queryForObject("SELECT health_valid_until>clock_timestamp() FROM target_guard WHERE tenant_id=? AND target_id=?", Boolean.class, TENANT, TARGET)).isTrue();
		assertThat(org.assertj.core.api.Assertions.catchThrowable(TenantContext::requireTenantId)).isInstanceOf(IllegalStateException.class);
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
			return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256")
					                                .digest(value.getBytes(StandardCharsets.UTF_8)));
		}
		catch(java.security.NoSuchAlgorithmException exception)
		{
			throw new IllegalStateException(exception);
		}
	}
}
