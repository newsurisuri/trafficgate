/*
 * @(#)SharedHealthMonitorAdminApiIntegrationTest.java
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
 * 단일 테넌트 관리자에게 공유 Gate의 전체 작업량을 공개하지 않는다.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-05
 */
@SpringBootTest(properties = {"trafficgate.admin.enabled=true", "trafficgate.public.origin=http://127.0.0.1:7777",
							  "trafficgate.health-monitor.enabled=false", "trafficgate.worker.delay-ms=3600000",
							  "spring.datasource.hikari.minimum-idle=0",
							  "spring.datasource.hikari.maximum-pool-size=4"})
@AutoConfigureMockMvc
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
@EnabledIfEnvironmentVariable(named = "TRAFFICGATE_INTEGRATION_TESTS", matches = "true")
class SharedHealthMonitorAdminApiIntegrationTest
{
	/**
	 * 시험에서 사용하는 가상의 테넌트 식별자.
	 */
	private static final String TENANT = "health-shared-" + UUID.randomUUID();
	/**
	 * 비교에 사용할 다른 테넌트 또는 대상 식별자.
	 */
	private static final String OTHER = "health-other-" + UUID.randomUUID();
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
		registry.add("trafficgate.worker.tenants", () -> TENANT + "," + OTHER);
	}

	/**
	 * HTTP API를 검증할 시험 클라이언트.
	 */
	@Autowired
	MockMvc mvc;
	/**
	 * 시험에 사용할 Redis 접근 템플릿.
	 */
	@Autowired
	StringRedisTemplate redis;
	/**
	 * 시험에 사용할 DB 조회·수정 템플릿.
	 */
	@Autowired
	JdbcTemplate jdbc;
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
			QueueRedisKeys keys = QueueRedisKeys.of(OTHER, TARGET, epoch);
			redis.delete(List.of(keys.metadata(), keys.waiting()));
		}
		jdbc.update("DELETE FROM queue_recovery_event WHERE tenant_id=?", OTHER);
		jdbc.update("DELETE FROM clock_recovery_event WHERE tenant_id=?", OTHER);
		jdbc.update("DELETE FROM queue_outbox WHERE tenant_id=?", OTHER);
		jdbc.update("DELETE FROM queue_entry WHERE tenant_id=?", OTHER);
		jdbc.update("DELETE FROM target_guard WHERE tenant_id=?", OTHER);
		redis.delete("trafficgate:admin-rate:{" + digest(TENANT) + "}:client:" + digest("127.0.0.1"));
	}

	/**
	 * 조회 매개변수로 다른 테넌트나 공유 지표를 노출할 수 없는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void queryParameterCannotExposeOtherTenantsOrSharedTotals() throws Exception
	{
		jdbc.update("INSERT INTO target_guard (tenant_id,target_id,capacity) VALUES (?,?,1)", OTHER, TARGET);
		worker.runTenantOnce(OTHER);
		jdbc.update(
				"UPDATE target_guard SET health_valid_until=clock_timestamp()-interval '1 second' WHERE tenant_id=? AND target_id=?",
				OTHER, TARGET);
		monitor.runOnce();
		await().atMost(5, TimeUnit.SECONDS).untilAsserted(() -> assertThat(jdbc.queryForObject(
				"SELECT health_valid_until>clock_timestamp() FROM target_guard WHERE tenant_id=? AND target_id=?",
				Boolean.class, OTHER, TARGET)).isTrue());
		mvc.perform(get("/api/v1/admin/health-monitor?tenantId=" + OTHER).header("Authorization", "Bearer " + TOKEN))
				.andExpect(status().isOk()).andExpect(jsonPath("$.data.available").value(false)).andExpect(
						jsonPath("$.data.metrics").doesNotExist());
		mvc.perform(get("/api/v1/admin/health-monitor")).andExpect(status().isUnauthorized());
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
			return HexFormat.of().formatHex(
					MessageDigest.getInstance("SHA-256").digest(value.getBytes(StandardCharsets.UTF_8)));
		}
		catch(java.security.NoSuchAlgorithmException exception)
		{
			throw new IllegalStateException(exception);
		}
	}
}
