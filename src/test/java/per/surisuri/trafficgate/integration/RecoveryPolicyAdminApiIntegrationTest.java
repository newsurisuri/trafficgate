/*
 * @(#)RecoveryPolicyAdminApiIntegrationTest.java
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
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.servlet.MockMvc;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.HexFormat;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/**
 * 복구 정책 관리자 API의 통합 동작을 검증한다.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-08
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT, properties = {
		"trafficgate.admin.enabled=true", "trafficgate.public.origin=http://127.0.0.1:7777",
		"trafficgate.worker.preserve-on-redis-unavailable=true"})
@AutoConfigureMockMvc
@EnabledIfEnvironmentVariable(named = "TRAFFICGATE_INTEGRATION_TESTS", matches = "true")
class RecoveryPolicyAdminApiIntegrationTest
{
	/**
	 * 시험에서 사용하는 가상의 테넌트 식별자.
	 */
	private static final String TENANT = "barrier-api-" + UUID.randomUUID();
	/**
	 * 시험에 사용하는 가상의 토큰.
	 */
	private static final String TOKEN = "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
	/**
	 * 시험 요청에 사용할 origin.
	 */
	private static final String ORIGIN = "http://127.0.0.1:7777";
	/**
	 * 시험에서 호출할 API 경로.
	 */
	private static final String URL = "/api/v1/admin/recovery-policy";

	/**
	 * 시험용 관리자 테넌트와 토큰 해시를 등록한다.
	 *
	 * @param registry 동적 속성 등록기
	 * @throws Exception 토큰 해시 계산에 실패했을 때
	 */
	@DynamicPropertySource
	static void properties(DynamicPropertyRegistry registry) throws Exception
	{
		registry.add("trafficgate.admin.tenant", () -> TENANT);
		String hash = HexFormat.of().formatHex(
				MessageDigest.getInstance("SHA-256").digest(TOKEN.getBytes(StandardCharsets.US_ASCII)));
		registry.add("trafficgate.admin.token-hash", () -> hash);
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
	 * 시험용 서버 포트.
	 */
	@org.springframework.boot.test.web.server.LocalServerPort
	int port;

	/**
	 * 시험용 테넌트에 저장된 자료를 정리한다.
	 */
	@AfterEach
	void cleanup()
	{
		jdbc.update("DELETE FROM tenant_recovery_policy_audit WHERE tenant_id=?", TENANT);
		jdbc.update("DELETE FROM tenant_recovery_policy WHERE tenant_id=?", TENANT);
		jdbc.update("DELETE FROM target_guard WHERE tenant_id=?", TENANT);
	}

	/**
	 * 인증된 정책 활성화가 테넌트에 한정되고 한 번 감사되는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void authenticatedActivationIsTenantScopedAndAuditedOnce() throws Exception
	{
		String foreignTenant = "barrier-other-" + UUID.randomUUID();
		jdbc.update("INSERT INTO target_guard (tenant_id,target_id,capacity) VALUES (?,?,1)", foreignTenant, "other");
		try
		{
			mvc.perform(get(URL)).andExpect(status().isUnauthorized());
			mvc.perform(post(URL).header("Origin", "http://attacker.test").header("Authorization", "Bearer " + TOKEN)
								.content("")).andExpect(status().isForbidden());
			mvc.perform(get(URL).header("Authorization", "Bearer " + TOKEN)).andExpect(status().isOk()).andExpect(
					jsonPath("$.data.active").value(false));
			for(int i = 0; i < 2; i++)
			{
				mvc.perform(post(URL).header("Origin", ORIGIN).header("Authorization", "Bearer " + TOKEN).content(""))
						.andExpect(status().isOk()).andExpect(jsonPath("$.data.active").value(true)).andExpect(
								jsonPath("$.data.audit.actor").value("LOCAL_ADMIN")).andExpect(
								jsonPath("$.data.audit.eventId").isNotEmpty()).andExpect(
								jsonPath("$.data.audit.occurredAt").isNotEmpty());
			}
			assertThat(jdbc.queryForObject("SELECT count(*) FROM tenant_recovery_policy_audit WHERE tenant_id=?",
										   Integer.class, TENANT)).isEqualTo(1);
			assertThat(
					jdbc.queryForObject("SELECT count(*) FROM tenant_recovery_policy WHERE tenant_id=?", Integer.class,
										foreignTenant)).isZero();
			assertThat(jdbc.update("UPDATE target_guard SET state='RECOVERING' WHERE tenant_id=? AND target_id='other'",
								   foreignTenant)).isEqualTo(1);
		}
		finally
		{
			jdbc.update("DELETE FROM target_guard WHERE tenant_id=?", foreignTenant);
		}
	}

	/**
	 * 감사 기록이 없으면 정책 시각을 감사 이벤트로 오인하지 않도록 표시하는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void reportsMissingAuditInsteadOfPresentingThePolicyTimestampAsAnAuditEvent() throws Exception
	{
		mvc.perform(post(URL).header("Origin", ORIGIN).header("Authorization", "Bearer " + TOKEN).content(""))
				.andExpect(status().isOk());
		jdbc.update("DELETE FROM tenant_recovery_policy_audit WHERE tenant_id=?", TENANT);
		mvc.perform(get(URL).header("Authorization", "Bearer " + TOKEN)).andExpect(status().isOk()).andExpect(
				jsonPath("$.data.active").value(true)).andExpect(jsonPath("$.data.audit").doesNotExist());
	}

	/**
	 * 감사 조회가 다른 테넌트의 이벤트를 반환하지 않는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void auditLookupNeverReturnsAnotherTenantsEvent() throws Exception
	{
		String foreign = "barrier-audit-" + UUID.randomUUID();
		UUID foreignEvent = UUID.randomUUID();
		try
		{
			jdbc.queryForObject("SELECT activate_tenant_recovery_policy(?,CAST(? AS uuid))", String.class, foreign,
								foreignEvent.toString());
			mvc.perform(get(URL).header("Authorization", "Bearer " + TOKEN)).andExpect(status().isOk()).andExpect(
					jsonPath("$.data.active").value(false)).andExpect(jsonPath("$.data.audit").doesNotExist());
			mvc.perform(post(URL).header("Origin", ORIGIN).header("Authorization", "Bearer " + TOKEN).content(""))
					.andExpect(status().isOk());
			String ownEvent = jdbc.queryForObject("SELECT id::text FROM tenant_recovery_policy_audit WHERE tenant_id=?",
												  String.class, TENANT);
			mvc.perform(get(URL).header("Authorization", "Bearer " + TOKEN)).andExpect(status().isOk()).andExpect(
					jsonPath("$.data.audit.eventId").value(ownEvent));
			assertThat(ownEvent).isNotEqualTo(foreignEvent.toString());
		}
		finally
		{
			jdbc.update("DELETE FROM tenant_recovery_policy_audit WHERE tenant_id=?", foreign);
			jdbc.update("DELETE FROM tenant_recovery_policy WHERE tenant_id=?", foreign);
		}
	}

	/**
	 * 복구가 진행 중일 때 정책 활성화를 거부하는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void refusesActivationWhileRecoveryIsInProgress() throws Exception
	{
		jdbc.update("INSERT INTO target_guard (tenant_id,target_id,capacity,state) VALUES (?,?,1,'RECOVERING')", TENANT,
					UUID.randomUUID().toString());
		mvc.perform(post(URL).header("Origin", ORIGIN).header("Authorization", "Bearer " + TOKEN).content(""))
				.andExpect(status().isConflict());
		assertThat(jdbc.queryForObject("SELECT count(*) FROM tenant_recovery_policy WHERE tenant_id=?", Integer.class,
									   TENANT)).isZero();
	}

	/**
	 * 실제 HTTP 정책 활성화가 개별 보호 표시가 없는 대상을 보호하는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void realHttpActivationProtectsAnUnarmedTarget() throws Exception
	{
		String target = UUID.randomUUID().toString();
		jdbc.update("INSERT INTO target_guard (tenant_id,target_id,capacity) VALUES (?,?,1)", TENANT, target);
		var request = java.net.http.HttpRequest.newBuilder(java.net.URI.create("http://127.0.0.1:" + port + URL))
				.header("Origin", ORIGIN).header("Authorization", "Bearer " + TOKEN).POST(
						java.net.http.HttpRequest.BodyPublishers.noBody()).build();
		var response = java.net.http.HttpClient.newHttpClient().send(request,
																	 java.net.http.HttpResponse.BodyHandlers.ofString());
		assertThat(response.statusCode()).isEqualTo(200);
		assertThat(response.body()).contains("\"active\":true");
		org.assertj.core.api.Assertions.assertThatThrownBy(
				() -> jdbc.update("UPDATE target_guard SET state='RECOVERING' WHERE tenant_id=? AND target_id=?",
								  TENANT, target)).isInstanceOf(
				org.springframework.dao.DataIntegrityViolationException.class);
	}
}
