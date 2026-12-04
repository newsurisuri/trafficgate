/*
 * @(#)GateInstanceReportingIntegrationTest.java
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
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.transaction.support.TransactionTemplate;
import per.surisuri.trafficgate.common.tenant.TenantContext;
import per.surisuri.trafficgate.domain.queue.GateInstanceReport;
import per.surisuri.trafficgate.domain.queue.GateInstanceReportPort;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Instant;
import java.util.HexFormat;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/**
 * Gate 보고의 테넌트 격리, 갱신과 정리를 검증한다.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-08
 */
@SpringBootTest(properties = {"trafficgate.admin.enabled=true", "trafficgate.public.origin=http://127.0.0.1:7777",
							  "trafficgate.instance-report.expected-slots="})
@AutoConfigureMockMvc
@EnabledIfEnvironmentVariable(named = "TRAFFICGATE_INTEGRATION_TESTS", matches = "true")
class GateInstanceReportingIntegrationTest
{
	/**
	 * 시험에서 사용하는 가상의 테넌트 식별자.
	 */
	private static final String TENANT = "gate-reports-" + UUID.randomUUID();
	/**
	 * 시험에 사용하는 가상의 토큰.
	 */
	private static final String TOKEN = "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
	/**
	 * 시험에서 호출할 API 경로.
	 */
	private static final String URL = "/api/v1/admin/gate-instances";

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
	 * Gate 인스턴스 보고 저장소 계약.
	 */
	@Autowired
	GateInstanceReportPort reports;
	/**
	 * 시험의 DB 트랜잭션 실행기.
	 */
	@Autowired
	TransactionTemplate transactions;

	/**
	 * 직접 저장소 호출에 필요한 시험 테넌트를 설정한다.
	 */
	@BeforeEach
	void setTenant()
	{
		TenantContext.set(TENANT);
	}

	/**
	 * 시험 테넌트 문맥과 해당 보고 데이터를 정리한다.
	 */
	@AfterEach
	void cleanup()
	{
		TenantContext.clear();
		jdbc.update("DELETE FROM gate_instance_report WHERE tenant_id=?", TENANT);
	}

	/**
	 * 예상 Gate 구성이 없으면 명시적으로 미설정 상태를 반환하는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void emptyExpectedConfigurationIsExplicitlyUnconfigured() throws Exception
	{
		mvc.perform(get("/api/v1/admin/gate-inventory").header("Authorization", "Bearer " + TOKEN)).andExpect(
				status().isOk()).andExpect(jsonPath("$.data.configured").value(false)).andExpect(
				jsonPath("$.data.slots.length()").value(0)).andExpect(
				jsonPath("$.data.unexpectedRecentReports").doesNotExist());
	}

	/**
	 * 현재 테넌트의 보고만 조회하고 최근·오래된·미래 시각을 구분하는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void reportsOnlyThisTenantAndDistinguishesRecentOldAndFutureTimestamps() throws Exception
	{
		String other = "gate-reports-other-" + UUID.randomUUID();
		UUID recent = UUID.randomUUID(), old = UUID.randomUUID(), future = UUID.randomUUID(), foreign = UUID.randomUUID();
		try
		{
			for(var item : new Object[][]{{TENANT, recent}, {TENANT, old}, {TENANT, future}, {other, foreign}})
			{
				jdbc.update(
						"INSERT INTO gate_instance_report (tenant_id,instance_id,application_version,recovery_protocol,preserve_enabled,worker_configured) VALUES (?,?,'test-version','blocked-recheck-v1',true,true)",
						item);
			}
			jdbc.update(
					"UPDATE gate_instance_report SET last_seen_at=clock_timestamp()-interval '2 minutes' WHERE instance_id=?",
					old);
			jdbc.update(
					"UPDATE gate_instance_report SET last_seen_at=clock_timestamp()+interval '2 minutes' WHERE instance_id=?",
					future);
			mvc.perform(get(URL)).andExpect(status().isUnauthorized());
			String body = mvc.perform(get(URL).header("Authorization", "Bearer " + TOKEN)).andExpect(status().isOk())
					.andExpect(jsonPath("$.data.truncated").value(false)).andExpect(
							jsonPath("$.data.instances.length()").value(3)).andReturn().getResponse()
					.getContentAsString();
			var tree = new tools.jackson.databind.ObjectMapper().readTree(body).path("data").path("instances");
			for(var node : tree)
			{
				assertThat(node.path("instanceId").asText()).isNotEqualTo(foreign.toString());
				if(node.path("instanceId").asText().equals(recent.toString()))
				{
					assertThat(node.path("recent").asBoolean()).isTrue();
				}
				else
				{
					assertThat(node.path("recent").asBoolean()).isFalse();
				}
			}
		}
		finally
		{
			jdbc.update("DELETE FROM gate_instance_report WHERE tenant_id=?", other);
		}
	}

	/**
	 * 보고 조회 결과를 제한하고 추가 결과가 있음을 표시하는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void limitsResultsAndSignalsThatMoreReportsExist() throws Exception
	{
		jdbc.update(
				"INSERT INTO gate_instance_report (tenant_id,instance_id,application_version,recovery_protocol,preserve_enabled,worker_configured) SELECT ?,gen_random_uuid(),'test','blocked-recheck-v1',false,false FROM generate_series(1,51)",
				TENANT);
		mvc.perform(get(URL).header("Authorization", "Bearer " + TOKEN)).andExpect(status().isOk()).andExpect(
				jsonPath("$.data.truncated").value(true)).andExpect(jsonPath("$.data.instances.length()").value(50));
	}

	/**
	 * 같은 인스턴스 보고가 갱신되고 정리가 테넌트에 한정되는지 검증한다.
	 */
	@Test
	void publishUpdatesTheSameInstanceAndCleanupStaysWithinTenant()
	{
		UUID id = UUID.randomUUID(), old = UUID.randomUUID(), foreignId = UUID.randomUUID();
		String foreign = "gate-cleanup-other-" + UUID.randomUUID();
		Instant start = Instant.parse("2026-01-01T00:00:00Z"), end = start.plusSeconds(3);
		try
		{
			reports.publish(TENANT,
							new GateInstanceReport(id, "v1", "blocked-recheck-v1", false, true, start, null, null,
												   true));
			var first = jdbc.queryForObject(
					"SELECT first_seen_at FROM gate_instance_report WHERE tenant_id=? AND instance_id=?",
					java.sql.Timestamp.class, TENANT, id);
			reports.publish(TENANT,
							new GateInstanceReport(id, "v2", "blocked-recheck-v1", true, false, start, end, null,
												   false));
			var entry = reports.list(TENANT).get(0);
			assertThat(entry.firstSeenAt()).isEqualTo(first.toInstant());
			assertThat(entry.applicationVersion()).isEqualTo("v2");
			assertThat(entry.workerStartedAt()).isEqualTo(start);
			assertThat(entry.workerFinishedAt()).isEqualTo(end);
			assertThat(entry.preserveEnabled()).isTrue();
			assertThat(entry.workerConfigured()).isFalse();
			assertThat(entry.waitingLeasesEnabled()).isFalse();
			reports.publish(TENANT, new GateInstanceReport(old, "v1", "blocked-recheck-v1", false, false, null, null));
			assertThat(reports.list(TENANT)).filteredOn(item -> item.instanceId().equals(old)).singleElement()
					.extracting("waitingLeasesEnabled").isNull();
			TenantContext.set(foreign);
			reports.publish(foreign,
							new GateInstanceReport(foreignId, "v1", "blocked-recheck-v1", false, false, null, null));
			TenantContext.set(TENANT);
			jdbc.update(
					"UPDATE gate_instance_report SET last_seen_at=clock_timestamp()-interval '25 hours' WHERE instance_id IN (?,?)",
					old, foreignId);
			reports.cleanup(TENANT);
			assertThat(reports.list(TENANT)).extracting("instanceId").containsExactly(id);
			TenantContext.set(foreign);
			assertThat(reports.list(foreign)).extracting("instanceId").containsExactly(foreignId);
		}
		finally
		{
			jdbc.update("DELETE FROM gate_instance_report WHERE tenant_id=?", foreign);
		}
	}

	/**
	 * 한 번의 정리에서 만료 보고를 최대 100개 제거하는지 검증한다.
	 */
	@Test
	void cleanupRemovesAtMostOneHundredExpiredReportsPerPass()
	{
		jdbc.update(
				"INSERT INTO gate_instance_report (tenant_id,instance_id,application_version,recovery_protocol,preserve_enabled,worker_configured,last_seen_at) SELECT ?,gen_random_uuid(),'test','blocked-recheck-v1',false,false,clock_timestamp()-interval '25 hours' FROM generate_series(1,101)",
				TENANT);
		reports.cleanup(TENANT);
		assertThat(jdbc.queryForObject("SELECT count(*) FROM gate_instance_report WHERE tenant_id=?", Integer.class,
									   TENANT)).isEqualTo(1);
		reports.cleanup(TENANT);
		assertThat(jdbc.queryForObject("SELECT count(*) FROM gate_instance_report WHERE tenant_id=?", Integer.class,
									   TENANT)).isZero();
	}

	/**
	 * 다른 트랜잭션이 잠근 보고는 정리에서 건너뛰는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void cleanupSkipsAReportLockedByAnotherTransaction() throws Exception
	{
		UUID locked = UUID.randomUUID(), free = UUID.randomUUID();
		jdbc.update(
				"INSERT INTO gate_instance_report (tenant_id,instance_id,application_version,recovery_protocol,preserve_enabled,worker_configured,last_seen_at) VALUES (?,?,'test','blocked-recheck-v1',false,false,clock_timestamp()-interval '25 hours'),(?,?,'test','blocked-recheck-v1',false,false,clock_timestamp()-interval '25 hours')",
				TENANT, locked, TENANT, free);
		var acquired = new java.util.concurrent.CountDownLatch(1);
		var release = new java.util.concurrent.CountDownLatch(1);
		var executor = java.util.concurrent.Executors.newSingleThreadExecutor();
		try
		{
			var task = executor.submit(() -> transactions.execute(status ->
																  {
																	  jdbc.queryForObject(
																			  "SELECT instance_id FROM gate_instance_report WHERE tenant_id=? AND instance_id=? FOR UPDATE",
																			  UUID.class, TENANT, locked);
																	  acquired.countDown();
																	  try
																	  {
																		  if(!release.await(5,
																							java.util.concurrent.TimeUnit.SECONDS))
																		  {
																			  throw new IllegalStateException(
																					  "timed out");
																		  }
																	  }
																	  catch(InterruptedException e)
																	  {
																		  Thread.currentThread().interrupt();
																		  throw new IllegalStateException(e);
																	  }
																	  return true;
																  }));
			assertThat(acquired.await(5, java.util.concurrent.TimeUnit.SECONDS)).isTrue();
			reports.cleanup(TENANT);
			assertThat(jdbc.queryForList("SELECT instance_id FROM gate_instance_report WHERE tenant_id=?", UUID.class,
										 TENANT)).containsExactly(locked);
			release.countDown();
			assertThat(task.get(5, java.util.concurrent.TimeUnit.SECONDS)).isTrue();
			reports.cleanup(TENANT);
			assertThat(reports.list(TENANT)).isEmpty();
		}
		finally
		{
			release.countDown();
			executor.shutdownNow();
		}
	}
}
