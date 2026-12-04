/*
 * @(#)GateInventoryIntegrationTest.java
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
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/**
 * Gate 보고와 예상 구성의 통합 동작을 검증한다.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-08
 */
@SpringBootTest(properties = {"trafficgate.admin.enabled=true", "trafficgate.public.origin=http://127.0.0.1:7777",
							  "trafficgate.instance-report.expected-slots=gate-a,gate-b"})
@AutoConfigureMockMvc
@EnabledIfEnvironmentVariable(named = "TRAFFICGATE_INTEGRATION_TESTS", matches = "true")
class GateInventoryIntegrationTest
{
	/**
	 * 시험에서 사용하는 가상의 테넌트 식별자.
	 */
	private static final String TENANT = "inventory-" + UUID.randomUUID();
	/**
	 * 시험에 사용하는 가상의 토큰.
	 */
	private static final String TOKEN = "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
	/**
	 * 시험에서 호출할 API 경로.
	 */
	private static final String URL = "/api/v1/admin/gate-inventory";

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
		String hash = digest(TOKEN);
		registry.add("trafficgate.admin.token-hash", () -> hash);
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
		return HexFormat.of().formatHex(
				MessageDigest.getInstance("SHA-256").digest(text.getBytes(StandardCharsets.US_ASCII)));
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
	 * 시험용 테넌트에 저장된 자료를 정리한다.
	 */
	@AfterEach
	void cleanup()
	{
		jdbc.update("DELETE FROM gate_instance_report WHERE tenant_id=?", TENANT);
	}

	/**
	 * 지정된 Gate 보고를 시험 DB에 삽입한다.
	 *
	 * @param tenant   테넌트 식별자
	 * @param slot     배포 슬롯
	 * @param preserve 장애 보존 설정 여부
	 * @param worker   작업자 설정 여부
	 * @param delta    DB 기준 보고 시각의 간격
	 */
	private void insert(String tenant, String slot, boolean preserve, boolean worker, String delta)
	{
		jdbc.update(
				"INSERT INTO gate_instance_report (tenant_id,instance_id,application_version,recovery_protocol,preserve_enabled,worker_configured,deployment_slot,last_seen_at) VALUES (?,?,'test','blocked-recheck-v1',?,?,?,clock_timestamp()+CAST(? AS interval))",
				tenant, UUID.randomUUID(), preserve, worker, slot, delta);
	}

	/**
	 * 예상 슬롯 비교에서 다른 테넌트와 오래되거나 미래인 보고를 혼합하지 않는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void comparesExpectedSlotsWithoutMixingTenantsOrOldAndFutureReports() throws Exception
	{
		String foreign = "inventory-other-" + UUID.randomUUID();
		try
		{
			insert(TENANT, "gate-a", true, true, "-1 second");
			insert(TENANT, "gate-a", false, false, "-2 seconds");
			insert(TENANT, "gate-b", true, true, "-31 seconds");
			insert(TENANT, "gate-b", true, true, "+2 seconds");
			insert(TENANT, null, true, true, "-1 second");
			insert(TENANT, "other", true, true, "-1 second");
			insert(TENANT, "GATE-A", true, true, "-1 second");
			insert(foreign, "gate-b", true, true, "-1 second");
			mvc.perform(get(URL)).andExpect(status().isUnauthorized());
			mvc.perform(get(URL).header("Authorization", "Bearer " + TOKEN)).andExpect(status().isOk()).andExpect(
					jsonPath("$.data.configured").value(true)).andExpect(
					jsonPath("$.data.slots[0].slot").value("gate-a")).andExpect(
					jsonPath("$.data.slots[0].recentReports").value(2)).andExpect(
					jsonPath("$.data.slots[0].recentPreserveDisabled").value(1)).andExpect(
					jsonPath("$.data.slots[0].recentWorkerConfigured").value(1)).andExpect(
					jsonPath("$.data.slots[1].slot").value("gate-b")).andExpect(
					jsonPath("$.data.slots[1].recentReports").value(0)).andExpect(
					jsonPath("$.data.slots[1].totalReports").value(2)).andExpect(
					jsonPath("$.data.unexpectedRecentReports").value(3));
		}
		finally
		{
			jdbc.update("DELETE FROM gate_instance_report WHERE tenant_id=?", foreign);
		}
	}

	/**
	 * 예상 슬롯 비교가 표시용 50행 페이지 제한에 영향받지 않는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void expectedComparisonIsNotLimitedByTheFiftyRowDisplayPage() throws Exception
	{
		insert(TENANT, "gate-a", true, true, "-20 seconds");
		jdbc.update(
				"INSERT INTO gate_instance_report (tenant_id,instance_id,application_version,recovery_protocol,preserve_enabled,worker_configured,deployment_slot) SELECT ?,gen_random_uuid(),'test','blocked-recheck-v1',true,true,'other' FROM generate_series(1,51)",
				TENANT);
		mvc.perform(get(URL).header("Authorization", "Bearer " + TOKEN)).andExpect(status().isOk()).andExpect(
				jsonPath("$.data.slots[0].recentReports").value(1)).andExpect(
				jsonPath("$.data.unexpectedRecentReports").value(51));
		assertThat(jdbc.queryForObject("SELECT count(*) FROM gate_instance_report WHERE tenant_id=?", Integer.class,
									   TENANT)).isEqualTo(52);
	}

	/**
	 * 알 수 없거나 꺼진 리스 설정과 오래된 보고를 구분하는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void reportsUnknownAndDisabledLeaseSettingsWithoutTreatingOldReportsAsEnabled() throws Exception
	{
		String foreign = "inventory-foreign-" + UUID.randomUUID();
		try
		{
			insert(TENANT, "gate-a", true, true, "-1 second");
			insert(TENANT, "gate-a", true, true, "-1 second");
			insert(TENANT, "gate-a", true, true, "-1 second");
			jdbc.update(
					"UPDATE gate_instance_report SET waiting_leases_enabled=true WHERE tenant_id=? AND instance_id=(SELECT instance_id FROM gate_instance_report WHERE tenant_id=? LIMIT 1)",
					TENANT, TENANT);
			jdbc.update(
					"UPDATE gate_instance_report SET waiting_leases_enabled=false WHERE tenant_id=? AND instance_id=(SELECT instance_id FROM gate_instance_report WHERE tenant_id=? AND waiting_leases_enabled IS NULL LIMIT 1)",
					TENANT, TENANT);
			insert(TENANT, "gate-b", true, true, "-31 seconds");
			insert(foreign, "gate-b", true, true, "-1 second");
			mvc.perform(get(URL).header("Authorization", "Bearer " + TOKEN)).andExpect(status().isOk()).andExpect(
					jsonPath("$.data.slots[0].recentReports").value(3)).andExpect(
					jsonPath("$.data.slots[0].recentWaitingLeasesDisabled").value(1)).andExpect(
					jsonPath("$.data.slots[0].recentWaitingLeasesUnknown").value(1)).andExpect(
					jsonPath("$.data.slots[1].recentReports").value(0)).andExpect(
					jsonPath("$.data.slots[1].recentWaitingLeasesDisabled").value(0)).andExpect(
					jsonPath("$.data.slots[1].recentWaitingLeasesUnknown").value(0));
		}
		finally
		{
			jdbc.update("DELETE FROM gate_instance_report WHERE tenant_id=?", foreign);
		}
	}
}
