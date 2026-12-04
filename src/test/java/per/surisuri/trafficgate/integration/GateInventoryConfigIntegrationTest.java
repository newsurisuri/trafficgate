/*
 * @(#)GateInventoryConfigIntegrationTest.java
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
import org.springframework.http.MediaType;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;
import org.springframework.test.web.servlet.MockMvc;
import per.surisuri.trafficgate.application.queue.GateInventoryService;
import per.surisuri.trafficgate.common.tenant.TenantContext;
import per.surisuri.trafficgate.domain.queue.GateInventoryConfigPort;
import per.surisuri.trafficgate.external.repository.GateInventoryRepository;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.HexFormat;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.put;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/**
 * 예상 Gate 설정과 감사 이력의 테넌트 경계 및 동시 변경을 검증한다.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-08
 */
@SpringBootTest(properties = {"trafficgate.admin.enabled=true", "trafficgate.public.origin=http://127.0.0.1:7777",
							  "trafficgate.instance-report.expected-slots=env-a,env-b"})
@AutoConfigureMockMvc
@EnabledIfEnvironmentVariable(named = "TRAFFICGATE_INTEGRATION_TESTS", matches = "true")
class GateInventoryConfigIntegrationTest
{
	/**
	 * 시험에서 사용하는 가상의 테넌트 식별자.
	 */
	private static final String TENANT = "inventory-config-" + UUID.randomUUID();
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
	private static final String URL = "/api/v1/admin/gate-inventory/config";

	/**
	 * 시험용 관리자 인증 설정을 등록한다.
	 *
	 * @param registry 동적 속성 등록기
	 * @throws Exception 시험 자격 준비에 실패했을 때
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
	 * Gate 예상 구성 저장소 계약.
	 */
	@Autowired
	GateInventoryConfigPort actualConfigs;
	/**
	 * Gate 예상 구성 저장소 계약.
	 */
	private final GateInventoryConfigPort configs = new GateInventoryConfigPort()
	{
		/** {@inheritDoc} */
		@Override
		public java.util.Optional<per.surisuri.trafficgate.domain.queue.GateInventoryConfiguration> find(String tenant)
		{
			return withTenant(tenant, () -> actualConfigs.find(tenant));
		}

		/** {@inheritDoc} */
		@Override
		public boolean save(String tenant, long version, java.util.List<String> slots, UUID eventId)
		{
			return withTenant(tenant, () -> actualConfigs.save(tenant, version, slots, eventId));
		}

		/** {@inheritDoc} */
		@Override
		public java.util.List<per.surisuri.trafficgate.domain.queue.GateInventoryConfigAudit> audit(String tenant,
																									Long beforeVersion)
		{
			return withTenant(tenant, () -> actualConfigs.audit(tenant, beforeVersion));
		}
	};

	/**
	 * 테스트의 직접 저장소 호출에 테넌트 문맥을 설정하고 이전 값을 복원한다.
	 *
	 * @param tenant 직접 호출할 테넌트
	 * @param action 실행할 저장소 작업
	 * @param <T>    작업의 반환 형식
	 * @return 저장소 작업의 반환값
	 */
	private static <T> T withTenant(String tenant, java.util.function.Supplier<T> action)
	{
		var previous = TenantContext.currentTenantId();
		TenantContext.set(tenant);
		try
		{
			return action.get();
		}
		finally
		{
			TenantContext.clear();
			previous.ifPresent(TenantContext::set);
		}
	}

	/**
	 * 예상 Gate 구성 및 보고 비교 서비스.
	 */
	@Autowired
	GateInventoryService comparison;
	/**
	 * 시험에 사용할 Gate 보고 비교 저장소.
	 */
	@MockitoSpyBean
	GateInventoryRepository inventory;

	/**
	 * 시험용 설정과 감사 자료를 정리한다.
	 */
	@AfterEach
	void cleanup()
	{
		TenantContext.clear();
		jdbc.update("DELETE FROM gate_instance_report WHERE tenant_id=?", TENANT);
		jdbc.update("DELETE FROM gate_inventory_config_audit WHERE tenant_id=?", TENANT);
		jdbc.update("DELETE FROM gate_inventory_config WHERE tenant_id=?", TENANT);
	}

	/**
	 * 구성 변경 요청을 만든다.
	 *
	 * @param payload 시험용 요청 본문
	 * @return HTTP 요청 빌더
	 */
	private org.springframework.test.web.servlet.request.MockHttpServletRequestBuilder change(String payload)
	{
		return put(URL).header("Authorization", "Bearer " + TOKEN).header("Origin", ORIGIN).contentType(
				MediaType.APPLICATION_JSON).content(payload);
	}

	/**
	 * 다른 테넌트 설정을 직접 저장하려 해도 실제 DB에 변경이나 감사 기록이 생기지 않는다.
	 */
	@Test
	void directRepositoryRejectsForeignTenantBeforeWriting()
	{
		String other = "inventory-foreign-" + UUID.randomUUID();
		TenantContext.set(TENANT);
		try
		{
			org.assertj.core.api.Assertions.assertThatThrownBy(
					() -> actualConfigs.save(other, 0, java.util.List.of("gate-a"), UUID.randomUUID())).satisfies(
					failure -> assertThat(failure instanceof IllegalArgumentException
												  || failure.getCause() instanceof IllegalArgumentException).isTrue());
			assertThat(
					jdbc.queryForObject("SELECT count(*) FROM gate_inventory_config WHERE tenant_id=?", Integer.class,
										other)).isZero();
			assertThat(jdbc.queryForObject("SELECT count(*) FROM gate_inventory_config_audit WHERE tenant_id=?",
										   Integer.class, other)).isZero();
		}
		finally
		{
			TenantContext.clear();
		}
	}

	/**
	 * 기존 배포의 대체 설정과 공유 버전 구성 및 감사 기록을 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void storesSharedVersionedConfigurationAndAuditWithFallbackForExistingDeployments() throws Exception
	{
		mvc.perform(get(URL)).andExpect(status().isUnauthorized());
		mvc.perform(get(URL).header("Authorization", "Bearer " + TOKEN)).andExpect(status().isOk()).andExpect(
						jsonPath("$.data.source").value("ENVIRONMENT")).andExpect(jsonPath("$.data.version").value(0))
				.andExpect(jsonPath("$.data.slots[0]").value("env-a"));
		mvc.perform(put(URL).header("Authorization", "Bearer " + TOKEN).header("Origin", "http://attacker.test")
							.contentType(MediaType.APPLICATION_JSON)
							.content("{\"expectedVersion\":0,\"slots\":[\"gate-a\"]}")).andExpect(
				status().isForbidden());
		mvc.perform(change("{\"expectedVersion\":0,\"slots\":[\"dup\",\"dup\"]}")).andExpect(status().isBadRequest());
		mvc.perform(change("{\"expectedVersion\":0,\"slots\":[\"gate-b\",\"gate-a\"]}")).andExpect(status().isOk())
				.andExpect(jsonPath("$.data.source").value("DATABASE")).andExpect(jsonPath("$.data.version").value(1))
				.andExpect(jsonPath("$.data.slots[0]").value("gate-a"));
		mvc.perform(get("/api/v1/admin/gate-inventory").header("Authorization", "Bearer " + TOKEN)).andExpect(
				status().isOk()).andExpect(jsonPath("$.data.slots[0].slot").value("gate-a"));
		mvc.perform(change("{\"expectedVersion\":0,\"slots\":[\"old\"]}")).andExpect(status().isConflict());
		mvc.perform(change("{\"expectedVersion\":1,\"slots\":[]}")).andExpect(status().isOk()).andExpect(
				jsonPath("$.data.version").value(2)).andExpect(jsonPath("$.data.slots.length()").value(0));
		mvc.perform(get("/api/v1/admin/gate-inventory").header("Authorization", "Bearer " + TOKEN)).andExpect(
				status().isOk()).andExpect(jsonPath("$.data.configured").value(false));
		mvc.perform(get(URL + "/audit").header("Authorization", "Bearer " + TOKEN)).andExpect(status().isOk())
				.andExpect(jsonPath("$.data.events.length()").value(2)).andExpect(
						jsonPath("$.data.events[0].version").value(2));
		assertThat(
				jdbc.queryForObject("SELECT count(*) FROM gate_inventory_config_audit WHERE tenant_id=?", Integer.class,
									TENANT)).isEqualTo(2);
	}

	/**
	 * 동시 구성 수정에서 하나만 성공하고 감사 기록도 하나만 생성되는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void simultaneousUpdatesHaveExactlyOneWinnerAndOneAuditRecord() throws Exception
	{
		mvc.perform(change("{\"expectedVersion\":0,\"slots\":[\"first\"]}")).andExpect(status().isOk());
		var executor = Executors.newFixedThreadPool(2);
		var start = new CountDownLatch(1);
		try
		{
			var one = executor.submit(() ->
									  {
										  start.await();
										  return mvc.perform(change("{\"expectedVersion\":1,\"slots\":[\"one\"]}"))
												  .andReturn().getResponse().getStatus();
									  });
			var two = executor.submit(() ->
									  {
										  start.await();
										  return mvc.perform(change("{\"expectedVersion\":1,\"slots\":[\"two\"]}"))
												  .andReturn().getResponse().getStatus();
									  });
			start.countDown();
			assertThat(java.util.List.of(one.get(10, TimeUnit.SECONDS),
										 two.get(10, TimeUnit.SECONDS))).containsExactlyInAnyOrder(200, 409);
			assertThat(jdbc.queryForObject("SELECT count(*) FROM gate_inventory_config_audit WHERE tenant_id=?",
										   Integer.class, TENANT)).isEqualTo(2);
			assertThat(jdbc.queryForObject("SELECT version FROM gate_inventory_config WHERE tenant_id=?", Long.class,
										   TENANT)).isEqualTo(2L);
		}
		finally
		{
			executor.shutdownNow();
		}
	}

	/**
	 * 감사 기록 실패 시 구성 변경이 롤백되는지 검증한다.
	 */
	@Test
	void auditFailureRollsBackTheConfigurationChange()
	{
		UUID event = UUID.randomUUID();
		assertThat(configs.save(TENANT, 0, java.util.List.of("first"), event)).isTrue();
		org.assertj.core.api.Assertions.assertThatThrownBy(
				() -> configs.save(TENANT, 1, java.util.List.of("changed"), event)).isInstanceOf(
				org.springframework.dao.DataIntegrityViolationException.class);
		assertThat(configs.find(TENANT).orElseThrow().version()).isEqualTo(1);
		assertThat(configs.find(TENANT).orElseThrow().slots()).containsExactly("first");
		assertThat(configs.audit(TENANT)).hasSize(1);
	}

	/**
	 * 다른 테넌트의 구성과 감사 기록이 노출되지 않는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void foreignTenantConfigAndAuditAreNotExposed() throws Exception
	{
		String other = "inventory-foreign-" + UUID.randomUUID();
		try
		{
			assertThat(configs.save(other, 0, java.util.List.of("foreign"), UUID.randomUUID())).isTrue();
			mvc.perform(get(URL).header("Authorization", "Bearer " + TOKEN)).andExpect(status().isOk()).andExpect(
					jsonPath("$.data.source").value("ENVIRONMENT")).andExpect(
					jsonPath("$.data.slots[0]").value("env-a"));
			mvc.perform(get(URL + "/audit").header("Authorization", "Bearer " + TOKEN)).andExpect(status().isOk())
					.andExpect(jsonPath("$.data.events.length()").value(0));
			mvc.perform(get(URL + "/audit").param("beforeVersion", "2").header("Authorization", "Bearer " + TOKEN))
					.andExpect(status().isOk()).andExpect(jsonPath("$.data.events.length()").value(0));
		}
		finally
		{
			jdbc.update("DELETE FROM gate_inventory_config_audit WHERE tenant_id=?", other);
			jdbc.update("DELETE FROM gate_inventory_config WHERE tenant_id=?", other);
		}
	}

	/**
	 * 잘못된 형식의 입력으로 구성이나 감사를 생성하지 못하는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void invalidTypedInputsCannotCreateConfigurationOrAudit() throws Exception
	{
		for(String body : java.util.List.of("{\"expectedVersion\":0.5,\"slots\":[]}",
											"{\"expectedVersion\":\"0\",\"slots\":[]}",
											"{\"expectedVersion\":0,\"slots\":[1]}",
											"{\"expectedVersion\":0,\"slots\":null}",
											"{\"expectedVersion\":-1,\"slots\":[]}"))
		{
			mvc.perform(change(body)).andExpect(status().isBadRequest());
		}
		assertThat(configs.find(TENANT)).isEmpty();
		assertThat(configs.audit(TENANT)).isEmpty();
	}

	/**
	 * 동시 최초 구성 쓰기에서도 하나만 성공하는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void simultaneousFirstWritesAlsoHaveExactlyOneWinner() throws Exception
	{
		var executor = Executors.newFixedThreadPool(2);
		var start = new CountDownLatch(1);
		try
		{
			var one = executor.submit(() ->
									  {
										  start.await();
										  return mvc.perform(change("{\"expectedVersion\":0,\"slots\":[\"one\"]}"))
												  .andReturn().getResponse().getStatus();
									  });
			var two = executor.submit(() ->
									  {
										  start.await();
										  return mvc.perform(change("{\"expectedVersion\":0,\"slots\":[\"two\"]}"))
												  .andReturn().getResponse().getStatus();
									  });
			start.countDown();
			assertThat(java.util.List.of(one.get(10, TimeUnit.SECONDS),
										 two.get(10, TimeUnit.SECONDS))).containsExactlyInAnyOrder(200, 409);
			assertThat(configs.audit(TENANT)).hasSize(1);
		}
		finally
		{
			executor.shutdownNow();
		}
	}

	/**
	 * 감사 목록을 제한하고 잘림 여부를 표시하는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void auditListIsBoundedAndReportsTruncation() throws Exception
	{
		for(int version = 0; version < 21; version++)
		{
			assertThat(configs.save(TENANT, version, java.util.List.of("gate-a"), UUID.randomUUID())).isTrue();
		}
		mvc.perform(get(URL + "/audit").header("Authorization", "Bearer " + TOKEN)).andExpect(status().isOk())
				.andExpect(jsonPath("$.data.events.length()").value(20)).andExpect(
						jsonPath("$.data.truncated").value(true)).andExpect(jsonPath("$.data.events[0].version").value(21))
				.andExpect(jsonPath("$.data.events[19].version").value(2)).andExpect(
						jsonPath("$.data.nextBeforeVersion").value(2));
		mvc.perform(get(URL + "/audit").param("beforeVersion", "2").header("Authorization", "Bearer " + TOKEN))
				.andExpect(status().isOk()).andExpect(jsonPath("$.data.events.length()").value(1)).andExpect(
						jsonPath("$.data.events[0].version").value(1)).andExpect(jsonPath("$.data.truncated").value(false))
				.andExpect(jsonPath("$.data.nextBeforeVersion").doesNotExist());
	}

	/**
	 * 새 버전이 추가돼도 감사 커서가 안정적으로 동작하는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void auditCursorRemainsStableWhenANewVersionIsAdded() throws Exception
	{
		for(int version = 0; version < 43; version++)
		{
			assertThat(configs.save(TENANT, version, java.util.List.of("gate-a"), UUID.randomUUID())).isTrue();
		}
		mvc.perform(get(URL + "/audit").header("Authorization", "Bearer " + TOKEN)).andExpect(status().isOk())
				.andExpect(jsonPath("$.data.events[0].version").value(43)).andExpect(
						jsonPath("$.data.nextBeforeVersion").value(24));
		assertThat(configs.save(TENANT, 43, java.util.List.of("gate-b"), UUID.randomUUID())).isTrue();
		mvc.perform(get(URL + "/audit").param("beforeVersion", "24").header("Authorization", "Bearer " + TOKEN))
				.andExpect(status().isOk()).andExpect(jsonPath("$.data.events.length()").value(20)).andExpect(
						jsonPath("$.data.events[0].version").value(23)).andExpect(
						jsonPath("$.data.nextBeforeVersion").value(4));
		mvc.perform(get(URL + "/audit").param("beforeVersion", "4").header("Authorization", "Bearer " + TOKEN))
				.andExpect(status().isOk()).andExpect(jsonPath("$.data.events.length()").value(3)).andExpect(
						jsonPath("$.data.events[2].version").value(1)).andExpect(jsonPath("$.data.truncated").value(false));
		mvc.perform(get(URL + "/audit").header("Authorization", "Bearer " + TOKEN)).andExpect(status().isOk())
				.andExpect(jsonPath("$.data.events[0].version").value(44));
	}

	/**
	 * 감사 커서가 잘못된 입력과 인증되지 않은 요청을 거부하는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void auditCursorRejectsInvalidInputAndUnauthenticatedRequests() throws Exception
	{
		mvc.perform(get(URL + "/audit").param("beforeVersion", "2")).andExpect(status().isUnauthorized());
		for(String cursor : java.util.List.of("0", "-1", "01", "1.2", "abc", "9007199254740992",
											  "99999999999999999999"))
		{
			mvc.perform(get(URL + "/audit").param("beforeVersion", cursor).header("Authorization", "Bearer " + TOKEN))
					.andExpect(status().isBadRequest());
		}
	}

	/**
	 * 구성과 보고 비교에 같은 DB 스냅샷을 사용하는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void comparisonUsesTheSameSnapshotForConfigurationAndReports() throws Exception
	{
		assertThat(configs.save(TENANT, 0, java.util.List.of("gate-a"), UUID.randomUUID())).isTrue();
		var entered = new CountDownLatch(1);
		var release = new CountDownLatch(1);
		org.mockito.Mockito.doAnswer(call ->
									 {
										 entered.countDown();
										 if(!release.await(5, TimeUnit.SECONDS))
										 {
											 throw new IllegalStateException("timed out");
										 }
										 return call.callRealMethod();
									 }).when(inventory).compare(org.mockito.ArgumentMatchers.eq(TENANT),
																org.mockito.ArgumentMatchers.anyList());
		var executor = Executors.newSingleThreadExecutor();
		try
		{
			var pending = executor.submit(() ->
										  {
											  TenantContext.set(TENANT);
											  try
											  {
												  return comparison.compare();
											  }
											  finally
											  {
												  TenantContext.clear();
											  }
										  });
			assertThat(entered.await(5, TimeUnit.SECONDS)).isTrue();
			assertThat(configs.save(TENANT, 1, java.util.List.of("gate-b"), UUID.randomUUID())).isTrue();
			jdbc.update(
					"INSERT INTO gate_instance_report (tenant_id,instance_id,application_version,recovery_protocol,preserve_enabled,worker_configured,deployment_slot) VALUES (?,?,'test','blocked-recheck-v1',true,true,'gate-a')",
					TENANT, UUID.randomUUID());
			release.countDown();
			var result = pending.get(5, TimeUnit.SECONDS);
			assertThat(result.configVersion()).isEqualTo(1);
			assertThat(result.slots()).singleElement().satisfies(slot ->
																 {
																	 assertThat(slot.slot()).isEqualTo("gate-a");
																	 assertThat(slot.recentReports()).isZero();
																 });
		}
		finally
		{
			release.countDown();
			executor.shutdownNow();
		}
	}
}
