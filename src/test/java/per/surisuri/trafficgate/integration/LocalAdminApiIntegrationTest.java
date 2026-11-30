/*
 * @(#)LocalAdminApiIntegrationTest.java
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
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.http.MediaType;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.transaction.support.TransactionTemplate;
import per.surisuri.trafficgate.application.queue.AdminTargetService;
import per.surisuri.trafficgate.application.queue.AdmissionResult;
import per.surisuri.trafficgate.application.queue.ClaimResult;
import per.surisuri.trafficgate.application.queue.GateInventoryConfigService;
import per.surisuri.trafficgate.application.queue.QueueCoordinator;
import per.surisuri.trafficgate.application.queue.QueueStatus;
import per.surisuri.trafficgate.application.queue.QueueWorker;
import per.surisuri.trafficgate.application.queue.TargetAuthenticationException;
import per.surisuri.trafficgate.application.queue.TargetAuthenticationService;
import per.surisuri.trafficgate.application.queue.TenantRecoveryPolicyService;
import per.surisuri.trafficgate.common.tenant.TenantContext;
import per.surisuri.trafficgate.domain.queue.PresenceCredentialPort;
import per.surisuri.trafficgate.external.redis.QueueRedisKeys;
import per.surisuri.trafficgate.external.repository.AdminTargetRepository;
import per.surisuri.trafficgate.external.security.GateRouteSigner;
import per.surisuri.trafficgate.interfaces.controller.v1.contract.GateQueueApi;
import per.surisuri.trafficgate.interfaces.controller.v1.contract.LocalAdminRouteInspectionApi.InspectionRequest;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.HexFormat;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.put;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/**
 * 로컬 관리자 API의 인증, 대상 설정과 테넌트 경계를 검증한다.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-03
 */
@SpringBootTest(properties = {"springdoc.api-docs.enabled=true", "trafficgate.admin.enabled=true", "trafficgate.public.origin=http://127.0.0.1:7777", "trafficgate.public.allow-local-destination=true", "trafficgate.public.route-key-id=test-key", "trafficgate.security.presence-signing-key=AQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQE=", "trafficgate.public.route-signing-key=AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA="})
@AutoConfigureMockMvc
@EnabledIfEnvironmentVariable(named = "TRAFFICGATE_INTEGRATION_TESTS", matches = "true")
class LocalAdminApiIntegrationTest
{
	/**
	 * 시험에서 사용하는 가상의 테넌트 식별자.
	 */
	private static final String TENANT = "admin-test-" + UUID.randomUUID();
	/**
	 * 시험에 사용하는 가상의 토큰.
	 */
	private static final String TOKEN = "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
	/**
	 * 시험 요청에 사용할 origin.
	 */
	private static final String ORIGIN = "http://127.0.0.1:7777";

	/**
	 * 로컬 관리자 인증과 origin 설정을 시험 컨텍스트에 등록한다.
	 *
	 * @param registry 동적 속성 등록기
	 */
	@DynamicPropertySource
	static void properties(DynamicPropertyRegistry registry)
	{
		registry.add("trafficgate.admin.tenant", () -> TENANT);
		registry.add("trafficgate.admin.token-hash", () -> digest(TOKEN));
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
	 * 시험 요청과 응답의 JSON 처리기.
	 */
	@Autowired
	ObjectMapper json;
	/**
	 * 대기열 대상 처리 작업자.
	 */
	@Autowired
	QueueWorker worker;
	/**
	 * 대기열 등록·조회·승격 조정자.
	 */
	@Autowired
	QueueCoordinator coordinator;
	/**
	 * 대상 서버 자격 인증 서비스.
	 */
	@Autowired
	TargetAuthenticationService targetAuthentication;
	/**
	 * 관리 대상과 서비스 키 처리 서비스.
	 */
	@Autowired
	AdminTargetService adminTargets;
	/**
	 * 공개 경로 토큰 서명 및 검증기.
	 */
	@Autowired
	GateRouteSigner signer;
	/**
	 * 시험에 사용할 관리자 대상 저장소.
	 */
	@MockitoSpyBean
	AdminTargetRepository adminRepository;
	/**
	 * 시험의 DB 트랜잭션 실행기.
	 */
	@Autowired
	TransactionTemplate transactions;
	/**
	 * 시험 대상 식별자.
	 */
	String target;

	/**
	 * 각 시험에서 사용할 대상 식별자를 준비한다.
	 */
	@BeforeEach
	void setup()
	{
		target = "target-" + UUID.randomUUID();
	}

	/**
	 * 관리자 인증과 로컬 접속을 통과한 경우에만 OpenAPI 문서를 제공한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void generatedContractRequiresLocalAdministrator() throws Exception
	{
		mvc.perform(get("/api/v1/admin/openapi")).andExpect(status().isUnauthorized());
		mvc.perform(get("/api/v1/admin/openapi").header("Authorization", "Bearer "
				+ TOKEN).header("X-Forwarded-For", "203.0.113.7")).andExpect(status().isForbidden());
		var response = mvc.perform(get("/api/v1/admin/openapi").header("Authorization", "Bearer "
				+ TOKEN)).andExpect(status().isOk()).andReturn();
		var document = json.readTree(response.getResponse().getContentAsString());
		assertThat(document.path("openapi").asText()).startsWith("3.");
		assertThat(document.path("paths").has("/api/v1/admin/targets")).isTrue();
		var registration = document.path("paths").path("/api/v1/gates/{routeToken}/entries").path("post");
		assertThat(registration.path("summary").asText()).isEqualTo("대기열 등록");
		assertThat(registration.path("responses").path("409").path("content").path("application/json").path("example").path("details").asText()).isEqualTo("QUEUE_FULL");
		assertThat(registration.path("responses").path("200").path("content").path("application/json").path("schema").isObject()).isTrue();
		assertThat(registration.path("parameters").toString()).contains("routeToken", "X-XSRF-TOKEN");
		var exchange = document.path("paths").path("/api/v1/gates/{routeToken}/target/codes/exchange").path("post");
		assertThat(exchange.path("summary").asText()).isEqualTo("입장 코드 교환");
		assertThat(exchange.path("parameters").toString()).contains("routeToken", "X-TrafficGate-Service", "X-TrafficGate-Key-Id", "Idempotency-Key");
		assertThat(exchange.path("requestBody").path("content").path("application/json").path("examples").size()).isEqualTo(2);
		assertThat(exchange.path("responses").path("200").path("content").path("application/json").path("schema").isObject()).isTrue();
		assertThat(document.path("components").path("securitySchemes").has("targetServiceBearer")).isTrue();
		assertThat(exchange.path("security").toString()).contains("targetServiceBearer");
		assertThat(document.path("components").path("securitySchemes").has("localAdminBearer")).isTrue();
		var adminTargets = document.path("paths").path("/api/v1/admin/targets").path("get");
		assertThat(adminTargets.path("security").toString()).contains("localAdminBearer");
		assertThat(adminTargets.path("summary").asText()).isEqualTo("대상 목록 조회");
		assertThat(adminTargets.path("responses").path("200").path("content").path("application/json").path("schema").isObject()).isTrue();
		assertThat(adminTargets.path("responses").path("200").path("content").path("application/json").path("example").path("data").isArray()).isTrue();
		var adminConfig = document.path("paths").path("/api/v1/admin/gate-inventory/config").path("put");
		assertThat(adminConfig.path("summary").asText()).isEqualTo("예상 Gate 구성 저장");
		assertThat(adminConfig.path("parameters").toString()).contains("Origin");
		assertThat(registration.path("security").isMissingNode() || registration.path("security").isEmpty()).isTrue();
		int operations = 0;
		for(var path : document.path("paths").properties())
		{
			if(!path.getKey().startsWith("/api/v1/"))
			{
				continue;
			}
			for(String verb : List.of("get", "post", "put", "delete", "patch"))
			{
				var operation = path.getValue().path(verb);
				if(operation.isMissingNode())
				{
					continue;
				}
				operations++;
				String label = verb + " " + path.getKey();
				assertThat(operation.path("summary").asText()).as(label).isNotBlank();
				assertThat(operation.path("description").asText()).as(label).isNotBlank();
				assertThat(operation.path("tags").size()).as(label + " tag").isGreaterThan(0);
				var success = operation.path("responses").path("200").path("content").path("application/json");
				assertThat(success.path("schema").isObject()).as(label + " success schema").isTrue();
				assertThat(success.path("example").path("success").asBoolean()).as(label + " success example").isTrue();
				boolean failureExample = operation.path("responses").properties().stream().filter(responseEntry -> responseEntry.getKey().startsWith("4")).map(responseEntry -> responseEntry.getValue().path("content").path("application/json").path("example")).anyMatch(example ->
						                                                                                                                                                                                                                                                            example.has("success")
								                                                                                                                                                                                                                                                            && !example.path("success").asBoolean(true));
				assertThat(failureExample).as(label + " failure example").isTrue();
				if(path.getKey().startsWith("/api/v1/admin/"))
				{
					assertThat(operation.path("security").toString()).as(label).contains("localAdminBearer");
					assertThat(operation.path("responses").path("401").path("content").path("application/json").path("example").path("success").asBoolean(true)).as(
							label + " failure example").isFalse();
				}
				if(operation.has("requestBody"))
				{
					assertThat(operation.path("requestBody").path("required").asBoolean()).as(
							label + " request body required").isTrue();
					assertThat(operation.path("requestBody").path("content").path("application/json").path("examples").size()).as(
							label + " request examples").isGreaterThanOrEqualTo(2);
				}
				for(var parameter : operation.path("parameters"))
				{
					assertThat(parameter.path("description").asText()).as(
							label + " parameter description").isNotBlank();
					assertThat(parameter.has("required")).as(label + " parameter required flag").isTrue();
					assertThat(parameter.has("example") || parameter.path("schema").has("example")).as(
							label + " parameter example").isTrue();
				}
			}
		}
		assertThat(operations).isEqualTo(31);
		assertExampleDataMatchesType(document.path("paths").path("/api/v1/gates/{routeToken}/visitor").path("get"), GateQueueApi.VisitorReady.class);
		assertExampleDataMatchesType(registration, GateQueueApi.Registration.class);
		assertExampleDataMatchesType(document.path("paths").path("/api/v1/gates/{routeToken}/entries/me").path("get"), QueueStatus.class);
		assertExampleDataMatchesType(document.path("paths").path("/api/v1/gates/{routeToken}/admissions/{admissionId}/claim").path("post"), ClaimResult.class);
		assertExampleDataMatchesType(exchange, AdmissionResult.class);
		assertExampleDataMatchesType(document.path("paths").path("/api/v1/gates/{routeToken}/target/admissions/{admissionId}/verify").path("post"), AdmissionResult.class);
		assertExampleDataMatchesType(document.path("paths").path("/api/v1/gates/{routeToken}/target/admissions/{admissionId}/presence-credential").path("post"), PresenceCredentialPort.Issued.class);
		assertExampleDataMatchesType(adminConfig, GateInventoryConfigService.View.class);
		assertExampleDataMatchesType(document.path("paths").path("/api/v1/admin/recovery-policy").path("post"), TenantRecoveryPolicyService.View.class);
		assertExampleDataMatchesType(document.path("paths").path("/api/v1/admin/targets").path("post"), AdminTargetService.Created.class);
		assertThat(document.toString()).doesNotContain(TOKEN);
	}

	/**
	 * 성공 예시의 데이터가 실제 반환 레코드에 대응하는지 확인한다.
	 *
	 * @param operation 문서화된 API 작업
	 * @param type      실제 반환 데이터 형식
	 * @param <T>       반환 데이터 형식
	 */
	private <T> void assertExampleDataMatchesType(JsonNode operation, Class<T> type)
	{
		var data = operation.path("responses").path("200").path("content").path("application/json").path("example").path("data");
		var converted = json.treeToValue(data, type);
		assertThat(json.readTree(json.writeValueAsString(converted))).isEqualTo(data);
	}

	/**
	 * 경로 확인 요청의 문자열 표현에 토큰이 노출되지 않는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void routeInspectionRequestDoesNotExposeTokenInStringRepresentation() throws Exception
	{
		String routeToken = "test-route-token";
		InspectionRequest request = new InspectionRequest(UUID.randomUUID(), routeToken);
		assertThat(request.toString()).contains("<redacted>").doesNotContain(routeToken);
		assertThat(json.readTree(json.writeValueAsString(request)).path("routeToken").asText()).isEqualTo(routeToken);
	}

	/**
	 * 다른 테넌트·대상 및 만료되거나 비활성인 경로 확인을 거부하는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void routeInspectionRejectsOtherTenantTargetExpiredAndInactiveRoutes() throws Exception
	{
		String foreignTenant = "route-inspection-" + UUID.randomUUID();
		UUID route = UUID.randomUUID(), foreignRoute = UUID.randomUUID();
		String endpoint = "/api/v1/admin/targets/" + target + "/route-inspection";
		try
		{
			jdbc.update("INSERT INTO target_guard (tenant_id,target_id,capacity) VALUES (?,?,10),(?,?,10)", TENANT, target, foreignTenant, target);
			jdbc.update("INSERT INTO public_gate_route (tenant_id,target_id,route_id,landing_url) VALUES (?,?,?,'http://127.0.0.1:8787/landing'),(?,?,?,'http://127.0.0.1:8787/landing')", TENANT, target, route, foreignTenant, target, foreignRoute);
			String valid = signer.issue(TENANT, target, route, java.time.Instant.now().plusSeconds(600));
			String request = json.writeValueAsString(java.util.Map.of("routeId", route, "routeToken", valid));
			mvc.perform(post(endpoint).header("Origin", ORIGIN).contentType(MediaType.APPLICATION_JSON).content(request)).andExpect(status().isUnauthorized());
			mvc.perform(post(endpoint).header("Authorization", "Bearer "
					+ TOKEN).header("Origin", "http://attacker.test").contentType(MediaType.APPLICATION_JSON).content(request)).andExpect(status().isForbidden());
			var accepted = mvc.perform(post(endpoint).header("Authorization", "Bearer "
					+ TOKEN).header("Origin", ORIGIN).contentType(MediaType.APPLICATION_JSON).content(request)).andExpect(status().isOk()).andReturn();
			assertThat(json.readTree(accepted.getResponse().getContentAsString()).path("data").path("matches").asBoolean()).isTrue();
			assertThat(accepted.getResponse().getContentAsString()).doesNotContain(valid);
			for(String invalid : List.of(signer.issue(foreignTenant, target, foreignRoute, java.time.Instant.now().plusSeconds(600)), signer.issue(TENANT, "other-target", route, java.time.Instant.now().plusSeconds(600)), signer.issue(TENANT, target, UUID.randomUUID(), java.time.Instant.now().plusSeconds(600)), signer.issue(TENANT, target, route, java.time.Instant.now().minusSeconds(1)),
			                             valid.substring(0, valid.length() - 8) + "AAAAAAAA"))
			{
				String body = json.writeValueAsString(java.util.Map.of("routeId", route, "routeToken", invalid));
				mvc.perform(post(endpoint).header("Authorization", "Bearer "
						+ TOKEN).header("Origin", ORIGIN).contentType(MediaType.APPLICATION_JSON).content(body)).andExpect(status().isNotFound());
			}
			jdbc.update("UPDATE public_gate_route SET active=false WHERE tenant_id=? AND target_id=? AND route_id=?", TENANT, target, route);
			mvc.perform(post(endpoint).header("Authorization", "Bearer "
					+ TOKEN).header("Origin", ORIGIN).contentType(MediaType.APPLICATION_JSON).content(request)).andExpect(status().isNotFound());
			mvc.perform(post(endpoint).header("Authorization", "Bearer "
					+ TOKEN).header("Origin", ORIGIN).contentType(MediaType.APPLICATION_JSON).content("{\"routeToken\":\"bad token\"}")).andExpect(status().isBadRequest());
		}
		finally
		{
			jdbc.update("DELETE FROM public_gate_route WHERE tenant_id=? AND target_id=?", foreignTenant, target);
			jdbc.update("DELETE FROM target_guard WHERE tenant_id=? AND target_id=?", foreignTenant, target);
		}
	}

	/**
	 * 입장 기한 기준이 새 등록을 제외하고 세대가 바뀌면 거부되는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void sessionDeadlineBaselineExcludesNewRegistrationsAndRejectsChangedEpoch() throws Exception
	{
		UUID route = UUID.randomUUID();
		String endpoint = "/api/v1/admin/targets/" + target + "/session-deadlines";
		jdbc.update("INSERT INTO target_guard (tenant_id,target_id,capacity,epoch,next_queue_sequence) VALUES (?,?,10,2,1)", TENANT, target);
		jdbc.update("UPDATE target_guard SET health_valid_until=clock_timestamp()+interval '2 minutes',clock_checked_at=clock_timestamp() WHERE tenant_id=? AND target_id=?", TENANT, target);
		jdbc.update("INSERT INTO public_gate_route (tenant_id,target_id,route_id,landing_url) VALUES (?,?,?,'http://127.0.0.1:8787/landing')", TENANT, target, route);
		jdbc.update("INSERT INTO queue_entry (id,tenant_id,target_id,visitor_id,status,queue_sequence,epoch,active_until) VALUES (?,?,?,'before','ACTIVE',1,2,clock_timestamp()+interval '10 minutes')", UUID.randomUUID(), TENANT, target);
		var initial = mvc.perform(get(endpoint).header("Authorization",
		                                               "Bearer " + TOKEN)).andExpect(status().isOk()).andReturn();
		var baseline = json.readTree(initial.getResponse().getContentAsString()).path("data");
		assertThat(baseline.path("currentEpoch").asLong()).isEqualTo(2);
		assertThat(baseline.path("currentSequence").asLong()).isEqualTo(1);
		assertThat(baseline.path("baselineReady").asBoolean()).isTrue();
		jdbc.update("UPDATE target_guard SET next_queue_sequence=2 WHERE tenant_id=? AND target_id=?", TENANT, target);
		jdbc.update("INSERT INTO queue_entry (id,tenant_id,target_id,visitor_id,status,queue_sequence,epoch,active_until) VALUES (?,?,?,'after','ACTIVE',2,2,clock_timestamp()+interval '1 day')", UUID.randomUUID(), TENANT, target);
		var filtered = mvc.perform(get(endpoint).param("routeId", route.toString()).param("baselineEpoch", "2").param("baselineSequence", "1").header("Authorization",
		                                                                                                                                              "Bearer "
				                                                                                                                                              + TOKEN)).andExpect(status().isOk()).andReturn();
		var data = json.readTree(filtered.getResponse().getContentAsString()).path("data");
		assertThat(data.path("activeCount").asLong()).isEqualTo(1);
		assertThat(data.path("currentSequence").asLong()).isEqualTo(2);
		assertThat(java.time.Instant.parse(data.path("latestActiveUntil").asText())).isBefore(java.time.Instant.now().plusSeconds(700));
		jdbc.update("UPDATE queue_entry SET status='RELEASED' WHERE tenant_id=? AND target_id=? AND visitor_id='before'", TENANT, target);
		var empty = mvc.perform(get(endpoint).param("routeId", route.toString()).param("baselineEpoch", "2").param("baselineSequence", "1").header("Authorization",
		                                                                                                                                           "Bearer "
				                                                                                                                                           + TOKEN)).andExpect(status().isOk()).andReturn();
		assertThat(json.readTree(empty.getResponse().getContentAsString()).path("data").path("activeCount").asLong()).isZero();
		mvc.perform(get(endpoint).param("baselineEpoch", "2").header("Authorization", "Bearer "
				+ TOKEN)).andExpect(status().isBadRequest());
		mvc.perform(get(endpoint).param("routeId", route.toString()).param("baselineEpoch", "2").param("baselineSequence", "-1").header("Authorization",
		                                                                                                                                "Bearer "
				                                                                                                                                + TOKEN)).andExpect(status().isBadRequest());
		mvc.perform(get(endpoint).param("routeId", UUID.randomUUID().toString()).param("baselineEpoch", "2").param("baselineSequence", "1").header("Authorization",
		                                                                                                                                           "Bearer "
				                                                                                                                                           + TOKEN)).andExpect(status().isNotFound());
		mvc.perform(get(endpoint).param("routeId", route.toString()).param("baselineEpoch", "2").param("baselineSequence", "3").header("Authorization",
		                                                                                                                               "Bearer "
				                                                                                                                               + TOKEN)).andExpect(status().isConflict());
		jdbc.update("UPDATE target_guard SET health_valid_until=NULL WHERE tenant_id=? AND target_id=?", TENANT, target);
		mvc.perform(get(endpoint).param("routeId", route.toString()).param("baselineEpoch", "2").param("baselineSequence", "1").header("Authorization",
		                                                                                                                               "Bearer "
				                                                                                                                               + TOKEN)).andExpect(status().isConflict());
		jdbc.update("UPDATE target_guard SET health_valid_until=clock_timestamp()+interval '2 minutes',clock_checked_at=clock_timestamp() WHERE tenant_id=? AND target_id=?", TENANT, target);
		jdbc.update("UPDATE target_guard SET next_queue_sequence=1 WHERE tenant_id=? AND target_id=?", TENANT, target);
		mvc.perform(get(endpoint).param("routeId", route.toString()).param("baselineEpoch", "2").param("baselineSequence", "1").header("Authorization",
		                                                                                                                               "Bearer "
				                                                                                                                               + TOKEN)).andExpect(status().isConflict());
		jdbc.update("UPDATE target_guard SET next_queue_sequence=2 WHERE tenant_id=? AND target_id=?", TENANT, target);
		jdbc.update("UPDATE target_guard SET epoch=3,next_queue_sequence=0 WHERE tenant_id=? AND target_id=?", TENANT, target);
		mvc.perform(get(endpoint).param("routeId", route.toString()).param("baselineEpoch", "2").param("baselineSequence", "1").header("Authorization",
		                                                                                                                               "Bearer "
				                                                                                                                               + TOKEN)).andExpect(status().isConflict());
	}

	/**
	 * 기준 시점에 대기하다 나중에 입장한 방문자가 기한 집계에 포함되는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void baselineIncludesVisitorsWhoWereWaitingAtCaptureAndEnterLater() throws Exception
	{
		UUID route = UUID.randomUUID();
		String endpoint = "/api/v1/admin/targets/" + target + "/session-deadlines";
		jdbc.update(
				"INSERT INTO target_guard (tenant_id,target_id,capacity,epoch,next_queue_sequence,health_valid_until,clock_checked_at) "
						+ "VALUES (?,?,10,1,1,clock_timestamp()+interval '2 minutes',clock_timestamp())", TENANT, target);
		jdbc.update("INSERT INTO public_gate_route (tenant_id,target_id,route_id,landing_url) VALUES (?,?,?,'http://127.0.0.1:8787/landing')", TENANT, target, route);
		jdbc.update("INSERT INTO queue_entry (id,tenant_id,target_id,visitor_id,status,queue_sequence,epoch) VALUES (?,?,?,'old-waiter','WAITING',1,1)", UUID.randomUUID(), TENANT, target);
		var before = mvc.perform(get(endpoint).header("Authorization",
		                                              "Bearer " + TOKEN)).andExpect(status().isOk()).andReturn();
		assertThat(json.readTree(before.getResponse().getContentAsString()).path("data").path("currentSequence").asLong()).isEqualTo(1);
		jdbc.update("UPDATE target_guard SET next_queue_sequence=2 WHERE tenant_id=? AND target_id=?", TENANT, target);
		jdbc.update(
				"INSERT INTO queue_entry (id,tenant_id,target_id,visitor_id,status,queue_sequence,epoch,active_until) VALUES "
						+ "(?,?,?,'new-visitor','ACTIVE',2,1,clock_timestamp()+interval '1 day')", UUID.randomUUID(), TENANT, target);
		jdbc.update("UPDATE queue_entry SET status='ACTIVE',active_until=clock_timestamp()+interval '10 minutes' WHERE tenant_id=? AND target_id=? AND visitor_id='old-waiter'", TENANT, target);
		var filtered = mvc.perform(get(endpoint).param("routeId", route.toString()).param("baselineEpoch", "1").param("baselineSequence", "1").header("Authorization",
		                                                                                                                                              "Bearer "
				                                                                                                                                              + TOKEN)).andExpect(status().isOk()).andReturn();
		var result = json.readTree(filtered.getResponse().getContentAsString()).path("data");
		assertThat(result.path("activeCount").asLong()).isEqualTo(1);
		assertThat(java.time.Instant.parse(result.path("latestActiveUntil").asText())).isBefore(java.time.Instant.now().plusSeconds(700));
	}

	/**
	 * 입장 기한 조회가 테넌트·대상·현재 세대에 한정되는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void sessionDeadlinesAreBoundedToTenantTargetAndCurrentEpoch() throws Exception
	{
		String foreignTenant = "deadline-foreign-" + UUID.randomUUID();
		String otherTarget = "deadline-other-" + UUID.randomUUID();
		String endpoint = "/api/v1/admin/targets/" + target + "/session-deadlines";
		UUID route = UUID.randomUUID();
		try
		{
			jdbc.update("INSERT INTO target_guard (tenant_id,target_id,capacity,epoch) VALUES (?,?,10,2),(?,?,10,1),(?,?,10,1)", TENANT, target, foreignTenant, target, TENANT, otherTarget);
			jdbc.update("INSERT INTO public_gate_route (tenant_id,target_id,route_id,landing_url) VALUES (?,?,?,'http://127.0.0.1:8787/landing'),(?,?,?,'http://127.0.0.1:8787/landing'),(?,?,?,'http://127.0.0.1:8787/landing')", TENANT, target, route, foreignTenant, target, UUID.randomUUID(), TENANT, otherTarget, UUID.randomUUID());
			jdbc.update(
					"INSERT INTO queue_entry (id,tenant_id,target_id,visitor_id,status,queue_sequence,epoch,active_until) VALUES "
							+ "(?,?,?,'one','ACTIVE',1,2,clock_timestamp()+interval '5 minutes'),(?,?,?,'two','ACTIVE',2,2,clock_timestamp()+interval '10 minutes'),"
							+ "(?,?,?,'missing','ACTIVE',3,2,NULL),(?,?,?,'old','ACTIVE',1,1,clock_timestamp()+interval '1 day'),"
							+ "(?,?,?,'other','ACTIVE',1,1,clock_timestamp()+interval '2 days'),(?,?,?,'other-target','ACTIVE',1,1,clock_timestamp()+interval '3 days')", UUID.randomUUID(), TENANT, target, UUID.randomUUID(), TENANT, target, UUID.randomUUID(), TENANT, target, UUID.randomUUID(), TENANT, target, UUID.randomUUID(), foreignTenant, target, UUID.randomUUID(), TENANT, otherTarget);
			mvc.perform(get(endpoint)).andExpect(status().isUnauthorized());
			mvc.perform(get("/api/v1/admin/targets/nonexistent/session-deadlines").header("Authorization", "Bearer "
					+ TOKEN)).andExpect(status().isNotFound());
			var response = mvc.perform(get(endpoint).header("Authorization",
			                                                "Bearer " + TOKEN)).andExpect(status().isOk()).andReturn();
			var result = json.readTree(response.getResponse().getContentAsString()).path("data");
			assertThat(result.path("targetId").asText()).isEqualTo(target);
			assertThat(result.path("activeCount").asLong()).isEqualTo(3);
			assertThat(result.path("missingDeadlineCount").asLong()).isEqualTo(1);
			assertThat(java.time.Instant.parse(result.path("observedAt").asText())).isBefore(java.time.Instant.now().plusSeconds(5));
			assertThat(java.time.Instant.parse(result.path("latestActiveUntil").asText())).isBefore(java.time.Instant.now().plusSeconds(700));
			jdbc.update("UPDATE queue_entry SET status='RELEASED' WHERE tenant_id=? AND target_id=? AND epoch=2 AND active_until IS NOT NULL", TENANT, target);
			var missing = mvc.perform(get(endpoint).header("Authorization",
			                                               "Bearer " + TOKEN)).andExpect(status().isOk()).andReturn();
			var missingResult = json.readTree(missing.getResponse().getContentAsString()).path("data");
			assertThat(missingResult.path("activeCount").asLong()).isEqualTo(1);
			assertThat(missingResult.path("missingDeadlineCount").asLong()).isEqualTo(1);
			assertThat(missingResult.path("latestActiveUntil").isNull()).isTrue();
			jdbc.update("UPDATE queue_entry SET status='RELEASED' WHERE tenant_id=? AND target_id=? AND epoch=2", TENANT, target);
			var empty = mvc.perform(get(endpoint).header("Authorization",
			                                             "Bearer " + TOKEN)).andExpect(status().isOk()).andReturn();
			var emptyResult = json.readTree(empty.getResponse().getContentAsString()).path("data");
			assertThat(emptyResult.path("activeCount").asLong()).isZero();
			assertThat(emptyResult.path("latestActiveUntil").isNull()).isTrue();
			jdbc.update("UPDATE public_gate_route SET active=false WHERE tenant_id=? AND target_id=? AND route_id=?", TENANT, target, route);
			mvc.perform(get(endpoint).header("Authorization", "Bearer " + TOKEN)).andExpect(status().isNotFound());
		}
		finally
		{
			jdbc.update("DELETE FROM queue_entry WHERE tenant_id=? AND target_id=?", TENANT, otherTarget);
			jdbc.update("DELETE FROM public_gate_route WHERE tenant_id=? AND target_id=?", TENANT, otherTarget);
			jdbc.update("DELETE FROM target_guard WHERE tenant_id=? AND target_id=?", TENANT, otherTarget);
			jdbc.update("DELETE FROM queue_entry WHERE tenant_id=? AND target_id=?", foreignTenant, target);
			jdbc.update("DELETE FROM public_gate_route WHERE tenant_id=? AND target_id=?", foreignTenant, target);
			jdbc.update("DELETE FROM target_guard WHERE tenant_id=? AND target_id=?", foreignTenant, target);
		}
	}

	/**
	 * 만료된 경로 갱신이 대기열과 다른 테넌트에 영향을 주지 않는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void renewsExpiredRouteWithoutChangingQueueOrAnotherTenant() throws Exception
	{
		String foreignTenant = "renew-foreign-" + UUID.randomUUID();
		UUID route = UUID.randomUUID(), foreignRoute = UUID.randomUUID();
		UUID entry = UUID.randomUUID();
		String oldToken = signer.issue(TENANT, target, route, java.time.Instant.now().plusSeconds(600));
		String request = json.writeValueAsString(java.util.Map.of("routeId", route));
		try
		{
			jdbc.update("INSERT INTO target_guard (tenant_id,target_id,capacity) VALUES (?,?,10),(?,?,2)", TENANT, target, foreignTenant, target);
			jdbc.update("INSERT INTO public_gate_route (tenant_id,target_id,route_id,landing_url,expires_at) VALUES (?,?,?,'http://127.0.0.1:8787/landing',clock_timestamp()-interval '1 day'),(?,?,?,'http://127.0.0.1:8787/landing',clock_timestamp()-interval '1 day')", TENANT, target, route, foreignTenant, target, foreignRoute);
			jdbc.update("INSERT INTO queue_entry (id,tenant_id,target_id,visitor_id,status,queue_sequence,epoch) VALUES (?,?,?,'visitor','WAITING',1,1)", entry, TENANT, target);
			mvc.perform(post("/api/v1/admin/targets/" + target
					                 + "/routes/renew").header("Origin", ORIGIN).contentType(MediaType.APPLICATION_JSON).content(request)).andExpect(status().isUnauthorized());
			mvc.perform(post("/api/v1/admin/targets/" + target + "/routes/renew").header("Authorization", "Bearer "
					+ TOKEN).header("Origin", "http://attacker.test").contentType(MediaType.APPLICATION_JSON).content(request)).andExpect(status().isForbidden());
			String foreignRequest = json.writeValueAsString(java.util.Map.of("routeId", foreignRoute));
			mvc.perform(post("/api/v1/admin/targets/" + target + "/routes/renew").header("Authorization", "Bearer "
					+ TOKEN).header("Origin", ORIGIN).contentType(MediaType.APPLICATION_JSON).content(foreignRequest)).andExpect(status().isNotFound());
			var result = mvc.perform(post("/api/v1/admin/targets/" + target + "/routes/renew").header("Authorization",
			                                                                                          "Bearer "
					                                                                                          + TOKEN).header("Origin", ORIGIN).contentType(MediaType.APPLICATION_JSON).content(request)).andExpect(status().isOk()).andReturn();
			var renewed = json.readTree(result.getResponse().getContentAsString()).path("data");
			assertThat(renewed.path("extended").asBoolean()).isTrue();
			assertThat(renewed.path("target").path("routeId").asText()).isEqualTo(route.toString());
			var expiry = java.time.Instant.parse(renewed.path("target").path("expiresAt").asText());
			assertThat(expiry).isAfter(java.time.Instant.now().plus(java.time.Duration.ofDays(364)));
			String waitingUrl = renewed.path("target").path("waitingUrl").asText();
			assertThat(waitingUrl).isEqualTo(ORIGIN + "/" + target);
			assertThat(mvc.perform(get("/"
					                           + target)).andExpect(status().isOk()).andReturn().getResponse().getForwardedUrl()).isEqualTo("/waiting/index.html");
			String token = json.readTree(mvc.perform(get("/api/v1/public-routes/"
					                                             + target)).andExpect(status().isOk()).andReturn().getResponse().getContentAsString()).path("data").asText();
			assertThat(signer.verify(token).routeId()).isEqualTo(route);
			assertThat(signer.verify(oldToken).routeId()).isEqualTo(route);
			assertThat(jdbc.queryForObject("SELECT count(*) FROM queue_entry WHERE tenant_id=? AND target_id=? AND id=? AND status='WAITING'", Integer.class, TENANT, target, entry)).isEqualTo(1);
			assertThat(jdbc.queryForObject("SELECT capacity FROM target_guard WHERE tenant_id=? AND target_id=?", Integer.class, TENANT, target)).isEqualTo(10);
			assertThat(jdbc.queryForObject("SELECT expires_at<clock_timestamp() FROM public_gate_route WHERE tenant_id=? AND target_id=? AND route_id=?", Boolean.class, foreignTenant, target, foreignRoute)).isTrue();
			assertThat(jdbc.queryForObject("SELECT count(*) FROM admin_config_audit WHERE tenant_id=? AND target_id=? AND action='ROUTE_RENEW' AND route_id=?", Integer.class, TENANT, target, route)).isEqualTo(1);
			assertThat(jdbc.queryForObject("SELECT route_old_expires_at < route_new_expires_at FROM admin_config_audit WHERE tenant_id=? AND target_id=? AND action='ROUTE_RENEW' AND route_id=?", Boolean.class, TENANT, target, route)).isTrue();
			var again = mvc.perform(post("/api/v1/admin/targets/" + target + "/routes/renew").header("Authorization",
			                                                                                         "Bearer "
					                                                                                         + TOKEN).header("Origin", ORIGIN).contentType(MediaType.APPLICATION_JSON).content(request)).andExpect(status().isOk()).andReturn();
			assertThat(json.readTree(again.getResponse().getContentAsString()).path("data").path("extended").asBoolean()).isFalse();
			assertThat(jdbc.queryForObject("SELECT count(*) FROM admin_config_audit WHERE tenant_id=? AND target_id=? AND action='ROUTE_RENEW'", Integer.class, TENANT, target)).isEqualTo(1);
			jdbc.update("UPDATE public_gate_route SET expires_at=clock_timestamp()+interval '3 years' WHERE tenant_id=? AND target_id=? AND route_id=?", TENANT, target, route);
			var laterExpiry = jdbc.queryForObject("SELECT expires_at FROM public_gate_route WHERE tenant_id=? AND target_id=? AND route_id=?", java.sql.Timestamp.class, TENANT, target, route).toInstant();
			var notShortened = mvc.perform(post(
					"/api/v1/admin/targets/" + target + "/routes/renew").header("Authorization", "Bearer "
					+ TOKEN).header("Origin", ORIGIN).contentType(MediaType.APPLICATION_JSON).content(request)).andExpect(status().isOk()).andReturn();
			var unchanged = json.readTree(notShortened.getResponse().getContentAsString()).path("data");
			assertThat(unchanged.path("extended").asBoolean()).isFalse();
			assertThat(java.time.Instant.parse(unchanged.path("target").path("expiresAt").asText())).isEqualTo(laterExpiry);
			assertThat(jdbc.queryForObject("SELECT count(*) FROM admin_config_audit WHERE tenant_id=? AND target_id=? AND action='ROUTE_RENEW'", Integer.class, TENANT, target)).isEqualTo(1);
			mvc.perform(post("/api/v1/admin/targets/" + target + "/routes/renew").header("Authorization", "Bearer "
					+ TOKEN).header("Origin", ORIGIN).contentType(MediaType.APPLICATION_JSON).content("{}")).andExpect(status().isBadRequest());
			mvc.perform(post("/api/v1/admin/targets/" + target + "/routes/renew").header("Authorization", "Bearer "
					+ TOKEN).header("Origin", ORIGIN).contentType(MediaType.APPLICATION_JSON).content("{\"routeId\":\"invalid\"}")).andExpect(status().isBadRequest());
			jdbc.update("UPDATE public_gate_route SET landing_url=NULL WHERE tenant_id=? AND target_id=? AND route_id=?", TENANT, target, route);
			mvc.perform(post("/api/v1/admin/targets/" + target + "/routes/renew").header("Authorization", "Bearer "
					+ TOKEN).header("Origin", ORIGIN).contentType(MediaType.APPLICATION_JSON).content(request)).andExpect(status().isConflict());
			jdbc.update("UPDATE public_gate_route SET active=false WHERE tenant_id=? AND target_id=? AND route_id=?", TENANT, target, route);
			mvc.perform(post("/api/v1/admin/targets/" + target + "/routes/renew").header("Authorization", "Bearer "
					+ TOKEN).header("Origin", ORIGIN).contentType(MediaType.APPLICATION_JSON).content(request)).andExpect(status().isNotFound());
		}
		finally
		{
			jdbc.update("DELETE FROM public_gate_route WHERE tenant_id=? AND target_id=?", foreignTenant, target);
			jdbc.update("DELETE FROM target_guard WHERE tenant_id=? AND target_id=?", foreignTenant, target);
		}
	}

	/**
	 * 동시 경로 갱신에서 기한이 한 번만 연장되는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void concurrentRouteRenewalsExtendOnlyOnce() throws Exception
	{
		UUID route = UUID.randomUUID();
		jdbc.update("INSERT INTO target_guard (tenant_id,target_id,capacity) VALUES (?,?,10)", TENANT, target);
		jdbc.update("INSERT INTO public_gate_route (tenant_id,target_id,route_id,landing_url,expires_at) VALUES (?,?,?,'http://127.0.0.1:8787/landing',clock_timestamp()-interval '1 day')", TENANT, target, route);
		var pool = Executors.newFixedThreadPool(2);
		var start = new CountDownLatch(1);
		try
		{
			var requests = new java.util.ArrayList<java.util.concurrent.Future<AdminTargetService.RouteRenewal>>();
			for(int i = 0; i < 2; i++)
			{
				requests.add(pool.submit(() ->
										 {
											 TenantContext.set(TENANT);
											 try
											 {
												 if(!start.await(5, TimeUnit.SECONDS))
												 {
													 throw new IllegalStateException("start timeout");
												 }
												 return adminTargets.renewRoute(target, route);
											 }
											 finally
											 {
												 TenantContext.clear();
											 }
										 }));
			}
			start.countDown();
			var first = requests.get(0).get(10, TimeUnit.SECONDS);
			var second = requests.get(1).get(10, TimeUnit.SECONDS);
			assertThat(List.of(first.extended(), second.extended())).containsExactlyInAnyOrder(true, false);
			assertThat(first.target().expiresAt()).isEqualTo(second.target().expiresAt());
			assertThat(jdbc.queryForObject("SELECT count(*) FROM admin_config_audit WHERE tenant_id=? AND target_id=? AND action='ROUTE_RENEW'", Integer.class, TENANT, target)).isEqualTo(1);
		}
		finally
		{
			start.countDown();
			pool.shutdownNow();
			assertThat(pool.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
		}
	}

	/**
	 * 경로 갱신 감사에 실패하면 갱신도 롤백되는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void routeRenewalRollsBackWhenAuditFails() throws Exception
	{
		UUID route = UUID.randomUUID();
		jdbc.update("INSERT INTO target_guard (tenant_id,target_id,capacity) VALUES (?,?,10)", TENANT, target);
		jdbc.update("INSERT INTO public_gate_route (tenant_id,target_id,route_id,landing_url,expires_at) VALUES (?,?,?,'http://127.0.0.1:8787/landing',clock_timestamp()-interval '1 day')", TENANT, target, route);
		org.mockito.Mockito.doThrow(new org.springframework.dao.DataIntegrityViolationException("synthetic audit failure")).when(adminRepository).auditRouteRenewal(org.mockito.ArgumentMatchers.eq(target), org.mockito.ArgumentMatchers.any(), org.mockito.ArgumentMatchers.any());
		String request = json.writeValueAsString(java.util.Map.of("routeId", route));
		mvc.perform(post("/api/v1/admin/targets/" + target + "/routes/renew").header("Authorization", "Bearer "
				+ TOKEN).header("Origin", ORIGIN).contentType(MediaType.APPLICATION_JSON).content(request)).andExpect(status().isServiceUnavailable());
		assertThat(jdbc.queryForObject("SELECT expires_at<clock_timestamp() FROM public_gate_route WHERE tenant_id=? AND target_id=? AND route_id=?", Boolean.class, TENANT, target, route)).isTrue();
		assertThat(jdbc.queryForObject("SELECT count(*) FROM admin_config_audit WHERE tenant_id=? AND target_id=? AND action='ROUTE_RENEW'", Integer.class, TENANT, target)).isZero();
	}

	/**
	 * 시험 자료와 테넌트 문맥을 정리한다.
	 */
	@AfterEach
	void cleanup()
	{
		jdbc.update("DELETE FROM admin_config_audit WHERE tenant_id = ? AND target_id = ?", TENANT, target);
		jdbc.update("DELETE FROM public_gate_route WHERE tenant_id = ? AND target_id = ?", TENANT, target);
		jdbc.update("DELETE FROM target_service_key WHERE tenant_id = ? AND target_id = ?", TENANT, target);
		jdbc.update("DELETE FROM queue_recovery_event WHERE tenant_id = ? AND target_id = ?", TENANT, target);
		jdbc.update("DELETE FROM clock_recovery_event WHERE tenant_id = ? AND target_id = ?", TENANT, target);
		jdbc.update("DELETE FROM queue_outbox WHERE tenant_id = ? AND target_id = ?", TENANT, target);
		jdbc.update("DELETE FROM queue_entry WHERE tenant_id = ? AND target_id = ?", TENANT, target);
		jdbc.update("DELETE FROM target_guard WHERE tenant_id = ? AND target_id = ?", TENANT, target);
		for(long epoch = 1; epoch <= 4; epoch++)
		{
			QueueRedisKeys keys = QueueRedisKeys.of(TENANT, target, epoch);
			redis.delete(List.of(keys.metadata(), keys.waiting()));
		}
		redis.delete(List.of("trafficgate:admin-rate:{" + digest(TENANT) + "}:client:" + digest("127.0.0.1")));
	}

	/**
	 * 인증된 테넌트의 대상 설정만 생성·수정하고 감사하는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void createsUpdatesAndAuditsOnlyAuthenticatedTenantConfiguration() throws Exception
	{
		String body = json.writeValueAsString(java.util.Map.of("targetId", target, "serviceId", "freetour", "capacity", 10, "useSeconds", 1800, "landingUrl", "http://127.0.0.1:8787/trafficgate/landing", "tenantId", "attacker"));
		var response = mvc.perform(post("/api/v1/admin/targets").header("Authorization", "Bearer "
				+ TOKEN).header("Origin", ORIGIN).contentType(MediaType.APPLICATION_JSON).content(body)).andExpect(status().isOk()).andReturn();
		var created = json.readTree(response.getResponse().getContentAsString()).path("data");
		assertThat(created.path("serviceSecret").asText()).matches("[A-Za-z0-9_-]{43}");
		assertThat(created.path("target").path("waitingUrl").asText()).isEqualTo(ORIGIN + "/" + target);
		assertThat(created.path("target").path("maxWaiting").asInt()).isEqualTo(100);
		assertThat(created.path("target").path("waitingLimitEnabled").asBoolean()).isFalse();
		assertThat(created.path("target").path("presenceDisconnectEnabled").asBoolean()).isFalse();
		assertThat(created.path("target").path("presenceGraceSeconds").asInt()).isEqualTo(30);
		assertThat(created.path("target").path("connectedAdmissions").asLong()).isZero();
		assertThat(created.path("target").path("connectedConnections").asLong()).isZero();
		assertThat(created.path("target").path("state").asText()).isEqualTo("RUNNING");
		assertThat(jdbc.queryForObject("SELECT secret_hash FROM target_service_key WHERE tenant_id = ? AND target_id = ?", String.class, TENANT, target)).isEqualTo(digest(created.path("serviceSecret").asText()));
		assertThat(jdbc.queryForObject("SELECT count(*) FROM target_guard WHERE tenant_id = 'attacker' AND target_id = ?", Integer.class, target)).isZero();
		String route = created.path("target").path("routeId").asText();
		String invalidLimit = json.writeValueAsString(java.util.Map.of("routeId", route, "expectedVersion", 1, "capacity", 10, "maxWaiting", 0, "useSeconds", 1800, "landingUrl", "http://127.0.0.1:8787/trafficgate/landing"));
		mvc.perform(put("/api/v1/admin/targets/" + target).header("Authorization", "Bearer "
				+ TOKEN).header("Origin", ORIGIN).contentType(MediaType.APPLICATION_JSON).content(invalidLimit)).andExpect(status().isBadRequest()).andExpect(jsonPath("$.success").value(false));
		String destinationChange = json.writeValueAsString(java.util.Map.of("routeId", route, "expectedVersion", 1, "capacity", 10, "useSeconds", 1800, "landingUrl", "http://127.0.0.1:8788/trafficgate/landing"));
		mvc.perform(put("/api/v1/admin/targets/" + target).header("Authorization", "Bearer "
				+ TOKEN).header("Origin", ORIGIN).contentType(MediaType.APPLICATION_JSON).content(destinationChange)).andExpect(status().isConflict()).andExpect(jsonPath("$.success").value(false));
		String update = json.writeValueAsString(java.util.Map.of("routeId", route, "expectedVersion", 1, "capacity", 3, "maxWaiting", 25, "useSeconds", 1200, "landingUrl", "http://127.0.0.1:8787/trafficgate/landing"));
		mvc.perform(put("/api/v1/admin/targets/" + target + "-missing").header("Authorization", "Bearer "
				+ TOKEN).header("Origin", ORIGIN).contentType(MediaType.APPLICATION_JSON).content(update)).andExpect(status().isNotFound()).andExpect(jsonPath("$.success").value(false));
		mvc.perform(put("/api/v1/admin/targets/" + target).header("Authorization", "Bearer "
				+ TOKEN).header("Origin", ORIGIN).contentType(MediaType.APPLICATION_JSON).content(update)).andExpect(status().isOk());
		mvc.perform(put("/api/v1/admin/targets/" + target).header("Authorization", "Bearer "
				+ TOKEN).header("Origin", ORIGIN).contentType(MediaType.APPLICATION_JSON).content(update)).andExpect(status().isConflict());
		assertThat(jdbc.queryForObject("SELECT capacity FROM target_guard WHERE tenant_id = ? AND target_id = ?", Integer.class, TENANT, target)).isEqualTo(3);
		assertThat(jdbc.queryForObject("SELECT use_seconds FROM target_guard WHERE tenant_id = ? AND target_id = ?", Integer.class, TENANT, target)).isEqualTo(1200);
		assertThat(jdbc.queryForObject("SELECT max_waiting FROM target_guard WHERE tenant_id = ? AND target_id = ?", Integer.class, TENANT, target)).isEqualTo(25);
		assertThat(jdbc.queryForObject("SELECT max_waiting FROM admin_config_audit WHERE tenant_id = ? AND target_id = ? AND action = 'UPDATE'", Integer.class, TENANT, target)).isEqualTo(25);
		assertThat(jdbc.queryForObject("SELECT count(*) FROM admin_config_audit WHERE tenant_id = ? AND target_id = ?", Integer.class, TENANT, target)).isEqualTo(2);
		String keyRequest = json.writeValueAsString(java.util.Map.of("routeId", route, "serviceId", "freetour"));
		var issued = mvc.perform(post("/api/v1/admin/targets/" + target + "/service-keys").header("Authorization",
		                                                                                          "Bearer "
				                                                                                          + TOKEN).header("Origin", ORIGIN).contentType(MediaType.APPLICATION_JSON).content(keyRequest)).andExpect(status().isOk()).andReturn();
		assertThat(json.readTree(issued.getResponse().getContentAsString()).path("data").path("serviceSecret").asText()).matches("[A-Za-z0-9_-]{43}");
		assertThat(jdbc.queryForObject("SELECT count(*) FROM target_service_key WHERE tenant_id = ? AND target_id = ? AND active", Integer.class, TENANT, target)).isEqualTo(2);
		assertThat(jdbc.queryForObject("SELECT count(*) FROM admin_config_audit WHERE tenant_id = ? AND target_id = ?", Integer.class, TENANT, target)).isEqualTo(3);
		assertThat(jdbc.queryForList("SELECT action FROM admin_config_audit WHERE tenant_id = ? AND target_id = ? ORDER BY action", String.class, TENANT, target)).containsExactly("CREATE", "KEY_ISSUE", "UPDATE");
		var listed = mvc.perform(get("/api/v1/admin/targets").header("Authorization", "Bearer "
				+ TOKEN)).andExpect(status().isOk()).andReturn();
		assertThat(listed.getResponse().getContentAsString()).doesNotContain(created.path("serviceSecret").asText());
		assertThatThrownBy(TenantContext::requireTenantId).isInstanceOf(IllegalStateException.class);
	}

	/**
	 * 인증 실패로 조기 반환하더라도 이전 요청의 테넌트 문맥을 남기지 않는다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void rejectedAdminRequestClearsStaleTenantContext() throws Exception
	{
		TenantContext.set("stale-tenant");
		try
		{
			mvc.perform(get("/api/v1/admin/targets")).andExpect(status().isUnauthorized());
			assertThatThrownBy(TenantContext::requireTenantId).isInstanceOf(IllegalStateException.class);
			TenantContext.set("stale-tenant");
			mvc.perform(post("/api/v1/admin/targets").header("Authorization", "Bearer "
					+ TOKEN).header("Origin", "http://attacker.test").contentType(MediaType.APPLICATION_JSON).content("{}")).andExpect(status().isForbidden());
			assertThatThrownBy(TenantContext::requireTenantId).isInstanceOf(IllegalStateException.class);
		}
		finally
		{
			TenantContext.clear();
		}
	}

	/**
	 * 인증 정보 누락·다른 origin·프록시 요청을 차단하는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void blocksMissingCredentialsForeignOriginsAndProxyRequests() throws Exception
	{
		mvc.perform(get("/api/v1/admin/targets")).andExpect(status().isUnauthorized());
		mvc.perform(get("/api/v1/admin/health-monitor")).andExpect(status().isUnauthorized());
		mvc.perform(get("/api/v1/admin/health-monitor").header("Authorization", "Bearer "
				+ TOKEN).header("X-Forwarded-For", "203.0.113.7")).andExpect(status().isForbidden());
		mvc.perform(get("/api/v1/admin/health-monitor").header("Authorization", "Bearer "
				+ TOKEN)).andExpect(status().isOk()).andExpect(jsonPath("$.data.available").value(false)).andExpect(jsonPath("$.data.metrics").doesNotExist());
		mvc.perform(post("/api/v1/admin/targets").header("Authorization", "Bearer "
				+ TOKEN).header("Origin", "http://attacker.test").contentType(MediaType.APPLICATION_JSON).content("{}")).andExpect(status().isForbidden());
		mvc.perform(get("/api/v1/admin/targets").header("Authorization", "Bearer "
				+ TOKEN).header("X-Forwarded-For", "203.0.113.7")).andExpect(status().isForbidden());
		mvc.perform(get("/api/v1/admin/targets").header("Authorization", "Bearer " + TOKEN).with(request ->
																								 {
																									 request.setRemoteAddr("203.0.113.7");
																									 return request;
																								 })).andExpect(status().isForbidden());
	}

	/**
	 * DB 시각을 기준으로 부호 있는 시각 확인 경과 시간을 표시하는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void listsSignedClockCheckAgeUsingDatabaseTime() throws Exception
	{
		String create = json.writeValueAsString(java.util.Map.of("targetId", target, "serviceId", "freetour", "capacity", 10, "useSeconds", 1800, "landingUrl", "http://127.0.0.1:8787/trafficgate/landing"));
		mvc.perform(post("/api/v1/admin/targets").header("Authorization", "Bearer "
				+ TOKEN).header("Origin", ORIGIN).contentType(MediaType.APPLICATION_JSON).content(create)).andExpect(status().isOk());
		jdbc.update("UPDATE target_guard SET clock_checked_at=clock_timestamp()-interval '13 seconds' WHERE tenant_id=? AND target_id=?", TENANT, target);
		String delayed = mvc.perform(get("/api/v1/admin/targets").header("Authorization", "Bearer "
				+ TOKEN)).andExpect(status().isOk()).andReturn().getResponse().getContentAsString();
		var delayedTarget = json.readTree(delayed).path("data").get(0);
		assertThat(delayedTarget.path("targetId").asText()).isEqualTo(target);
		assertThat(delayedTarget.path("clockCheckAgeMillis").asLong()).isBetween(12000L, 20000L);

		jdbc.update("UPDATE target_guard SET clock_checked_at=clock_timestamp()+interval '60 seconds' WHERE tenant_id=? AND target_id=?", TENANT, target);
		String backwards = mvc.perform(get("/api/v1/admin/targets").header("Authorization", "Bearer "
				+ TOKEN)).andExpect(status().isOk()).andReturn().getResponse().getContentAsString();
		assertThat(json.readTree(backwards).path("data").get(0).path("clockCheckAgeMillis").asLong()).isBetween(-61000L, -50000L);
	}

	/**
	 * 인가된 테넌트의 복구 전환 보호 상태만 조회하는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void listsRecoveryTransitionProtectionForOnlyTheAuthorizedTenant() throws Exception
	{
		String foreignTenant = "protection-other-" + UUID.randomUUID();
		UUID route = UUID.randomUUID(), foreignRoute = UUID.randomUUID();
		try
		{
			jdbc.update("INSERT INTO target_guard (tenant_id,target_id,capacity,recovery_requires_recheck) VALUES (?,?,1,false),(?,?,1,true)", TENANT, target, foreignTenant, target);
			jdbc.update("INSERT INTO public_gate_route (tenant_id,target_id,route_id) VALUES (?,?,?),(?,?,?)", TENANT, target, route, foreignTenant, target, foreignRoute);
			mvc.perform(get("/api/v1/admin/target-pages")).andExpect(status().isUnauthorized());
			var page = json.readTree(mvc.perform(get("/api/v1/admin/target-pages").param("targetPrefix", target).param("tenantId", foreignTenant).header("Authorization",
			                                                                                                                                             "Bearer "
					                                                                                                                                             + TOKEN)).andExpect(status().isOk()).andReturn().getResponse().getContentAsString()).path("data").path("targets");
			assertThat(page.size()).isEqualTo(1);
			assertThat(page.get(0).path("recoveryRecheckRequired").isBoolean()).isTrue();
			assertThat(page.get(0).path("recoveryRecheckRequired").asBoolean()).isFalse();
			jdbc.update("UPDATE target_guard SET recovery_requires_recheck=true WHERE tenant_id=? AND target_id=?", TENANT, target);
			mvc.perform(get("/api/v1/admin/targets").header("Authorization", "Bearer "
					+ TOKEN)).andExpect(status().isOk()).andExpect(jsonPath("$.data[0].recoveryRecheckRequired").value(true));
		}
		finally
		{
			jdbc.update("DELETE FROM public_gate_route WHERE tenant_id=? AND target_id=?", foreignTenant, target);
			jdbc.update("DELETE FROM target_guard WHERE tenant_id=? AND target_id=?", foreignTenant, target);
		}
	}

	/**
	 * 시각 확인 경과 시간 조회가 다른 테넌트의 대상을 노출하지 않는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void clockCheckAgeDoesNotExposeAnotherTenantsTarget() throws Exception
	{
		String otherTenant = "clock-other-" + UUID.randomUUID();
		String otherTarget = "other-" + UUID.randomUUID();
		try
		{
			jdbc.update("INSERT INTO target_guard (tenant_id,target_id,capacity,clock_checked_at) VALUES (?,?,1,clock_timestamp()-interval '13 seconds'),(?,?,1,clock_timestamp()+interval '60 seconds')", TENANT, target, otherTenant, otherTarget);
			jdbc.update("INSERT INTO public_gate_route (tenant_id,target_id,route_id) VALUES (?,?,?),(?,?,?)", TENANT, target, UUID.randomUUID(), otherTenant, otherTarget, UUID.randomUUID());
			var response = mvc.perform(get("/api/v1/admin/targets").header("Authorization", "Bearer "
					+ TOKEN)).andExpect(status().isOk()).andReturn().getResponse().getContentAsString();
			var entries = json.readTree(response).path("data");
			assertThat(entries.size()).isEqualTo(1);
			assertThat(entries.get(0).path("targetId").asText()).isEqualTo(target);
			assertThat(entries.get(0).path("clockCheckAgeMillis").asLong()).isGreaterThanOrEqualTo(12000);
			assertThat(response).doesNotContain(otherTarget, otherTenant);
		}
		finally
		{
			jdbc.update("DELETE FROM public_gate_route WHERE tenant_id=? AND target_id=?", otherTenant, otherTarget);
			jdbc.update("DELETE FROM target_guard WHERE tenant_id=? AND target_id=?", otherTenant, otherTarget);
		}
	}

	/**
	 * 시각 상태 조회에 인증이 필요하고 현재 테넌트만 표시되는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void clockStatusRequiresAuthenticationAndOnlyListsCurrentTenant() throws Exception
	{
		String otherTenant = "clock-poll-other-" + UUID.randomUUID();
		String otherTarget = "other-" + UUID.randomUUID();
		String inactiveTarget = "inactive-" + UUID.randomUUID();
		try
		{
			jdbc.update("INSERT INTO target_guard (tenant_id,target_id,capacity,clock_checked_at) VALUES (?,?,1,clock_timestamp()-interval '13 seconds'),(?,?,1,clock_timestamp()+interval '60 seconds')", TENANT, target, otherTenant, otherTarget);
			jdbc.update("INSERT INTO public_gate_route (tenant_id,target_id,route_id) VALUES (?,?,?),(?,?,?)", TENANT, target, UUID.randomUUID(), otherTenant, otherTarget, UUID.randomUUID());
			jdbc.update("INSERT INTO public_gate_route (tenant_id,target_id,route_id) VALUES (?,?,?)", TENANT, target, UUID.randomUUID());
			jdbc.update("INSERT INTO target_guard (tenant_id,target_id,capacity) VALUES (?,?,1)", TENANT, inactiveTarget);
			jdbc.update("INSERT INTO public_gate_route (tenant_id,target_id,route_id,active) VALUES (?,?,?,false)", TENANT, inactiveTarget, UUID.randomUUID());
			mvc.perform(get("/api/v1/admin/clock-status")).andExpect(status().isUnauthorized());
			mvc.perform(get("/api/v1/admin/clock-status").header("Authorization", "Bearer "
					+ TOKEN).header("X-Forwarded-For", "203.0.113.7")).andExpect(status().isForbidden());
			String response = mvc.perform(get("/api/v1/admin/clock-status").param("tenantId", otherTenant).header("Authorization",
			                                                                                                      "Bearer "
					                                                                                                      + TOKEN)).andExpect(status().isOk()).andReturn().getResponse().getContentAsString();
			var statuses = json.readTree(response).path("data");
			assertThat(statuses.size()).isEqualTo(1);
			assertThat(statuses.get(0).path("targetId").asText()).isEqualTo(target);
			assertThat(statuses.get(0).path("state").asText()).isEqualTo("RUNNING");
			assertThat(statuses.get(0).path("clockCheckAgeMillis").asLong()).isGreaterThanOrEqualTo(12000);
			assertThat(response).doesNotContain(otherTenant, otherTarget, inactiveTarget);
			UUID incident = UUID.randomUUID();
			jdbc.update("UPDATE target_guard SET state='TIME_BLOCKED',clock_previous_state='RUNNING',clock_blocked_at=clock_timestamp(),clock_incident_id=? WHERE tenant_id=? AND target_id=?", incident, TENANT, target);
			String blocked = mvc.perform(get("/api/v1/admin/clock-status").header("Authorization", "Bearer "
					+ TOKEN)).andExpect(status().isOk()).andReturn().getResponse().getContentAsString();
			var blockedStatus = json.readTree(blocked).path("data").get(0);
			assertThat(blockedStatus.path("state").asText()).isEqualTo("TIME_BLOCKED");
			assertThat(blockedStatus.path("healthy").asBoolean()).isFalse();
			assertThat(blockedStatus.path("clockIncidentId").asText()).isEqualTo(incident.toString());
		}
		finally
		{
			jdbc.update("DELETE FROM public_gate_route WHERE tenant_id=? AND target_id=?", TENANT, inactiveTarget);
			jdbc.update("DELETE FROM target_guard WHERE tenant_id=? AND target_id=?", TENANT, inactiveTarget);
			jdbc.update("DELETE FROM public_gate_route WHERE tenant_id=? AND target_id=?", otherTenant, otherTarget);
			jdbc.update("DELETE FROM target_guard WHERE tenant_id=? AND target_id=?", otherTenant, otherTarget);
		}
	}

	/**
	 * 대기 상태가 현재 세대와 인가된 활성 대상만 집계하는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void queueStatusCountsOnlyCurrentEpochAndAuthorizedActiveTargets() throws Exception
	{
		String foreignTenant = "queue-foreign-" + UUID.randomUUID();
		String inactive = "inactive-" + UUID.randomUUID();
		String empty = "empty-" + UUID.randomUUID();
		try
		{
			jdbc.update("INSERT INTO target_guard (tenant_id,target_id,capacity,epoch) VALUES (?,?,10,2),(?,?,10,2),(?,?,10,1),(?,?,10,1)", TENANT, target, foreignTenant, target, TENANT, inactive, TENANT, empty);
			jdbc.update("INSERT INTO public_gate_route (tenant_id,target_id,route_id,active) VALUES (?,?,?,true),(?,?,?,true),(?,?,?,false),(?,?,?,true),(?,?,?,true)", TENANT, target, UUID.randomUUID(), foreignTenant, target, UUID.randomUUID(), TENANT, inactive, UUID.randomUUID(), TENANT, empty, UUID.randomUUID(), TENANT, target, UUID.randomUUID());
			String[] statuses = {"WAITING", "WAITING", "RESERVED", "ACTIVE", "RELEASED", "EXPIRED"};
			for(int i = 0; i < statuses.length; i++)
			{
				jdbc.update("INSERT INTO queue_entry (id,tenant_id,target_id,visitor_id,status,queue_sequence,epoch,claim_until,active_until) VALUES (?,?,?,?,?,?,2,clock_timestamp()-interval '1 minute',clock_timestamp()-interval '1 minute')", UUID.randomUUID(), TENANT, target,
				            "visitor-" + i, statuses[i], i + 1);
			}
			jdbc.update("INSERT INTO queue_entry (id,tenant_id,target_id,visitor_id,status,queue_sequence,epoch) VALUES (?,?,?,?,?,?,?)", UUID.randomUUID(), TENANT, target, "old", "WAITING", 1, 1);
			jdbc.update("INSERT INTO queue_entry (id,tenant_id,target_id,visitor_id,status,queue_sequence,epoch) VALUES (?,?,?,?,?,?,?)", UUID.randomUUID(), foreignTenant, target, "foreign", "WAITING", 1, 2);
			mvc.perform(get("/api/v1/admin/queue-status").param("targetId", target)).andExpect(status().isUnauthorized());
			String response = mvc.perform(get("/api/v1/admin/queue-status").header("Authorization", "Bearer "
					+ TOKEN).param("targetId", target, target, inactive, empty, "missing")).andExpect(status().isOk()).andReturn().getResponse().getContentAsString();
			var rows = json.readTree(response).path("data");
			assertThat(rows.size()).isEqualTo(2);
			var counts = rows.get(0).path("targetId").asText().equals(target) ? rows.get(0) : rows.get(1);
			var zeros = rows.get(0).path("targetId").asText().equals(empty) ? rows.get(0) : rows.get(1);
			assertThat(counts.path("targetId").asText()).isEqualTo(target);
			assertThat(counts.path("waiting").asLong()).isEqualTo(2);
			assertThat(counts.path("reserved").asLong()).isEqualTo(1);
			assertThat(counts.path("active").asLong()).isEqualTo(1);
			assertThat(zeros.path("targetId").asText()).isEqualTo(empty);
			assertThat(zeros.path("waiting").asLong()).isZero();
			assertThat(zeros.path("reserved").asLong()).isZero();
			assertThat(zeros.path("active").asLong()).isZero();
			mvc.perform(get("/api/v1/admin/queue-status").header("Authorization",
			                                                     "Bearer " + TOKEN)).andExpect(status().isBadRequest());
			mvc.perform(get("/api/v1/admin/queue-status").header("Authorization", "Bearer "
					+ TOKEN).param("targetId", "%")).andExpect(status().isBadRequest());
			mvc.perform(get("/api/v1/admin/queue-status").header("Authorization", "Bearer "
					+ TOKEN).param("targetId", java.util.Collections.nCopies(21, target).toArray(String[]::new))).andExpect(status().isBadRequest());
		}
		finally
		{
			jdbc.update("DELETE FROM queue_entry WHERE tenant_id=? AND target_id=?", foreignTenant, target);
			jdbc.update("DELETE FROM public_gate_route WHERE tenant_id=? AND target_id=?", foreignTenant, target);
			jdbc.update("DELETE FROM target_guard WHERE tenant_id=? AND target_id=?", foreignTenant, target);
			jdbc.update("DELETE FROM public_gate_route WHERE tenant_id=? AND target_id=?", TENANT, inactive);
			jdbc.update("DELETE FROM target_guard WHERE tenant_id=? AND target_id=?", TENANT, inactive);
			jdbc.update("DELETE FROM public_gate_route WHERE tenant_id=? AND target_id=?", TENANT, empty);
			jdbc.update("DELETE FROM target_guard WHERE tenant_id=? AND target_id=?", TENANT, empty);
		}
	}

	/**
	 * 시각 상태 조회 대상이 1,000개로 제한되는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void clockStatusIsBoundedToOneThousandTargets() throws Exception
	{
		String prefix = "clock-bulk-" + UUID.randomUUID() + "-";
		String foreignTenant = "clock-bulk-other-" + UUID.randomUUID();
		try
		{
			jdbc.update("INSERT INTO target_guard (tenant_id,target_id,capacity) SELECT ?, ? || lpad(n::text,4,'0'), 1 FROM generate_series(1,1001) AS n", TENANT, prefix);
			jdbc.update("INSERT INTO public_gate_route (tenant_id,target_id,route_id) SELECT tenant_id,target_id,gen_random_uuid() FROM target_guard WHERE tenant_id=? AND target_id LIKE ?", TENANT,
			            prefix + "%");
			String response = mvc.perform(get("/api/v1/admin/clock-status").header("Authorization", "Bearer "
					+ TOKEN)).andExpect(status().isOk()).andReturn().getResponse().getContentAsString();
			var statuses = json.readTree(response).path("data");
			assertThat(statuses.size()).isEqualTo(1000);
			assertThat(statuses.get(0).path("targetId").asText()).isEqualTo(prefix + "0001");
			assertThat(statuses.get(999).path("targetId").asText()).isEqualTo(prefix + "1000");
			assertThat(response).doesNotContain(prefix + "1001");
			var seen = new java.util.ArrayList<String>();
			String afterTarget = null, afterRoute = null;
			for(int page = 0; page < 51; page++)
			{
				var request = get("/api/v1/admin/target-pages").header("Authorization", "Bearer " + TOKEN);
				if(afterTarget != null)
				{
					request.param("afterTarget", afterTarget).param("afterRoute", afterRoute);
				}
				var data = json.readTree(mvc.perform(request).andExpect(status().isOk()).andReturn().getResponse().getContentAsString()).path("data");
				assertThat(data.path("targets").size()).isLessThanOrEqualTo(20);
				data.path("targets").forEach(item -> seen.add(item.path("targetId").asText()));
				if(data.path("nextCursor").isNull())
				{
					afterTarget = null;
					afterRoute = null;
					break;
				}
				afterTarget = data.path("nextCursor").path("targetId").asText();
				afterRoute = data.path("nextCursor").path("routeId").asText();
			}
			assertThat(seen).hasSize(1001).doesNotHaveDuplicates();
			assertThat(seen.get(1000)).isEqualTo(prefix + "1001");
			assertThat(afterTarget).isNull();
			String scopedClock = mvc.perform(get("/api/v1/admin/clock-status").param("targetId", prefix
					+ "1001").header("Authorization", "Bearer "
					+ TOKEN)).andExpect(status().isOk()).andReturn().getResponse().getContentAsString();
			assertThat(json.readTree(scopedClock).path("data").get(0).path("targetId").asText()).isEqualTo(
					prefix + "1001");
			var truncated = mvc.perform(get("/api/v1/admin/targets").header("Authorization", "Bearer "
					+ TOKEN)).andExpect(status().isOk()).andReturn().getResponse();
			assertThat(truncated.getHeader("X-TrafficGate-Targets-Truncated")).isEqualTo("true");
			assertThat(json.readTree(truncated.getContentAsString()).path("data").size()).isEqualTo(1000);

			jdbc.update("DELETE FROM public_gate_route WHERE tenant_id=? AND target_id=?", TENANT, prefix + "1001");
			jdbc.update("DELETE FROM target_guard WHERE tenant_id=? AND target_id=?", TENANT, prefix + "1001");
			var exact = mvc.perform(get("/api/v1/admin/targets").header("Authorization", "Bearer "
					+ TOKEN)).andExpect(status().isOk()).andReturn().getResponse();
			assertThat(exact.getHeader("X-TrafficGate-Targets-Truncated")).isEqualTo("false");
			assertThat(json.readTree(exact.getContentAsString()).path("data").size()).isEqualTo(1000);

			jdbc.update("INSERT INTO target_guard (tenant_id,target_id,capacity) VALUES (?,?,1),(?,?,1)", TENANT,
			            prefix + "inactive", foreignTenant, prefix + "foreign");
			jdbc.update("INSERT INTO public_gate_route (tenant_id,target_id,route_id,active) VALUES (?,?,?,false),(?,?,?,true)", TENANT,
			            prefix + "inactive", UUID.randomUUID(), foreignTenant, prefix + "foreign", UUID.randomUUID());
			var scoped = mvc.perform(get("/api/v1/admin/targets").header("Authorization", "Bearer "
					+ TOKEN)).andExpect(status().isOk()).andReturn().getResponse();
			assertThat(scoped.getHeader("X-TrafficGate-Targets-Truncated")).isEqualTo("false");
			assertThat(scoped.getContentAsString()).doesNotContain(
					prefix + "inactive", prefix + "foreign", foreignTenant);

			jdbc.update("INSERT INTO public_gate_route (tenant_id,target_id,route_id) VALUES (?,?,?)", TENANT,
			            prefix + "0001", UUID.randomUUID());
			var duplicateRoute = mvc.perform(get("/api/v1/admin/targets").header("Authorization", "Bearer "
					+ TOKEN)).andExpect(status().isOk()).andReturn().getResponse();
			assertThat(duplicateRoute.getHeader("X-TrafficGate-Targets-Truncated")).isEqualTo("true");
		}
		finally
		{
			jdbc.update("DELETE FROM public_gate_route WHERE tenant_id=? AND target_id=?", foreignTenant,
			            prefix + "foreign");
			jdbc.update("DELETE FROM target_guard WHERE tenant_id=? AND target_id=?", foreignTenant,
			            prefix + "foreign");
			jdbc.update("DELETE FROM public_gate_route WHERE tenant_id=? AND target_id LIKE ?", TENANT, prefix + "%");
			jdbc.update("DELETE FROM target_guard WHERE tenant_id=? AND target_id LIKE ?", TENANT, prefix + "%");
		}
	}

	/**
	 * 대상 페이지가 공유 대상과 잘못된 조회 범위를 처리하는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void targetPagesHandleSharedTargetsAndRejectInvalidScope() throws Exception
	{
		String otherTenant = "page-other-" + UUID.randomUUID();
		String otherTarget = "page-foreign-" + UUID.randomUUID();
		try
		{
			jdbc.update("INSERT INTO target_guard (tenant_id,target_id,capacity) VALUES (?,?,1),(?,?,1)", TENANT, target, otherTenant, otherTarget);
			for(int index = 1; index <= 25; index++)
			{
				jdbc.update("INSERT INTO public_gate_route (tenant_id,target_id,route_id) VALUES (?,?,?)", TENANT, target, new UUID(0, index));
			}
			jdbc.update("INSERT INTO public_gate_route (tenant_id,target_id,route_id) VALUES (?,?,?)", otherTenant, otherTarget, UUID.randomUUID());
			mvc.perform(get("/api/v1/admin/target-pages")).andExpect(status().isUnauthorized());
			mvc.perform(get("/api/v1/admin/target-pages").header("Authorization", "Bearer "
					+ TOKEN).header("X-Forwarded-For", "203.0.113.7")).andExpect(status().isForbidden());
			mvc.perform(get("/api/v1/admin/target-pages").param("afterTarget", target).header("Authorization", "Bearer "
					+ TOKEN)).andExpect(status().isBadRequest());
			mvc.perform(get("/api/v1/admin/target-pages").param("afterTarget", "' OR true --").param("afterRoute", UUID.randomUUID().toString()).header("Authorization",
			                                                                                                                                            "Bearer "
					                                                                                                                                            + TOKEN)).andExpect(status().isBadRequest());
			mvc.perform(get("/api/v1/admin/target-pages").param("afterTarget", target).param("afterRoute", "invalid").header("Authorization",
			                                                                                                                 "Bearer "
					                                                                                                                 + TOKEN)).andExpect(status().isBadRequest());
			String first = mvc.perform(get("/api/v1/admin/target-pages").param("tenantId", otherTenant).header("Authorization",
			                                                                                                   "Bearer "
					                                                                                                   + TOKEN)).andExpect(status().isOk()).andReturn().getResponse().getContentAsString();
			assertThat(first).doesNotContain(otherTenant, otherTarget);
			var page = json.readTree(first).path("data");
			assertThat(page.path("targets").size()).isEqualTo(20);
			var cursor = page.path("nextCursor");
			String second = mvc.perform(get("/api/v1/admin/target-pages").param("afterTarget", cursor.path("targetId").asText()).param("afterRoute", cursor.path("routeId").asText()).header("Authorization",
			                                                                                                                                                                                 "Bearer "
					                                                                                                                                                                                 + TOKEN)).andExpect(status().isOk()).andReturn().getResponse().getContentAsString();
			var secondPage = json.readTree(second).path("data");
			assertThat(secondPage.path("targets").size()).isEqualTo(5);
			assertThat(secondPage.path("nextCursor").isNull()).isTrue();
			var routeIds = new java.util.ArrayList<UUID>();
			page.path("targets").forEach(item -> routeIds.add(UUID.fromString(item.path("routeId").asText())));
			secondPage.path("targets").forEach(item -> routeIds.add(UUID.fromString(item.path("routeId").asText())));
			assertThat(routeIds).containsExactlyElementsOf(java.util.stream.IntStream.rangeClosed(1, 25).mapToObj(index -> new UUID(0, index)).toList());
			jdbc.update("DELETE FROM public_gate_route WHERE tenant_id=? AND target_id=? AND route_id=?", TENANT, target, new UUID(0, 20));
			String afterDeletedCursor = mvc.perform(get("/api/v1/admin/target-pages").param("afterTarget", cursor.path("targetId").asText()).param("afterRoute", cursor.path("routeId").asText()).header("Authorization",
			                                                                                                                                                                                             "Bearer "
					                                                                                                                                                                                             + TOKEN)).andExpect(status().isOk()).andReturn().getResponse().getContentAsString();
			assertThat(json.readTree(afterDeletedCursor).path("data").path("targets").size()).isEqualTo(5);
			jdbc.update("INSERT INTO public_gate_route (tenant_id,target_id,route_id) VALUES (?,?,?)", TENANT, target, new UUID(0, 20));
			String selected = mvc.perform(get("/api/v1/admin/clock-status").param("targetId", target, target, otherTarget).header("Authorization",
			                                                                                                                      "Bearer "
					                                                                                                                      + TOKEN)).andExpect(status().isOk()).andReturn().getResponse().getContentAsString();
			assertThat(json.readTree(selected).path("data").size()).isEqualTo(1);
			assertThat(selected).doesNotContain(otherTarget);
			mvc.perform(get("/api/v1/admin/clock-status").param("targetId", java.util.stream.IntStream.range(0, 21).mapToObj(i -> "target-"
					+ i).toArray(String[]::new)).header("Authorization",
			                                            "Bearer " + TOKEN)).andExpect(status().isBadRequest());
			mvc.perform(get("/api/v1/admin/clock-status").param("targetId", "").header("Authorization", "Bearer "
					+ TOKEN)).andExpect(status().isBadRequest());
			mvc.perform(get("/api/v1/admin/clock-status").param("targetId", "x".repeat(129)).header("Authorization",
			                                                                                        "Bearer "
					                                                                                        + TOKEN)).andExpect(status().isBadRequest());
			for(int index = 21; index <= 25; index++)
			{
				jdbc.update("DELETE FROM public_gate_route WHERE tenant_id=? AND target_id=? AND route_id=?", TENANT, target, new UUID(0, index));
			}
			String exactPage = mvc.perform(get("/api/v1/admin/target-pages").header("Authorization", "Bearer "
					+ TOKEN)).andExpect(status().isOk()).andReturn().getResponse().getContentAsString();
			assertThat(json.readTree(exactPage).path("data").path("targets").size()).isEqualTo(20);
			assertThat(json.readTree(exactPage).path("data").path("nextCursor").isNull()).isTrue();
		}
		finally
		{
			jdbc.update("DELETE FROM public_gate_route WHERE tenant_id=? AND target_id=?", otherTenant, otherTarget);
			jdbc.update("DELETE FROM target_guard WHERE tenant_id=? AND target_id=?", otherTenant, otherTarget);
		}
	}

	/**
	 * 대상 접두사 검색이 문자 그대로 현재 테넌트에 적용되고 페이지 이동이 가능한지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void targetPagePrefixIsLiteralTenantScopedAndSupportsPagination() throws Exception
	{
		String marker = UUID.randomUUID().toString();
		String prefix = "search_" + marker + "_";
		String lookalike = "searchX" + marker + "_0001";
		String inactive = prefix + "inactive";
		String otherTenant = "search-other-" + UUID.randomUUID();
		try
		{
			jdbc.update("INSERT INTO target_guard (tenant_id,target_id,capacity) SELECT ?, ? || lpad(n::text,4,'0'), 1 FROM generate_series(1,25) AS n", TENANT, prefix);
			jdbc.update("INSERT INTO public_gate_route (tenant_id,target_id,route_id) SELECT tenant_id,target_id,gen_random_uuid() FROM target_guard WHERE tenant_id=? AND target_id LIKE ?", TENANT,
			            "search%" + marker + "%");
			jdbc.update("INSERT INTO target_guard (tenant_id,target_id,capacity) VALUES (?,?,1),(?,?,1),(?,?,1)", TENANT, lookalike, TENANT, inactive, otherTenant,
			            prefix + "foreign");
			jdbc.update("INSERT INTO public_gate_route (tenant_id,target_id,route_id,active) VALUES (?,?,?,true),(?,?,?,false),(?,?,?,true)", TENANT, lookalike, UUID.randomUUID(), TENANT, inactive, UUID.randomUUID(), otherTenant,
			            prefix + "foreign", UUID.randomUUID());
			var first = json.readTree(mvc.perform(get("/api/v1/admin/target-pages").param("targetPrefix", prefix).param("tenantId", otherTenant).header("Authorization",
			                                                                                                                                            "Bearer "
					                                                                                                                                            + TOKEN)).andExpect(status().isOk()).andReturn().getResponse().getContentAsString()).path("data");
			assertThat(first.path("targets").size()).isEqualTo(20);
			var results = new java.util.ArrayList<String>();
			first.path("targets").forEach(item -> results.add(item.path("targetId").asText()));
			var cursor = first.path("nextCursor");
			var second = json.readTree(mvc.perform(get("/api/v1/admin/target-pages").param("targetPrefix", prefix).param("afterTarget", cursor.path("targetId").asText()).param("afterRoute", cursor.path("routeId").asText()).header("Authorization",
			                                                                                                                                                                                                                          "Bearer "
					                                                                                                                                                                                                                          + TOKEN)).andExpect(status().isOk()).andReturn().getResponse().getContentAsString()).path("data");
			second.path("targets").forEach(item -> results.add(item.path("targetId").asText()));
			assertThat(results).hasSize(25).doesNotHaveDuplicates().allMatch(id -> id.startsWith(prefix));
			assertThat(results).doesNotContain(lookalike, inactive, prefix + "foreign");
			assertThat(second.path("nextCursor").isNull()).isTrue();
			var exact = json.readTree(mvc.perform(get("/api/v1/admin/target-pages").param("targetPrefix", prefix
					+ "0025").header("Authorization", "Bearer "
					+ TOKEN)).andExpect(status().isOk()).andReturn().getResponse().getContentAsString()).path("data");
			assertThat(exact.path("targets").size()).isEqualTo(1);
			assertThat(exact.path("targets").get(0).path("targetId").asText()).isEqualTo(prefix + "0025");
			var differentCase = json.readTree(mvc.perform(get("/api/v1/admin/target-pages").param("targetPrefix", prefix.toUpperCase(java.util.Locale.ROOT)).header("Authorization",
			                                                                                                                                                        "Bearer "
					                                                                                                                                                        + TOKEN)).andExpect(status().isOk()).andReturn().getResponse().getContentAsString()).path("data");
			assertThat(differentCase.path("targets").isEmpty()).isTrue();
			for(String invalid : List.of("%", "!", "' OR true --", "x".repeat(129)))
			{
				mvc.perform(get("/api/v1/admin/target-pages").param("targetPrefix", invalid).header("Authorization",
																									"Bearer "
																											+ TOKEN)).andExpect(status().isBadRequest());
			}
			mvc.perform(get("/api/v1/admin/target-pages").param("targetPrefix", prefix).param("afterTarget", lookalike).param("afterRoute", UUID.randomUUID().toString()).header("Authorization",
			                                                                                                                                                                     "Bearer "
					                                                                                                                                                                     + TOKEN)).andExpect(status().isBadRequest());
		}
		finally
		{
			jdbc.update("DELETE FROM public_gate_route WHERE tenant_id=? AND target_id LIKE ?", TENANT,
			            "search%" + marker + "%");
			jdbc.update("DELETE FROM target_guard WHERE tenant_id=? AND target_id LIKE ?", TENANT,
			            "search%" + marker + "%");
			jdbc.update("DELETE FROM public_gate_route WHERE tenant_id=? AND target_id=?", otherTenant,
			            prefix + "foreign");
			jdbc.update("DELETE FROM target_guard WHERE tenant_id=? AND target_id=?", otherTenant, prefix + "foreign");
		}
	}

	/**
	 * 키 생성·발급·폐기 감사에서 비밀이 노출되지 않는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void keyAuditShowsCreationIssuanceAndRevocationWithoutSecrets() throws Exception
	{
		String create = json.writeValueAsString(java.util.Map.of("targetId", target, "serviceId", "freetour", "capacity", 10, "useSeconds", 1800, "landingUrl", "http://127.0.0.1:8787/trafficgate/landing"));
		var initial = json.readTree(mvc.perform(post("/api/v1/admin/targets").header("Authorization", "Bearer "
				+ TOKEN).header("Origin", ORIGIN).contentType(MediaType.APPLICATION_JSON).content(create)).andExpect(status().isOk()).andReturn().getResponse().getContentAsString()).path("data");
		String route = initial.path("target").path("routeId").asText();
		String request = json.writeValueAsString(java.util.Map.of("routeId", route, "serviceId", "freetour"));
		String path = "/api/v1/admin/targets/" + target + "/service-keys";
		var issued = json.readTree(mvc.perform(post(path).header("Authorization", "Bearer "
				+ TOKEN).header("Origin", ORIGIN).contentType(MediaType.APPLICATION_JSON).content(request)).andExpect(status().isOk()).andReturn().getResponse().getContentAsString()).path("data");
		mvc.perform(post(path + "/" + initial.path("keyId").asText() + "/revoke").header("Authorization", "Bearer "
				+ TOKEN).header("Origin", ORIGIN).contentType(MediaType.APPLICATION_JSON).content(request)).andExpect(status().isOk());
		mvc.perform(get(path + "/audit")).andExpect(status().isUnauthorized());
		mvc.perform(get(path + "/audit").header("Authorization", "Bearer "
				+ TOKEN).header("X-Forwarded-For", "203.0.113.9")).andExpect(status().isForbidden());
		String response = mvc.perform(get(path + "/audit").header("Authorization", "Bearer "
				+ TOKEN)).andExpect(status().isOk()).andReturn().getResponse().getContentAsString();
		assertThat(response).doesNotContain(initial.path("serviceSecret").asText(), issued.path("serviceSecret").asText(), digest(initial.path("serviceSecret").asText()));
		var events = json.readTree(response).path("data").path("events");
		assertThat(events.size()).isEqualTo(3);
		assertThat(events.get(0).path("action").asText()).isEqualTo("KEY_REVOKE");
		assertThat(events.get(0).path("keyId").asText()).isEqualTo(initial.path("keyId").asText());
		assertThat(events.get(1).path("action").asText()).isEqualTo("KEY_ISSUE");
		assertThat(events.get(1).path("keyId").asText()).isEqualTo(issued.path("keyId").asText());
		assertThat(events.get(2).path("action").asText()).isEqualTo("CREATE");
		assertThat(events.get(2).path("keyId").asText()).isEqualTo(initial.path("keyId").asText());
		assertThat(events.get(2).path("serviceId").asText()).isEqualTo("freetour");
		mvc.perform(get(path + "/audit").param("before", "' OR true --").header("Authorization", "Bearer "
				+ TOKEN)).andExpect(status().isBadRequest());
	}

	/**
	 * 키 감사 페이지의 같은 시각 정렬과 다른 범위 커서 거부를 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void keyAuditPagesStableTimestampsAndRejectsForeignCursors() throws Exception
	{
		String create = json.writeValueAsString(java.util.Map.of("targetId", target, "serviceId", "freetour", "capacity", 10, "useSeconds", 1800, "landingUrl", "http://127.0.0.1:8787/trafficgate/landing"));
		mvc.perform(post("/api/v1/admin/targets").header("Authorization", "Bearer "
				+ TOKEN).header("Origin", ORIGIN).contentType(MediaType.APPLICATION_JSON).content(create)).andExpect(status().isOk());
		String insert =
				"INSERT INTO admin_config_audit (id,tenant_id,target_id,action,config_version,capacity,use_seconds,service_id,key_id,created_at) "
						+ "VALUES (?,?,?,'KEY_ISSUE',1,10,1800,?,?,CAST(? AS timestamptz))";
		for(int i = 0; i < 60; i++)
		{
			jdbc.update(insert, UUID.randomUUID(), TENANT, target, "freetour",
						"synthetic-" + i, "2001-01-01T00:00:00Z");
		}
		jdbc.update(insert, UUID.randomUUID(), TENANT, target, null, null, "2000-01-01T00:00:00Z");
		String foreignTenant = "foreign-audit-" + UUID.randomUUID();
		UUID foreignCursor = UUID.randomUUID();
		jdbc.update("INSERT INTO target_guard (tenant_id,target_id,capacity) VALUES (?,?,1)", foreignTenant, target);
		jdbc.update(insert, foreignCursor, foreignTenant, target, "foreign-service", "foreign-key", "2001-01-01T00:00:00Z");
		try
		{
			String path = "/api/v1/admin/targets/" + target + "/service-keys/audit";
			var first = json.readTree(mvc.perform(get(path).header("Authorization", "Bearer "
					+ TOKEN)).andExpect(status().isOk()).andReturn().getResponse().getContentAsString()).path("data");
			assertThat(first.path("events").size()).isEqualTo(50);
			var second = json.readTree(mvc.perform(get(path).param("before", first.path("nextBefore").asText()).header("Authorization",
			                                                                                                           "Bearer "
					                                                                                                           + TOKEN)).andExpect(status().isOk()).andReturn().getResponse().getContentAsString()).path("data");
			assertThat(second.path("events").size()).isEqualTo(12);
			assertThat(second.path("nextBefore").isNull()).isTrue();
			var ids = new java.util.HashSet<String>();
			first.path("events").forEach(event -> ids.add(event.path("id").asText()));
			second.path("events").forEach(event -> ids.add(event.path("id").asText()));
			assertThat(ids).hasSize(62).doesNotContain(foreignCursor.toString());
			assertThat(second.path("events").get(11).path("serviceId").isNull()).isTrue();
			assertThat(second.path("events").get(11).path("keyId").isNull()).isTrue();
			var foreignPage = json.readTree(mvc.perform(get(path).param("before", foreignCursor.toString()).header("Authorization",
			                                                                                                       "Bearer "
					                                                                                                       + TOKEN)).andExpect(status().isOk()).andReturn().getResponse().getContentAsString()).path("data");
			assertThat(foreignPage.path("events").size()).isZero();
		}
		finally
		{
			jdbc.update("DELETE FROM admin_config_audit WHERE tenant_id=? AND target_id=?", foreignTenant, target);
			jdbc.update("DELETE FROM target_guard WHERE tenant_id=? AND target_id=?", foreignTenant, target);
		}
	}

	/**
	 * 서비스 키 폐기가 테넌트에 한정되고 감사되며 교체 키를 폐기하지 않는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void revokingServiceKeyIsTenantScopedAuditedAndDoesNotRevokeReplacement() throws Exception
	{
		String body = json.writeValueAsString(java.util.Map.of("targetId", target, "serviceId", "freetour", "capacity", 10, "useSeconds", 1800, "landingUrl", "http://127.0.0.1:8787/trafficgate/landing"));
		var created = json.readTree(mvc.perform(post("/api/v1/admin/targets").header("Authorization", "Bearer "
				+ TOKEN).header("Origin", ORIGIN).contentType(MediaType.APPLICATION_JSON).content(body)).andExpect(status().isOk()).andReturn().getResponse().getContentAsString()).path("data");
		String route = created.path("target").path("routeId").asText();
		String oldKey = created.path("keyId").asText(), oldSecret = created.path("serviceSecret").asText();
		String issue = json.writeValueAsString(java.util.Map.of("routeId", route, "serviceId", "freetour"));
		var replacement = json.readTree(mvc.perform(post(
				"/api/v1/admin/targets/" + target + "/service-keys").header("Authorization", "Bearer "
				+ TOKEN).header("Origin", ORIGIN).contentType(MediaType.APPLICATION_JSON).content(issue)).andExpect(status().isOk()).andReturn().getResponse().getContentAsString()).path("data");
		String path = "/api/v1/admin/targets/" + target + "/service-keys";
		var list = mvc.perform(get(path).header("Authorization", "Bearer "
				+ TOKEN)).andExpect(status().isOk()).andReturn().getResponse().getContentAsString();
		assertThat(list).contains(oldKey, replacement.path("keyId").asText()).doesNotContain(oldSecret, replacement.path("serviceSecret").asText(), digest(oldSecret));
		String revoke = json.writeValueAsString(java.util.Map.of("routeId", route, "serviceId", "freetour"));
		String revokePath = path + "/" + oldKey + "/revoke";
		String foreignTenant = "foreign-" + UUID.randomUUID(), foreignKey = "foreign-key";
		jdbc.update("INSERT INTO target_guard (tenant_id, target_id, capacity) VALUES (?, ?, 1)", foreignTenant, target);
		jdbc.update("INSERT INTO target_service_key (tenant_id, target_id, service_id, key_id, secret_hash) VALUES (?, ?, ?, ?, ?)", foreignTenant, target, "freetour", foreignKey, digest(oldSecret));
		try
		{
			assertThat(mvc.perform(get(path).header("Authorization", "Bearer "
					+ TOKEN)).andExpect(status().isOk()).andReturn().getResponse().getContentAsString()).doesNotContain(foreignKey);
			mvc.perform(post(path + "/" + foreignKey + "/revoke").header("Authorization", "Bearer "
					+ TOKEN).header("Origin", ORIGIN).contentType(MediaType.APPLICATION_JSON).content(revoke)).andExpect(status().isNotFound());
			assertThat(jdbc.queryForObject("SELECT active FROM target_service_key WHERE tenant_id=? AND target_id=? AND key_id=?", Boolean.class, foreignTenant, target, foreignKey)).isTrue();
		}
		finally
		{
			jdbc.update("DELETE FROM target_service_key WHERE tenant_id=? AND target_id=?", foreignTenant, target);
			jdbc.update("DELETE FROM target_guard WHERE tenant_id=? AND target_id=?", foreignTenant, target);
		}
		mvc.perform(post(revokePath).header("Origin", ORIGIN).contentType(MediaType.APPLICATION_JSON).content(revoke)).andExpect(status().isUnauthorized());
		mvc.perform(post(revokePath).header("Authorization", "Bearer "
				+ TOKEN).header("Origin", "http://attacker.test").contentType(MediaType.APPLICATION_JSON).content(revoke)).andExpect(status().isForbidden());
		mvc.perform(post(revokePath).header("Authorization", "Bearer "
				+ TOKEN).header("Origin", ORIGIN).contentType(MediaType.APPLICATION_JSON).content(json.writeValueAsString(java.util.Map.of("routeId", route, "serviceId", "' OR true --")))).andExpect(status().isBadRequest());
		mvc.perform(post(revokePath).header("Authorization", "Bearer "
				+ TOKEN).header("Origin", ORIGIN).contentType(MediaType.APPLICATION_JSON).content(json.writeValueAsString(java.util.Map.of("routeId", route, "serviceId", "another-service")))).andExpect(status().isNotFound());
		mvc.perform(post(revokePath).header("Authorization", "Bearer "
				+ TOKEN).header("Origin", ORIGIN).contentType(MediaType.APPLICATION_JSON).content(json.writeValueAsString(java.util.Map.of("routeId", UUID.randomUUID(), "serviceId", "freetour")))).andExpect(status().isNotFound());
		mvc.perform(post(revokePath).header("Authorization", "Bearer "
				+ TOKEN).header("Origin", ORIGIN).contentType(MediaType.APPLICATION_JSON).content(revoke)).andExpect(status().isOk());
		mvc.perform(post(revokePath).header("Authorization", "Bearer "
				+ TOKEN).header("Origin", ORIGIN).contentType(MediaType.APPLICATION_JSON).content(revoke)).andExpect(status().isNotFound());
		assertThat(jdbc.queryForObject("SELECT count(*) FROM admin_config_audit WHERE tenant_id=? AND target_id=? AND action='KEY_REVOKE' AND service_id=? AND key_id=?", Integer.class, TENANT, target, "freetour", oldKey)).isEqualTo(1);
		TenantContext.set(TENANT);
		try
		{
			assertThatThrownBy(() -> targetAuthentication.authenticate(target, "freetour", oldKey, oldSecret)).isInstanceOf(TargetAuthenticationException.class);
			targetAuthentication.authenticate(target, "freetour", replacement.path("keyId").asText(), replacement.path("serviceSecret").asText());
		}
		finally
		{
			TenantContext.clear();
		}
		assertThat(mvc.perform(get(path).header("Authorization", "Bearer "
				+ TOKEN)).andExpect(status().isOk()).andReturn().getResponse().getContentAsString()).doesNotContain(oldKey);
	}

	/**
	 * 키 폐기가 진행 중인 인증 트랜잭션을 기다리는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void revocationWaitsForInFlightAuthenticationTransaction() throws Exception
	{
		String body = json.writeValueAsString(java.util.Map.of("targetId", target, "serviceId", "freetour", "capacity", 10, "useSeconds", 1800, "landingUrl", "http://127.0.0.1:8787/trafficgate/landing"));
		var created = json.readTree(mvc.perform(post("/api/v1/admin/targets").header("Authorization", "Bearer "
				+ TOKEN).header("Origin", ORIGIN).contentType(MediaType.APPLICATION_JSON).content(body)).andExpect(status().isOk()).andReturn().getResponse().getContentAsString()).path("data");
		String key = created.path("keyId").asText(), secret = created.path("serviceSecret").asText();
		UUID route = UUID.fromString(created.path("target").path("routeId").asText());
		CountDownLatch locked = new CountDownLatch(1), release = new CountDownLatch(1), revokeStarted = new CountDownLatch(1);
		var threads = Executors.newFixedThreadPool(2);
		try
		{
			var authenticating = threads.submit(() ->
												{
													TenantContext.set(TENANT);
													try
													{
														transactions.executeWithoutResult(status ->
																						  {
																							  targetAuthentication.authenticate(target, "freetour", key, secret);
																							  locked.countDown();
																							  try
																							  {
																								  if(!release.await(5, TimeUnit.SECONDS))
																								  {
																									  throw new IllegalStateException("test timed out");
																								  }
																							  }
						                                                                      catch(InterruptedException exception)
																							  {
																								  Thread.currentThread().interrupt();
																								  throw new IllegalStateException(exception);
																							  }
																						  });
													}
				                                    finally
													{
														TenantContext.clear();
													}
												});
			assertThat(locked.await(5, TimeUnit.SECONDS)).isTrue();
			var revoking = threads.submit(() ->
										  {
											  TenantContext.set(TENANT);
											  try
											  {
												  revokeStarted.countDown();
												  adminTargets.revokeServiceKey(target, route, "freetour", key);
											  }
				                              finally
											  {
												  TenantContext.clear();
											  }
										  });
			assertThat(revokeStarted.await(5, TimeUnit.SECONDS)).isTrue();
			assertThatThrownBy(() -> revoking.get(200, TimeUnit.MILLISECONDS)).isInstanceOf(TimeoutException.class);
			release.countDown();
			authenticating.get(5, TimeUnit.SECONDS);
			revoking.get(5, TimeUnit.SECONDS);
			TenantContext.set(TENANT);
			try
			{
				assertThatThrownBy(() -> targetAuthentication.authenticate(target, "freetour", key, secret)).isInstanceOf(TargetAuthenticationException.class);
			}
			finally
			{
				TenantContext.clear();
			}
		}
		finally
		{
			release.countDown();
			threads.shutdownNow();
			threads.awaitTermination(5, TimeUnit.SECONDS);
		}
	}

	/**
	 * 활성 키 목록의 페이지 이동과 커서 검증을 확인한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void activeKeysArePagedAndCursorIsValidated() throws Exception
	{
		String body = json.writeValueAsString(java.util.Map.of("targetId", target, "serviceId", "freetour", "capacity", 10, "useSeconds", 1800, "landingUrl", "http://127.0.0.1:8787/trafficgate/landing"));
		mvc.perform(post("/api/v1/admin/targets").header("Authorization", "Bearer "
				+ TOKEN).header("Origin", ORIGIN).contentType(MediaType.APPLICATION_JSON).content(body)).andExpect(status().isOk());
		for(int i = 0; i < 52; i++)
		{
			jdbc.update("INSERT INTO target_service_key (tenant_id,target_id,service_id,key_id,secret_hash) VALUES (?,?,?,?,?)", TENANT, target, "freetour", String.format("synthetic-%03d", i), digest("synthetic secret"));
		}
		String path = "/api/v1/admin/targets/" + target + "/service-keys";
		var first = json.readTree(mvc.perform(get(path).header("Authorization", "Bearer "
				+ TOKEN)).andExpect(status().isOk()).andReturn().getResponse().getContentAsString()).path("data");
		assertThat(first.path("keys").size()).isEqualTo(50);
		String after = first.path("nextAfter").asText();
		var second = json.readTree(mvc.perform(get(path).param("after", after).header("Authorization", "Bearer "
				+ TOKEN)).andExpect(status().isOk()).andReturn().getResponse().getContentAsString()).path("data");
		assertThat(second.path("keys").size()).isEqualTo(3);
		assertThat(second.path("nextAfter").isNull()).isTrue();
		mvc.perform(get(path).param("after", "' OR true --").header("Authorization", "Bearer "
				+ TOKEN)).andExpect(status().isBadRequest());
		mvc.perform(get(path)).andExpect(status().isUnauthorized());
	}

	/**
	 * 서비스 키 폐기와 감사 기록이 함께 롤백되는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void revocationAndAuditRollBackTogether() throws Exception
	{
		String body = json.writeValueAsString(java.util.Map.of("targetId", target, "serviceId", "freetour", "capacity", 10, "useSeconds", 1800, "landingUrl", "http://127.0.0.1:8787/trafficgate/landing"));
		var created = json.readTree(mvc.perform(post("/api/v1/admin/targets").header("Authorization", "Bearer "
				+ TOKEN).header("Origin", ORIGIN).contentType(MediaType.APPLICATION_JSON).content(body)).andExpect(status().isOk()).andReturn().getResponse().getContentAsString()).path("data");
		UUID route = UUID.fromString(created.path("target").path("routeId").asText());
		String key = created.path("keyId").asText();
		TenantContext.set(TENANT);
		try
		{
			assertThatThrownBy(() -> transactions.executeWithoutResult(status ->
																	   {
																		   adminTargets.revokeServiceKey(target, route, "freetour", key);
																		   throw new IllegalStateException("synthetic transaction failure");
																	   })).isInstanceOf(IllegalStateException.class);
		}
		finally
		{
			TenantContext.clear();
		}
		assertThat(jdbc.queryForObject("SELECT active FROM target_service_key WHERE tenant_id=? AND target_id=? AND key_id=?", Boolean.class, TENANT, target, key)).isTrue();
		assertThat(jdbc.queryForObject("SELECT count(*) FROM admin_config_audit WHERE tenant_id=? AND target_id=? AND action='KEY_REVOKE'", Integer.class, TENANT, target)).isZero();
	}

	/**
	 * 서비스 키 발급과 감사 기록이 함께 롤백되는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void issuanceAndItsAuditRollBackTogether() throws Exception
	{
		String body = json.writeValueAsString(java.util.Map.of("targetId", target, "serviceId", "freetour", "capacity", 10, "useSeconds", 1800, "landingUrl", "http://127.0.0.1:8787/trafficgate/landing"));
		var created = json.readTree(mvc.perform(post("/api/v1/admin/targets").header("Authorization", "Bearer "
				+ TOKEN).header("Origin", ORIGIN).contentType(MediaType.APPLICATION_JSON).content(body)).andExpect(status().isOk()).andReturn().getResponse().getContentAsString()).path("data");
		UUID route = UUID.fromString(created.path("target").path("routeId").asText());
		TenantContext.set(TENANT);
		try
		{
			assertThatThrownBy(() -> transactions.executeWithoutResult(status ->
																	   {
																		   adminTargets.issueKey(target, route, "freetour");
																		   throw new IllegalStateException("synthetic transaction failure");
																	   })).isInstanceOf(IllegalStateException.class);
		}
		finally
		{
			TenantContext.clear();
		}
		assertThat(jdbc.queryForObject("SELECT count(*) FROM target_service_key WHERE tenant_id=? AND target_id=?", Integer.class, TENANT, target)).isEqualTo(1);
		assertThat(jdbc.queryForObject("SELECT count(*) FROM admin_config_audit WHERE tenant_id=? AND target_id=? AND action='KEY_ISSUE'", Integer.class, TENANT, target)).isZero();
	}

	/**
	 * 입장 주소가 없는 이전 경로에서도 키를 폐기할 수 있는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void keyCanBeRevokedForLegacyRouteWithoutLandingUrl() throws Exception
	{
		UUID route = UUID.randomUUID();
		jdbc.update("INSERT INTO target_guard (tenant_id,target_id,capacity) VALUES (?,?,1)", TENANT, target);
		jdbc.update("INSERT INTO public_gate_route (tenant_id,target_id,route_id) VALUES (?,?,?)", TENANT, target, route);
		jdbc.update("INSERT INTO target_service_key (tenant_id,target_id,service_id,key_id,secret_hash) VALUES (?,?,?,?,?)", TENANT, target, "freetour", "legacy-key", digest("synthetic legacy secret"));
		String request = json.writeValueAsString(java.util.Map.of("routeId", route, "serviceId", "freetour"));
		mvc.perform(post("/api/v1/admin/targets/" + target + "/service-keys/legacy-key/revoke").header("Authorization",
		                                                                                               "Bearer "
				                                                                                               + TOKEN).header("Origin", ORIGIN).contentType(MediaType.APPLICATION_JSON).content(request)).andExpect(status().isOk());
		assertThat(jdbc.queryForObject("SELECT active FROM target_service_key WHERE tenant_id=? AND target_id=? AND key_id='legacy-key'", Boolean.class, TENANT, target)).isFalse();
		assertThat(jdbc.queryForObject("SELECT count(*) FROM admin_config_audit WHERE tenant_id=? AND target_id=? AND action='KEY_REVOKE' AND landing_url IS NULL", Integer.class, TENANT, target)).isEqualTo(1);
	}

	/**
	 * 인증된 관리자만 표시된 시각 사고를 재개할 수 있는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void onlyAuthenticatedAdminCanResumeTheDisplayedClockIncident() throws Exception
	{
		String body = json.writeValueAsString(java.util.Map.of("targetId", target, "serviceId", "freetour", "capacity", 10, "useSeconds", 1800, "landingUrl", "http://127.0.0.1:8787/trafficgate/landing"));
		mvc.perform(post("/api/v1/admin/targets").header("Authorization", "Bearer "
				+ TOKEN).header("Origin", ORIGIN).contentType(MediaType.APPLICATION_JSON).content(body)).andExpect(status().isOk());
		worker.runTenantOnce(TENANT);
		jdbc.update("UPDATE target_guard SET clock_checked_at=clock_timestamp()-interval '130 seconds' WHERE tenant_id=? AND target_id=?", TENANT, target);
		worker.runTenantOnce(TENANT);
		UUID incident = jdbc.queryForObject("SELECT clock_incident_id FROM target_guard WHERE tenant_id=? AND target_id=?", UUID.class, TENANT, target);
		mvc.perform(get("/api/v1/admin/targets").header("Authorization", "Bearer "
				+ TOKEN)).andExpect(status().isOk()).andExpect(jsonPath("$.data[0].state").value("TIME_BLOCKED")).andExpect(jsonPath("$.data[0].clockIncidentId").value(incident.toString())).andExpect(jsonPath("$.data[0].clockCheckedAt").isNotEmpty()).andExpect(jsonPath("$.data[0].clockBlockedAt").isNotEmpty());
		String path = "/api/v1/admin/targets/" + target + "/clock-resume";
		String request = json.writeValueAsString(java.util.Map.of("incidentId", incident));
		mvc.perform(post(path).header("Origin", ORIGIN).contentType(MediaType.APPLICATION_JSON).content(request)).andExpect(status().isUnauthorized());
		mvc.perform(post(path).header("Authorization", "Bearer "
				+ TOKEN).header("Origin", "http://attacker.test").contentType(MediaType.APPLICATION_JSON).content(request)).andExpect(status().isForbidden());
		mvc.perform(post(path).header("Authorization", "Bearer "
				+ TOKEN).header("Origin", ORIGIN).contentType(MediaType.APPLICATION_JSON).content(json.writeValueAsString(java.util.Map.of("incidentId", UUID.randomUUID())))).andExpect(status().isConflict());
		mvc.perform(post(path).header("Authorization", "Bearer "
				+ TOKEN).header("Origin", ORIGIN).contentType(MediaType.APPLICATION_JSON).content(request)).andExpect(status().isOk());
		mvc.perform(post(path).header("Authorization", "Bearer "
				+ TOKEN).header("Origin", ORIGIN).contentType(MediaType.APPLICATION_JSON).content(request)).andExpect(status().isConflict());
		assertThat(jdbc.queryForObject("SELECT count(*) FROM clock_recovery_event WHERE tenant_id=? AND target_id=? AND incident_id=?", Integer.class, TENANT, target, incident)).isEqualTo(1);
	}

	/**
	 * 새 빈 대상이 첫 Redis 초기화 전에도 재개될 수 있는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void aNewEmptyTargetCanResumeEvenBeforeItsFirstRedisInitialization() throws Exception
	{
		String body = json.writeValueAsString(java.util.Map.of("targetId", target, "serviceId", "freetour", "capacity", 10, "useSeconds", 1800, "landingUrl", "http://127.0.0.1:8787/trafficgate/landing"));
		mvc.perform(post("/api/v1/admin/targets").header("Authorization", "Bearer "
				+ TOKEN).header("Origin", ORIGIN).contentType(MediaType.APPLICATION_JSON).content(body)).andExpect(status().isOk());
		jdbc.update("UPDATE target_guard SET clock_checked_at=clock_timestamp()-interval '130 seconds' WHERE tenant_id=? AND target_id=?", TENANT, target);
		worker.runTenantOnce(TENANT);
		UUID incident = jdbc.queryForObject("SELECT clock_incident_id FROM target_guard WHERE tenant_id=? AND target_id=?", UUID.class, TENANT, target);
		String request = json.writeValueAsString(java.util.Map.of("incidentId", incident));
		mvc.perform(post("/api/v1/admin/targets/" + target + "/clock-resume").header("Authorization", "Bearer "
				+ TOKEN).header("Origin", ORIGIN).contentType(MediaType.APPLICATION_JSON).content(request)).andExpect(status().isOk());
		worker.runTenantOnce(TENANT);
		assertThat(jdbc.queryForObject("SELECT state FROM target_guard WHERE tenant_id=? AND target_id=?", String.class, TENANT, target)).isEqualTo("RUNNING");
	}

	/**
	 * 관리자가 대기 한도를 켤 수 있고 이전 형식의 수정이 설정을 보존하는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void adminCanEnableLimitsAndOlderUpdatesPreserveTheirState() throws Exception
	{
		String body = json.writeValueAsString(java.util.Map.of("targetId", target, "serviceId", "freetour", "capacity", 10, "useSeconds", 1800, "landingUrl", "http://127.0.0.1:8787/trafficgate/landing"));
		var response = mvc.perform(post("/api/v1/admin/targets").header("Authorization", "Bearer "
				+ TOKEN).header("Origin", ORIGIN).contentType(MediaType.APPLICATION_JSON).content(body)).andExpect(status().isOk()).andReturn();
		String route = json.readTree(response.getResponse().getContentAsString()).path("data").path("target").path("routeId").asText();
		String badGrace = json.writeValueAsString(java.util.Map.of("routeId", route, "expectedVersion", 1, "capacity", 10, "useSeconds", 1800, "landingUrl", "http://127.0.0.1:8787/trafficgate/landing", "presenceDisconnectEnabled", true, "presenceGraceSeconds", 4));
		mvc.perform(put("/api/v1/admin/targets/" + target).header("Authorization", "Bearer "
				+ TOKEN).header("Origin", ORIGIN).contentType(MediaType.APPLICATION_JSON).content(badGrace)).andExpect(status().isBadRequest());
		String enable = json.writeValueAsString(java.util.Map.of("routeId", route, "expectedVersion", 1, "capacity", 10, "maxWaiting", 25, "waitingLimitEnabled", true, "useSeconds", 1800, "landingUrl", "http://127.0.0.1:8787/trafficgate/landing", "presenceDisconnectEnabled", true, "presenceGraceSeconds", 45));
		mvc.perform(put("/api/v1/admin/targets/" + target).header("Authorization", "Bearer "
				+ TOKEN).header("Origin", ORIGIN).contentType(MediaType.APPLICATION_JSON).content(enable)).andExpect(status().isOk());
		assertThat(jdbc.queryForObject("SELECT waiting_limit_enabled FROM target_guard WHERE tenant_id = ? AND target_id = ?", Boolean.class, TENANT, target)).isTrue();
		assertThat(jdbc.queryForObject("SELECT waiting_limit_enabled FROM admin_config_audit WHERE tenant_id = ? AND target_id = ? AND action = 'UPDATE'", Boolean.class, TENANT, target)).isTrue();
		assertThat(jdbc.queryForObject("SELECT presence_disconnect_enabled FROM target_guard WHERE tenant_id = ? AND target_id = ?", Boolean.class, TENANT, target)).isTrue();
		assertThat(jdbc.queryForObject("SELECT presence_grace_seconds FROM admin_config_audit WHERE tenant_id = ? AND target_id = ? AND action = 'UPDATE'", Integer.class, TENANT, target)).isEqualTo(45);
		String legacyUpdate = json.writeValueAsString(java.util.Map.of("routeId", route, "expectedVersion", 2, "capacity", 10, "useSeconds", 900, "landingUrl", "http://127.0.0.1:8787/trafficgate/landing"));
		mvc.perform(put("/api/v1/admin/targets/" + target).header("Authorization", "Bearer "
				+ TOKEN).header("Origin", ORIGIN).contentType(MediaType.APPLICATION_JSON).content(legacyUpdate)).andExpect(status().isOk());
		assertThat(jdbc.queryForObject("SELECT waiting_limit_enabled FROM target_guard WHERE tenant_id = ? AND target_id = ?", Boolean.class, TENANT, target)).isTrue();
		assertThat(jdbc.queryForObject("SELECT max_waiting FROM target_guard WHERE tenant_id = ? AND target_id = ?", Integer.class, TENANT, target)).isEqualTo(25);
		assertThat(jdbc.queryForObject("SELECT presence_disconnect_enabled FROM target_guard WHERE tenant_id = ? AND target_id = ?", Boolean.class, TENANT, target)).isTrue();
		assertThat(jdbc.queryForObject("SELECT presence_grace_seconds FROM target_guard WHERE tenant_id = ? AND target_id = ?", Integer.class, TENANT, target)).isEqualTo(45);
	}

	/**
	 * 정원을 낮춰도 기존 예약을 유지하고 추가 승격을 막는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void reducingCapacityKeepsReservationsAndBlocksFurtherPromotion() throws Exception
	{
		String body = json.writeValueAsString(java.util.Map.of("targetId", target, "serviceId", "freetour", "capacity", 2, "useSeconds", 1800, "landingUrl", "http://127.0.0.1:8787/trafficgate/landing"));
		var response = mvc.perform(post("/api/v1/admin/targets").header("Authorization", "Bearer "
				+ TOKEN).header("Origin", ORIGIN).contentType(MediaType.APPLICATION_JSON).content(body)).andExpect(status().isOk()).andReturn();
		String route = json.readTree(response.getResponse().getContentAsString()).path("data").path("target").path("routeId").asText();
		worker.runTenantOnce(TENANT);
		TenantContext.set(TENANT);
		try
		{
			for(String visitor : List.of("visitor-a", "visitor-b"))
			{
				coordinator.register(target, visitor);
				coordinator.dispatchNext(target);
				assertThat(coordinator.promoteNext(target)).isPresent();
				coordinator.dispatchNext(target);
			}
		}
		finally
		{
			TenantContext.clear();
		}
		String update = json.writeValueAsString(java.util.Map.of("routeId", route, "expectedVersion", 1, "capacity", 1, "useSeconds", 1800, "landingUrl", "http://127.0.0.1:8787/trafficgate/landing"));
		mvc.perform(put("/api/v1/admin/targets/" + target).header("Authorization", "Bearer "
				+ TOKEN).header("Origin", ORIGIN).contentType(MediaType.APPLICATION_JSON).content(update)).andExpect(status().isOk());
		TenantContext.set(TENANT);
		try
		{
			coordinator.register(target, "visitor-c");
			coordinator.dispatchNext(target);
			assertThat(coordinator.promoteNext(target)).isEmpty();
		}
		finally
		{
			TenantContext.clear();
		}
		assertThat(jdbc.queryForObject("SELECT count(*) FROM queue_entry WHERE tenant_id = ? AND target_id = ? AND status = 'RESERVED'", Integer.class, TENANT, target)).isEqualTo(2);
	}

	/**
	 * 시험용 문자열의 SHA-256 해시를 계산한다.
	 *
	 * @param text 해시할 문자열
	 * @return 16진수 해시
	 * @throws IllegalStateException 해시 계산에 실패했을 때
	 */
	private static String digest(String text)
	{
		try
		{
			return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(text.getBytes(StandardCharsets.UTF_8)));
		}
		catch(Exception e)
		{
			throw new IllegalStateException(e);
		}
	}
}
