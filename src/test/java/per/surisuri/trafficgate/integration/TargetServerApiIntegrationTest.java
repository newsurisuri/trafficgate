/*
 * @(#)TargetServerApiIntegrationTest.java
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
import org.junit.jupiter.api.io.TempDir;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.http.MediaType;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.web.servlet.MockMvc;
import per.surisuri.trafficgate.application.queue.AdminTargetService;
import per.surisuri.trafficgate.application.queue.AdmissionService;
import per.surisuri.trafficgate.application.queue.QueueCoordinator;
import per.surisuri.trafficgate.application.queue.QueueWorker;
import per.surisuri.trafficgate.application.queue.TargetHealthUnavailableException;
import per.surisuri.trafficgate.common.tenant.TenantContext;
import per.surisuri.trafficgate.domain.queue.PresenceCredentialPort;
import per.surisuri.trafficgate.external.redis.QueueRedisKeys;
import per.surisuri.trafficgate.external.security.GateRouteSigner;
import tools.jackson.databind.ObjectMapper;

import java.net.ServerSocket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/**
 * 실제 저장소를 이용해 대상 서비스 API의 인증과 입장 경계를 검증한다.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-03
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT, properties = {"trafficgate.public.origin=https://gate.test", "trafficgate.public.route-key-id=test-key", "trafficgate.public.route-signing-key=AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=", "trafficgate.public.visitor-hmac-key=AQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQE=", "trafficgate.security.code-encryption-key=AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=", "trafficgate.security.presence-signing-key=AQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQE=", "trafficgate.worker.auto-promote=false", "trafficgate.public.rate-limit-per-client=2", "trafficgate.target.require-https=false"})
@AutoConfigureMockMvc
@EnabledIfEnvironmentVariable(named = "TRAFFICGATE_INTEGRATION_TESTS", matches = "true")
class TargetServerApiIntegrationTest
{
	/**
	 * 시험용 대상 서비스 비밀.
	 */
	private static final String SECRET = "synthetic-service-secret-for-test-only-123456";
	/**
	 * HTTP API를 검증할 시험 클라이언트.
	 */
	@Autowired
	private MockMvc mvc;
	/**
	 * 시험 요청과 응답의 JSON 처리기.
	 */
	@Autowired
	private ObjectMapper json;
	/**
	 * 공개 경로 토큰 서명 및 검증기.
	 */
	@Autowired
	private GateRouteSigner signer;
	/**
	 * 입장 연결 자격 발급·검증 계약.
	 */
	@Autowired
	private PresenceCredentialPort presenceCredentials;
	/**
	 * 대기열 대상 처리 작업자.
	 */
	@Autowired
	private QueueWorker worker;
	/**
	 * 대기열 등록·조회·승격 조정자.
	 */
	@Autowired
	private QueueCoordinator coordinator;
	/**
	 * 입장 발급·교환·검증 서비스.
	 */
	@Autowired
	private AdmissionService admissions;
	/**
	 * 관리 대상과 서비스 키 처리 서비스.
	 */
	@Autowired
	private AdminTargetService adminTargets;
	/**
	 * 시험에 사용할 DB 조회·수정 템플릿.
	 */
	@Autowired
	private JdbcTemplate jdbc;
	/**
	 * 시험에 사용할 Redis 접근 템플릿.
	 */
	@Autowired
	private StringRedisTemplate redis;
	/**
	 * 시험용 서버 포트.
	 */
	@LocalServerPort
	private int port;
	/**
	 * 시험용 임시 디렉터리.
	 */
	@TempDir
	Path temporary;
	/**
	 * 시험 대상이 속한 테넌트 식별자.
	 */
	private String tenant;
	/**
	 * 시험 대상 식별자.
	 */
	private String target;
	/**
	 * 시험에서 사용할 Gate API 경로.
	 */
	private String path;
	/**
	 * 시험용 입장 코드.
	 */
	private String code;
	/**
	 * 시험용 대기열 항목 식별자.
	 */
	private UUID entry;
	/**
	 * 시험에 사용하는 공개 경로 식별자.
	 */
	private UUID route;

	/**
	 * 대상과 대기 항목 및 시험용 인증 자격을 준비한다.
	 *
	 * @throws Exception 시험 자료 준비에 실패했을 때
	 */
	@BeforeEach
	void setUp() throws Exception
	{
		tenant = UUID.randomUUID().toString();
		target = UUID.randomUUID().toString();
		route = UUID.randomUUID();
		jdbc.update("INSERT INTO target_guard (tenant_id, target_id, capacity) VALUES (?, ?, 1)", tenant, target);
		jdbc.update("INSERT INTO public_gate_route (tenant_id, target_id, route_id) VALUES (?, ?, ?)", tenant, target, route);
		jdbc.update("INSERT INTO target_service_key (tenant_id, target_id, service_id, key_id, secret_hash) VALUES (?, ?, ?, ?, ?)", tenant, target, "shop", "key-1", digest(SECRET));
		worker.runTenantOnce(tenant);
		TenantContext.set(tenant);
		try
		{
			try
			{
				entry = coordinator.register(target, "visitor-a");
			}
			catch(TargetHealthUnavailableException failure)
			{
				try
				{
					var guard = jdbc.queryForMap(
							"SELECT state, COALESCE(health_valid_until > clock_timestamp(), false) AS healthy, "
									+ "next_operation_sequence = applied_sequence AS synchronized FROM target_guard WHERE tenant_id=? AND target_id=?", tenant, target);
					throw new AssertionError(
							"initial target health unavailable; guard after failure=" + guard, failure);
				}
				catch(org.springframework.dao.DataAccessException diagnosticFailure)
				{
					failure.addSuppressed(diagnosticFailure);
					throw failure;
				}
			}
			coordinator.dispatchNext(target);
			coordinator.promoteNext(target);
			coordinator.dispatchNext(target);
			code = admissions.claim(target, entry, "visitor-a", "claim-key").code();
		}
		finally
		{
			TenantContext.clear();
		}
		path = "/api/v1/gates/" + signer.issue(tenant, target, route, Instant.now().plusSeconds(600)) + "/target";
	}

	/**
	 * 시험 자료와 테넌트 문맥을 정리한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@AfterEach
	void cleanUp() throws Exception
	{
		TenantContext.clear();
		for(long epoch = 1; epoch <= 8; epoch++)
		{
			QueueRedisKeys keys = QueueRedisKeys.of(tenant, target, epoch);
			redis.delete(List.of(keys.metadata(), keys.waiting()));
		}
		jdbc.update("DELETE FROM public_gate_route WHERE tenant_id = ? AND target_id = ?", tenant, target);
		jdbc.update("DELETE FROM queue_recovery_event WHERE tenant_id = ? AND target_id = ?", tenant, target);
		jdbc.update("DELETE FROM queue_outbox WHERE tenant_id = ? AND target_id = ?", tenant, target);
		jdbc.update("DELETE FROM queue_entry WHERE tenant_id = ? AND target_id = ?", tenant, target);
		jdbc.update("DELETE FROM target_service_key WHERE tenant_id = ? AND target_id = ?", tenant, target);
		jdbc.update("DELETE FROM admin_config_audit WHERE tenant_id = ? AND target_id = ?", tenant, target);
		jdbc.update("DELETE FROM target_guard WHERE tenant_id = ? AND target_id = ?", tenant, target);
		String tag = digest(tenant);
		for(String prefix : List.of("trafficgate:rate:{" + tag + "}:", "trafficgate:target-rate:{" + tag + "}:"))
		{
			redis.delete(List.of(prefix + "tenant", prefix + "client:" + digest("127.0.0.1")));
		}
	}

	/**
	 * 인증된 대상 서버의 코드 교환과 입장 검증 및 종료를 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void authenticatedTargetCanExchangeVerifyAndRelease() throws Exception
	{
		String first = exchange("exchange-key");
		assertThat(json.readTree(first).path("data").path("admissionId").asText()).isEqualTo(entry.toString());
		assertThat(exchange("exchange-key")).isEqualTo(first);
		mvc.perform(auth(post(path + "/codes/exchange")).header("Idempotency-Key", "another-key")
				            .contentType(MediaType.APPLICATION_JSON).content("{\"code\":\"" + code + "\"}"))
				.andExpect(status().isConflict());
		mvc.perform(auth(post(path + "/admissions/" + entry + "/verify"))).andExpect(status().isOk())
				.andExpect(jsonPath("$.data.admissionId").value(entry.toString()));
		mvc.perform(auth(post(path + "/admissions/" + entry + "/release"))).andExpect(status().isOk());
		mvc.perform(auth(post(path + "/admissions/" + entry + "/release"))).andExpect(status().isOk());
		mvc.perform(auth(post(path + "/admissions/" + entry + "/verify"))).andExpect(status().isForbidden());
	}

	/**
	 * 입장 연결 자격 발급에 활성 입장과 대상 인증이 필요한지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void presenceCredentialRequiresAnActiveAdmissionAndTargetServiceAuthentication() throws Exception
	{
		jdbc.update("UPDATE public_gate_route SET landing_url = 'https://shop.example/landing' WHERE tenant_id = ? AND target_id = ?", tenant, target);
		String endpoint = path + "/admissions/" + entry + "/presence-credential";
		mvc.perform(post(endpoint)).andExpect(status().isUnauthorized());
		mvc.perform(auth(post(endpoint))).andExpect(status().isForbidden());
		exchange("exchange-key");
		var response = mvc.perform(auth(post(endpoint))).andExpect(status().isOk())
				.andExpect(jsonPath("$.data.credential").isString()).andReturn();
		assertThat(response.getResponse().getHeader("Cache-Control")).contains("no-store");
		String token = json.readTree(response.getResponse().getContentAsString()).path("data").path("credential")
				.asText();
		String routeToken = path.substring("/api/v1/gates/".length(), path.length() - "/target".length());
		var route = signer.verify(routeToken);
		var claims = presenceCredentials.verify(token, route, "https://shop.example");
		assertThat(claims.admissionId()).isEqualTo(entry);
		assertThat(claims.epoch()).isEqualTo(jdbc.queryForObject("SELECT epoch FROM target_guard WHERE tenant_id = ? AND target_id = ?", Long.class, tenant, target));
		assertThat(claims.expiresAt()).isBeforeOrEqualTo(jdbc.queryForObject("SELECT active_until FROM queue_entry WHERE tenant_id = ? AND target_id = ? AND id = ?", java.sql.Timestamp.class, tenant, target, entry)
				                                                 .toInstant());
		mvc.perform(auth(post(path + "/admissions/" + entry + "/release"))).andExpect(status().isOk());
		mvc.perform(auth(post(endpoint))).andExpect(status().isForbidden());
	}

	/**
	 * 방문자 쿠키나 잘못된 서비스 키로 코드를 교환할 수 없는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void visitorCookieAndInvalidServiceKeysCannotExchange() throws Exception
	{
		mvc.perform(post(
						path + "/codes/exchange").cookie(new jakarta.servlet.http.Cookie("__Host-trafficgate-visitor", "x"))
				            .header("Origin", "https://gate.test").header("Idempotency-Key", "exchange-key")
				            .contentType(MediaType.APPLICATION_JSON).content("{\"code\":\"" + code + "\"}"))
				.andExpect(status().isUnauthorized());
		mvc.perform(post(
				path + "/codes/exchange").header("Authorization", "Bearer wrong-secret-that-is-long-enough-for-testing")
				            .header("X-TrafficGate-Service", "shop").header("X-TrafficGate-Key-Id", "key-1")
				            .header("Idempotency-Key", "exchange-key").contentType(MediaType.APPLICATION_JSON)
				            .content("{\"code\":\"" + code + "\"}")).andExpect(status().isUnauthorized());
		assertThat(jdbc.queryForObject("SELECT status FROM queue_entry WHERE tenant_id = ? AND target_id = ? AND id = ?", String.class, tenant, target, entry)).isEqualTo("RESERVED");
	}

	/**
	 * 폐기된 키 또는 Redis 유실 시 요청을 거부하는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void revokedKeyAndLostRedisFailClosed() throws Exception
	{
		exchange("exchange-key");
		jdbc.update("UPDATE target_service_key SET active = false WHERE tenant_id = ? AND target_id = ? AND key_id = 'key-1'", tenant, target);
		mvc.perform(auth(post(path + "/admissions/" + entry + "/verify"))).andExpect(status().isUnauthorized());
		mvc.perform(auth(post(path + "/admissions/" + entry + "/presence-credential")))
				.andExpect(status().isUnauthorized());
		jdbc.update("UPDATE target_service_key SET active = true WHERE tenant_id = ? AND target_id = ? AND key_id = 'key-1'", tenant, target);
		long epoch = jdbc.queryForObject("SELECT epoch FROM target_guard WHERE tenant_id = ? AND target_id = ?", Long.class, tenant, target);
		redis.delete(QueueRedisKeys.of(tenant, target, epoch).metadata());
		mvc.perform(auth(post(path + "/admissions/" + entry + "/verify"))).andExpect(status().isServiceUnavailable());
		mvc.perform(auth(post(path + "/admissions/" + entry + "/presence-credential")))
				.andExpect(status().isServiceUnavailable());
	}

	/**
	 * 만료된 코드로 입장을 활성화할 수 없는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void expiredCodeCannotActivateAnAdmission() throws Exception
	{
		jdbc.update("UPDATE queue_entry SET exchange_until = clock_timestamp() - interval '1 second' WHERE tenant_id = ? AND target_id = ? AND id = ?", tenant, target, entry);
		mvc.perform(auth(post(path + "/codes/exchange")).header("Idempotency-Key", "exchange-key")
				            .contentType(MediaType.APPLICATION_JSON).content("{\"code\":\"" + code + "\"}"))
				.andExpect(status().isForbidden());
		assertThat(jdbc.queryForObject("SELECT status FROM queue_entry WHERE tenant_id = ? AND target_id = ? AND id = ?", String.class, tenant, target, entry)).isEqualTo("RESERVED");
	}

	/**
	 * 서로 다른 멱등 키의 동시 교환에서 하나만 성공하는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void competingExchangeKeysHaveOneWinner() throws Exception
	{
		CountDownLatch start = new CountDownLatch(1);
		var executor = Executors.newFixedThreadPool(2);
		try
		{
			var first = executor.submit(() -> exchangeStatusAfter(start, "exchange-a"));
			var second = executor.submit(() -> exchangeStatusAfter(start, "exchange-b"));
			start.countDown();
			assertThat(List.of(first.get(10, TimeUnit.SECONDS), second.get(10, TimeUnit.SECONDS))).containsExactlyInAnyOrder(200, 409);
		}
		finally
		{
			executor.shutdownNow();
			executor.awaitTermination(5, TimeUnit.SECONDS);
		}
	}

	/**
	 * 형식이 잘못되거나 크기 제한을 넘는 입력을 거부하는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void malformedOrOversizedInputsAreRejected() throws Exception
	{
		mvc.perform(auth(post(path + "/codes/exchange")).header("Idempotency-Key", "exchange-key")
				            .contentType(MediaType.APPLICATION_JSON).content("{\"code\":\"bad\"}"))
				.andExpect(status().isBadRequest());
		mvc.perform(auth(post(path + "/codes/exchange")).header("Idempotency-Key", "exchange-key")
				            .contentType(MediaType.APPLICATION_JSON).content("x".repeat(1025)))
				.andExpect(status().isPayloadTooLarge());
	}

	/**
	 * 공개 요청 제한이 대상 검증 한도를 소모하지 않는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void publicRateLimitDoesNotConsumeTargetVerificationBudget() throws Exception
	{
		String gatePath = path.substring(0, path.length() - "/target".length());
		mvc.perform(get(gatePath + "/visitor")).andExpect(status().isOk());
		mvc.perform(get(gatePath + "/visitor")).andExpect(status().isOk());
		mvc.perform(get(gatePath + "/visitor")).andExpect(status().isTooManyRequests());
		exchange("exchange-key");
		mvc.perform(auth(post(path + "/admissions/" + entry + "/verify"))).andExpect(status().isOk());
	}

	/**
	 * 대상 서버가 다른 테넌트의 입장 코드를 사용하지 못하는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void targetCannotUseAnotherTenantsAdmissionCode() throws Exception
	{
		String otherTenant = UUID.randomUUID().toString();
		String otherTarget = UUID.randomUUID().toString();
		UUID otherRoute = UUID.randomUUID();
		jdbc.update("INSERT INTO target_guard (tenant_id, target_id, capacity) VALUES (?, ?, 1)", otherTenant, otherTarget);
		jdbc.update("INSERT INTO public_gate_route (tenant_id, target_id, route_id) VALUES (?, ?, ?)", otherTenant, otherTarget, otherRoute);
		jdbc.update("INSERT INTO target_service_key (tenant_id, target_id, service_id, key_id, secret_hash) VALUES (?, ?, ?, ?, ?)", otherTenant, otherTarget, "shop", "key-1", digest(SECRET));
		try
		{
			worker.runTenantOnce(otherTenant);
			String otherPath = "/api/v1/gates/" + signer.issue(otherTenant, otherTarget, otherRoute, Instant.now()
					.plusSeconds(600)) + "/target";
			mvc.perform(auth(post(otherPath + "/codes/exchange")).header("Idempotency-Key", "exchange-key")
					            .contentType(MediaType.APPLICATION_JSON).content("{\"code\":\"" + code + "\"}"))
					.andExpect(status().isForbidden());
			assertThat(jdbc.queryForObject("SELECT status FROM queue_entry WHERE tenant_id = ? AND target_id = ? AND id = ?", String.class, tenant, target, entry)).isEqualTo("RESERVED");
		}
		finally
		{
			for(long epoch = 1; epoch <= 4; epoch++)
			{
				QueueRedisKeys keys = QueueRedisKeys.of(otherTenant, otherTarget, epoch);
				redis.delete(List.of(keys.metadata(), keys.waiting()));
			}
			jdbc.update("DELETE FROM public_gate_route WHERE tenant_id = ? AND target_id = ?", otherTenant, otherTarget);
			jdbc.update("DELETE FROM queue_recovery_event WHERE tenant_id = ? AND target_id = ?", otherTenant, otherTarget);
			jdbc.update("DELETE FROM target_service_key WHERE tenant_id = ? AND target_id = ?", otherTenant, otherTarget);
			jdbc.update("DELETE FROM target_guard WHERE tenant_id = ? AND target_id = ?", otherTenant, otherTarget);
			String prefix = "trafficgate:target-rate:{" + digest(otherTenant) + "}:";
			redis.delete(List.of(prefix + "tenant", prefix + "client:" + digest("127.0.0.1")));
		}
	}

	/**
	 * 같은 테넌트라도 다른 대상의 입장 코드를 사용하지 못하는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void targetCannotUseAnotherTargetAdmissionCodeInSameTenant() throws Exception
	{
		String otherTarget = UUID.randomUUID().toString();
		UUID otherRoute = UUID.randomUUID();
		jdbc.update("INSERT INTO target_guard (tenant_id, target_id, capacity) VALUES (?, ?, 1)", tenant, otherTarget);
		jdbc.update("INSERT INTO public_gate_route (tenant_id, target_id, route_id) VALUES (?, ?, ?)", tenant, otherTarget, otherRoute);
		jdbc.update("INSERT INTO target_service_key (tenant_id, target_id, service_id, key_id, secret_hash) VALUES (?, ?, ?, ?, ?)", tenant, otherTarget, "shop", "key-1", digest(SECRET));
		try
		{
			worker.runTenantOnce(tenant);
			String otherPath = "/api/v1/gates/" + signer.issue(tenant, otherTarget, otherRoute, Instant.now()
					.plusSeconds(600)) + "/target";
			mvc.perform(auth(post(otherPath + "/codes/exchange")).header("Idempotency-Key", "exchange-key")
					            .contentType(MediaType.APPLICATION_JSON).content("{\"code\":\"" + code + "\"}"))
					.andExpect(status().isForbidden());
		}
		finally
		{
			for(long epoch = 1; epoch <= 4; epoch++)
			{
				QueueRedisKeys keys = QueueRedisKeys.of(tenant, otherTarget, epoch);
				redis.delete(List.of(keys.metadata(), keys.waiting()));
			}
			jdbc.update("DELETE FROM public_gate_route WHERE tenant_id = ? AND target_id = ?", tenant, otherTarget);
			jdbc.update("DELETE FROM queue_recovery_event WHERE tenant_id = ? AND target_id = ?", tenant, otherTarget);
			jdbc.update("DELETE FROM target_service_key WHERE tenant_id = ? AND target_id = ?", tenant, otherTarget);
			jdbc.update("DELETE FROM target_guard WHERE tenant_id = ? AND target_id = ?", tenant, otherTarget);
		}
	}

	/**
	 * 실제 HTTP 요청으로 대상 서버의 코드 교환을 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void targetCanExchangeThroughRealHttp() throws Exception
	{
		var request = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + path + "/codes/exchange"))
				.header("Authorization", "Bearer " + SECRET).header("X-TrafficGate-Service", "shop")
				.header("X-TrafficGate-Key-Id", "key-1").header("Idempotency-Key", "exchange-key")
				.header("Content-Type", "application/json").POST(HttpRequest.BodyPublishers.ofString(
						"{\"code\":\"" + code + "\"}")).build();
		var response = HttpClient.newHttpClient().send(request, HttpResponse.BodyHandlers.ofString());
		assertThat(response.statusCode()).isEqualTo(200);
		assertThat(json.readTree(response.body()).path("data").path("admissionId")
				           .asText()).isEqualTo(entry.toString());
	}

	/**
	 * 빌드된 freetour Worker가 실제 Gate에 연결되는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	@EnabledIfEnvironmentVariable(named = "TRAFFICGATE_FREETOUR_TESTS", matches = "true")
	void builtFreetourWorkerConnectsToRealGate() throws Exception
	{
		int targetPort;
		try(ServerSocket socket = new ServerSocket(0))
		{
			targetPort = socket.getLocalPort();
		}
		String targetOrigin = "http://127.0.0.1:" + targetPort;
		String routeToken = path.substring("/api/v1/gates/".length(), path.length() - "/target".length());
		var command = new ArrayList<>(List.of("node", "--import", "./scripts/sites-env.mjs", "./node_modules/wrangler/bin/wrangler.js", "dev", "--config", "dist/server/wrangler.json", "--local", "--persist-to", ".wrangler/test-state", "--ip", "127.0.0.1", "--port", Integer.toString(targetPort), "--inspector-port", "0"));
		for(String value : List.of(
				"TRAFFICGATE_GATE_ORIGIN:http://127.0.0.1:" + port, "TRAFFICGATE_ALLOW_INSECURE_LOCAL:true",
				"TRAFFICGATE_ROUTE_TOKEN:" + routeToken, "TRAFFICGATE_SERVICE_ID:shop", "TRAFFICGATE_KEY_ID:key-1",
				"TRAFFICGATE_SERVICE_SECRET:"
						+ SECRET, "TRAFFICGATE_SESSION_KEY:AQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQE="))
		{
			command.add("--var");
			command.add(value);
		}
		Process process = new ProcessBuilder(command).directory(new java.io.File("integrations/freetour-local"))
				.redirectOutput(ProcessBuilder.Redirect.DISCARD).redirectError(ProcessBuilder.Redirect.DISCARD).start();
		HttpClient client = HttpClient.newBuilder().connectTimeout(java.time.Duration.ofSeconds(1)).build();
		try
		{
			boolean ready = false;
			for(int i = 0; i < 100; i++)
			{
				if(!process.isAlive())
				{
					throw new IllegalStateException("freetour Worker exited during startup");
				}
				try
				{
					if(client.send(HttpRequest.newBuilder(URI.create(targetOrigin + "/styles.css")).GET()
							               .build(), HttpResponse.BodyHandlers.discarding()).statusCode() == 200)
					{
						ready = true;
						break;
					}
				}
				catch(java.io.IOException ignored)
				{
					Thread.sleep(200);
				}
			}
			assertThat(ready).isTrue();
			var direct = client.send(HttpRequest.newBuilder(URI.create(targetOrigin + "/planner.html")).GET()
					                         .build(), HttpResponse.BodyHandlers.discarding());
			assertThat(direct.statusCode()).isEqualTo(401);
			var landing = client.send(HttpRequest.newBuilder(URI.create(
							targetOrigin + "/trafficgate/landing?code=" + code)).GET()
					                          .build(), HttpResponse.BodyHandlers.discarding());
			assertThat(landing.statusCode()).isEqualTo(303);
			String cookie = landing.headers().firstValue("set-cookie").orElseThrow().split(";")[0];
			var verified = client.send(HttpRequest.newBuilder(URI.create(targetOrigin + "/planner.html"))
					                           .header("Cookie", cookie).GET()
					                           .build(), HttpResponse.BodyHandlers.discarding());
			assertThat(verified.statusCode()).isIn(200, 301, 302, 307, 308);
			var release = client.send(HttpRequest.newBuilder(URI.create(targetOrigin + "/trafficgate/release"))
					                          .header("Cookie", cookie).header("Origin", targetOrigin)
					                          .POST(HttpRequest.BodyPublishers.noBody())
					                          .build(), HttpResponse.BodyHandlers.discarding());
			assertThat(release.statusCode()).isEqualTo(204);
			var denied = client.send(HttpRequest.newBuilder(URI.create(targetOrigin + "/planner.html"))
					                         .header("Cookie", cookie).GET()
					                         .build(), HttpResponse.BodyHandlers.discarding());
			assertThat(denied.statusCode()).isEqualTo(403);
		}
		finally
		{
			process.destroy();
			if(!process.waitFor(5, TimeUnit.SECONDS))
			{
				process.destroyForcibly();
			}
		}
	}

	/**
	 * 서비스 키 교체 전후에도 freetour 입장이 유지되는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	@EnabledIfEnvironmentVariable(named = "TRAFFICGATE_FREETOUR_TESTS", matches = "true")
	void freetourKeepsAdmissionAcrossServiceKeyRotation() throws Exception
	{
		int oldPort = unusedPort(), newPort = unusedPort();
		while(newPort == oldPort)
		{
			newPort = unusedPort();
		}
		int mismatchedPort = unusedPort();
		while(mismatchedPort == oldPort || mismatchedPort == newPort)
		{
			mismatchedPort = unusedPort();
		}
		String oldOrigin = "http://127.0.0.1:" + oldPort, newOrigin = "http://127.0.0.1:" + newPort;
		String mismatchedOrigin = "http://127.0.0.1:" + mismatchedPort;
		String routeToken = path.substring("/api/v1/gates/".length(), path.length() - "/target".length());
		HttpClient client = HttpClient.newBuilder().connectTimeout(java.time.Duration.ofSeconds(1)).build();
		Process oldWorker = startRotationWorker(oldPort, routeToken, "key-1", SECRET, temporary.resolve("old-worker"));
		Process newWorker = null;
		Process mismatchedWorker = null;
		try
		{
			waitForFreetour(client, oldWorker, oldOrigin);
			worker.runTenantOnce(tenant);
			var landing = client.send(HttpRequest.newBuilder(URI.create(
							oldOrigin + "/trafficgate/landing?code=" + code)).GET()
					                          .build(), HttpResponse.BodyHandlers.discarding());
			assertThat(landing.statusCode()).isEqualTo(303);
			String cookie = landing.headers().firstValue("set-cookie").orElseThrow().split(";")[0];
			assertThat(landing.headers().toString()).doesNotContain(SECRET);
			var deadline = jdbc.queryForObject("SELECT active_until FROM queue_entry WHERE tenant_id=? AND target_id=? AND id=?", java.sql.Timestamp.class, tenant, target, entry);
			AdminTargetService.IssuedKey replacement;
			TenantContext.set(tenant);
			try
			{
				replacement = adminTargets.issueKey(target, route, "shop");
			}
			finally
			{
				TenantContext.clear();
			}
			newWorker = startRotationWorker(newPort, routeToken, replacement.keyId(), replacement.serviceSecret(), temporary.resolve("new-worker"));
			waitForFreetour(client, newWorker, newOrigin);
			worker.runTenantOnce(tenant);
			assertThat(protectedPage(client, oldOrigin, cookie)).isIn(200, 301, 302, 307, 308);
			assertThat(protectedPage(client, newOrigin, cookie)).isIn(200, 301, 302, 307, 308);
			mismatchedWorker = startRotationWorker(mismatchedPort, routeToken, replacement.keyId(), replacement.serviceSecret(), temporary.resolve("mismatched-worker"), "AgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgI=");
			waitForFreetour(client, mismatchedWorker, mismatchedOrigin);
			assertThat(protectedPage(client, mismatchedOrigin, cookie)).isEqualTo(401);
			stopRotationWorker(mismatchedWorker);
			mismatchedWorker = null;
			TenantContext.set(tenant);
			try
			{
				adminTargets.revokeServiceKey(target, route, "shop", "key-1");
			}
			finally
			{
				TenantContext.clear();
			}
			worker.runTenantOnce(tenant);
			var gateDenied = client.send(HttpRequest.newBuilder(URI.create(
							"http://127.0.0.1:" + port + path + "/admissions/" + entry + "/verify"))
					                             .timeout(java.time.Duration.ofSeconds(4)).header("Authorization",
					                                                                              "Bearer " + SECRET)
					                             .header("X-TrafficGate-Service", "shop")
					                             .header("X-TrafficGate-Key-Id", "key-1")
					                             .POST(HttpRequest.BodyPublishers.noBody())
					                             .build(), HttpResponse.BodyHandlers.discarding());
			assertThat(gateDenied.statusCode()).isEqualTo(401);
			assertThat(protectedPage(client, oldOrigin, cookie)).isEqualTo(503);
			assertThat(protectedPage(client, newOrigin, cookie)).isIn(200, 301, 302, 307, 308);
			assertThat(jdbc.queryForObject("SELECT status FROM queue_entry WHERE tenant_id=? AND target_id=? AND id=?", String.class, tenant, target, entry)).isEqualTo("ACTIVE");
			assertThat(jdbc.queryForObject("SELECT active_until FROM queue_entry WHERE tenant_id=? AND target_id=? AND id=?", java.sql.Timestamp.class, tenant, target, entry)).isEqualTo(deadline);
			var replay = client.send(HttpRequest.newBuilder(URI.create(newOrigin + "/trafficgate/landing?code=" + code))
					                         .GET().build(), HttpResponse.BodyHandlers.discarding());
			assertThat(replay.statusCode()).isEqualTo(303);
			assertThat(replay.headers().toString()).doesNotContain(SECRET, replacement.serviceSecret());
			assertThat(jdbc.queryForObject("SELECT count(*) FROM queue_entry WHERE tenant_id=? AND target_id=? AND status='ACTIVE'", Integer.class, tenant, target)).isEqualTo(1);
			assertThat(jdbc.queryForObject("SELECT active_until FROM queue_entry WHERE tenant_id=? AND target_id=? AND id=?", java.sql.Timestamp.class, tenant, target, entry)).isEqualTo(deadline);
			assertThat(jdbc.queryForObject("SELECT count(*) FROM admin_config_audit WHERE tenant_id=? AND target_id=? AND action='KEY_ISSUE' AND service_id='shop' AND key_id=?", Integer.class, tenant, target, replacement.keyId())).isEqualTo(1);
			assertThat(jdbc.queryForObject("SELECT count(*) FROM admin_config_audit WHERE tenant_id=? AND target_id=? AND action='KEY_REVOKE' AND service_id='shop' AND key_id='key-1'", Integer.class, tenant, target)).isEqualTo(1);
			assertThat(releaseFromFreetour(client, oldOrigin, cookie)).isEqualTo(503);
			assertThat(jdbc.queryForObject("SELECT status FROM queue_entry WHERE tenant_id=? AND target_id=? AND id=?", String.class, tenant, target, entry)).isEqualTo("ACTIVE");
			assertThat(releaseFromFreetour(client, newOrigin, cookie)).isEqualTo(204);
			assertThat(protectedPage(client, newOrigin, cookie)).isEqualTo(403);
		}
		finally
		{
			stopRotationWorker(mismatchedWorker);
			stopRotationWorker(newWorker);
			stopRotationWorker(oldWorker);
		}
	}

	/**
	 * 기본 세션 키로 키 교체 시험용 Worker를 시작한다.
	 *
	 * @param workerPort  Worker 수신 포트
	 * @param routeToken  시험용 공개 경로 토큰
	 * @param keyId       시험용 서비스 키 식별자
	 * @param secret      시험용 서비스 비밀
	 * @param workerState Worker 로컬 저장 경로
	 * @return 시작된 Worker 프로세스
	 * @throws Exception Worker를 시작하지 못했을 때
	 */
	private Process startRotationWorker(int workerPort, String routeToken, String keyId, String secret,
										Path workerState) throws Exception
	{
		return startRotationWorker(workerPort, routeToken, keyId, secret, workerState, "AQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQE=");
	}

	/**
	 * 지정된 세션 키로 키 교체 시험용 Worker를 시작한다.
	 *
	 * @param workerPort  Worker 수신 포트
	 * @param routeToken  시험용 공개 경로 토큰
	 * @param keyId       시험용 서비스 키 식별자
	 * @param secret      시험용 서비스 비밀
	 * @param workerState Worker 로컬 저장 경로
	 * @param sessionKey  시험용 세션 서명 키
	 * @return 시작된 Worker 프로세스
	 * @throws Exception Worker를 시작하지 못했을 때
	 */
	private Process startRotationWorker(int workerPort, String routeToken, String keyId, String secret,
										Path workerState, String sessionKey) throws Exception
	{
		var command = new ArrayList<>(List.of("node", "--import", "./scripts/sites-env.mjs", "./node_modules/wrangler/bin/wrangler.js", "dev", "--config", "dist/server/wrangler.json", "--local", "--persist-to", workerState.toString(), "--ip", "127.0.0.1", "--port", Integer.toString(workerPort), "--inspector-port", "0"));
		for(String value : List.of(
				"TRAFFICGATE_GATE_ORIGIN:http://127.0.0.1:" + port, "TRAFFICGATE_ALLOW_INSECURE_LOCAL:true",
				"TRAFFICGATE_ROUTE_TOKEN:" + routeToken, "TRAFFICGATE_SERVICE_ID:shop",
				"TRAFFICGATE_KEY_ID:" + keyId,
				"TRAFFICGATE_SERVICE_SECRET:" + secret, "TRAFFICGATE_SESSION_KEY:" + sessionKey))
		{
			command.add("--var");
			command.add(value);
		}
		return new ProcessBuilder(command).directory(new java.io.File("integrations/freetour-local"))
				.redirectOutput(ProcessBuilder.Redirect.DISCARD).redirectError(ProcessBuilder.Redirect.DISCARD).start();
	}

	/**
	 * Worker가 HTTP 요청을 받을 때까지 기다린다.
	 *
	 * @param client  시험용 HTTP 클라이언트
	 * @param process Worker 프로세스
	 * @param origin  Worker origin
	 * @throws Exception 시작 확인에 실패했을 때
	 */
	private static void waitForFreetour(HttpClient client, Process process, String origin) throws Exception
	{
		for(int i = 0; i < 100; i++)
		{
			if(!process.isAlive())
			{
				throw new IllegalStateException("freetour Worker exited during startup");
			}
			try
			{
				if(client.send(HttpRequest.newBuilder(URI.create(origin + "/styles.css"))
						               .timeout(java.time.Duration.ofSeconds(1)).GET()
						               .build(), HttpResponse.BodyHandlers.discarding()).statusCode() == 200)
				{
					return;
				}
			}
			catch(java.io.IOException ignored)
			{
			}
			Thread.sleep(200);
		}
		throw new AssertionError("freetour Worker startup timed out");
	}

	/**
	 * 시험용 쿠키로 보호된 페이지를 요청한다.
	 *
	 * @param client 시험용 HTTP 클라이언트
	 * @param origin Worker origin
	 * @param cookie 시험용 입장 쿠키
	 * @return HTTP 응답 상태
	 * @throws Exception 요청에 실패했을 때
	 */
	private static int protectedPage(HttpClient client, String origin, String cookie) throws Exception
	{
		return client.send(HttpRequest.newBuilder(URI.create(origin + "/planner.html"))
				                   .timeout(java.time.Duration.ofSeconds(4)).header("Cookie", cookie).GET()
				                   .build(), HttpResponse.BodyHandlers.discarding()).statusCode();
	}

	/**
	 * freetour를 통해 입장 종료를 요청한다.
	 *
	 * @param client 시험용 HTTP 클라이언트
	 * @param origin Worker origin
	 * @param cookie 시험용 입장 쿠키
	 * @return HTTP 응답 상태
	 * @throws Exception 요청에 실패했을 때
	 */
	private static int releaseFromFreetour(HttpClient client, String origin, String cookie) throws Exception
	{
		return client.send(HttpRequest.newBuilder(URI.create(origin + "/trafficgate/release"))
				                   .timeout(java.time.Duration.ofSeconds(4)).header("Cookie", cookie)
				                   .header("Origin", origin).POST(HttpRequest.BodyPublishers.noBody())
				                   .build(), HttpResponse.BodyHandlers.discarding()).statusCode();
	}

	/**
	 * 로컬 시험에 사용할 빈 포트를 조회한다.
	 *
	 * @return 할당 후 해제된 로컬 포트
	 * @throws Exception 소켓을 열지 못했을 때
	 */
	private static int unusedPort() throws Exception
	{
		try(ServerSocket socket = new ServerSocket(0))
		{
			return socket.getLocalPort();
		}
	}

	/**
	 * 시험용 Worker 프로세스를 종료한다.
	 *
	 * @param process 종료할 프로세스, 없으면 null
	 * @throws Exception 종료 확인에 실패했을 때
	 */
	private static void stopRotationWorker(Process process) throws Exception
	{
		if(process == null)
		{
			return;
		}
		process.destroy();
		if(!process.waitFor(5, TimeUnit.SECONDS))
		{
			process.destroyForcibly().waitFor(5, TimeUnit.SECONDS);
		}
	}

	/**
	 * 시험용 대상 자격으로 입장 코드를 교환한다.
	 *
	 * @param idempotencyKey 교환 요청의 멱등 키
	 * @return HTTP 응답 본문
	 * @throws Exception 교환 또는 응답 검증에 실패했을 때
	 */
	private String exchange(String idempotencyKey) throws Exception
	{
		return mvc.perform(auth(post(path + "/codes/exchange")).header("Idempotency-Key", idempotencyKey)
				                   .contentType(MediaType.APPLICATION_JSON).content("{\"code\":\"" + code + "\"}"))
				.andExpect(status().isOk()).andExpect(jsonPath("$.success").value(true))
				.andExpect(org.springframework.test.web.servlet.result.MockMvcResultMatchers.header()
						           .string("Cache-Control", "no-store")).andReturn().getResponse().getContentAsString();
	}

	/**
	 * 시작 신호 후 입장 코드를 교환한다.
	 *
	 * @param start 동시 실행 시작 신호
	 * @param key   교환 요청의 멱등 키
	 * @return HTTP 응답 상태
	 * @throws Exception 요청 실행에 실패했을 때
	 */
	private int exchangeStatusAfter(CountDownLatch start, String key) throws Exception
	{
		start.await();
		return mvc.perform(auth(post(path + "/codes/exchange")).header("Idempotency-Key", key)
				                   .contentType(MediaType.APPLICATION_JSON).content("{\"code\":\"" + code + "\"}"))
				.andReturn().getResponse().getStatus();
	}

	/**
	 * 시험 요청에 대상 서비스 인증 헤더를 추가한다.
	 *
	 * @param request 인증 헤더를 추가할 요청
	 * @return 인증 헤더가 추가된 요청
	 */
	private static org.springframework.test.web.servlet.request.MockHttpServletRequestBuilder auth(
			org.springframework.test.web.servlet.request.MockHttpServletRequestBuilder request)
	{
		return request.header("Authorization", "Bearer " + SECRET).header("X-TrafficGate-Service", "shop")
				.header("X-TrafficGate-Key-Id", "key-1");
	}

	/**
	 * 시험용 문자열의 SHA-256 해시를 계산한다.
	 *
	 * @param value 해시할 문자열
	 * @return 16진수 해시
	 * @throws Exception 해시 계산에 실패했을 때
	 */
	private static String digest(String value) throws Exception
	{
		return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256")
				                                .digest(value.getBytes(StandardCharsets.UTF_8)));
	}
}
