/*
 * @(#)WaitingIngressIntegrationTest.java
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
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.servlet.MockMvc;
import per.surisuri.trafficgate.application.queue.QueueWorker;
import per.surisuri.trafficgate.external.redis.QueueRedisKeys;
import per.surisuri.trafficgate.external.security.GateRouteSigner;
import tools.jackson.databind.ObjectMapper;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.WebSocket;
import java.net.http.WebSocketHandshakeException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Instant;
import java.util.HexFormat;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/**
 * 로컬 직접 요청과 프록시가 주입할 헤더를 실제 HTTP·WebSocket 경계에서 시험한다.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-09
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT, properties = {"trafficgate.public.origin=http://127.0.0.1:7777", "trafficgate.public.route-key-id=test-key", "trafficgate.admin.enabled=true", "trafficgate.public.route-signing-key=AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=", "trafficgate.public.visitor-hmac-key=AQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQE=", "trafficgate.security.code-encryption-key=AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=", "trafficgate.worker.auto-promote=false", "trafficgate.websocket.update-ms=100", "trafficgate.target.require-https=false", "trafficgate.websocket.waiting-leases-enabled=true", "trafficgate.waiting-ingress.enabled=true"})
@AutoConfigureMockMvc
@EnabledIfEnvironmentVariable(named = "TRAFFICGATE_INTEGRATION_TESTS", matches = "true")
class WaitingIngressIntegrationTest
{
	/**
	 * 시험에 사용하는 가상의 토큰.
	 */
	private static final String TOKEN = "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
	/**
	 * 시험용 대체 진입 토큰.
	 */
	private static final String ALTERNATE = "AQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQE";
	/**
	 * 시험에서 사용하는 가상의 테넌트 식별자.
	 */
	private static final String TENANT = "ingress-admin-" + UUID.randomUUID();
	/**
	 * 시험에 사용할 진입 자격 헤더 이름.
	 */
	private static final String HEADER = "X-TrafficGate-Ingress-Token";

	/**
	 * 시험용 관리자와 연결 설정을 등록한다.
	 *
	 * @param registry 동적 속성 등록기
	 * @throws Exception 시험 설정 준비에 실패했을 때
	 */
	@DynamicPropertySource
	static void properties(DynamicPropertyRegistry registry) throws Exception
	{
		String hash = HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256")
				                                       .digest(TOKEN.getBytes(StandardCharsets.US_ASCII)));
		registry.add("trafficgate.waiting-ingress.token-hash", () -> hash);
		registry.add("trafficgate.admin.tenant", () -> TENANT);
		registry.add("trafficgate.admin.token-hash", () -> hash);
		String alternateHash = HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256")
				                                                .digest(ALTERNATE.getBytes(StandardCharsets.US_ASCII)));
		registry.add("trafficgate.waiting-ingress.alternate-token-hash", () -> alternateHash);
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
	 * 공개 경로 토큰 서명 및 검증기.
	 */
	@Autowired
	GateRouteSigner signer;
	/**
	 * 시험 요청과 응답의 JSON 처리기.
	 */
	@Autowired
	ObjectMapper json;
	/**
	 * 시험용 서버 포트.
	 */
	@LocalServerPort
	int port;
	/**
	 * 시험 대상이 속한 테넌트 식별자.
	 */
	String tenant;
	/**
	 * 시험 대상 식별자.
	 */
	String target;
	/**
	 * 시험용 Gate API 경로.
	 */
	String path;

	/**
	 * 시험 대상과 테넌트 문맥을 준비한다.
	 */
	@BeforeEach
	void setup()
	{
		tenant = TENANT;
		target = UUID.randomUUID().toString();
		UUID route = UUID.randomUUID();
		jdbc.update("INSERT INTO target_guard (tenant_id,target_id,capacity) VALUES (?,?,1)", tenant, target);
		jdbc.update("INSERT INTO public_gate_route (tenant_id,target_id,route_id) VALUES (?,?,?)", tenant, target, route);
		worker.runTenantOnce(tenant);
		path = "/api/v1/gates/" + signer.issue(tenant, target, route, Instant.now().plusSeconds(600));
	}

	/**
	 * 시험 자료와 테넌트 문맥을 정리한다.
	 */
	@AfterEach
	void cleanup()
	{
		for(long epoch = 1; epoch <= 8; epoch++)
		{
			var keys = QueueRedisKeys.of(tenant, target, epoch);
			redis.delete(List.of(keys.metadata(), keys.waiting()));
		}
		jdbc.update("DELETE FROM waiting_connection WHERE tenant_id=? AND target_id=?", tenant, target);
		jdbc.update("DELETE FROM public_gate_route WHERE tenant_id=? AND target_id=?", tenant, target);
		jdbc.update("DELETE FROM queue_recovery_event WHERE tenant_id=? AND target_id=?", tenant, target);
		jdbc.update("DELETE FROM queue_outbox WHERE tenant_id=? AND target_id=?", tenant, target);
		jdbc.update("DELETE FROM queue_entry WHERE tenant_id=? AND target_id=?", tenant, target);
		jdbc.update("DELETE FROM target_guard WHERE tenant_id=? AND target_id=?", tenant, target);
	}

	/**
	 * 진입 검증이 등록과 WebSocket을 보호하면서 기존 인증을 대체하지 않는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void protectsRegistrationAndWebSocketButDoesNotReplaceExistingCredentials() throws Exception
	{
		mvc.perform(get(path + "/visitor")).andExpect(status().isForbidden());
		mvc.perform(get(path + "/visitor").header(HEADER, TOKEN, TOKEN)).andExpect(status().isForbidden());
		mvc.perform(get(path + "/visitor").header(HEADER, "B".repeat(43))).andExpect(status().isForbidden());
		mvc.perform(get(path + "/visitor").header(HEADER, ALTERNATE)).andExpect(status().isOk());
		mvc.perform(get("/waiting/index.html")).andExpect(status().isOk());
		mvc.perform(post(path + "/target/codes/exchange")).andExpect(status().isUnauthorized());
		var response = mvc.perform(get(path + "/visitor").header(HEADER, TOKEN)).andExpect(status().isOk()).andReturn()
				.getResponse();
		var visitor = response.getCookie("__Host-trafficgate-visitor");
		var csrfCookie = response.getCookie("__Host-trafficgate-csrf");
		String csrf = json.readTree(response.getContentAsString()).path("data").path("csrfToken").asText();
		assertThat(visitor).isNotNull();
		assertThat(csrfCookie).isNotNull();
		mvc.perform(post(path + "/entries").cookie(visitor, csrfCookie).header("Origin", "http://127.0.0.1:7777")
				            .header("X-XSRF-TOKEN", csrf)).andExpect(status().isForbidden());
		mvc.perform(post(path + "/entries").cookie(visitor, csrfCookie).header("Origin", "http://127.0.0.1:7777")
				            .header("X-XSRF-TOKEN", csrf).header(HEADER, TOKEN)).andExpect(status().isOk());
		worker.runTenantOnce(tenant);
		mvc.perform(get(path + "/entries/me").cookie(visitor)).andExpect(status().isForbidden());
		mvc.perform(get(path + "/entries/me").cookie(visitor).header(HEADER, TOKEN)).andExpect(status().isOk());
		mvc.perform(post(path + "/admissions/" + UUID.randomUUID() + "/claim").cookie(visitor, csrfCookie)
				            .header("Origin", "http://127.0.0.1:7777").header("X-XSRF-TOKEN", csrf))
				.andExpect(status().isForbidden());

		URI ws = URI.create("ws://127.0.0.1:" + port + path + "/ws");
		String cookie = visitor.getName() + "=" + visitor.getValue();
		var client = HttpClient.newHttpClient();
		assertThatThrownBy(() -> client.newWebSocketBuilder().header("Origin", "http://127.0.0.1:7777")
				.header("Cookie", cookie).buildAsync(ws, new WebSocket.Listener()
				{
				}).get(5, TimeUnit.SECONDS)).isInstanceOf(ExecutionException.class).satisfies(error ->
																							  {
																								  assertThat(error.getCause()).isInstanceOf(WebSocketHandshakeException.class);
																								  assertThat(((WebSocketHandshakeException) error.getCause()).getResponse()
							                                                                                         .statusCode()).isEqualTo(403);
																							  });
		var messages = new LinkedBlockingQueue<String>();
		WebSocket socket = client.newWebSocketBuilder().header("Origin", "http://127.0.0.1:7777")
				.header("Cookie", cookie).header(HEADER, ALTERNATE).buildAsync(ws, new WebSocket.Listener()
				{
					/** {@inheritDoc} */
					@Override
					public void onOpen(WebSocket webSocket)
					{
						webSocket.request(1);
					}

					/** {@inheritDoc} */
					@Override
					public java.util.concurrent.CompletionStage<?> onText(WebSocket webSocket, CharSequence data,
					                                                      boolean last)
					{
						messages.add(data.toString());
						webSocket.request(1);
						return null;
					}
				}).get(5, TimeUnit.SECONDS);
		try
		{
			assertThat(messages.poll(5, TimeUnit.SECONDS)).contains("QUEUE_STATUS", "WAITING");
			await().atMost(5, TimeUnit.SECONDS)
					.untilAsserted(() -> assertThat(jdbc.queryForObject("SELECT count(*) FROM waiting_connection WHERE tenant_id=? AND target_id=? AND closed_at IS NULL", Integer.class, tenant, target)).isEqualTo(1));
		}
		finally
		{
			socket.abort();
		}
	}

	/**
	 * 로컬 관리자가 자기 테넌트의 검증된 진입 키 관측만 조회하는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void localAdminSeesOnlyOwnTenantsValidatedIngressKeyObservations() throws Exception
	{
		String endpoint = "/api/v1/admin/waiting-ingress";
		mvc.perform(get(endpoint)).andExpect(status().isUnauthorized());
		var beforeResult = mvc.perform(get(endpoint).header("Authorization", "Bearer " + TOKEN))
				.andExpect(status().isOk()).andReturn();
		var before = json.readTree(beforeResult.getResponse().getContentAsString()).path("data").path("metrics");
		long primary = before.path("primaryAccepted").asLong(), alternate = before.path("alternateAccepted").asLong();
		mvc.perform(get(path + "/visitor").header(HEADER, TOKEN)).andExpect(status().isOk());
		mvc.perform(get(path + "/visitor").header(HEADER, ALTERNATE)).andExpect(status().isOk());
		mvc.perform(get(path + "invalid/visitor").header(HEADER, TOKEN)).andExpect(status().isNotFound());
		String otherTenant = "foreign-" + UUID.randomUUID();
		UUID otherRoute = UUID.randomUUID();
		try
		{
			jdbc.update("INSERT INTO target_guard (tenant_id,target_id,capacity) VALUES (?,?,1)", otherTenant, target);
			jdbc.update("INSERT INTO public_gate_route (tenant_id,target_id,route_id) VALUES (?,?,?)", otherTenant, target, otherRoute);
			String foreign = signer.issue(otherTenant, target, otherRoute, Instant.now().plusSeconds(600));
			mvc.perform(get("/api/v1/gates/" + foreign + "/visitor").header(HEADER, TOKEN)).andExpect(status().isOk());
			var afterResult = mvc.perform(get(endpoint).header("Authorization", "Bearer " + TOKEN))
					.andExpect(status().isOk()).andReturn();
			String body = afterResult.getResponse().getContentAsString();
			var data = json.readTree(body).path("data");
			assertThat(data.path("available").asBoolean()).isTrue();
			assertThat(data.path("metrics").path("enabled").asBoolean()).isTrue();
			assertThat(data.path("metrics").path("alternateConfigured").asBoolean()).isTrue();
			assertThat(data.path("metrics").path("primaryAccepted").asLong()).isEqualTo(primary + 1);
			assertThat(data.path("metrics").path("alternateAccepted").asLong()).isEqualTo(alternate + 1);
			assertThat(body).doesNotContain(TOKEN, ALTERNATE, otherTenant, foreign);
		}
		finally
		{
			jdbc.update("DELETE FROM public_gate_route WHERE tenant_id=? AND target_id=?", otherTenant, target);
			jdbc.update("DELETE FROM target_guard WHERE tenant_id=? AND target_id=?", otherTenant, target);
		}
	}
}
