/*
 * @(#)PublicQueueApiIntegrationTest.java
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

import jakarta.servlet.http.Cookie;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.boot.web.server.servlet.context.ServletWebServerApplicationContext;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.web.servlet.MockMvc;
import per.surisuri.trafficgate.TrafficGateApplication;
import per.surisuri.trafficgate.application.queue.QueueCoordinator;
import per.surisuri.trafficgate.application.queue.QueueWorker;
import per.surisuri.trafficgate.common.tenant.TenantContext;
import per.surisuri.trafficgate.external.redis.QueueRedisKeys;
import per.surisuri.trafficgate.external.security.GateRouteSigner;
import tools.jackson.databind.ObjectMapper;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.net.http.WebSocket;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Instant;
import java.util.HexFormat;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/**
 * 공개 대기 API의 방문자 인증, 대기 상태와 WebSocket 경계를 검증한다.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-03
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT, properties = {"trafficgate.public.origin=https://gate.test", "trafficgate.public.route-key-id=test-key", "trafficgate.public.route-signing-key=AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=", "trafficgate.public.visitor-hmac-key=AQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQE=", "trafficgate.public.rate-limit-per-client=25", "trafficgate.security.code-encryption-key=AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=", "trafficgate.worker.auto-promote=false", "trafficgate.websocket.update-ms=100", "trafficgate.websocket.waiting-lease-renew-ms=1000", "trafficgate.websocket.ping-seconds=1", "trafficgate.websocket.pong-timeout-seconds=3"})
@AutoConfigureMockMvc
@EnabledIfEnvironmentVariable(named = "TRAFFICGATE_INTEGRATION_TESTS", matches = "true")
class PublicQueueApiIntegrationTest
{
	/**
	 * HTTP API를 검증할 시험 클라이언트.
	 */
	@Autowired
	private MockMvc mvc;
	/**
	 * 공개 경로 토큰 서명 및 검증기.
	 */
	@Autowired
	private GateRouteSigner signer;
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
	 * 시험 요청과 응답의 JSON 처리기.
	 */
	@Autowired
	private ObjectMapper json;
	/**
	 * 시험용 서버 포트.
	 */
	@LocalServerPort
	private int port;
	/**
	 * 시험 대상이 속한 테넌트 식별자.
	 */
	private String tenant;
	/**
	 * 시험 대상 식별자.
	 */
	private String target;
	/**
	 * 시험용 공개 경로 식별자.
	 */
	private UUID routeId;
	/**
	 * 시험에서 사용할 Gate API 경로.
	 */
	private String path;

	/**
	 * 방문자 대기열과 공개 경로 시험 자료를 준비한다.
	 */
	@BeforeEach
	void setUp()
	{
		tenant = UUID.randomUUID().toString();
		target = UUID.randomUUID().toString();
		routeId = UUID.randomUUID();
		jdbc.update("INSERT INTO target_guard (tenant_id, target_id, capacity) VALUES (?, ?, 1)", tenant, target);
		jdbc.update("INSERT INTO public_gate_route (tenant_id, target_id, route_id) VALUES (?, ?, ?)", tenant, target, routeId);
		worker.runTenantOnce(tenant);
		path = "/api/v1/gates/" + signer.issue(tenant, target, routeId, Instant.now().plusSeconds(600));
	}

	/**
	 * 시험 자료와 테넌트 문맥을 정리한다.
	 *
	 * @throws Exception 시험 자료 정리에 실패했을 때
	 */
	@AfterEach
	void cleanUp() throws Exception
	{
		for(long epoch = 1; epoch <= 8; epoch++)
		{
			QueueRedisKeys keys = QueueRedisKeys.of(tenant, target, epoch);
			redis.delete(List.of(keys.metadata(), keys.waiting()));
		}
		jdbc.update("DELETE FROM public_gate_route WHERE tenant_id = ? AND target_id = ?", tenant, target);
		jdbc.update("DELETE FROM queue_recovery_event WHERE tenant_id = ? AND target_id = ?", tenant, target);
		jdbc.update("DELETE FROM queue_outbox WHERE tenant_id = ? AND target_id = ?", tenant, target);
		jdbc.update("DELETE FROM queue_entry WHERE tenant_id = ? AND target_id = ?", tenant, target);
		jdbc.update("DELETE FROM target_guard WHERE tenant_id = ? AND target_id = ?", tenant, target);
		String slot = digest(tenant);
		String prefix = "trafficgate:rate:{" + slot + "}:";
		redis.delete(List.of(prefix + "tenant", prefix + "client:" + digest("127.0.0.1")));
	}

	/**
	 * 쿠키로 방문자와 대기 순번이 새로고침 뒤에도 유지되는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void cookieKeepsVisitorAndQueuePositionAcrossRefresh() throws Exception
	{
		Visitor first = visitor();
		String firstId = register(first);
		worker.runTenantOnce(tenant);
		assertThat(register(first)).isEqualTo(firstId);
		Visitor second = visitor();
		register(second);
		worker.runTenantOnce(tenant);
		mvc.perform(get(path + "/entries/me").cookie(first.cookie())).andExpect(status().isOk())
				.andExpect(jsonPath("$.data.position").value(1)).andExpect(jsonPath("$.data.peopleAhead").value(0));
		mvc.perform(get(path + "/entries/me").cookie(second.cookie())).andExpect(status().isOk())
				.andExpect(jsonPath("$.data.position").value(2)).andExpect(jsonPath("$.data.peopleAhead").value(1))
				.andExpect(jsonPath("$.data.estimatedWaitSeconds").doesNotExist());
	}

	/**
	 * 상한에 도달해도 기존 방문자의 순번을 보존하고 빈자리가 생기면 신규 등록을 허용한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void fullQueueRejectsNewVisitorsButKeepsExistingEntryAndAcceptsWhenSpaceOpens() throws Exception
	{
		jdbc.update("UPDATE target_guard SET max_waiting = 1, waiting_limit_enabled = true WHERE tenant_id = ? AND target_id = ?", tenant, target);
		Visitor first = visitor();
		String entry = register(first);
		worker.runTenantOnce(tenant);
		assertThat(register(first)).isEqualTo(entry);
		Visitor second = visitor();
		mvc.perform(post(path + "/entries").cookie(second.cookie(), second.csrfCookie())
				            .header("Origin", "https://gate.test").header("X-XSRF-TOKEN", second.csrf()))
				.andExpect(status().isConflict()).andExpect(jsonPath("$.success").value(false))
				.andExpect(jsonPath("$.message").value("대기 인원이 가득 찼습니다."))
				.andExpect(jsonPath("$.details").value("QUEUE_FULL"));
		TenantContext.set(tenant);
		try
		{
			coordinator.promoteNext(target);
			coordinator.dispatchNext(target);
		}
		finally
		{
			TenantContext.clear();
		}
		assertThat(register(second)).isNotEqualTo(entry);
	}

	/**
	 * 방문자가 활성 경로에 등록된 대상 주소만 받는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void visitorReceivesOnlyTheActiveRoutesRegisteredDestination() throws Exception
	{
		jdbc.update("UPDATE public_gate_route SET landing_url = ? WHERE tenant_id = ? AND target_id = ? AND route_id = ?", "https://freetour.example/trafficgate/landing", tenant, target, routeId);
		mvc.perform(get(path + "/visitor")).andExpect(status().isOk())
				.andExpect(jsonPath("$.data.landingUrl").value("https://freetour.example/trafficgate/landing"));
		jdbc.update("UPDATE public_gate_route SET landing_url = ? WHERE tenant_id = ? AND target_id = ? AND route_id = ?", "https://attacker.example/path?code=preexisting", tenant, target, routeId);
		mvc.perform(get(path + "/visitor")).andExpect(status().isServiceUnavailable());
	}

	/**
	 * 최근 승격 관측으로 추정한 대기 시간을 HTTP와 WebSocket에 제공하는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void recentPromotionObservationsProvideAnEstimateToHttpAndWebSocket() throws Exception
	{
		Visitor owner = visitor();
		register(owner);
		worker.runTenantOnce(tenant);
		long epoch = jdbc.queryForObject("SELECT epoch FROM target_guard WHERE tenant_id = ? AND target_id = ?", Long.class, tenant, target);
		for(int i = 0; i < 3; i++)
		{
			jdbc.update(
					"INSERT INTO queue_entry (id, tenant_id, target_id, visitor_id, status, queue_sequence, epoch, reserved_at) "
							+ "VALUES (?, ?, ?, ?, 'RELEASED', ?, ?, clock_timestamp() - (? * interval '1 second'))", UUID.randomUUID(), tenant, target,
					"historical-" + i, 1000 + i, epoch, 1 + 10 * i);
		}
		var response = mvc.perform(get(path + "/entries/me").cookie(owner.cookie())).andExpect(status().isOk())
				.andReturn();
		long estimate = json.readTree(response.getResponse().getContentAsString()).path("data")
				.path("estimatedWaitSeconds").asLong();
		assertThat(estimate).isBetween(9L, 11L);
		SocketListener listener = new SocketListener();
		WebSocket socket = connect(owner.cookie(), "https://gate.test", listener);
		try
		{
			assertThat(listener.nextStatus("WAITING").path("data").path("estimatedWaitSeconds")
					           .asLong()).isBetween(9L, 11L);
		}
		finally
		{
			socket.abort();
		}
	}

	/**
	 * 쿠키나 CSRF가 없거나 다른 origin에서 보낸 요청을 거부하는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void rejectsMissingCookieCsrfAndForeignOrigin() throws Exception
	{
		mvc.perform(get(path + "/entries/me")).andExpect(status().isUnauthorized());
		mvc.perform(get(path + "/entries")).andExpect(status().isMethodNotAllowed())
				.andExpect(jsonPath("$.success").value(false));
		Visitor visitor = visitor();
		mvc.perform(post(path + "/entries").cookie(visitor.cookie()).header("Origin", "https://gate.test"))
				.andExpect(status().isForbidden()).andExpect(jsonPath("$.success").value(false));
		mvc.perform(post(path + "/entries").cookie(visitor.cookie(), visitor.csrfCookie())
				            .header("X-XSRF-TOKEN", visitor.csrf()).header("Origin", "https://attacker.test"))
				.andExpect(status().isForbidden());
		mvc.perform(post(path + "/entries").cookie(visitor.csrfCookie()).header("X-XSRF-TOKEN", visitor.csrf())
				            .header("Origin", "https://gate.test")).andExpect(status().isUnauthorized());
		assertThat(jdbc.queryForObject("SELECT count(*) FROM queue_entry WHERE tenant_id = ? AND target_id = ?", Integer.class, tenant, target)).isZero();
		assertThatThrownBy(TenantContext::requireTenantId).isInstanceOf(IllegalStateException.class);
	}

	/**
	 * 유효하지 않거나 만료됐거나 비활성인 경로의 대기열 접근을 거부하는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void invalidExpiredOrDisabledRouteCannotAccessAQueue() throws Exception
	{
		mvc.perform(get(path + "x/visitor")).andExpect(status().isNotFound());
		String expired = signer.issue(tenant, target, routeId, Instant.now().minusSeconds(1));
		mvc.perform(get("/api/v1/gates/" + expired + "/visitor")).andExpect(status().isNotFound());
		jdbc.update("UPDATE public_gate_route SET active = false WHERE tenant_id = ? AND target_id = ? AND route_id = ?", tenant, target, routeId);
		mvc.perform(get(path + "/visitor")).andExpect(status().isNotFound());
	}

	/**
	 * 다른 테넌트 경로로 방문자의 대기 항목을 읽지 못하는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void anotherTenantRouteCannotReadTheFirstVisitorsEntry() throws Exception
	{
		Visitor first = visitor();
		register(first);
		worker.runTenantOnce(tenant);
		String forgedTenant = UUID.randomUUID().toString();
		String otherPath = "/api/v1/gates/" + signer.issue(forgedTenant, target, routeId, Instant.now()
				.plusSeconds(600));
		mvc.perform(get(otherPath + "/entries/me").cookie(first.cookie())).andExpect(status().isNotFound());
	}

	/**
	 * outbox 반영이 대기 중이거나 Redis 메타데이터가 없으면 상태 조회를 거부하는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void statusFailsClosedWhileOutboxIsPendingOrRedisMetadataIsMissing() throws Exception
	{
		Visitor visitor = visitor();
		register(visitor);
		mvc.perform(get(path + "/entries/me").cookie(visitor.cookie())).andExpect(status().isServiceUnavailable());
		worker.runTenantOnce(tenant);
		long epoch = jdbc.queryForObject("SELECT epoch FROM target_guard WHERE tenant_id = ? AND target_id = ?", Long.class, tenant, target);
		redis.delete(QueueRedisKeys.of(tenant, target, epoch).metadata());
		mvc.perform(get(path + "/entries/me").cookie(visitor.cookie())).andExpect(status().isServiceUnavailable());
	}

	/**
	 * 자동 승격된 방문자가 자신의 예약만 수락할 수 있는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void autoPromotedVisitorCanClaimOnlyTheirOwnReservation() throws Exception
	{
		Visitor owner = visitor();
		String entry = register(owner);
		worker.runTenantOnce(tenant);
		try(ConfigurableApplicationContext second = new SpringApplicationBuilder(TrafficGateApplication.class).web(WebApplicationType.NONE)
				.run("--trafficgate.security.code-encryption-key=AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=", "--trafficgate.worker.auto-promote=true"))
		{
			second.getBean(QueueWorker.class).runTenantOnce(tenant);
		}
		mvc.perform(get(path + "/entries/me").cookie(owner.cookie())).andExpect(status().isOk())
				.andExpect(jsonPath("$.data.status").value("RESERVED"));
		Visitor stranger = visitor();
		mvc.perform(post(path + "/admissions/" + entry + "/claim").cookie(stranger.cookie(), stranger.csrfCookie())
				            .header("Origin", "https://gate.test").header("X-XSRF-TOKEN", stranger.csrf())
				            .header("Idempotency-Key", "claim-key")).andExpect(status().isNotFound());
		mvc.perform(post(path + "/admissions/" + entry + "/claim").cookie(owner.cookie(), owner.csrfCookie())
				            .header("Origin", "https://gate.test").header("X-XSRF-TOKEN", owner.csrf()))
				.andExpect(status().isBadRequest());
		mvc.perform(post(path + "/admissions/" + entry + "/claim").cookie(owner.cookie())
				            .header("Origin", "https://gate.test").header("Idempotency-Key", "claim-key"))
				.andExpect(status().isForbidden());
		mvc.perform(post(path + "/admissions/" + entry + "/claim").cookie(owner.cookie(), owner.csrfCookie())
				            .header("Origin", "https://gate.test").header("X-XSRF-TOKEN", owner.csrf())
				            .header("Idempotency-Key", "invalid key")).andExpect(status().isBadRequest());
		String first = claim(owner, entry, "claim-key");
		assertThat(claim(owner, entry, "claim-key")).isEqualTo(first);
		mvc.perform(post(path + "/admissions/" + entry + "/claim").cookie(owner.cookie(), owner.csrfCookie())
				            .header("Origin", "https://gate.test").header("X-XSRF-TOKEN", owner.csrf())
				            .header("Idempotency-Key", "other-key")).andExpect(status().isConflict());
	}

	/**
	 * 클라이언트별 요청 한도를 넘으면 HTTP 429를 반환하는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void perClientRateLimitReturns429() throws Exception
	{
		for(int i = 0; i < 25; i++)
		{
			mvc.perform(get(path + "/visitor")).andExpect(status().isOk());
		}
		var response = mvc.perform(get(path + "/visitor")).andExpect(status().isTooManyRequests())
				.andExpect(org.springframework.test.web.servlet.result.MockMvcResultMatchers.header()
						           .exists("Retry-After")).andReturn();
		assertThat(Long.parseLong(response.getResponse().getHeader("Retry-After"))).isBetween(1L, 60L);
	}

	/**
	 * 전달된 헤더로 직접 접속 IP 요청 제한을 우회하지 못하는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void forwardedHeadersCannotEvadeTheDirectIpRateLimit() throws Exception
	{
		for(int i = 0; i < 25; i++)
		{
			mvc.perform(get(path + "/visitor").header("X-Forwarded-For", "192.0.2." + (i + 1)))
					.andExpect(status().isOk());
		}
		mvc.perform(get(path + "/visitor").header("X-Forwarded-For", "198.51.100.1"))
				.andExpect(status().isTooManyRequests())
				.andExpect(org.springframework.test.web.servlet.result.MockMvcResultMatchers.header()
						           .exists("Retry-After"));
	}

	/**
	 * 실제 HTTP 서버를 통한 대기 등록과 상태 조회를 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void visitorCanRegisterAndReadStatusThroughARealHttpServer() throws Exception
	{
		HttpClient client = HttpClient.newHttpClient();
		String base = "http://127.0.0.1:" + port + path;
		var visitorResponse = client.send(HttpRequest.newBuilder(URI.create(base + "/visitor")).GET()
				                                  .build(), HttpResponse.BodyHandlers.ofString());
		assertThat(visitorResponse.statusCode()).isEqualTo(200);
		String csrf = json.readTree(visitorResponse.body()).path("data").path("csrfToken").asText();
		String cookies = visitorResponse.headers().allValues("Set-Cookie").stream().map(value -> value.split(";", 2)[0])
				.filter(value -> value.startsWith("__Host-trafficgate-"))
				.collect(java.util.stream.Collectors.joining("; "));
		var registerResponse = client.send(HttpRequest.newBuilder(URI.create(base + "/entries"))
				                                   .header("Cookie", cookies).header("Origin", "https://gate.test")
				                                   .header("X-XSRF-TOKEN", csrf)
				                                   .POST(HttpRequest.BodyPublishers.noBody())
				                                   .build(), HttpResponse.BodyHandlers.ofString());
		assertThat(registerResponse.statusCode()).isEqualTo(200);
		worker.runTenantOnce(tenant);
		var statusResponse = client.send(HttpRequest.newBuilder(URI.create(base + "/entries/me"))
				                                 .header("Cookie", cookies).GET()
				                                 .build(), HttpResponse.BodyHandlers.ofString());
		assertThat(statusResponse.statusCode()).isEqualTo(200);
		assertThat(json.readTree(statusResponse.body()).path("data").path("position").asInt()).isEqualTo(1);
	}

	/**
	 * WebSocket이 자신의 대기 상태를 표시하고 재접속 후 항목을 유지하는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void webSocketShowsOwnQueueAndRetainsEntryAfterReconnect() throws Exception
	{
		Visitor owner = visitor();
		String entry = register(owner);
		worker.runTenantOnce(tenant);
		SocketListener firstListener = new SocketListener();
		WebSocket first = connect(owner.cookie(), "https://gate.test", firstListener);
		assertThat(firstListener.nextStatus("WAITING").path("data").path("entryId").asText()).isEqualTo(entry);
		first.sendClose(WebSocket.NORMAL_CLOSURE, "done").get(5, TimeUnit.SECONDS);

		SocketListener secondListener = new SocketListener();
		WebSocket second = connect(owner.cookie(), "https://gate.test", secondListener);
		try
		{
			assertThat(secondListener.nextStatus("WAITING").path("data").path("entryId").asText()).isEqualTo(entry);
			TenantContext.set(tenant);
			try
			{
				assertThat(coordinator.promoteNext(target)).isPresent();
				coordinator.dispatchNext(target);
			}
			finally
			{
				TenantContext.clear();
			}
			assertThat(secondListener.nextStatus("RESERVED").path("data").path("entryId").asText()).isEqualTo(entry);
		}
		finally
		{
			second.sendClose(WebSocket.NORMAL_CLOSURE, "done").get(5, TimeUnit.SECONDS);
		}
	}

	/**
	 * 각 WebSocket에 해당 방문자의 상태만 보내고 남은 순번을 갱신하는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void webSocketsSendOnlyTheirOwnersStatusAndUpdateRemainingPosition() throws Exception
	{
		Visitor first = visitor();
		String firstEntry = register(first);
		worker.runTenantOnce(tenant);
		Visitor second = visitor();
		String secondEntry = register(second);
		worker.runTenantOnce(tenant);
		SocketListener firstListener = new SocketListener();
		SocketListener secondListener = new SocketListener();
		WebSocket firstSocket = connect(first.cookie(), "https://gate.test", firstListener);
		WebSocket secondSocket = connect(second.cookie(), "https://gate.test", secondListener);
		try
		{
			var firstStatus = firstListener.nextStatus("WAITING").path("data");
			var secondStatus = secondListener.nextStatus("WAITING").path("data");
			assertThat(firstStatus.path("entryId").asText()).isEqualTo(firstEntry);
			assertThat(firstStatus.path("position").asLong()).isEqualTo(1);
			assertThat(secondStatus.path("entryId").asText()).isEqualTo(secondEntry);
			assertThat(secondStatus.path("position").asLong()).isEqualTo(2);
			TenantContext.set(tenant);
			try
			{
				coordinator.promoteNext(target);
				coordinator.dispatchNext(target);
			}
			finally
			{
				TenantContext.clear();
			}
			assertThat(firstListener.nextStatus("RESERVED").path("data").path("entryId")
					           .asText()).isEqualTo(firstEntry);
			assertThat(secondListener.nextStatus("WAITING").path("data").path("position").asLong()).isEqualTo(1);
		}
		finally
		{
			firstSocket.abort();
			secondSocket.abort();
		}
	}

	/**
	 * WebSocket으로 받은 예약 상태에서 HTTP 자동 수락이 가능한지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void webSocketReservationCanBeClaimedAutomaticallyOverHttp() throws Exception
	{
		Visitor owner = visitor();
		String entry = register(owner);
		worker.runTenantOnce(tenant);
		SocketListener listener = new SocketListener();
		WebSocket socket = connect(owner.cookie(), "https://gate.test", listener);
		try
		{
			listener.nextStatus("WAITING");
			TenantContext.set(tenant);
			try
			{
				coordinator.promoteNext(target);
				coordinator.dispatchNext(target);
			}
			finally
			{
				TenantContext.clear();
			}
			assertThat(listener.nextStatus("RESERVED").path("data").path("entryId").asText()).isEqualTo(entry);
			String base = "http://127.0.0.1:" + port + path + "/admissions/" + entry + "/claim";
			String cookies =
					owner.cookie().getName() + "=" + owner.cookie().getValue() + "; " + owner.csrfCookie().getName()
							+ "=" + owner.csrfCookie().getValue();
			var request = HttpRequest.newBuilder(URI.create(base)).header("Cookie", cookies)
					.header("Origin", "https://gate.test").header("X-XSRF-TOKEN", owner.csrf())
					.header("Idempotency-Key", "auto-" + entry).POST(HttpRequest.BodyPublishers.noBody()).build();
			HttpClient client = HttpClient.newHttpClient();
			var first = client.send(request, HttpResponse.BodyHandlers.ofString());
			var retry = client.send(request, HttpResponse.BodyHandlers.ofString());
			assertThat(first.statusCode()).isEqualTo(200);
			assertThat(retry.statusCode()).isEqualTo(200);
			String code = json.readTree(first.body()).path("data").path("code").asText();
			assertThat(code).matches("[A-Za-z0-9_-]{43}");
			assertThat(json.readTree(retry.body()).path("data").path("code").asText()).isEqualTo(code);
		}
		finally
		{
			socket.abort();
		}
	}

	/**
	 * 쿠키가 없거나 다른 origin에서 온 WebSocket 연결을 거부하는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void webSocketRejectsMissingCookieAndCrossOrigin() throws Exception
	{
		Visitor owner = visitor();
		register(owner);
		worker.runTenantOnce(tenant);
		assertHandshakeRejected(null, "https://gate.test", 401);
		assertHandshakeRejected(owner.cookie(), "https://attacker.test", 403);
		assertHandshakeRejected(visitor().cookie(), "https://gate.test", 401);
	}

	/**
	 * WebSocket 연결 한도에 도달하면 재시도 가능한 종료 코드를 반환하는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void webSocketCapacityRespondsWithRetryableCloseCode() throws Exception
	{
		Visitor firstVisitor = visitor();
		register(firstVisitor);
		worker.runTenantOnce(tenant);
		Visitor secondVisitor = visitor();
		register(secondVisitor);
		worker.runTenantOnce(tenant);
		try(ConfigurableApplicationContext limited = new SpringApplicationBuilder(TrafficGateApplication.class).web(WebApplicationType.SERVLET)
				.run("--server.port=0", "--trafficgate.public.origin=https://gate.test", "--trafficgate.public.route-key-id=test-key", "--trafficgate.public.route-signing-key=AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=", "--trafficgate.public.visitor-hmac-key=AQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQE=", "--trafficgate.worker.auto-promote=false", "--trafficgate.websocket.update-ms=100", "--trafficgate.websocket.max-sessions=1"))
		{
			int limitedPort = ((ServletWebServerApplicationContext) limited).getWebServer().getPort();
			worker.runTenantOnce(tenant);
			SocketListener firstListener = new SocketListener(), secondListener = new SocketListener();
			WebSocket first = connectAt(limitedPort, firstVisitor.cookie(), "https://gate.test", firstListener);
			WebSocket other = null;
			try
			{
				firstListener.nextStatus("WAITING");
				other = connectAt(limitedPort, secondVisitor.cookie(), "https://gate.test", secondListener);
				assertThat(secondListener.closed.poll(5, TimeUnit.SECONDS)).isEqualTo(1013);
			}
			finally
			{
				first.abort();
				if(other != null)
				{
					other.abort();
				}
			}
		}
	}

	/**
	 * 다른 테넌트의 대기 항목이 없는 방문자 연결을 거부하는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void webSocketRejectsAVisitorWithoutAnEntryInAnotherTenant() throws Exception
	{
		Visitor owner = visitor();
		register(owner);
		worker.runTenantOnce(tenant);
		String otherTenant = UUID.randomUUID().toString();
		String otherTarget = UUID.randomUUID().toString();
		UUID otherRoute = UUID.randomUUID();
		jdbc.update("INSERT INTO target_guard (tenant_id, target_id, capacity) VALUES (?, ?, 1)", otherTenant, otherTarget);
		jdbc.update("INSERT INTO public_gate_route (tenant_id, target_id, route_id) VALUES (?, ?, ?)", otherTenant, otherTarget, otherRoute);
		try
		{
			worker.runTenantOnce(otherTenant);
			String otherPath = "/api/v1/gates/" + signer.issue(otherTenant, otherTarget, otherRoute, Instant.now()
					.plusSeconds(600));
			try
			{
				WebSocket socket = connectPath(port, otherPath, owner.cookie(), "https://gate.test", new SocketListener());
				socket.abort();
				throw new AssertionError("cross-tenant WebSocket unexpectedly succeeded");
			}
			catch(java.util.concurrent.ExecutionException exception)
			{
				assertThat(exception.getCause()).isInstanceOf(java.net.http.WebSocketHandshakeException.class);
				assertThat(((java.net.http.WebSocketHandshakeException) exception.getCause()).getResponse()
						           .statusCode()).isEqualTo(401);
			}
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
			jdbc.update("DELETE FROM target_guard WHERE tenant_id = ? AND target_id = ?", otherTenant, otherTarget);
			String ratePrefix = "trafficgate:rate:{" + digest(otherTenant) + "}:";
			redis.delete(List.of(ratePrefix + "tenant", ratePrefix + "client:" + digest("127.0.0.1")));
		}
	}

	/**
	 * 공개 경로가 폐기되면 WebSocket을 종료하는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void webSocketStopsWhenRouteIsRevoked() throws Exception
	{
		Visitor owner = visitor();
		register(owner);
		worker.runTenantOnce(tenant);
		SocketListener listener = new SocketListener();
		WebSocket socket = connect(owner.cookie(), "https://gate.test", listener);
		try
		{
			listener.nextStatus("WAITING");
			jdbc.update("UPDATE public_gate_route SET active = false WHERE tenant_id = ? AND target_id = ? AND route_id = ?", tenant, target, routeId);
			assertThat(listener.closed.poll(5, TimeUnit.SECONDS)).isEqualTo(1008);
		}
		finally
		{
			socket.abort();
		}
	}

	/**
	 * Redis 유실 동안 장애 알림을 보내고 복구 후 연결을 종료하는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void webSocketRemainsUnavailableAndPreservesTheEpochAfterRedisLoss() throws Exception
	{
		Visitor owner = visitor();
		String entry = register(owner);
		worker.runTenantOnce(tenant);
		SocketListener listener = new SocketListener();
		WebSocket socket = connect(owner.cookie(), "https://gate.test", listener);
		try
		{
			listener.nextStatus("WAITING");
			long epoch = jdbc.queryForObject("SELECT epoch FROM target_guard WHERE tenant_id = ? AND target_id = ?", Long.class, tenant, target);
			redis.delete(QueueRedisKeys.of(tenant, target, epoch).metadata());
			assertThat(listener.nextType("UNAVAILABLE").path("data").isNull()).isTrue();
			worker.runTenantOnce(tenant);
			assertThat(jdbc.queryForObject("SELECT state FROM target_guard WHERE tenant_id=? AND target_id=?", String.class, tenant, target)).isEqualTo("REDIS_BLOCKED");
			assertThat(jdbc.queryForObject("SELECT epoch FROM target_guard WHERE tenant_id=? AND target_id=?", Long.class, tenant, target)).isEqualTo(epoch);
			assertThat(jdbc.queryForObject("SELECT status FROM queue_entry WHERE tenant_id=? AND target_id=? AND id=CAST(? AS uuid)", String.class, tenant, target, entry)).isEqualTo("WAITING");
			assertThat(listener.closed.poll(500, TimeUnit.MILLISECONDS)).isNull();
		}
		finally
		{
			socket.abort();
		}
	}

	/**
	 * 허용하지 않은 클라이언트 WebSocket 메시지를 거부하는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void webSocketRejectsUnrecognizedClientMessages() throws Exception
	{
		Visitor owner = visitor();
		register(owner);
		worker.runTenantOnce(tenant);
		SocketListener listener = new SocketListener();
		WebSocket socket = connect(owner.cookie(), "https://gate.test", listener);
		try
		{
			listener.nextStatus("WAITING");
			socket.sendText("unexpected", true).get(5, TimeUnit.SECONDS);
			assertThat(listener.closed.poll(5, TimeUnit.SECONDS)).isEqualTo(1003);
		}
		finally
		{
			socket.abort();
		}
	}

	/**
	 * 클라이언트가 ping에 응답하지 않으면 WebSocket을 종료하는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void webSocketClosesWhenClientDoesNotAnswerPing() throws Exception
	{
		Visitor owner = visitor();
		register(owner);
		worker.runTenantOnce(tenant);
		try(var socket = new java.net.Socket("127.0.0.1", port))
		{
			socket.setSoTimeout(6000);
			String request = "GET " + path + "/ws HTTP/1.1\r\nHost: 127.0.0.1:" + port
					+ "\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Version: 13"
					+ "\r\nSec-WebSocket-Key: AAAAAAAAAAAAAAAAAAAAAA==\r\nOrigin: https://gate.test\r\nCookie: "
					+ owner.cookie().getName() + "=" + owner.cookie().getValue() + "\r\n\r\n";
			socket.getOutputStream().write(request.getBytes(StandardCharsets.US_ASCII));
			var input = new java.io.DataInputStream(socket.getInputStream());
			var headers = new java.io.ByteArrayOutputStream();
			int matched = 0;
			byte[] end = {13, 10, 13, 10};
			while(matched < end.length && headers.size() < 8192)
			{
				int value = input.readUnsignedByte();
				headers.write(value);
				matched = value == end[matched] ? matched + 1 : (value == end[0] ? 1 : 0);
			}
			assertThat(headers.toString(StandardCharsets.US_ASCII)).startsWith("HTTP/1.1 101");
			int closeCode = -1;
			while(closeCode < 0)
			{
				int opcode = input.readUnsignedByte() & 0x0f;
				int length = input.readUnsignedByte() & 0x7f;
				if(length == 126)
				{
					length = input.readUnsignedShort();
				}
				if(length == 127)
				{
					throw new AssertionError("unexpected oversized frame");
				}
				byte[] payload = input.readNBytes(length);
				if(opcode == 8 && payload.length >= 2)
				{
					closeCode = ((payload[0] & 0xff) << 8) | (payload[1] & 0xff);
				}
			}
			assertThat(closeCode).isEqualTo(4500);
		}
	}

	/**
	 * 두 Gate 인스턴스가 같은 승격 상태를 전달하는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void twoGateInstancesDeliverTheSamePromotion() throws Exception
	{
		Visitor owner = visitor();
		String entry = register(owner);
		worker.runTenantOnce(tenant);
		try(ConfigurableApplicationContext second = new SpringApplicationBuilder(TrafficGateApplication.class).web(WebApplicationType.SERVLET)
				.run("--server.port=0", "--trafficgate.public.origin=https://gate.test", "--trafficgate.public.route-key-id=test-key", "--trafficgate.public.route-signing-key=AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=", "--trafficgate.public.visitor-hmac-key=AQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQE=", "--trafficgate.security.code-encryption-key=AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=", "--trafficgate.worker.auto-promote=false", "--trafficgate.websocket.update-ms=100"))
		{
			int secondPort = ((ServletWebServerApplicationContext) second).getWebServer().getPort();
			SocketListener firstListener = new SocketListener();
			SocketListener secondListener = new SocketListener();
			WebSocket firstSocket = connectAt(port, owner.cookie(), "https://gate.test", firstListener);
			WebSocket secondSocket = connectAt(secondPort, owner.cookie(), "https://gate.test", secondListener);
			try
			{
				firstListener.nextStatus("WAITING");
				secondListener.nextStatus("WAITING");
				TenantContext.set(tenant);
				try
				{
					coordinator.promoteNext(target);
					coordinator.dispatchNext(target);
				}
				finally
				{
					TenantContext.clear();
				}
				assertThat(firstListener.nextStatus("RESERVED").path("data").path("entryId").asText()).isEqualTo(entry);
				assertThat(secondListener.nextStatus("RESERVED").path("data").path("entryId")
						           .asText()).isEqualTo(entry);
			}
			finally
			{
				firstSocket.abort();
				secondSocket.abort();
			}
		}
	}

	/**
	 * Gate 간 연결·재접속·승격에 따른 대기 리스 동작을 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	@EnabledIfEnvironmentVariable(named = "TRAFFICGATE_WAITING_LEASES_ENABLED", matches = "true")
	void waitingLeasesFollowSocketsAcrossGatesReconnectAndPromotion() throws Exception
	{
		Visitor owner = visitor();
		String entry = register(owner);
		worker.runTenantOnce(tenant);
		try(ConfigurableApplicationContext second = new SpringApplicationBuilder(TrafficGateApplication.class).web(WebApplicationType.SERVLET)
				.run("--server.port=0", "--trafficgate.public.origin=https://gate.test", "--trafficgate.public.route-key-id=test-key", "--trafficgate.public.route-signing-key=AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=", "--trafficgate.public.visitor-hmac-key=AQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQE=", "--trafficgate.security.code-encryption-key=AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=", "--trafficgate.worker.auto-promote=false", "--trafficgate.websocket.update-ms=100", "--trafficgate.websocket.waiting-leases-enabled=true", "--trafficgate.websocket.waiting-lease-renew-ms=1000"))
		{
			int secondPort = ((ServletWebServerApplicationContext) second).getWebServer().getPort();
			SocketListener firstListener = new SocketListener();
			SocketListener secondListener = new SocketListener();
			WebSocket first = connectAt(port, owner.cookie(), "https://gate.test", firstListener);
			WebSocket other = connectAt(secondPort, owner.cookie(), "https://gate.test", secondListener);
			WebSocket reconnect = null;
			try
			{
				assertThat(firstListener.nextStatus("WAITING").path("data").path("entryId").asText()).isEqualTo(entry);
				secondListener.nextStatus("WAITING");
				awaitLeaseCount(2);
				Instant before = jdbc.queryForObject("SELECT min(lease_until) FROM waiting_connection WHERE tenant_id=? AND target_id=?", java.sql.Timestamp.class, tenant, target)
						.toInstant();
				long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(8);
				while(System.nanoTime() < deadline
						&& !jdbc.queryForObject("SELECT min(lease_until) FROM waiting_connection WHERE tenant_id=? AND target_id=?", java.sql.Timestamp.class, tenant, target)
						.toInstant().isAfter(before))
				{
					Thread.sleep(100);
				}
				assertThat(jdbc.queryForObject("SELECT min(lease_until) FROM waiting_connection WHERE tenant_id=? AND target_id=?", java.sql.Timestamp.class, tenant, target)
						           .toInstant()).isAfter(before);
				first.sendClose(WebSocket.NORMAL_CLOSURE, "refresh").get(5, TimeUnit.SECONDS);
				awaitLeaseCount(1);
				SocketListener next = new SocketListener();
				reconnect = connect(owner.cookie(), "https://gate.test", next);
				assertThat(next.nextStatus("WAITING").path("data").path("entryId").asText()).isEqualTo(entry);
				awaitLeaseCount(2);
				TenantContext.set(tenant);
				try
				{
					coordinator.promoteNext(target);
					coordinator.dispatchNext(target);
				}
				finally
				{
					TenantContext.clear();
				}
				assertThat(next.nextStatus("RESERVED").path("data").path("entryId").asText()).isEqualTo(entry);
				assertThat(secondListener.nextStatus("RESERVED").path("data").path("entryId")
						           .asText()).isEqualTo(entry);
				SocketListener reservedListener = new SocketListener();
				WebSocket reserved = connect(owner.cookie(), "https://gate.test", reservedListener);
				try
				{
					assertThat(reservedListener.nextStatus("RESERVED").path("data").path("entryId")
							           .asText()).isEqualTo(entry);
				}
				finally
				{
					reserved.abort();
				}
				assertThat(jdbc.queryForObject("SELECT count(*) FROM waiting_connection WHERE tenant_id=? AND target_id=?", Integer.class, tenant, target)).isEqualTo(3);
			}
			finally
			{
				first.abort();
				other.abort();
				if(reconnect != null)
				{
					reconnect.abort();
				}
			}
		}
	}

	/**
	 * 유효한 대기 연결 리스 수가 기대값이 될 때까지 기다린다.
	 *
	 * @param expected 기대하는 리스 수
	 * @throws Exception 조회 또는 대기에 실패했을 때
	 */
	private void awaitLeaseCount(int expected) throws Exception
	{
		long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
		int actual;
		do
		{
			actual = jdbc.queryForObject("SELECT count(*) FROM waiting_connection WHERE tenant_id=? AND target_id=? AND closed_at IS NULL AND lease_until>clock_timestamp()", Integer.class, tenant, target);
			if(actual == expected)
			{
				return;
			}
			Thread.sleep(100);
		}
		while(System.nanoTime() < deadline);
		assertThat(actual).isEqualTo(expected);
	}

	/**
	 * 기본 Gate의 대기 WebSocket에 연결한다.
	 *
	 * @param cookie   시험용 방문자 쿠키
	 * @param origin   WebSocket 요청 origin
	 * @param listener 메시지 관찰자
	 * @return 열린 WebSocket
	 * @throws Exception 연결에 실패했을 때
	 */
	private WebSocket connect(Cookie cookie, String origin, SocketListener listener) throws Exception
	{
		return connectAt(port, cookie, origin, listener);
	}

	/**
	 * 지정한 포트의 Gate에 대기 WebSocket을 연결한다.
	 *
	 * @param targetPort Gate 수신 포트
	 * @param cookie     시험용 방문자 쿠키
	 * @param origin     WebSocket 요청 origin
	 * @param listener   메시지 관찰자
	 * @return 열린 WebSocket
	 * @throws Exception 연결에 실패했을 때
	 */
	private WebSocket connectAt(int targetPort, Cookie cookie, String origin, SocketListener listener) throws Exception
	{
		return connectPath(targetPort, path, cookie, origin, listener);
	}

	/**
	 * 지정한 Gate 포트와 경로로 대기 WebSocket을 연결한다.
	 *
	 * @param targetPort Gate 수신 포트
	 * @param gatePath   공개 Gate 경로
	 * @param cookie     시험용 방문자 쿠키
	 * @param origin     WebSocket 요청 origin
	 * @param listener   메시지 관찰자
	 * @return 열린 WebSocket
	 * @throws Exception 연결에 실패했을 때
	 */
	private WebSocket connectPath(int targetPort, String gatePath, Cookie cookie, String origin,
								  SocketListener listener) throws Exception
	{
		var builder = HttpClient.newHttpClient().newWebSocketBuilder().header("Origin", origin);
		if(cookie != null)
		{
			builder.header("Cookie", cookie.getName() + "=" + cookie.getValue());
		}
		return builder.buildAsync(URI.create("ws://127.0.0.1:" + targetPort + gatePath + "/ws"), listener)
				.get(5, TimeUnit.SECONDS);
	}

	/**
	 * 대기 WebSocket 핸드셰이크의 거부 상태를 확인한다.
	 *
	 * @param cookie         시험용 방문자 쿠키
	 * @param origin         WebSocket 요청 origin
	 * @param expectedStatus 예상 HTTP 응답 상태
	 * @throws Exception 연결 또는 결과 검증에 실패했을 때
	 */
	private void assertHandshakeRejected(Cookie cookie, String origin, int expectedStatus) throws Exception
	{
		try
		{
			WebSocket socket = connect(cookie, origin, new SocketListener());
			socket.abort();
			throw new AssertionError("WebSocket handshake unexpectedly succeeded");
		}
		catch(java.util.concurrent.ExecutionException exception)
		{
			assertThat(exception.getCause()).isInstanceOf(java.net.http.WebSocketHandshakeException.class);
			var handshake = (java.net.http.WebSocketHandshakeException) exception.getCause();
			assertThat(handshake.getResponse().statusCode()).isEqualTo(expectedStatus);
		}
	}

	/**
	 * 대기 WebSocket 시험 메시지 관찰자.
	 *
	 * @author changyeob lee(surisuri)
	 * @version 1.0 2026-11-03
	 */
	private final class SocketListener implements WebSocket.Listener
	{
		/**
		 * 수신한 WebSocket 메시지 대기열.
		 */
		private final BlockingQueue<String> messages = new LinkedBlockingQueue<>();
		/**
		 * 연결 종료 코드를 전달할 비동기 값.
		 */
		private final BlockingQueue<Integer> closed = new LinkedBlockingQueue<>();
		/**
		 * 분할 수신된 WebSocket 메시지 조각.
		 */
		private final StringBuilder fragments = new StringBuilder();

		/**
		 * {@inheritDoc}
		 */
		@Override
		public void onOpen(WebSocket socket)
		{
			socket.request(1);
		}

		/**
		 * {@inheritDoc}
		 */
		@Override
		public CompletionStage<?> onText(WebSocket socket, CharSequence data, boolean last)
		{
			fragments.append(data);
			if(last)
			{
				messages.add(fragments.toString());
				fragments.setLength(0);
			}
			socket.request(1);
			return null;
		}

		/**
		 * {@inheritDoc}
		 */
		@Override
		public CompletionStage<?> onClose(WebSocket socket, int statusCode, String reason)
		{
			closed.add(statusCode);
			return null;
		}

		/**
		 * {@inheritDoc}
		 */
		@Override
		public CompletionStage<?> onPing(WebSocket socket, java.nio.ByteBuffer message)
		{
			socket.request(1);
			return socket.sendPong(message);
		}

		/**
		 * 기대하는 대기 상태 메시지를 기다린다.
		 *
		 * @param status 기대하는 대기 상태
		 * @return 수신한 상태 JSON
		 * @throws Exception 메시지를 읽거나 파싱하지 못했을 때
		 */
		tools.jackson.databind.JsonNode nextStatus(String status) throws Exception
		{
			long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
			while(System.nanoTime() < deadline)
			{
				String message = messages.poll(200, TimeUnit.MILLISECONDS);
				if(message != null)
				{
					var node = json.readTree(message);
					if("QUEUE_STATUS".equals(node.path("type").asText()) && status.equals(node.path("data")
							                                                                      .path("status")
							                                                                      .asText()))
					{
						return node;
					}
				}
			}
			throw new AssertionError("queue status not received: " + status);
		}

		/**
		 * 기대하는 유형의 WebSocket 이벤트를 기다린다.
		 *
		 * @param type 기대하는 이벤트 유형
		 * @return 수신한 이벤트 JSON
		 * @throws Exception 메시지를 읽거나 파싱하지 못했을 때
		 */
		tools.jackson.databind.JsonNode nextType(String type) throws Exception
		{
			long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
			while(System.nanoTime() < deadline)
			{
				String message = messages.poll(200, TimeUnit.MILLISECONDS);
				if(message != null)
				{
					var node = json.readTree(message);
					if(type.equals(node.path("type").asText()))
					{
						return node;
					}
				}
			}
			throw new AssertionError("event not received: " + type);
		}
	}

	/**
	 * 시험용 방문자와 CSRF 쿠키를 발급받는다.
	 *
	 * @return 발급된 방문자 자격
	 * @throws Exception 요청 또는 응답 검증에 실패했을 때
	 */
	private Visitor visitor() throws Exception
	{
		var result = mvc.perform(get(path + "/visitor")).andExpect(status().isOk()).andReturn();
		Cookie cookie = result.getResponse().getCookie("__Host-trafficgate-visitor");
		Cookie csrfCookie = result.getResponse().getCookie("__Host-trafficgate-csrf");
		assertThat(cookie).isNotNull();
		assertThat(cookie.isHttpOnly()).isTrue();
		assertThat(cookie.getSecure()).isTrue();
		String csrf = json.readTree(result.getResponse().getContentAsString()).path("data").path("csrfToken").asText();
		return new Visitor(cookie, csrfCookie, csrf);
	}

	/**
	 * 시험용 방문자를 대기열에 등록한다.
	 *
	 * @param visitor 등록할 방문자 자격
	 * @return 등록된 대기 항목 식별자
	 * @throws Exception 요청 또는 응답 검증에 실패했을 때
	 */
	private String register(Visitor visitor) throws Exception
	{
		var result = mvc.perform(post(path + "/entries").cookie(visitor.cookie(), visitor.csrfCookie())
				                         .header("Origin", "https://gate.test").header("X-XSRF-TOKEN", visitor.csrf()))
				.andExpect(status().isOk()).andReturn();
		return json.readTree(result.getResponse().getContentAsString()).path("data").path("entryId").asText();
	}

	/**
	 * 지정된 방문자 예약의 입장 코드를 발급받는다.
	 *
	 * @param visitor 예약 소유자의 자격
	 * @param entry   대기 항목 식별자
	 * @param key     멱등 키
	 * @return 발급된 입장 코드
	 * @throws Exception 요청 또는 응답 검증에 실패했을 때
	 */
	private String claim(Visitor visitor, String entry, String key) throws Exception
	{
		var result = mvc.perform(post(
						path + "/admissions/" + entry + "/claim").cookie(visitor.cookie(), visitor.csrfCookie())
				                         .header("Origin", "https://gate.test").header("X-XSRF-TOKEN", visitor.csrf())
				                         .header("Idempotency-Key", key)).andExpect(status().isOk())
				.andExpect(jsonPath("$.data.exchangeUntil").exists())
				.andExpect(org.springframework.test.web.servlet.result.MockMvcResultMatchers.header()
						           .string("Cache-Control", "no-store")).andReturn();
		return json.readTree(result.getResponse().getContentAsString()).path("data").path("code").asText();
	}

	/**
	 * 공개 대기 API 시험의 방문자 자격.
	 *
	 * @param cookie     방문자 쿠키
	 * @param csrfCookie CSRF 쿠키
	 * @param csrf       CSRF 토큰
	 * @author changyeob lee(surisuri)
	 * @version 1.0 2026-11-03
	 */
	private record Visitor(Cookie cookie,
						   Cookie csrfCookie,
						   String csrf)
	{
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
