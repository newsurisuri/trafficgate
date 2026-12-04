/*
 * @(#)PresenceWebSocketIntegrationTest.java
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
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.web.servlet.MockMvc;
import per.surisuri.trafficgate.application.queue.AdmissionService;
import per.surisuri.trafficgate.application.queue.QueueCoordinator;
import per.surisuri.trafficgate.application.queue.QueueRecoveryService;
import per.surisuri.trafficgate.application.queue.QueueWorker;
import per.surisuri.trafficgate.common.tenant.TenantContext;
import per.surisuri.trafficgate.external.redis.QueueRedisKeys;
import per.surisuri.trafficgate.external.security.GateRouteSigner;
import tools.jackson.databind.ObjectMapper;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.WebSocket;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Instant;
import java.util.HexFormat;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/**
 * 실제 WebSocket과 대상 서비스 인증을 검증한다.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-04
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT, properties = {
		"trafficgate.public.origin=https://gate.test", "trafficgate.public.route-key-id=test-key",
		"trafficgate.public.route-signing-key=AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=",
		"trafficgate.public.visitor-hmac-key=AQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQE=",
		"trafficgate.security.code-encryption-key=AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=",
		"trafficgate.security.presence-signing-key=AQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQE=",
		"trafficgate.worker.auto-promote=false", "trafficgate.worker.health-validity-seconds=60",
		"trafficgate.presence.auth-seconds=2", "trafficgate.presence.check-ms=200",
		"spring.datasource.hikari.minimum-idle=0", "spring.datasource.hikari.maximum-pool-size=4",
		"trafficgate.target.require-https=false"})
@AutoConfigureMockMvc
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
@EnabledIfEnvironmentVariable(named = "TRAFFICGATE_INTEGRATION_TESTS", matches = "true")
class PresenceWebSocketIntegrationTest
{
	/**
	 * 시험용 대상 서비스 비밀.
	 */
	private static final String SECRET = "synthetic-service-secret-for-test-only-123456";
	/**
	 * HTTP API를 검증할 시험 클라이언트.
	 */
	@Autowired
	MockMvc mvc;
	/**
	 * 시험 요청과 응답의 JSON 처리기.
	 */
	@Autowired
	ObjectMapper json;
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
	 * 공개 경로 토큰 서명 및 검증기.
	 */
	@Autowired
	GateRouteSigner signer;
	/**
	 * 대기열 대상 처리 작업자.
	 */
	@Autowired
	QueueWorker worker;
	/**
	 * 대기열 건강 확인과 복구 서비스.
	 */
	@Autowired
	QueueRecoveryService recovery;
	/**
	 * 대기열 등록·조회·승격 조정자.
	 */
	@Autowired
	QueueCoordinator queue;
	/**
	 * 입장 발급·교환·검증 서비스.
	 */
	@Autowired
	AdmissionService admissions;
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
	 * 시험에서 사용할 Gate API 경로.
	 */
	String gatePath;
	/**
	 * 시험용 대기열 항목 식별자.
	 */
	UUID entry;

	/**
	 * 입장 WebSocket 시험 대상과 자격을 준비한다.
	 *
	 * @throws Exception 시험 준비 또는 정리에 실패했을 때
	 */
	@BeforeEach
	void setup() throws Exception
	{
		tenant = UUID.randomUUID().toString();
		target = UUID.randomUUID().toString();
		UUID route = UUID.randomUUID();
		jdbc.update("INSERT INTO target_guard (tenant_id,target_id,capacity) VALUES (?,?,1)", tenant, target);
		jdbc.update("INSERT INTO public_gate_route (tenant_id,target_id,route_id,landing_url) VALUES (?,?,?,?)", tenant,
					target, route, "https://shop.example/landing");
		jdbc.update(
				"INSERT INTO target_service_key (tenant_id,target_id,service_id,key_id,secret_hash) VALUES (?,?,?,?,?)",
				tenant, target, "shop", "key-1", HexFormat.of().formatHex(
						MessageDigest.getInstance("SHA-256").digest(SECRET.getBytes(StandardCharsets.UTF_8))));
		worker.runTenantOnce(tenant);
		TenantContext.set(tenant);
		try
		{
			entry = queue.register(target, "visitor");
			queue.dispatchNext(target);
			queue.promoteNext(target);
			queue.dispatchNext(target);
			String code = admissions.claim(target, entry, "visitor", "claim-key").code();
			admissions.exchange(target, "shop", "key-1", SECRET, code, "exchange-key");
		}
		finally
		{
			TenantContext.clear();
		}
		gatePath = "/api/v1/gates/" + signer.issue(tenant, target, route, Instant.now().plusSeconds(600));
	}

	/**
	 * 시험 연결과 저장소 자료를 정리한다.
	 */
	@AfterEach
	void cleanup()
	{
		TenantContext.clear();
		for(long epoch = 1; epoch <= 8; epoch++)
		{
			QueueRedisKeys keys = QueueRedisKeys.of(tenant, target, epoch);
			redis.delete(List.of(keys.metadata(), keys.waiting()));
		}
		jdbc.update("DELETE FROM public_gate_route WHERE tenant_id=? AND target_id=?", tenant, target);
		jdbc.update("DELETE FROM queue_recovery_event WHERE tenant_id=? AND target_id=?", tenant, target);
		jdbc.update("DELETE FROM queue_outbox WHERE tenant_id=? AND target_id=?", tenant, target);
		jdbc.update("DELETE FROM queue_entry WHERE tenant_id=? AND target_id=?", tenant, target);
		jdbc.update("DELETE FROM target_service_key WHERE tenant_id=? AND target_id=?", tenant, target);
		jdbc.update("DELETE FROM target_guard WHERE tenant_id=? AND target_id=?", tenant, target);
		String hash = digest(tenant);
		for(String kind : List.of("trafficgate:rate:", "trafficgate:target-rate:"))
		{
			String prefix = kind + "{" + hash + "}:";
			redis.delete(List.of(prefix + "tenant", prefix + "client:" + digest("127.0.0.1")));
		}
	}

	/**
	 * 두 탭이 인증되고 입장 종료 후 연결이 닫히는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void twoTabsAuthenticateAndCloseAfterTheAdmissionIsReleased() throws Exception
	{
		String credential = credential();
		TenantContext.set(tenant);
		try
		{
			queue.register(target, "next-visitor");
		}
		finally
		{
			TenantContext.clear();
		}
		var first = new Listener();
		var second = new Listener();
		WebSocket a = connect(first), b = connect(second);
		try
		{
			String auth = json.writeValueAsString(java.util.Map.of("type", "AUTH", "credential", credential));
			a.sendText(auth, true).get(5, TimeUnit.SECONDS);
			b.sendText(auth, true).get(5, TimeUnit.SECONDS);
			assertThat(first.ready.get(8, TimeUnit.SECONDS)).isEqualTo("{\"type\":\"READY\"}");
			assertThat(second.ready.get(8, TimeUnit.SECONDS)).isEqualTo("{\"type\":\"READY\"}");
			a.sendText("{\"type\":\"ACTIVITY\"}", true).get(5, TimeUnit.SECONDS);
			assertThat(jdbc.queryForObject("SELECT status FROM queue_entry WHERE tenant_id=? AND target_id=? AND id=?",
										   String.class, tenant, target, entry)).isEqualTo("ACTIVE");
			mvc.perform(auth(post(gatePath + "/target/admissions/" + entry + "/release"))).andExpect(status().isOk());
			assertThat(first.closed.get(12, TimeUnit.SECONDS)).isNotNull();
			assertThat(second.closed.get(12, TimeUnit.SECONDS)).isNotNull();
		}
		finally
		{
			a.abort();
			b.abort();
		}
	}

	/**
	 * 잘못된 origin과 입장 연결 자격을 거부하는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void wrongOriginAndInvalidCredentialAreRejected() throws Exception
	{
		mvc.perform(get(gatePath + "/presence").header("Origin", "https://other.example")).andExpect(
				status().isForbidden());
		mvc.perform(get(gatePath + "/presence")).andExpect(status().isForbidden());
		var listener = new Listener();
		WebSocket socket = connect(listener);
		try
		{
			socket.sendText("{\"type\":\"AUTH\",\"credential\":\"invalid\"}", true).get(5, TimeUnit.SECONDS);
			assertThat(listener.closed.get(8, TimeUnit.SECONDS)).isEqualTo(1008);
			assertThat(listener.ready).isNotCompleted();
		}
		finally
		{
			socket.abort();
		}
	}

	/**
	 * 인증되지 않은 연결을 인증 기한 뒤 종료하는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void unauthenticatedConnectionIsClosedAfterTheAuthenticationDeadline() throws Exception
	{
		var listener = new Listener();
		WebSocket socket = connect(listener);
		try
		{
			assertThat(listener.closed.get(6, TimeUnit.SECONDS)).isEqualTo(1008);
			assertThat(listener.ready).isNotCompleted();
		}
		finally
		{
			socket.abort();
		}
	}

	/**
	 * 종료된 입장이 아직 유효한 자격으로 재접속하지 못하는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void releasedAdmissionCannotReconnectUsingAnUnexpiredCredential() throws Exception
	{
		String token = credential();
		mvc.perform(auth(post(gatePath + "/target/admissions/" + entry + "/release"))).andExpect(status().isOk());
		var listener = new Listener();
		WebSocket socket = connect(listener);
		try
		{
			socket.sendText(json.writeValueAsString(java.util.Map.of("type", "AUTH", "credential", token)), true).get(5,
																													  TimeUnit.SECONDS);
			assertThat(listener.closed.get(8, TimeUnit.SECONDS)).isNotNull();
			assertThat(listener.ready).isNotCompleted();
		}
		finally
		{
			socket.abort();
		}
	}

	/**
	 * 복구 후 이전 세대 자격으로 재접속하지 못하는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void oldEpochCredentialCannotReconnectAfterRecovery() throws Exception
	{
		String token = credential();
		long epoch = jdbc.queryForObject("SELECT epoch FROM target_guard WHERE tenant_id=? AND target_id=?", Long.class,
										 tenant, target);
		// This test models an older unprotected target to isolate stale-credential behavior.
		jdbc.update("UPDATE target_guard SET recovery_requires_recheck=false WHERE tenant_id=? AND target_id=?", tenant,
					target);
		TenantContext.set(tenant);
		try
		{
			assertThat(recovery.beginRecovery(target, epoch, UUID.randomUUID())).isTrue();
		}
		finally
		{
			TenantContext.clear();
		}
		worker.runTenantOnce(tenant);
		var listener = new Listener();
		WebSocket socket = connect(listener);
		try
		{
			socket.sendText(json.writeValueAsString(java.util.Map.of("type", "AUTH", "credential", token)), true).get(5,
																													  TimeUnit.SECONDS);
			assertThat(listener.closed.get(8, TimeUnit.SECONDS)).isNotNull();
			assertThat(listener.ready).isNotCompleted();
		}
		finally
		{
			socket.abort();
		}
	}

	/**
	 * Redis 유실 시 인증된 연결을 종료하는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void redisLossClosesAnAuthenticatedConnection() throws Exception
	{
		String token = credential();
		var listener = new Listener();
		WebSocket socket = connect(listener);
		try
		{
			socket.sendText(json.writeValueAsString(java.util.Map.of("type", "AUTH", "credential", token)), true).get(5,
																													  TimeUnit.SECONDS);
			assertThat(listener.ready.get(8, TimeUnit.SECONDS)).isEqualTo("{\"type\":\"READY\"}");
			long epoch = jdbc.queryForObject("SELECT epoch FROM target_guard WHERE tenant_id=? AND target_id=?",
											 Long.class, tenant, target);
			redis.delete(QueueRedisKeys.of(tenant, target, epoch).metadata());
			assertThat(listener.closed.get(12, TimeUnit.SECONDS)).isNotNull();
		}
		finally
		{
			socket.abort();
		}
	}

	/**
	 * 시험 입장의 WebSocket 자격을 발급받는다.
	 *
	 * @return 발급된 시험 자격
	 * @throws Exception 요청 또는 응답 검증에 실패했을 때
	 */
	private String credential() throws Exception
	{
		var response = mvc.perform(auth(post(gatePath + "/target/admissions/" + entry + "/presence-credential")))
				.andExpect(status().isOk()).andReturn();
		return json.readTree(response.getResponse().getContentAsString()).path("data").path("credential").asText();
	}

	/**
	 * 대상 입장 WebSocket에 연결한다.
	 *
	 * @param listener WebSocket 이벤트 관찰자
	 * @return 열린 WebSocket
	 * @throws Exception 연결에 실패했을 때
	 */
	private WebSocket connect(Listener listener) throws Exception
	{
		return HttpClient.newHttpClient().newWebSocketBuilder().header("Origin", "https://shop.example").buildAsync(
				URI.create("ws://127.0.0.1:" + port + gatePath + "/presence"), listener).get(8, TimeUnit.SECONDS);
	}

	/**
	 * 대상 서비스 인증 헤더를 시험 요청에 추가한다.
	 *
	 * @param request HTTP 요청 빌더
	 * @return 인증 헤더가 추가된 요청
	 */
	private static org.springframework.test.web.servlet.request.MockHttpServletRequestBuilder auth(
			org.springframework.test.web.servlet.request.MockHttpServletRequestBuilder request)
	{
		return request.header("Authorization", "Bearer " + SECRET).header("X-TrafficGate-Service", "shop").header(
				"X-TrafficGate-Key-Id", "key-1");
	}

	/**
	 * 시험용 문자열의 SHA-256 해시를 계산한다.
	 *
	 * @param input 해시할 문자열
	 * @return 16진수 해시
	 */
	private static String digest(String input)
	{
		try
		{
			return HexFormat.of().formatHex(
					MessageDigest.getInstance("SHA-256").digest(input.getBytes(StandardCharsets.UTF_8)));
		}
		catch(Exception exception)
		{
			throw new IllegalStateException(exception);
		}
	}

	/**
	 * 입장 WebSocket 시험 메시지 관찰자.
	 *
	 * @author changyeob lee(surisuri)
	 * @version 1.0 2026-11-04
	 */
	private static final class Listener implements WebSocket.Listener
	{
		/**
		 * 연결 준비 결과를 전달할 비동기 값.
		 */
		final CompletableFuture<String> ready = new CompletableFuture<>();
		/**
		 * 연결 종료 코드를 전달할 비동기 값.
		 */
		final CompletableFuture<Integer> closed = new CompletableFuture<>();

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
			if(last)
			{
				ready.complete(data.toString());
			}
			socket.request(1);
			return null;
		}

		/**
		 * {@inheritDoc}
		 */
		@Override
		public CompletionStage<?> onPing(WebSocket socket, ByteBuffer data)
		{
			socket.request(1);
			return socket.sendPong(data);
		}

		/**
		 * {@inheritDoc}
		 */
		@Override
		public CompletionStage<?> onClose(WebSocket socket, int code, String reason)
		{
			closed.complete(code);
			return null;
		}

		/**
		 * {@inheritDoc}
		 */
		@Override
		public void onError(WebSocket socket, Throwable error)
		{
			ready.completeExceptionally(error);
			closed.completeExceptionally(error);
		}
	}
}
