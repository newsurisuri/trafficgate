/*
 * @(#)WaitingBrowserIntegrationTest.java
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
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;
import per.surisuri.trafficgate.TrafficGateApplication;
import per.surisuri.trafficgate.application.queue.AdmissionService;
import per.surisuri.trafficgate.application.queue.ClockSafetyService;
import per.surisuri.trafficgate.application.queue.QueueCoordinator;
import per.surisuri.trafficgate.application.queue.QueueHealthMonitor;
import per.surisuri.trafficgate.application.queue.QueueWorker;
import per.surisuri.trafficgate.application.queue.WaitingConnectionCleanupWorker;
import per.surisuri.trafficgate.application.queue.WaitingStatusService;
import per.surisuri.trafficgate.common.tenant.TenantContext;
import per.surisuri.trafficgate.domain.queue.GateInventoryConfigPort;
import per.surisuri.trafficgate.domain.queue.QueueProjectionUnavailableException;
import per.surisuri.trafficgate.external.redis.QueueRedisKeys;
import per.surisuri.trafficgate.external.security.GateRouteSigner;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

import java.net.ServerSocket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.net.http.WebSocket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.doReturn;

/**
 * 실제 브라우저, Gate, Redis, PostgreSQL, 별도 freetour Worker를 연결한다.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-03
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.DEFINED_PORT, properties = {
		"trafficgate.public.route-key-id=test-key",
		"trafficgate.public.route-signing-key=AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=",
		"trafficgate.public.visitor-hmac-key=AQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQE=",
		"trafficgate.security.code-encryption-key=AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=",
		"trafficgate.security.presence-signing-key=AQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQE=",
		"trafficgate.target.require-https=false", "trafficgate.public.allow-local-destination=true",
		"trafficgate.worker.auto-promote=false", "trafficgate.worker.health-validity-seconds=120",
		"trafficgate.websocket.update-ms=100"})
@EnabledIfEnvironmentVariable(named = "TRAFFICGATE_INTEGRATION_TESTS", matches = "true")
@EnabledIfEnvironmentVariable(named = "TRAFFICGATE_BROWSER_TESTS", matches = "true")
class WaitingBrowserIntegrationTest
{
	/**
	 * 브라우저 시험 Gate의 수신 포트.
	 */
	private static final int GATE_PORT = freePort();
	/**
	 * 시험용 대상 서비스 비밀.
	 */
	private static final String SECRET = "synthetic-service-secret-for-test-only-123456";
	/**
	 * 브라우저 관리자 시험용 테넌트 식별자.
	 */
	private static final String ADMIN_TENANT = "browser-test-" + UUID.randomUUID();
	/**
	 * 시험용 로컬 관리자 토큰.
	 */
	private static final String ADMIN_TOKEN = "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";

	/**
	 * 브라우저 시험의 포트와 로컬 관리자 설정을 등록한다.
	 *
	 * @param registry 동적 속성 등록기
	 */
	@DynamicPropertySource
	static void configure(DynamicPropertyRegistry registry)
	{
		registry.add("server.port", () -> GATE_PORT);
		registry.add("trafficgate.public.origin", () -> "http://127.0.0.1:" + GATE_PORT);
		registry.add("trafficgate.admin.enabled", () -> true);
		registry.add("trafficgate.admin.tenant", () -> ADMIN_TENANT);
		registry.add("trafficgate.admin.token-hash", () -> digest(ADMIN_TOKEN));
	}

	/**
	 * 실제 호스트 브라우저나 키체인을 건드리지 않도록 격리 시험 설정을 요구한다.
	 */
	@BeforeAll
	static void requireIsolatedBrowserEnvironment()
	{
		validateBrowserEnvironment(System.getProperty("os.name"), System.getenv("TRAFFICGATE_ISOLATED_BROWSER_TESTS"),
								   System.getenv("TRAFFICGATE_CHROME_BIN"));
	}

	/**
	 * 테스트가 지정된 Linux 브라우저로만 명시적으로 실행되는지 확인한다.
	 *
	 * @param os       운영체제 이름
	 * @param isolated 격리 실행 명시 여부
	 * @param binary   시험용 브라우저 실행 파일
	 */
	static void validateBrowserEnvironment(String os, String isolated, String binary)
	{
		if(!"Linux".equals(os) || !"true".equals(isolated) || binary == null || !Path.of(binary).isAbsolute())
		{
			throw new IllegalStateException(
					"browser integration tests require an explicitly isolated Linux environment and absolute TRAFFICGATE_CHROME_BIN");
		}
	}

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
	 * 시험에 사용할 대기 연결 정리 작업자.
	 */
	@Autowired
	WaitingConnectionCleanupWorker waitingCleanup;
	/**
	 * 독립 대기열 건강 확인 모니터.
	 */
	@MockitoSpyBean
	QueueHealthMonitor healthMonitor;
	/**
	 * 대기 상태 조회 및 동기화 조정 서비스.
	 */
	@MockitoSpyBean
	WaitingStatusService waitingStatuses;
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
	 * 시각 차단 상태를 검증하고 재개하는 서비스.
	 */
	@Autowired
	ClockSafetyService clockSafety;
	/**
	 * 공개 경로 토큰 서명 및 검증기.
	 */
	@Autowired
	GateRouteSigner signer;
	/**
	 * Gate 예상 구성 저장소 계약.
	 */
	@Autowired
	GateInventoryConfigPort inventoryConfigs;
	/**
	 * 시험 요청과 응답의 JSON 처리기.
	 */
	@Autowired
	ObjectMapper json;
	/**
	 * 시험용 임시 디렉터리.
	 */
	@TempDir
	Path temporary;
	/**
	 * 시험 대상이 속한 테넌트 식별자.
	 */
	String tenant;
	/**
	 * 시험 대상 식별자.
	 */
	String target;
	/**
	 * 시험용 공개 경로 토큰.
	 */
	String routeToken;
	/**
	 * 브라우저에서 추가로 생성한 대상 식별자.
	 */
	String browserCreatedTarget;
	/**
	 * 시험에 사용하는 공개 경로 식별자.
	 */
	UUID route;
	/**
	 * 시험 대상 서버의 수신 포트.
	 */
	int targetPort;
	/**
	 * 첫 번째 시험용 freetour Worker 프로세스.
	 */
	Process freetour;
	/**
	 * 두 번째 시험용 freetour Worker 프로세스.
	 */
	Process secondFreetour;
	/**
	 * 시험용 대상 서버 프록시 프로세스.
	 */
	Process testProxy;
	/**
	 * 시험용 Chrome 프로세스.
	 */
	Process browser;
	/**
	 * 두 번째 시험용 Chrome 프로세스.
	 */
	Process otherBrowser;
	/**
	 * 시험용 HTTP 및 WebSocket 클라이언트.
	 */
	final HttpClient http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(1)).build();

	/**
	 * 시험 대상·경로·서비스 키를 준비한다.
	 *
	 * @throws Exception 시험 자료 준비에 실패했을 때
	 */
	@BeforeEach
	void setup() throws Exception
	{
		tenant = ADMIN_TENANT;
		target = UUID.randomUUID().toString();
		route = UUID.randomUUID();
		targetPort = freePort();
		jdbc.update("INSERT INTO target_guard (tenant_id, target_id, capacity) VALUES (?, ?, 1)", tenant, target);
		jdbc.update("INSERT INTO public_gate_route (tenant_id, target_id, route_id, landing_url) VALUES (?, ?, ?, ?)",
					tenant, target, route, "http://127.0.0.1:" + targetPort + "/trafficgate/landing");
		jdbc.update(
				"INSERT INTO target_service_key (tenant_id, target_id, service_id, key_id, secret_hash) VALUES (?, ?, ?, ?, ?)",
				tenant, target, "freetour", "key-1", digest(SECRET));
		worker.runTenantOnce(tenant);
		routeToken = signer.issue(tenant, target, route, Instant.now().plusSeconds(600));
	}

	/**
	 * 시험 프로세스와 저장소 자료를 정리한다.
	 *
	 * @throws Exception 시험 자료 정리에 실패했을 때
	 */
	@AfterEach
	void cleanup() throws Exception
	{
		stop(browser);
		stop(otherBrowser);
		stop(testProxy);
		stop(freetour);
		stop(secondFreetour);
		TenantContext.clear();
		for(long epoch = 1; epoch <= 8; epoch++)
		{
			QueueRedisKeys keys = QueueRedisKeys.of(tenant, target, epoch);
			redis.delete(List.of(keys.metadata(), keys.waiting()));
		}
		jdbc.update("DELETE FROM admin_config_audit WHERE tenant_id = ? AND target_id = ?", tenant, target);
		jdbc.update("DELETE FROM public_gate_route WHERE tenant_id = ? AND target_id = ?", tenant, target);
		jdbc.update("DELETE FROM queue_recovery_event WHERE tenant_id = ? AND target_id = ?", tenant, target);
		jdbc.update("DELETE FROM clock_recovery_event WHERE tenant_id = ? AND target_id = ?", tenant, target);
		jdbc.update("DELETE FROM queue_outbox WHERE tenant_id = ? AND target_id = ?", tenant, target);
		jdbc.update("DELETE FROM queue_entry WHERE tenant_id = ? AND target_id = ?", tenant, target);
		jdbc.update("DELETE FROM target_service_key WHERE tenant_id = ? AND target_id = ?", tenant, target);
		jdbc.update("DELETE FROM target_guard WHERE tenant_id = ? AND target_id = ?", tenant, target);
		if(browserCreatedTarget != null)
		{
			for(long epoch = 1; epoch <= 8; epoch++)
			{
				QueueRedisKeys keys = QueueRedisKeys.of(tenant, browserCreatedTarget, epoch);
				redis.delete(List.of(keys.metadata(), keys.waiting()));
			}
			jdbc.update("DELETE FROM admin_config_audit WHERE tenant_id = ? AND target_id = ?", tenant,
						browserCreatedTarget);
			jdbc.update("DELETE FROM public_gate_route WHERE tenant_id = ? AND target_id = ?", tenant,
						browserCreatedTarget);
			jdbc.update("DELETE FROM queue_recovery_event WHERE tenant_id = ? AND target_id = ?", tenant,
						browserCreatedTarget);
			jdbc.update("DELETE FROM clock_recovery_event WHERE tenant_id = ? AND target_id = ?", tenant,
						browserCreatedTarget);
			jdbc.update("DELETE FROM queue_outbox WHERE tenant_id = ? AND target_id = ?", tenant, browserCreatedTarget);
			jdbc.update("DELETE FROM queue_entry WHERE tenant_id = ? AND target_id = ?", tenant, browserCreatedTarget);
			jdbc.update("DELETE FROM target_service_key WHERE tenant_id = ? AND target_id = ?", tenant,
						browserCreatedTarget);
			jdbc.update("DELETE FROM target_guard WHERE tenant_id = ? AND target_id = ?", tenant, browserCreatedTarget);
		}
		for(String kind : List.of("trafficgate:rate:", "trafficgate:target-rate:"))
		{
			String prefix = kind + "{" + digest(tenant) + "}:";
			redis.delete(List.of(prefix + "tenant", prefix + "client:" + digest("127.0.0.1")));
		}
		redis.delete("trafficgate:admin-rate:{" + digest(tenant) + "}:client:" + digest("127.0.0.1"));
	}

	/**
	 * 관리자가 자신의 Gate 진입 사용량만 확인하고 로그아웃 뒤 지연된 응답은 버리는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void administratorSeesOwnGateIngressUsageAndLogoutDiscardsLateResponse() throws Exception
	{
		int gatePort = freePort(), debugPort = freePort();
		String primary = "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA", alternate = "AQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQE";
		String origin = "http://127.0.0.1:" + gatePort;
		try(ConfigurableApplicationContext app = new SpringApplicationBuilder(TrafficGateApplication.class).web(
				WebApplicationType.SERVLET).run("--server.port=" + gatePort, "--trafficgate.public.origin=" + origin,
												"--trafficgate.public.route-key-id=test-key",
												"--trafficgate.public.route-signing-key=AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=",
												"--trafficgate.public.visitor-hmac-key=AQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQE=",
												"--trafficgate.public.allow-local-destination=true",
												"--trafficgate.websocket.waiting-leases-enabled=true",
												"--trafficgate.waiting-ingress.enabled=true",
												"--trafficgate.waiting-ingress.token-hash=" + digest(primary),
												"--trafficgate.waiting-ingress.alternate-token-hash=" + digest(
														alternate), "--trafficgate.admin.enabled=true",
												"--trafficgate.admin.tenant=" + tenant,
												"--trafficgate.admin.token-hash=" + digest(ADMIN_TOKEN),
												"--trafficgate.worker.auto-promote=false",
												"--trafficgate.worker.tenants="))
		{
			for(String key : List.of(primary, alternate))
			{
				var request = HttpRequest.newBuilder(URI.create(origin + "/api/v1/gates/" + routeToken + "/visitor"))
						.header("X-TrafficGate-Ingress-Token", key).build();
				assertThat(http.send(request, HttpResponse.BodyHandlers.discarding()).statusCode()).isEqualTo(200);
			}
			String chrome = System.getenv().getOrDefault("TRAFFICGATE_CHROME_BIN",
														 "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome");
			browser = new ProcessBuilder(chrome, "--headless=new", "--no-first-run", "--no-default-browser-check",
										 "--remote-debugging-address=127.0.0.1", "--remote-debugging-port=" + debugPort,
										 "--user-data-dir=" + temporary.resolve("ingress-admin-chrome"),
										 origin + "/admin/index.html").redirectOutput(ProcessBuilder.Redirect.DISCARD)
					.redirectError(ProcessBuilder.Redirect.DISCARD).start();
			try(DevTools dev = new DevTools(waitForPage(debugPort, "/admin/", gatePort)))
			{
				await(() -> dev.evaluate("Boolean(document.querySelector('#login-form'))").equals("true"));
				dev.evaluate("document.querySelector('#admin-token').value='" + ADMIN_TOKEN
									 + "'; document.querySelector('#login-form').requestSubmit(); 'ok'");
				await(() -> dev.evaluate(
								"document.querySelector('#waiting-ingress-status').textContent.includes('보조 키 통과 1건')")
						.equals("true"));
				assertThat(dev.evaluate("document.querySelector('#waiting-ingress-status').textContent")).contains(
						"보조 키 설정됨", "주 키 통과 1건", "보조 키 통과 1건").doesNotContain(primary, alternate, digest(primary),
																			  digest(alternate));
				dev.evaluate(
						"window.originalIngressFetch=window.fetch; window.fetch=(...args)=>window.originalIngressFetch(...args).then(r=>String(args[0]).endsWith('/waiting-ingress')?new Promise(resolve=>{window.releaseIngress=()=>resolve(r)}):r); document.querySelector('#gate-instances-refresh').click(); 'ok'");
				await(() -> dev.evaluate("typeof window.releaseIngress === 'function'").equals("true"));
				dev.evaluate("document.querySelector('#logout').click(); window.releaseIngress(); 'ok'");
				Thread.sleep(200);
				assertThat(dev.evaluate("document.querySelector('#waiting-ingress-status').textContent")).isEmpty();
			}
		}
	}

	/**
	 * 진입 프록시를 통한 대기가 순번을 유지하고 자동 입장하는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void waitingThroughIngressProxyKeepsPositionAndAutomaticallyEnters() throws Exception
	{
		int gatePort = freePort(), proxyPort = freePort(), debugPort = freePort();
		String ingressToken = "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
		String proxyOrigin = "http://127.0.0.1:" + proxyPort;
		Instant clockBeforeStartup = jdbc.queryForObject(
				"SELECT clock_checked_at FROM target_guard WHERE tenant_id=? AND target_id=?", java.sql.Timestamp.class,
				tenant, target).toInstant();
		try(ConfigurableApplicationContext app = new SpringApplicationBuilder(TrafficGateApplication.class).web(
				WebApplicationType.SERVLET).run("--server.port=" + gatePort,
												"--trafficgate.public.origin=" + proxyOrigin,
												"--trafficgate.public.route-key-id=test-key",
												"--trafficgate.public.route-signing-key=AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=",
												"--trafficgate.public.visitor-hmac-key=AQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQE=",
												"--trafficgate.public.allow-local-destination=true",
												"--trafficgate.security.code-encryption-key=AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=",
												"--trafficgate.websocket.waiting-leases-enabled=true",
												"--trafficgate.waiting-ingress.enabled=true",
												"--trafficgate.waiting-ingress.token-hash=" + digest(ingressToken),
												"--trafficgate.websocket.update-ms=100",
												"--trafficgate.worker.auto-promote=false",
												"--trafficgate.worker.tenants=" + tenant))
		{
			awaitGateClockAdvance(clockBeforeStartup);
			startFreetour();
			var builder = new ProcessBuilder("node", "src/test/resources/waiting-ingress-proxy.cjs").redirectOutput(
					ProcessBuilder.Redirect.DISCARD).redirectError(
					temporary.resolve("ingress-proxy-error.log").toFile());
			builder.environment().put("TEST_PROXY_PORT", Integer.toString(proxyPort));
			builder.environment().put("TEST_GATE_PORT", Integer.toString(gatePort));
			builder.environment().put("TEST_INGRESS_TOKEN", ingressToken);
			builder.environment().remove("TEST_INGRESS_TOKEN_FILE");
			testProxy = builder.start();
			String publicPath = "/api/v1/gates/" + routeToken + "/visitor";
			assertThat(
					http.send(HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + gatePort + publicPath)).build(),
							  HttpResponse.BodyHandlers.discarding()).statusCode()).isEqualTo(403);
			AtomicInteger proxyStatus = new AtomicInteger(-1);
			try
			{
				await(() ->
					  {
						  try
						  {
							  proxyStatus.set(http.send(HttpRequest.newBuilder(URI.create(proxyOrigin + publicPath))
																.version(HttpClient.Version.HTTP_1_1)
																.header("X-TrafficGate-Ingress-Token",
																		"invalid-from-client").build(),
														HttpResponse.BodyHandlers.discarding()).statusCode());
							  return proxyStatus.get() == 200;
						  }
						  catch(Exception e)
						  {
							  return false;
						  }
					  });
			}
			catch(AssertionError failure)
			{
				throw new AssertionError(
						"test ingress proxy unavailable; status=" + proxyStatus.get() + ", alive=" + testProxy.isAlive()
								+ ", stderr=" + java.nio.file.Files.readString(
								temporary.resolve("ingress-proxy-error.log")), failure);
			}
			String chrome = System.getenv().getOrDefault("TRAFFICGATE_CHROME_BIN",
														 "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome");
			browser = new ProcessBuilder(chrome, "--headless=new", "--no-first-run", "--no-default-browser-check",
										 "--remote-debugging-address=127.0.0.1", "--remote-debugging-port=" + debugPort,
										 "--user-data-dir=" + temporary.resolve("ingress-chrome"),
										 proxyOrigin + "/waiting/index.html?route=" + routeToken).redirectOutput(
					ProcessBuilder.Redirect.DISCARD).redirectError(ProcessBuilder.Redirect.DISCARD).start();
			try(DevTools dev = new DevTools(waitForPage(debugPort, "/waiting/", proxyPort)))
			{
				try
				{
					await(() -> jdbc.queryForObject(
							"SELECT count(*) FROM queue_entry WHERE tenant_id=? AND target_id=?", Integer.class, tenant,
							target) == 1);
				}
				catch(AssertionError error)
				{
					throw new AssertionError(
							"ingress waiting registration timed out; page=" + dev.evaluate("document.body.innerText")
									+ "; target-state=" + jdbc.queryForObject(
									"SELECT state FROM target_guard WHERE tenant_id=? AND target_id=?", String.class,
									tenant, target) + "; proxy-failures=" + java.nio.file.Files.readString(
									temporary.resolve("ingress-proxy-error.log")), error);
				}
				worker.runTenantOnce(tenant);
				await(() -> dev.evaluate("document.querySelector('#position')?.textContent").equals("1"));
				await(() -> jdbc.queryForObject(
						"SELECT count(*) FROM waiting_connection WHERE tenant_id=? AND target_id=? AND closed_at IS NULL",
						Integer.class, tenant, target) == 1);
				String entry = jdbc.queryForObject("SELECT id::text FROM queue_entry WHERE tenant_id=? AND target_id=?",
												   String.class, tenant, target);
				dev.command("Page.reload", json.createObjectNode());
				await(() -> dev.evaluate("performance.getEntriesByType('navigation')[0]?.type").equals("reload"));
				await(() -> dev.evaluate("document.querySelector('#position')?.textContent").equals("1"));
				assertThat(jdbc.queryForObject("SELECT id::text FROM queue_entry WHERE tenant_id=? AND target_id=?",
											   String.class, tenant, target)).isEqualTo(entry);
				TenantContext.set(tenant);
				try
				{
					queue.promoteNext(target);
					queue.dispatchNext(target);
				}
				finally
				{
					TenantContext.clear();
				}
				await(() -> dev.evaluate("location.origin").equals("http://127.0.0.1:" + targetPort));
				assertThat(jdbc.queryForObject("SELECT status FROM queue_entry WHERE tenant_id=? AND target_id=?",
											   String.class, tenant, target)).isEqualTo("ACTIVE");
			}
		}
	}

	/**
	 * 진입 키 교체와 Gate 재시작 뒤에도 브라우저 순번이 유지되는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void browserKeepsQueuePlaceAcrossIngressKeyRotationAndGateRestart() throws Exception
	{
		verifyIngressRotation(false, false);
	}

	/**
	 * 진입 키 교체와 독립 Gate 재시작 뒤에도 순번이 유지되는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	@EnabledIfEnvironmentVariable(named = "TRAFFICGATE_MULTIPROCESS_TESTS", matches = "true")
	void browserKeepsQueuePlaceAcrossIngressRotationAndIndependentGateRestart() throws Exception
	{
		verifyIngressRotation(true, false);
	}

	/**
	 * 진입 키 교체와 Gate 강제 종료 뒤에도 순번이 유지되는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	@EnabledIfEnvironmentVariable(named = "TRAFFICGATE_MULTIPROCESS_TESTS", matches = "true")
	void browserKeepsQueuePlaceAcrossIngressRotationAndForcedGateExit() throws Exception
	{
		verifyIngressRotation(true, true);
	}

	/**
	 * Redis 연결 장애와 Gate 강제 재시작 이후 대기 흐름이 재개되는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	@EnabledIfEnvironmentVariable(named = "TRAFFICGATE_MULTIPROCESS_TESTS", matches = "true")
	void browserResumesAfterRedisDisconnectAndForcedGateRestart() throws Exception
	{
		int gatePort = freePort(), proxyPort = freePort(), debugPort = freePort();
		String ingressToken = "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
		String proxyOrigin = "http://127.0.0.1:" + proxyPort;
		UUID active;
		TenantContext.set(tenant);
		try
		{
			active = queue.register(target, "outage-test-holder");
			queue.dispatchNext(target);
			assertThat(queue.promoteNext(target)).contains(active);
			queue.dispatchNext(target);
			var claim = admissions.claim(target, active, "outage-test-holder", "holder-claim");
			admissions.exchange(target, "freetour", "key-1", SECRET, claim.code(), "holder-exchange");
		}
		finally
		{
			TenantContext.clear();
		}
		var initialDeadline = jdbc.queryForObject(
				"SELECT active_until FROM queue_entry WHERE tenant_id=? AND target_id=? AND id=?",
				java.sql.Timestamp.class, tenant, target, active);
		long originalEpoch = jdbc.queryForObject("SELECT epoch FROM target_guard WHERE tenant_id=? AND target_id=?",
												 Long.class, tenant, target);
		int originalRecoveries = jdbc.queryForObject(
				"SELECT count(*) FROM queue_recovery_event WHERE tenant_id=? AND target_id=?", Integer.class, tenant,
				target);
		IngressTestGate ingressGate = null;
		try(var redisProxy = new QueueMultiprocessIntegrationTest.RedisProxy())
		{
			try
			{
				ingressGate = startIngressTestGate(gatePort, proxyOrigin, ingressToken, null, true, redisProxy.port(),
												   true, true);
				startFreetour("key-1", SECRET, temporary.resolve("redis-crash-worker").toString());
				var builder = new ProcessBuilder("node", "src/test/resources/waiting-ingress-proxy.cjs").redirectOutput(
						ProcessBuilder.Redirect.DISCARD).redirectError(
						temporary.resolve("redis-crash-proxy.log").toFile());
				builder.environment().put("TEST_PROXY_PORT", Integer.toString(proxyPort));
				builder.environment().put("TEST_GATE_PORT", Integer.toString(gatePort));
				builder.environment().put("TEST_INGRESS_TOKEN", ingressToken);
				builder.environment().remove("TEST_INGRESS_TOKEN_FILE");
				testProxy = builder.start();
				await(() ->
					  {
						  try
						  {
							  return http.send(HttpRequest.newBuilder(URI.create(proxyOrigin + "/waiting/index.html"))
													   .version(HttpClient.Version.HTTP_1_1).build(),
											   HttpResponse.BodyHandlers.discarding()).statusCode() == 200;
						  }
						  catch(Exception ignored)
						  {
							  return false;
						  }
					  });
				String chrome = System.getenv().getOrDefault("TRAFFICGATE_CHROME_BIN",
															 "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome");
				browser = new ProcessBuilder(chrome, "--headless=new", "--no-first-run", "--no-default-browser-check",
											 "--remote-debugging-address=127.0.0.1",
											 "--remote-debugging-port=" + debugPort,
											 "--user-data-dir=" + temporary.resolve("redis-crash-chrome"),
											 proxyOrigin + "/waiting/index.html?route=" + routeToken).redirectOutput(
						ProcessBuilder.Redirect.DISCARD).redirectError(ProcessBuilder.Redirect.DISCARD).start();
				try(DevTools dev = new DevTools(waitForPage(debugPort, "/waiting/", proxyPort)))
				{
					await(() -> dev.evaluate("document.querySelector('#position')?.textContent").equals("1"));
					UUID waiting = jdbc.queryForObject(
							"SELECT id FROM queue_entry WHERE tenant_id=? AND target_id=? AND status='WAITING'",
							UUID.class, tenant, target);
					QueueRedisKeys keys = QueueRedisKeys.of(tenant, target, originalEpoch);
					assertThat(redis.opsForZSet().range(keys.waiting(), 0, -1)).containsExactly(waiting.toString());
					await(() -> jdbc.queryForObject(
							"SELECT count(*) FROM waiting_connection WHERE tenant_id=? AND target_id=? AND entry_id=? AND closed_at IS NULL",
							Integer.class, tenant, target, waiting) == 1);
					UUID oldConnection = jdbc.queryForObject(
							"SELECT connection_id FROM waiting_connection WHERE tenant_id=? AND target_id=? AND entry_id=? AND closed_at IS NULL",
							UUID.class, tenant, target, waiting);
					assertThat(targetAdmissionRequest(gatePort, active, "verify")).isEqualTo(200);
					assertThat(targetAdmissionRequest(GATE_PORT, active, "verify")).isEqualTo(200);

					redisProxy.block();
					try
					{
						await(() -> "REDIS_BLOCKED".equals(
								jdbc.queryForObject("SELECT state FROM target_guard WHERE tenant_id=? AND target_id=?",
													String.class, tenant, target)));
					}
					catch(AssertionError failure)
					{
						throw new AssertionError("redis state diagnostic=" + jdbc.queryForMap("SELECT state,epoch,"
																									  + "COALESCE(health_valid_until>clock_timestamp(),false) AS health_valid,"
																									  + "clock_timestamp() BETWEEN clock_checked_at-interval '1 second' AND clock_checked_at+interval '15 seconds' AS clock_valid "
																									  + "FROM target_guard WHERE tenant_id=? AND target_id=?",
																							  tenant, target), failure);
					}
					await(() -> dev.evaluate("document.querySelector('#message')?.textContent")
							.contains("대기 정보를 다시 확인"));
					assertThat(targetAdmissionRequest(gatePort, active, "verify")).isEqualTo(503);
					assertThat(targetAdmissionRequest(GATE_PORT, active, "verify")).isEqualTo(503);
					assertThat(jdbc.queryForObject(
							"SELECT status FROM queue_entry WHERE tenant_id=? AND target_id=? AND id=?", String.class,
							tenant, target, waiting)).isEqualTo("WAITING");
					assertThat(jdbc.queryForObject("SELECT epoch FROM target_guard WHERE tenant_id=? AND target_id=?",
												   Long.class, tenant, target)).isEqualTo(originalEpoch);
					assertThat(redis.opsForZSet().range(keys.waiting(), 0, -1)).containsExactly(waiting.toString());
					ingressGate.crash();
					ingressGate = null;
					assertThat(jdbc.queryForObject(
							"SELECT closed_at IS NULL FROM waiting_connection WHERE tenant_id=? AND target_id=? AND connection_id=?",
							Boolean.class, tenant, target, oldConnection)).isTrue();
					ingressGate = startIngressTestGate(gatePort, proxyOrigin, ingressToken, null, true,
													   redisProxy.port(), true, true);
					assertThat(targetAdmissionRequest(gatePort, active, "verify")).isEqualTo(503);
					assertThat(targetAdmissionRequest(GATE_PORT, active, "verify")).isEqualTo(503);
					assertThat(jdbc.queryForObject("SELECT state FROM target_guard WHERE tenant_id=? AND target_id=?",
												   String.class, tenant, target)).isEqualTo("REDIS_BLOCKED");
					assertThat(jdbc.queryForObject(
							"SELECT status FROM queue_entry WHERE tenant_id=? AND target_id=? AND id=?", String.class,
							tenant, target, active)).isEqualTo("ACTIVE");
					assertThat(jdbc.queryForObject(
							"SELECT active_until FROM queue_entry WHERE tenant_id=? AND target_id=? AND id=?",
							java.sql.Timestamp.class, tenant, target, active)).isEqualTo(initialDeadline);

					redisProxy.unblock();
					await(() -> "RUNNING".equals(
							jdbc.queryForObject("SELECT state FROM target_guard WHERE tenant_id=? AND target_id=?",
												String.class, tenant, target)));
					await(() -> targetAdmissionRequest(gatePort, active, "verify") == 200);
					assertThat(targetAdmissionRequest(GATE_PORT, active, "verify")).isEqualTo(200);
					await(() -> dev.evaluate("document.querySelector('#position')?.textContent").equals("1"));
					await(() -> jdbc.queryForObject(
							"SELECT count(*) FROM waiting_connection WHERE tenant_id=? AND target_id=? AND entry_id=? AND closed_at IS NULL AND connection_id<>?",
							Integer.class, tenant, target, waiting, oldConnection) >= 1);
					assertThat(jdbc.queryForObject("SELECT epoch FROM target_guard WHERE tenant_id=? AND target_id=?",
												   Long.class, tenant, target)).isEqualTo(originalEpoch);
					assertThat(jdbc.queryForObject(
							"SELECT count(*) FROM queue_recovery_event WHERE tenant_id=? AND target_id=?",
							Integer.class, tenant, target)).isEqualTo(originalRecoveries);
					assertThat(redis.opsForZSet().range(keys.waiting(), 0, -1)).containsExactly(waiting.toString());
					assertThat(jdbc.queryForObject(
							"SELECT status FROM queue_entry WHERE tenant_id=? AND target_id=? AND id=?", String.class,
							tenant, target, waiting)).isEqualTo("WAITING");
					assertThat(jdbc.queryForObject(
							"SELECT active_until FROM queue_entry WHERE tenant_id=? AND target_id=? AND id=?",
							java.sql.Timestamp.class, tenant, target, active)).isEqualTo(initialDeadline);
					await(() -> targetAdmissionRequest(gatePort, active, "release") == 200);
					await(() -> dev.evaluate("location.origin").equals("http://127.0.0.1:" + targetPort));
					await(() -> "ACTIVE".equals(jdbc.queryForObject(
							"SELECT status FROM queue_entry WHERE tenant_id=? AND target_id=? AND id=?", String.class,
							tenant, target, waiting)));
				}
			}
			finally
			{
				if(ingressGate != null)
				{
					ingressGate.close();
				}
			}
		}
	}

	/**
	 * 대상 서버 자격으로 입장 API 요청을 보낸다.
	 *
	 * @param port      Gate 수신 포트
	 * @param admission 입장 항목 식별자
	 * @param operation 요청할 입장 작업
	 * @return HTTP 응답 상태
	 * @throws Exception 요청에 실패했을 때
	 */
	private int targetAdmissionRequest(int port, UUID admission, String operation) throws Exception
	{
		var request = HttpRequest.newBuilder(URI.create(
				"http://127.0.0.1:" + port + "/api/v1/gates/" + routeToken + "/target/admissions/" + admission + "/"
						+ operation)).header("Authorization", "Bearer " + SECRET).header("X-TrafficGate-Service",
																						 "freetour").header(
				"X-TrafficGate-Key-Id", "key-1").POST(HttpRequest.BodyPublishers.noBody()).build();
		return http.send(request, HttpResponse.BodyHandlers.discarding()).statusCode();
	}

	/**
	 * 진입 키 교체와 Gate 종료 시 대기 상태 유지를 확인한다.
	 *
	 * @param independentProcess Gate를 독립 프로세스로 실행할지 여부
	 * @param forcedExit         Gate를 강제로 종료할지 여부
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	private void verifyIngressRotation(boolean independentProcess, boolean forcedExit) throws Exception
	{
		int gatePort = freePort(), proxyPort = freePort(), debugPort = freePort();
		String oldKey = "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA", newKey = "AQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQE";
		String proxyOrigin = "http://127.0.0.1:" + proxyPort;
		Path tokenFile = temporary.resolve("proxy-test-token");
		java.nio.file.Files.writeString(tokenFile, oldKey, StandardCharsets.US_ASCII);
		IngressTestGate ingressGate = null;
		try
		{
			Instant clockBeforeStartup = jdbc.queryForObject(
					"SELECT clock_checked_at FROM target_guard WHERE tenant_id=? AND target_id=?",
					java.sql.Timestamp.class, tenant, target).toInstant();
			ingressGate = startIngressTestGate(gatePort, proxyOrigin, oldKey, newKey, independentProcess);
			awaitGateClockAdvance(clockBeforeStartup);
			startFreetour();
			var builder = new ProcessBuilder("node", "src/test/resources/waiting-ingress-proxy.cjs").redirectOutput(
					ProcessBuilder.Redirect.DISCARD).redirectError(
					temporary.resolve("rotation-proxy-error.log").toFile());
			builder.environment().put("TEST_PROXY_PORT", Integer.toString(proxyPort));
			builder.environment().put("TEST_GATE_PORT", Integer.toString(gatePort));
			builder.environment().put("TEST_INGRESS_TOKEN_FILE", tokenFile.toString());
			builder.environment().remove("TEST_INGRESS_TOKEN");
			testProxy = builder.start();
			await(() ->
				  {
					  try
					  {
						  return http.send(HttpRequest.newBuilder(URI.create(proxyOrigin + "/waiting/index.html"))
												   .version(HttpClient.Version.HTTP_1_1).build(),
										   HttpResponse.BodyHandlers.discarding()).statusCode() == 200;
					  }
					  catch(Exception ignored)
					  {
						  return false;
					  }
				  });
			String chrome = System.getenv().getOrDefault("TRAFFICGATE_CHROME_BIN",
														 "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome");
			browser = new ProcessBuilder(chrome, "--headless=new", "--no-first-run", "--no-default-browser-check",
										 "--remote-debugging-address=127.0.0.1", "--remote-debugging-port=" + debugPort,
										 "--user-data-dir=" + temporary.resolve("ingress-rotation-chrome"),
										 proxyOrigin + "/waiting/index.html?route=" + routeToken).redirectOutput(
					ProcessBuilder.Redirect.DISCARD).redirectError(ProcessBuilder.Redirect.DISCARD).start();
			try(DevTools dev = new DevTools(waitForPage(debugPort, "/waiting/", proxyPort)))
			{
				try
				{
					await(() -> jdbc.queryForObject(
							"SELECT count(*) FROM queue_entry WHERE tenant_id=? AND target_id=?", Integer.class, tenant,
							target) == 1);
				}
				catch(AssertionError failure)
				{
					throw new AssertionError(
							"rotation registration timed out; page=" + dev.evaluate("document.body.innerText")
									+ "; target=" + jdbc.queryForMap(
									"SELECT state,COALESCE(health_valid_until>clock_timestamp(),false) AS health_valid, "
											+ "clock_timestamp() BETWEEN clock_checked_at-interval '1 second' AND clock_checked_at+interval '15 seconds' AS clock_valid "
											+ "FROM target_guard WHERE tenant_id=? AND target_id=?", tenant, target)
									+ "; proxy=" + java.nio.file.Files.readString(
									temporary.resolve("rotation-proxy-error.log")), failure);
				}
				worker.runTenantOnce(tenant);
				try
				{
					await(() -> dev.evaluate("document.querySelector('#position')?.textContent").equals("1"));
				}
				catch(AssertionError failure)
				{
					throw new AssertionError(
							"rotation waiting status timed out; page=" + dev.evaluate("document.body.innerText")
									+ "; target=" + jdbc.queryForMap(
									"SELECT state,epoch,COALESCE(health_valid_until>clock_timestamp(),false) AS health_valid, "
											+ "EXTRACT(EPOCH FROM (clock_timestamp()-clock_checked_at)) AS clock_age_seconds, "
											+ "EXTRACT(EPOCH FROM (clock_blocked_at-clock_checked_at)) AS incident_gap_seconds, "
											+ "next_operation_sequence,applied_sequence FROM target_guard WHERE tenant_id=? AND target_id=?",
									tenant, target) + "; proxy=" + java.nio.file.Files.readString(
									temporary.resolve("rotation-proxy-error.log")), failure);
				}
				await(() -> jdbc.queryForObject(
						"SELECT count(*) FROM waiting_connection WHERE tenant_id=? AND target_id=? AND closed_at IS NULL",
						Integer.class, tenant, target) == 1);
				String entry = jdbc.queryForObject("SELECT id::text FROM queue_entry WHERE tenant_id=? AND target_id=?",
												   String.class, tenant, target);
				JsonNode initialMetrics = ingressTestMetrics(gatePort);
				assertThat(initialMetrics.path("primaryAccepted").asLong()).isGreaterThan(0);
				assertThat(initialMetrics.path("alternateAccepted").asLong()).isZero();

				java.nio.file.Files.writeString(tokenFile, newKey, StandardCharsets.US_ASCII);
				dev.command("Page.reload", json.createObjectNode());
				await(() -> dev.evaluate("performance.getEntriesByType('navigation')[0]?.type").equals("reload"));
				await(() -> dev.evaluate("document.querySelector('#position')?.textContent").equals("1"));
				await(() -> ingressTestMetrics(gatePort).path("alternateAccepted").asLong() > 0);
				assertThat(jdbc.queryForObject("SELECT id::text FROM queue_entry WHERE tenant_id=? AND target_id=?",
											   String.class, tenant, target)).isEqualTo(entry);
				await(() -> jdbc.queryForObject(
						"SELECT count(*) FROM waiting_connection WHERE tenant_id=? AND target_id=? AND closed_at IS NULL",
						Integer.class, tenant, target) == 1);
				UUID previousConnection = jdbc.queryForObject(
						"SELECT connection_id FROM waiting_connection WHERE tenant_id=? AND target_id=? AND closed_at IS NULL",
						UUID.class, tenant, target);
				String previousObservation = ingressTestMetrics(gatePort).path("observationId").asText();
				Long originalEpoch = jdbc.queryForObject(
						"SELECT epoch FROM target_guard WHERE tenant_id=? AND target_id=?", Long.class, tenant, target);

				if(forcedExit)
				{
					assertThat(jdbc.queryForObject(
							"SELECT lease_until>clock_timestamp() FROM waiting_connection WHERE tenant_id=? AND target_id=? AND connection_id=?",
							Boolean.class, tenant, target, previousConnection)).isTrue();
					ingressGate.crash();
					assertThat(jdbc.queryForObject(
							"SELECT closed_at IS NULL FROM waiting_connection WHERE tenant_id=? AND target_id=? AND connection_id=?",
							Boolean.class, tenant, target, previousConnection)).isTrue();
					assertThat(jdbc.queryForObject(
							"SELECT status FROM queue_entry WHERE tenant_id=? AND target_id=? AND id=CAST(? AS uuid)",
							String.class, tenant, target, entry)).isEqualTo("WAITING");
					assertThat(jdbc.queryForObject("SELECT epoch FROM target_guard WHERE tenant_id=? AND target_id=?",
												   Long.class, tenant, target)).isEqualTo(originalEpoch);
				}
				else
				{
					ingressGate.close();
				}
				ingressGate = null;
				ingressGate = startIngressTestGate(gatePort, proxyOrigin, newKey, null, independentProcess);
				worker.runTenantOnce(tenant);
				await(() -> jdbc.queryForObject(
						"SELECT count(*) FROM waiting_connection WHERE tenant_id=? AND target_id=? AND closed_at IS NULL AND connection_id<>?",
						Integer.class, tenant, target, previousConnection) >= 1);
				await(() -> ingressTestMetrics(gatePort).path("primaryAccepted").asLong() > 0);
				assertThat(ingressTestMetrics(gatePort).path("observationId").asText()).isNotEqualTo(
						previousObservation);
				assertThat(jdbc.queryForObject("SELECT epoch FROM target_guard WHERE tenant_id=? AND target_id=?",
											   Long.class, tenant, target)).isEqualTo(originalEpoch);
				await(() -> dev.evaluate("document.querySelector('#position')?.textContent").equals("1"));
				assertThat(jdbc.queryForObject("SELECT id::text FROM queue_entry WHERE tenant_id=? AND target_id=?",
											   String.class, tenant, target)).isEqualTo(entry);
				var oldRequest = HttpRequest.newBuilder(
						URI.create("http://127.0.0.1:" + gatePort + "/api/v1/gates/" + routeToken + "/visitor")).header(
						"X-TrafficGate-Ingress-Token", oldKey).build();
				assertThat(http.send(oldRequest, HttpResponse.BodyHandlers.discarding()).statusCode()).isEqualTo(403);
				TenantContext.set(tenant);
				try
				{
					queue.promoteNext(target);
					queue.dispatchNext(target);
				}
				finally
				{
					TenantContext.clear();
				}
				await(() -> dev.evaluate("location.origin").equals("http://127.0.0.1:" + targetPort));
				assertThat(jdbc.queryForObject("SELECT status FROM queue_entry WHERE tenant_id=? AND target_id=?",
											   String.class, tenant, target)).isEqualTo("ACTIVE");
			}
		}
		finally
		{
			if(ingressGate != null)
			{
				ingressGate.close();
			}
		}
	}

	/**
	 * 진입 경계 시험에서 Gate의 종료를 제어하는 계약.
	 *
	 * @author changyeob lee(surisuri)
	 * @version 1.0 2026-11-03
	 */
	private interface IngressTestGate extends AutoCloseable
	{
		/**
		 * 테스트 Gate의 비정상 종료를 실행한다.
		 *
		 * @throws Exception 종료 또는 확인에 실패했을 때
		 */
		void crash() throws Exception;

		/**
		 * {@inheritDoc}
		 */
		@Override
		void close() throws Exception;
	}

	/**
	 * 기본 설정으로 진입 검증 시험 Gate를 시작한다.
	 *
	 * @param port               Gate 수신 포트
	 * @param origin             공개 origin
	 * @param primary            기본 시험용 진입 자격
	 * @param alternate          교체용 시험 자격, 없으면 null
	 * @param independentProcess 독립 프로세스로 실행할지 여부
	 * @return 시작된 시험 Gate
	 * @throws Exception Gate 시작에 실패했을 때
	 */
	private IngressTestGate startIngressTestGate(int port, String origin, String primary, String alternate,
												 boolean independentProcess) throws Exception
	{
		return startIngressTestGate(port, origin, primary, alternate, independentProcess, null, false, false);
	}

	/**
	 * Redis와 복구 설정을 지정해 진입 검증 시험 Gate를 시작한다.
	 *
	 * @param port               Gate 수신 포트
	 * @param origin             공개 origin
	 * @param primary            기본 시험용 진입 자격
	 * @param alternate          교체용 시험 자격, 없으면 null
	 * @param independentProcess 독립 프로세스로 실행할지 여부
	 * @param redisPort          시험용 Redis 포트, 기본값이면 null
	 * @param preserve           일시 장애 보존 사용 여부
	 * @param autoPromote        자동 승격 사용 여부
	 * @return 시작된 시험 Gate
	 * @throws Exception Gate 시작에 실패했을 때
	 */
	private IngressTestGate startIngressTestGate(int port, String origin, String primary, String alternate,
												 boolean independentProcess, Integer redisPort, boolean preserve,
												 boolean autoPromote) throws Exception
	{
		List<String> options = new ArrayList<>(List.of("--server.port=" + port, "--trafficgate.public.origin=" + origin,
													   "--trafficgate.public.route-key-id=test-key",
													   "--trafficgate.public.route-signing-key=AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=",
													   "--trafficgate.public.visitor-hmac-key=AQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQE=",
													   "--trafficgate.public.allow-local-destination=true",
													   "--trafficgate.security.code-encryption-key=AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=",
													   "--trafficgate.websocket.waiting-leases-enabled=true",
													   "--trafficgate.waiting-ingress.enabled=true",
													   "--trafficgate.waiting-ingress.token-hash=" + digest(primary),
													   "--trafficgate.websocket.update-ms=100",
													   "--trafficgate.admin.enabled=true",
													   "--trafficgate.admin.tenant=" + tenant,
													   "--trafficgate.admin.token-hash=" + digest(ADMIN_TOKEN),
													   "--trafficgate.worker.auto-promote=" + autoPromote,
													   "--trafficgate.worker.tenants=" + tenant,
													   "--trafficgate.worker.preserve-on-redis-unavailable=" + preserve,
													   "--trafficgate.target.require-https=false"));
		if(redisPort != null)
		{
			options.add("--spring.data.redis.host=127.0.0.1");
			options.add("--spring.data.redis.port=" + redisPort);
			options.add("--spring.data.redis.url=redis://127.0.0.1:" + redisPort);
		}
		if(alternate != null)
		{
			options.add("--trafficgate.waiting-ingress.alternate-token-hash=" + digest(alternate));
		}
		if(!independentProcess)
		{
			var context = new SpringApplicationBuilder(TrafficGateApplication.class).web(WebApplicationType.SERVLET)
					.run(options.toArray(String[]::new));
			return new IngressTestGate()
			{
				/** {@inheritDoc} */
				@Override
				public void close()
				{
					context.close();
				}

				/** {@inheritDoc} */
				@Override
				public void crash()
				{
					throw new UnsupportedOperationException("forced exit requires an independent Gate");
				}
			};
		}
		Path jar = Path.of("build/libs/trafficgate-0.0.1-SNAPSHOT.jar").toAbsolutePath();
		assertThat(jar).exists();
		List<String> command = new ArrayList<>(
				List.of(Path.of(System.getProperty("java.home"), "bin", "java").toString(), "-jar", jar.toString(),
						"--server.address=127.0.0.1", "--spring.datasource.hikari.minimum-idle=0"));
		command.addAll(options);
		Path log = temporary.resolve("ingress-gate-" + UUID.randomUUID() + ".log");
		Process process = new ProcessBuilder(command).redirectErrorStream(true).redirectOutput(log.toFile()).start();
		try
		{
			assertThat(process.pid()).isNotEqualTo(ProcessHandle.current().pid());
			await(() ->
				  {
					  if(!process.isAlive())
					  {
						  throw new IllegalStateException("independent Gate exited during startup");
					  }
					  try
					  {
						  return http.send(HttpRequest.newBuilder(
														   URI.create("http://127.0.0.1:" + port + "/waiting/index.html"))
												   .version(HttpClient.Version.HTTP_1_1).build(),
										   HttpResponse.BodyHandlers.discarding()).statusCode() == 200;
					  }
					  catch(Exception ignored)
					  {
						  return false;
					  }
				  });
			return new IngressTestGate()
			{
				/** {@inheritDoc} */
				@Override
				public void close() throws Exception
				{
					stop(process);
					if(process.isAlive())
					{
						throw new IllegalStateException("independent Gate did not stop");
					}
				}

				/** {@inheritDoc} */
				@Override
				public void crash() throws Exception
				{
					if(!process.isAlive())
					{
						throw new IllegalStateException("independent Gate exited before forced termination");
					}
					process.destroyForcibly();
					if(!process.waitFor(5, TimeUnit.SECONDS) || process.isAlive())
					{
						throw new IllegalStateException("independent Gate did not terminate");
					}
					assertThat(process.exitValue()).isNotZero();
				}
			};
		}
		catch(Exception |
			  AssertionError failure)
		{
			stop(process);
			throw failure;
		}
	}

	/**
	 * 로컬 관리자의 진입 관측값을 조회한다.
	 *
	 * @param port Gate 수신 포트
	 * @return 응답 JSON
	 * @throws Exception 요청 또는 파싱에 실패했을 때
	 */
	private JsonNode ingressTestMetrics(int port) throws Exception
	{
		var request = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + "/api/v1/admin/waiting-ingress"))
				.header("Authorization", "Bearer " + ADMIN_TOKEN).build();
		var response = http.send(request, HttpResponse.BodyHandlers.ofString());
		assertThat(response.statusCode()).isEqualTo(200);
		return json.readTree(response.body()).path("data").path("metrics");
	}

	/**
	 * 새로고침으로 순번을 유지하고 freetour에 자동 입장하는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void refreshRetainsPositionThenAutomaticallyEntersFreetour() throws Exception
	{
		startFreetour();
		worker.runTenantOnce(tenant);
		int debugPort = freePort();
		String chrome = System.getenv().getOrDefault("TRAFFICGATE_CHROME_BIN",
													 "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome");
		browser = new ProcessBuilder(chrome, "--headless=new", "--no-first-run", "--no-default-browser-check",
									 "--remote-debugging-address=127.0.0.1", "--remote-debugging-port=" + debugPort,
									 "--user-data-dir=" + temporary.resolve("chrome"),
									 "http://127.0.0.1:" + GATE_PORT + "/waiting/index.html?route="
											 + routeToken).redirectOutput(ProcessBuilder.Redirect.DISCARD)
				.redirectError(ProcessBuilder.Redirect.DISCARD).start();
		String debuggerUrl = waitForPage(debugPort, "/waiting/");
		try(DevTools dev = new DevTools(debuggerUrl))
		{
			await(() -> jdbc.queryForObject("SELECT count(*) FROM queue_entry WHERE tenant_id = ? AND target_id = ?",
											Integer.class, tenant, target) == 1);
			worker.runTenantOnce(tenant);
			try
			{
				await(() -> dev.evaluate("document.querySelector('#position')?.textContent").equals("1"));
			}
			catch(AssertionError e)
			{
				throw new AssertionError("waiting page: " + dev.evaluate("document.body.innerText"), e);
			}
			boolean tracking = "true".equals(System.getenv("TRAFFICGATE_WAITING_LEASES_ENABLED"));
			if(tracking)
			{
				await(() -> jdbc.queryForObject(
						"SELECT count(*) FROM waiting_connection WHERE tenant_id=? AND target_id=? AND closed_at IS NULL",
						Integer.class, tenant, target) == 1);
			}
			String first = jdbc.queryForObject("SELECT id::text FROM queue_entry WHERE tenant_id = ? AND target_id = ?",
											   String.class, tenant, target);
			dev.command("Page.reload", json.createObjectNode());
			await(() -> dev.evaluate("performance.getEntriesByType('navigation')[0]?.type").equals("reload"));
			await(() -> dev.evaluate("document.querySelector('#position')?.textContent").equals("1"));
			if(tracking)
			{
				await(() -> jdbc.queryForObject(
						"SELECT count(*) FROM waiting_connection WHERE tenant_id=? AND target_id=?", Integer.class,
						tenant, target) >= 2);
				await(() -> jdbc.queryForObject(
						"SELECT count(*) FROM waiting_connection WHERE tenant_id=? AND target_id=? AND closed_at IS NULL",
						Integer.class, tenant, target) == 1);
				waitingCleanup.runTenantOnce(tenant);
				assertThat(jdbc.queryForObject(
						"SELECT count(*) FROM waiting_connection_checkpoint WHERE tenant_id=? AND target_id=?",
						Integer.class, tenant, target)).isEqualTo(1);
				assertThat(jdbc.queryForObject(
						"SELECT count(*) FROM waiting_connection WHERE tenant_id=? AND target_id=? AND closed_at IS NULL",
						Integer.class, tenant, target)).isEqualTo(1);
			}
			assertThat(jdbc.queryForObject("SELECT id::text FROM queue_entry WHERE tenant_id = ? AND target_id = ?",
										   String.class, tenant, target)).isEqualTo(first);
			worker.runTenantOnce(tenant);
			TenantContext.set(tenant);
			try
			{
				queue.promoteNext(target);
				queue.dispatchNext(target);
			}
			finally
			{
				TenantContext.clear();
			}
			awaitTargetNavigation(dev, UUID.fromString(first));
			await(() -> dev.evaluate("document.title").contains("여정"));
			await(() -> dev.evaluate("document.querySelector('#gate-presence-status')?.textContent").equals("연결 확인됨"));
			assertThat(dev.evaluate("location.search")).doesNotContain("code=");
			assertThat(jdbc.queryForObject("SELECT status FROM queue_entry WHERE tenant_id = ? AND target_id = ?",
										   String.class, tenant, target)).isEqualTo("ACTIVE");
			dev.command("Page.reload", json.createObjectNode());
			await(() ->
				  {
					  try
					  {
						  return dev.evaluate("performance.getEntriesByType('navigation')[0]?.type").equals("reload");
					  }
					  catch(IllegalStateException ignored)
					  {
						  return false;
					  }
				  });
			await(() -> dev.evaluate("document.querySelector('#gate-presence-status')?.textContent").equals("연결 확인됨"));
			assertThat(jdbc.queryForObject(
					"SELECT status FROM queue_entry WHERE tenant_id = ? AND target_id = ? AND id = ?", String.class,
					tenant, target, UUID.fromString(first))).isEqualTo("ACTIVE");
			UUID next;
			TenantContext.set(tenant);
			try
			{
				next = queue.register(target, "next-visitor");
				queue.dispatchNext(target);
			}
			finally
			{
				TenantContext.clear();
			}
			await(() -> dev.evaluate("document.querySelector('#gate-exit')?.disabled").equals("false"));
			dev.evaluate("document.querySelector('#gate-exit').click(); 'ok'");
			await(() -> "RELEASED".equals(jdbc.queryForObject(
					"SELECT status FROM queue_entry WHERE tenant_id = ? AND target_id = ? AND id = ?", String.class,
					tenant, target, UUID.fromString(first))));
			await(() ->
				  {
					  try
					  {
						  return dev.evaluate("document.body.innerText").contains("이용이 종료되었습니다");
					  }
					  catch(IllegalStateException ignored)
					  {
						  return false;
					  }
				  });
			try(ConfigurableApplicationContext automatic = new SpringApplicationBuilder(
					TrafficGateApplication.class).web(WebApplicationType.NONE).run(
					"--trafficgate.worker.tenants=" + tenant, "--trafficgate.worker.delay-ms=200",
					"--trafficgate.worker.auto-promote=true", "--spring.datasource.hikari.minimum-idle=0",
					"--spring.datasource.hikari.maximum-pool-size=2",
					"--trafficgate.security.code-encryption-key=AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA="))
			{
				await(() -> "RESERVED".equals(jdbc.queryForObject(
						"SELECT status FROM queue_entry WHERE tenant_id = ? AND target_id = ? AND id = ?", String.class,
						tenant, target, next)));
			}
			assertThat(jdbc.queryForObject(
					"SELECT status FROM queue_entry WHERE tenant_id = ? AND target_id = ? AND id = ?", String.class,
					tenant, target, next)).isEqualTo("RESERVED");
		}
	}

	/**
	 * 상태 조회 장애 후 같은 순번으로 복구하고 자동 입장하는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void browserResumesSamePositionAfterStatusOutageAndAutomaticallyEnters() throws Exception
	{
		startFreetour("key-1", SECRET, temporary.resolve("status-outage-worker").toString());
		try(DevTools dev = openWaitingBrowser("status-outage-chrome"))
		{
			await(() -> jdbc.queryForObject("SELECT count(*) FROM queue_entry WHERE tenant_id=? AND target_id=?",
											Integer.class, tenant, target) == 1);
			worker.runTenantOnce(tenant);
			await(() -> dev.evaluate("document.querySelector('#position')?.textContent").equals("1"));
			UUID entry = jdbc.queryForObject("SELECT id FROM queue_entry WHERE tenant_id=? AND target_id=?", UUID.class,
											 tenant, target);
			org.mockito.Mockito.doThrow(new QueueProjectionUnavailableException()).when(waitingStatuses).statuses(
					org.mockito.ArgumentMatchers.eq(target), org.mockito.ArgumentMatchers.anyList());
			try
			{
				await(() -> dev.evaluate("document.querySelector('#message')?.textContent").contains("대기 정보를 다시 확인"));
				assertThat(dev.evaluate("document.querySelector('#position')?.textContent")).isEqualTo("—");
				assertThat(jdbc.queryForObject("SELECT status FROM queue_entry WHERE id=?", String.class,
											   entry)).isEqualTo("WAITING");
			}
			finally
			{
				org.mockito.Mockito.doCallRealMethod().when(waitingStatuses).statuses(
						org.mockito.ArgumentMatchers.eq(target), org.mockito.ArgumentMatchers.anyList());
			}
			await(() -> dev.evaluate("document.querySelector('#position')?.textContent").equals("1"));
			assertThat(jdbc.queryForObject("SELECT id FROM queue_entry WHERE tenant_id=? AND target_id=?", UUID.class,
										   tenant, target)).isEqualTo(entry);
			TenantContext.set(tenant);
			try
			{
				assertThat(queue.promoteNext(target)).contains(entry);
				queue.dispatchNext(target);
			}
			finally
			{
				TenantContext.clear();
			}
			awaitTargetNavigation(dev, entry);
			await(() -> "ACTIVE".equals(
					jdbc.queryForObject("SELECT status FROM queue_entry WHERE id=?", String.class, entry)));
		}
	}

	/**
	 * 로컬 프록시가 이전 Worker를 배출한 후 입장 기준을 캡처하는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void localProxyDrainsOldWorkerBeforeCapturingAdmissionBaseline() throws Exception
	{
		String oldRoute = routeToken;
		String newRoute = signer.issue(tenant, target, route, Instant.now().plusSeconds(1200));
		int oldPort = freePort();
		while(oldPort == targetPort)
		{
			oldPort = freePort();
		}
		int newPort = freePort();
		while(newPort == targetPort || newPort == oldPort)
		{
			newPort = freePort();
		}
		int controlPort = freePort();
		while(controlPort == targetPort || controlPort == oldPort || controlPort == newPort)
		{
			controlPort = freePort();
		}
		final int proxyControlPort = controlPort;
		String controlSecret = "Z".repeat(43);
		freetour = launchFreetour(oldPort, "key-1", SECRET, temporary.resolve("local-drain-old").toString(), oldRoute,
								  null, newRoute);
		String diagnosticSecret = "D".repeat(43);
		secondFreetour = launchFreetour(newPort, "key-1", SECRET, temporary.resolve("local-drain-new").toString(),
										newRoute, null, oldRoute, "new", diagnosticSecret);
		var command = new ProcessBuilder("node", "scripts/local-rollout-proxy.mjs").directory(
						new java.io.File("integrations/freetour-local")).redirectOutput(ProcessBuilder.Redirect.DISCARD)
				.redirectError(ProcessBuilder.Redirect.DISCARD);
		command.environment().put("TRAFFICGATE_LOCAL_PROXY_PORT", Integer.toString(targetPort));
		command.environment().put("TRAFFICGATE_LOCAL_PROXY_CONTROL_PORT", Integer.toString(controlPort));
		command.environment().put("TRAFFICGATE_LOCAL_PROXY_CONTROL_SECRET", controlSecret);
		command.environment().put("TRAFFICGATE_LOCAL_PROXY_NODES", json.writeValueAsString(
				List.of(java.util.Map.of("id", "old", "port", oldPort, "enabled", true),
						java.util.Map.of("id", "new", "port", newPort, "enabled", false))));
		testProxy = command.start();
		await(() ->
			  {
				  try
				  {
					  return http.send(HttpRequest.newBuilder(
													   URI.create("http://127.0.0.1:" + targetPort + "/styles.css"))
											   .version(HttpClient.Version.HTTP_1_1).build(),
									   HttpResponse.BodyHandlers.discarding()).statusCode() == 200;
				  }
				  catch(Exception ignored)
				  {
					  return false;
				  }
			  });
		try(DevTools dev = openWaitingBrowser("local-drain-chrome"))
		{
			UUID first = enterFreetour(dev);
			var deadline = jdbc.queryForObject(
					"SELECT active_until FROM queue_entry WHERE tenant_id=? AND target_id=? AND id=?",
					java.sql.Timestamp.class, tenant, target, first);
			dev.evaluate("localStorage.setItem('local-drain-test','kept'); 'ok'");
			JsonNode initial = localProxyStatus(proxyControlPort, controlSecret);
			String processId = initial.path("processId").asText();
			assertThat(processId).isNotEmpty();
			assertThat(localProxyAction(proxyControlPort, controlSecret, processId, initial.path("revision").asLong(),
										"new", "enable")).isEqualTo(200);
			long enabledRevision = localProxyStatus(proxyControlPort, controlSecret).path("revision").asLong();
			assertThat(localProxyAction(proxyControlPort, controlSecret, processId, enabledRevision, "old",
										"drain")).isEqualTo(200);
			long drainedRevision = enabledRevision + 1;
			await(() ->
				  {
					  JsonNode current = localProxyStatus(proxyControlPort, controlSecret);
					  return current.path("processId").asText().equals(processId) && current.path("revision").asLong()
							  == drainedRevision && current.path("nodes").get(0).path("state").asText().equals(
							  "drained");
				  });
			stop(freetour);
			freetour = null;
			dev.evaluate("window.beforeLocalDrainReload=true; 'ok'");
			dev.command("Page.reload", json.createObjectNode());
			await(() ->
				  {
					  try
					  {
						  return dev.evaluate("typeof window.beforeLocalDrainReload === 'undefined'").equals("true")
								  && dev.evaluate("document.querySelector('#gate-presence-status')?.textContent")
								  .equals("연결 확인됨");
					  }
					  catch(IllegalStateException ignored)
					  {
						  return false;
					  }
				  });
			assertThat(dev.evaluate("localStorage.getItem('local-drain-test')")).isEqualTo("kept");
			assertThat(jdbc.queryForObject(
					"SELECT active_until FROM queue_entry WHERE tenant_id=? AND target_id=? AND id=?",
					java.sql.Timestamp.class, tenant, target, first)).isEqualTo(deadline);
			worker.runTenantOnce(tenant);
			JsonNode baseline = sessionDeadlineSnapshot(null);
			assertThat(baseline.path("baselineReady").asBoolean()).isTrue();
			assertThat(baseline.path("activeCount").asLong()).isEqualTo(1);
			String query = "routeId=" + route + "&baselineEpoch=" + baseline.path("currentEpoch").asLong()
					+ "&baselineSequence=" + baseline.path("currentSequence").asLong();
			var observationEnv = new java.util.HashMap<String, String>();
			observationEnv.put("TRAFFICGATE_GATE_ORIGIN", "http://127.0.0.1:" + GATE_PORT);
			observationEnv.put("TRAFFICGATE_ALLOW_INSECURE_LOCAL", "true");
			observationEnv.put("TRAFFICGATE_ROUTE_TOKEN", newRoute);
			observationEnv.put("TRAFFICGATE_ALTERNATE_ROUTE_TOKEN", oldRoute);
			observationEnv.put("TRAFFICGATE_PREVIOUS_ROUTE_TOKEN", "");
			observationEnv.put("TRAFFICGATE_SESSION_KEY", "AQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQE=");
			observationEnv.put("TRAFFICGATE_DIAGNOSTIC_URLS", "http://127.0.0.1:" + newPort);
			observationEnv.put("TRAFFICGATE_EXPECTED_INSTANCE_IDS", "new");
			observationEnv.put("TRAFFICGATE_DIAGNOSTIC_SECRET", "");
			observationEnv.put("TRAFFICGATE_DIAGNOSTIC_SECRETS", diagnosticSecret);
			observationEnv.put("TRAFFICGATE_LOCAL_PROXY_CONTROL_PORT", Integer.toString(proxyControlPort));
			observationEnv.put("TRAFFICGATE_LOCAL_PROXY_CONTROL_SECRET", controlSecret);
			observationEnv.put("TRAFFICGATE_LOCAL_PROXY_PROCESS_ID", processId);
			observationEnv.put("TRAFFICGATE_LOCAL_PROXY_REVISION", Long.toString(drainedRevision));
			observationEnv.put("TRAFFICGATE_CUTOVER_DRAINED_NODE_IDS", "old");
			observationEnv.put("TRAFFICGATE_CUTOVER_TARGET_ID", target);
			observationEnv.put("TRAFFICGATE_CUTOVER_ROUTE_ID", route.toString());
			observationEnv.put("TRAFFICGATE_CUTOVER_ADMIN_TOKEN", ADMIN_TOKEN);
			observationEnv.put("TRAFFICGATE_CUTOVER_BASELINE_RECEIPT", "");
			JsonNode observed = localCutoverObservation(observationEnv);
			assertThat(observed.path("observationComplete").asBoolean()).isTrue();
			assertThat(observed.path("removalAuthorized").asBoolean()).isFalse();
			assertThat(observed.path("baseline").path("activeCount").asLong()).isEqualTo(1);
			String receipt = observed.path("baselineReceipt").asText();
			assertThat(receipt).isNotEmpty();
			await(() -> dev.evaluate("document.querySelector('#gate-exit')?.disabled").equals("false"));
			dev.evaluate("document.querySelector('#gate-exit').click(); 'ok'");
			await(() -> "RELEASED".equals(
					jdbc.queryForObject("SELECT status FROM queue_entry WHERE tenant_id=? AND target_id=? AND id=?",
										String.class, tenant, target, first)));
			worker.runTenantOnce(tenant);
			assertThat(sessionDeadlineSnapshot(query).path("activeCount").asLong()).isZero();
			observationEnv.put("TRAFFICGATE_CUTOVER_BASELINE_RECEIPT", receipt);
			JsonNode rechecked = localCutoverObservation(observationEnv);
			assertThat(rechecked.path("mode").asText()).isEqualTo("recheck");
			assertThat(rechecked.path("baseline").path("activeCount").asLong()).isZero();
			assertThat(rechecked.path("removalAuthorized").asBoolean()).isFalse();
		}
	}

	/**
	 * 이전 Worker 배출 기준으로 교체 경로를 제거해도 새 방문자의 입장이 유지되는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void drainedOldWorkerBaselineAllowsRetiringAlternateWhileNewVisitorRemainsActive() throws Exception
	{
		jdbc.update("UPDATE target_guard SET capacity=2 WHERE tenant_id=? AND target_id=?", tenant, target);
		String oldRoute = routeToken;
		String newRoute = signer.issue(tenant, target, route, Instant.now().plusSeconds(1200));
		assertThat(newRoute).isNotEqualTo(oldRoute);
		int oldPort = freePort();
		while(oldPort == targetPort)
		{
			oldPort = freePort();
		}
		int newPort = freePort();
		while(newPort == targetPort || newPort == oldPort)
		{
			newPort = freePort();
		}
		String oldState = temporary.resolve("retirement-old").toString();
		String newState = temporary.resolve("retirement-new").toString();
		freetour = launchFreetour(oldPort, "key-1", SECRET, oldState, oldRoute, null, newRoute);
		secondFreetour = launchFreetour(newPort, "key-1", SECRET, newState, newRoute, null, oldRoute);
		testProxy = new ProcessBuilder("node", "test/route-transition-proxy.mjs", Integer.toString(targetPort),
									   Integer.toString(oldPort), Integer.toString(newPort)).directory(
						new java.io.File("integrations/freetour-local")).redirectOutput(ProcessBuilder.Redirect.DISCARD)
				.redirectError(ProcessBuilder.Redirect.DISCARD).start();
		await(() ->
			  {
				  try
				  {
					  return http.send(
							  HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + targetPort + "/styles.css"))
									  .build(), HttpResponse.BodyHandlers.discarding()).statusCode() == 200;
				  }
				  catch(Exception ignored)
				  {
					  return false;
				  }
			  });
		try(DevTools firstBrowser = openWaitingBrowser("retirement-old-chrome"))
		{
			UUID first = enterFreetour(firstBrowser);
			var firstDeadline = jdbc.queryForObject(
					"SELECT active_until FROM queue_entry WHERE tenant_id=? AND target_id=? AND id=?",
					java.sql.Timestamp.class, tenant, target, first);
			JsonNode cookies = firstBrowser.command("Network.getCookies", json.createObjectNode()).path("result").path(
					"cookies");
			String oldCookie = null;
			for(JsonNode item : cookies)
			{
				if(item.path("name").asText().equals("__Host-freetour-gate"))
				{
					oldCookie = item.path("value").asText();
				}
			}
			assertThat(oldCookie).isNotNull().isNotEmpty();
			switchTestProxy("new");
			firstBrowser.evaluate("window.beforeSwitch=true; 'ok'");
			firstBrowser.command("Page.reload", json.createObjectNode());
			await(() ->
				  {
					  try
					  {
						  return firstBrowser.evaluate("typeof window.beforeSwitch === 'undefined'").equals("true")
								  && firstBrowser.evaluate(
								  "document.querySelector('#gate-presence-status')?.textContent").equals("연결 확인됨");
					  }
					  catch(IllegalStateException ignored)
					  {
						  return false;
					  }
				  });
			assertWorkerResponse(firstBrowser, "new");
			stop(freetour);
			freetour = null;
			worker.runTenantOnce(tenant);
			JsonNode baseline = sessionDeadlineSnapshot(null);
			assertThat(baseline.path("baselineReady").asBoolean()).isTrue();
			assertThat(baseline.path("activeCount").asLong()).isEqualTo(1);
			long baselineEpoch = baseline.path("currentEpoch").asLong();
			long baselineSequence = baseline.path("currentSequence").asLong();
			String query =
					"routeId=" + route + "&baselineEpoch=" + baselineEpoch + "&baselineSequence=" + baselineSequence;
			assertThat(jdbc.queryForObject(
					"SELECT queue_sequence FROM queue_entry WHERE tenant_id=? AND target_id=? AND id=?", Long.class,
					tenant, target, first)).isLessThanOrEqualTo(baselineSequence);
			otherBrowser = browser;
			browser = null;
			try(DevTools newBrowser = openWaitingBrowser("retirement-new-chrome"))
			{
				await(() -> jdbc.queryForObject(
						"SELECT count(*) FROM queue_entry WHERE tenant_id=? AND target_id=? AND id<>?", Integer.class,
						tenant, target, first) == 1);
				worker.runTenantOnce(tenant);
				await(() -> newBrowser.evaluate("document.querySelector('#position')?.textContent").equals("1"));
				UUID second = jdbc.queryForObject(
						"SELECT id FROM queue_entry WHERE tenant_id=? AND target_id=? AND id<>?", UUID.class, tenant,
						target, first);
				assertThat(jdbc.queryForObject(
						"SELECT queue_sequence FROM queue_entry WHERE tenant_id=? AND target_id=? AND id=?", Long.class,
						tenant, target, second)).isGreaterThan(baselineSequence);
				TenantContext.set(tenant);
				try
				{
					assertThat(queue.promoteNext(target)).contains(second);
					queue.dispatchNext(target);
				}
				finally
				{
					TenantContext.clear();
				}
				await(() -> newBrowser.evaluate("location.origin").equals("http://127.0.0.1:" + targetPort));
				await(() -> newBrowser.evaluate("document.querySelector('#gate-presence-status')?.textContent")
						.equals("연결 확인됨"));
				assertWorkerResponse(newBrowser, "new");
				newBrowser.evaluate("localStorage.setItem('retirement-test','kept'); 'ok'");
				var secondDeadline = jdbc.queryForObject(
						"SELECT active_until FROM queue_entry WHERE tenant_id=? AND target_id=? AND id=?",
						java.sql.Timestamp.class, tenant, target, second);
				assertThat(sessionDeadlineSnapshot(query).path("activeCount").asLong()).isEqualTo(1);
				assertThat(jdbc.queryForObject(
						"SELECT count(*) FROM queue_entry WHERE tenant_id=? AND target_id=? AND status='ACTIVE'",
						Integer.class, tenant, target)).isEqualTo(2);
				assertThat(jdbc.queryForObject(
						"SELECT active_until FROM queue_entry WHERE tenant_id=? AND target_id=? AND id=?",
						java.sql.Timestamp.class, tenant, target, first)).isEqualTo(firstDeadline);
				stop(secondFreetour);
				secondFreetour = null;
				secondFreetour = launchFreetour(newPort, "key-1", SECRET, newState, newRoute, null, null);
				var prematureRequest = http.send(HttpRequest.newBuilder(
								URI.create("http://127.0.0.1:" + targetPort + "/planner.html")).header("Cookie",
																									   "__Host-freetour-gate="
																											   + oldCookie)
														 .GET().build(), HttpResponse.BodyHandlers.discarding());
				assertThat(prematureRequest.statusCode()).isEqualTo(401);
				assertThat(sessionDeadlineSnapshot(query).path("activeCount").asLong()).isEqualTo(1);
				assertThat(
						jdbc.queryForObject("SELECT status FROM queue_entry WHERE tenant_id=? AND target_id=? AND id=?",
											String.class, tenant, target, first)).isEqualTo("ACTIVE");
				assertWorkerResponse(newBrowser, "new");
				stop(secondFreetour);
				secondFreetour = null;
				secondFreetour = launchFreetour(newPort, "key-1", SECRET, newState, newRoute, null, oldRoute);
				assertWorkerResponse(firstBrowser, "new");
				await(() -> firstBrowser.evaluate("document.querySelector('#gate-exit')?.disabled").equals("false"));
				firstBrowser.evaluate("document.querySelector('#gate-exit').click(); 'ok'");
				await(() -> "RELEASED".equals(
						jdbc.queryForObject("SELECT status FROM queue_entry WHERE tenant_id=? AND target_id=? AND id=?",
											String.class, tenant, target, first)));
				worker.runTenantOnce(tenant);
				assertThat(sessionDeadlineSnapshot(query).path("activeCount").asLong()).isZero();
				assertThat(
						jdbc.queryForObject("SELECT status FROM queue_entry WHERE tenant_id=? AND target_id=? AND id=?",
											String.class, tenant, target, second)).isEqualTo("ACTIVE");
				stop(secondFreetour);
				secondFreetour = null;
				secondFreetour = launchFreetour(newPort, "key-1", SECRET, newState, newRoute, null, null);
				var oldRequest = http.send(HttpRequest.newBuilder(
								URI.create("http://127.0.0.1:" + targetPort + "/planner.html")).header("Cookie",
																									   "__Host-freetour-gate="
																											   + oldCookie)
												   .GET().build(), HttpResponse.BodyHandlers.discarding());
				assertThat(oldRequest.statusCode()).isEqualTo(401);
				newBrowser.evaluate("window.beforeRetirementReload=true; 'ok'");
				newBrowser.command("Page.reload", json.createObjectNode());
				await(() ->
					  {
						  try
						  {
							  return newBrowser.evaluate("typeof window.beforeRetirementReload === 'undefined'").equals(
									  "true") && newBrowser.evaluate(
									  "document.querySelector('#gate-presence-status')?.textContent").equals("연결 확인됨");
						  }
						  catch(IllegalStateException ignored)
						  {
							  return false;
						  }
					  });
				assertThat(newBrowser.evaluate("localStorage.getItem('retirement-test')")).isEqualTo("kept");
				assertThat(jdbc.queryForObject(
						"SELECT active_until FROM queue_entry WHERE tenant_id=? AND target_id=? AND id=?",
						java.sql.Timestamp.class, tenant, target, second)).isEqualTo(secondDeadline);
				await(() -> newBrowser.evaluate("document.querySelector('#gate-exit')?.disabled").equals("false"));
				newBrowser.evaluate("document.querySelector('#gate-exit').click(); 'ok'");
				await(() -> "RELEASED".equals(
						jdbc.queryForObject("SELECT status FROM queue_entry WHERE tenant_id=? AND target_id=? AND id=?",
											String.class, tenant, target, second)));
			}
		}
	}

	/**
	 * 단계적 경로 배포 중 두 Worker가 두 세대의 세션을 허용하는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void stagedRouteRolloutAcceptsBothSessionGenerationsAcrossWorkers() throws Exception
	{
		String oldRoute = routeToken;
		String newRoute = signer.issue(tenant, target, route, Instant.now().plusSeconds(1200));
		assertThat(newRoute).isNotEqualTo(oldRoute);
		int oldPort = freePort(), newPort = freePort();
		freetour = launchFreetour(oldPort, "key-1", SECRET, temporary.resolve("staged-old").toString(), oldRoute, null,
								  newRoute);
		secondFreetour = launchFreetour(newPort, "key-1", SECRET, temporary.resolve("staged-new").toString(), newRoute,
										null, oldRoute);
		testProxy = new ProcessBuilder("node", "test/route-transition-proxy.mjs", Integer.toString(targetPort),
									   Integer.toString(oldPort), Integer.toString(newPort)).directory(
						new java.io.File("integrations/freetour-local")).redirectOutput(ProcessBuilder.Redirect.DISCARD)
				.redirectError(ProcessBuilder.Redirect.DISCARD).start();
		await(() ->
			  {
				  try
				  {
					  return http.send(
							  HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + targetPort + "/styles.css"))
									  .build(), HttpResponse.BodyHandlers.discarding()).statusCode() == 200;
				  }
				  catch(Exception ignored)
				  {
					  return false;
				  }
			  });
		UUID first;
		try(DevTools dev = openWaitingBrowser("staged-old-chrome"))
		{
			first = enterFreetour(dev);
			var deadline = jdbc.queryForObject(
					"SELECT active_until FROM queue_entry WHERE tenant_id=? AND target_id=? AND id=?",
					java.sql.Timestamp.class, tenant, target, first);
			dev.evaluate("localStorage.setItem('staged-route', 'kept'); window.beforeSwitch=true; 'ok'");
			switchTestProxy("new");
			dev.command("Page.reload", json.createObjectNode());
			await(() ->
				  {
					  try
					  {
						  return dev.evaluate("typeof window.beforeSwitch === 'undefined'").equals("true")
								  && dev.evaluate("document.querySelector('#gate-presence-status')?.textContent")
								  .equals("연결 확인됨");
					  }
					  catch(IllegalStateException ignored)
					  {
						  return false;
					  }
				  });
			assertThat(dev.evaluate("localStorage.getItem('staged-route')")).isEqualTo("kept");
			assertWorkerResponse(dev, "new");
			assertThat(jdbc.queryForObject(
					"SELECT active_until FROM queue_entry WHERE tenant_id=? AND target_id=? AND id=?",
					java.sql.Timestamp.class, tenant, target, first)).isEqualTo(deadline);
			await(() -> dev.evaluate("document.querySelector('#gate-exit')?.disabled").equals("false"));
			dev.evaluate("document.querySelector('#gate-exit').click(); 'ok'");
			await(() -> "RELEASED".equals(
					jdbc.queryForObject("SELECT status FROM queue_entry WHERE tenant_id=? AND target_id=? AND id=?",
										String.class, tenant, target, first)));
		}
		stop(browser);
		browser = null;
		try(DevTools dev = openWaitingBrowser("staged-new-chrome"))
		{
			await(() -> jdbc.queryForObject(
					"SELECT count(*) FROM queue_entry WHERE tenant_id=? AND target_id=? AND id<>?", Integer.class,
					tenant, target, first) == 1);
			worker.runTenantOnce(tenant);
			await(() -> dev.evaluate("document.querySelector('#position')?.textContent").equals("1"));
			UUID second = jdbc.queryForObject("SELECT id FROM queue_entry WHERE tenant_id=? AND target_id=? AND id<>?",
											  UUID.class, tenant, target, first);
			TenantContext.set(tenant);
			try
			{
				assertThat(queue.promoteNext(target)).contains(second);
				queue.dispatchNext(target);
			}
			finally
			{
				TenantContext.clear();
			}
			await(() -> dev.evaluate("location.origin").equals("http://127.0.0.1:" + targetPort));
			await(() -> dev.evaluate("document.querySelector('#gate-presence-status')?.textContent").equals("연결 확인됨"));
			assertWorkerResponse(dev, "new");
			var deadline = jdbc.queryForObject(
					"SELECT active_until FROM queue_entry WHERE tenant_id=? AND target_id=? AND id=?",
					java.sql.Timestamp.class, tenant, target, second);
			dev.evaluate("window.beforeSwitch=true; 'ok'");
			switchTestProxy("old");
			dev.command("Page.reload", json.createObjectNode());
			await(() ->
				  {
					  try
					  {
						  return dev.evaluate("typeof window.beforeSwitch === 'undefined'").equals("true")
								  && dev.evaluate("document.querySelector('#gate-presence-status')?.textContent")
								  .equals("연결 확인됨");
					  }
					  catch(IllegalStateException ignored)
					  {
						  return false;
					  }
				  });
			assertWorkerResponse(dev, "old");
			assertThat(jdbc.queryForObject(
					"SELECT active_until FROM queue_entry WHERE tenant_id=? AND target_id=? AND id=?",
					java.sql.Timestamp.class, tenant, target, second)).isEqualTo(deadline);
			await(() -> dev.evaluate("document.querySelector('#gate-exit')?.disabled").equals("false"));
			dev.evaluate("document.querySelector('#gate-exit').click(); 'ok'");
			await(() -> "RELEASED".equals(
					jdbc.queryForObject("SELECT status FROM queue_entry WHERE tenant_id=? AND target_id=? AND id=?",
										String.class, tenant, target, second)));
		}
	}

	/**
	 * 경로 토큰 갱신 후에도 브라우저 입장이 유지되는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void browserKeepsAdmissionWhenRouteTokenIsRenewed() throws Exception
	{
		Instant oldExpiry = Instant.now().plusSeconds(20);
		routeToken = signer.issue(tenant, target, route, oldExpiry);
		String previous = routeToken;
		String workerState = temporary.resolve("route-rotation-worker").toString();
		startFreetour("key-1", SECRET, workerState);
		try(DevTools dev = openWaitingBrowser("route-rotation-chrome"))
		{
			UUID first = enterFreetour(dev);
			dev.evaluate("localStorage.setItem('route-rotation-test', 'kept'); 'ok'");
			var deadline = jdbc.queryForObject(
					"SELECT active_until FROM queue_entry WHERE tenant_id=? AND target_id=? AND id=?",
					java.sql.Timestamp.class, tenant, target, first);
			String origin = "http://127.0.0.1:" + GATE_PORT;
			String body = json.writeValueAsString(java.util.Map.of("routeId", route));
			var renewed = http.send(HttpRequest.newBuilder(
													URI.create(origin + "/api/v1/admin/targets/" + target + "/routes/renew")).timeout(
													Duration.ofSeconds(5)).header("Authorization", "Bearer " + ADMIN_TOKEN).header("Origin", origin)
											.header("Content-Type", "application/json")
											.POST(HttpRequest.BodyPublishers.ofString(body)).build(),
									HttpResponse.BodyHandlers.ofString());
			assertThat(renewed.statusCode()).isEqualTo(200);
			URI waiting = URI.create(json.readTree(renewed.body()).path("data").path("target").path("waitingUrl")
											 .asText());
			String current = java.net.URLDecoder.decode(waiting.getRawQuery().substring("route=".length()),
														StandardCharsets.UTF_8);
			assertThat(current).isNotEqualTo(previous);
			while(Instant.now().isBefore(oldExpiry.plusSeconds(1)))
			{
				worker.runTenantOnce(tenant);
				Thread.sleep(1_000);
			}
			var expired = http.send(HttpRequest.newBuilder(
											URI.create(origin + "/api/v1/gates/" + previous + "/visitor")).GET().build(),
									HttpResponse.BodyHandlers.discarding());
			assertThat(expired.statusCode()).isNotEqualTo(200);

			browserCreatedTarget = UUID.randomUUID().toString();
			UUID otherRoute = UUID.randomUUID();
			jdbc.update("INSERT INTO target_guard (tenant_id, target_id, capacity) VALUES (?, ?, 1)", tenant,
						browserCreatedTarget);
			jdbc.update(
					"INSERT INTO public_gate_route (tenant_id, target_id, route_id, landing_url) VALUES (?, ?, ?, ?)",
					tenant, browserCreatedTarget, otherRoute,
					"http://127.0.0.1:" + targetPort + "/trafficgate/landing");
			jdbc.update(
					"INSERT INTO target_service_key (tenant_id, target_id, service_id, key_id, secret_hash) VALUES (?, ?, ?, ?, ?)",
					tenant, browserCreatedTarget, "freetour", "key-1", digest(SECRET));
			worker.runTenantOnce(tenant);
			String wrongTarget = signer.issue(tenant, browserCreatedTarget, otherRoute, Instant.now().plusSeconds(600));
			stop(freetour);
			freetour = null;
			startFreetour("key-1", SECRET, workerState, wrongTarget, previous);
			dev.command("Page.reload", json.createObjectNode());
			await(() ->
				  {
					  try
					  {
						  return dev.evaluate("document.body.innerText").contains("Access denied");
					  }
					  catch(IllegalStateException ignored)
					  {
						  return false;
					  }
				  });
			assertThat(dev.evaluate("String(performance.getEntriesByType('navigation')[0]?.responseStatus)")).isEqualTo(
					"403");
			dev.evaluate(
					"window.releaseResult='pending'; fetch('/trafficgate/release',{method:'POST'}).then(r=>window.releaseResult=String(r.status)).catch(()=>window.releaseResult='error'); 'ok'");
			await(() -> !dev.evaluate("window.releaseResult").equals("pending"));
			assertThat(dev.evaluate("window.releaseResult")).isEqualTo("403");
			assertThat(jdbc.queryForObject("SELECT status FROM queue_entry WHERE tenant_id=? AND target_id=? AND id=?",
										   String.class, tenant, target, first)).isEqualTo("ACTIVE");

			stop(freetour);
			freetour = null;
			startFreetour("key-1", SECRET, workerState, current, previous);
			dev.command("Page.reload", json.createObjectNode());
			await(() ->
				  {
					  try
					  {
						  return dev.evaluate("document.querySelector('#gate-presence-status')?.textContent").equals(
								  "연결 확인됨");
					  }
					  catch(IllegalStateException ignored)
					  {
						  return false;
					  }
				  });
			assertThat(dev.evaluate("localStorage.getItem('route-rotation-test')")).isEqualTo("kept");
			assertThat(jdbc.queryForObject(
					"SELECT active_until FROM queue_entry WHERE tenant_id=? AND target_id=? AND id=?",
					java.sql.Timestamp.class, tenant, target, first)).isEqualTo(deadline);
			assertThat(jdbc.queryForObject("SELECT count(*) FROM queue_entry WHERE tenant_id=? AND target_id=?",
										   Integer.class, tenant, target)).isEqualTo(1);
			await(() -> dev.evaluate("document.querySelector('#gate-exit')?.disabled").equals("false"));
			dev.evaluate("document.querySelector('#gate-exit').click(); 'ok'");
			await(() -> "RELEASED".equals(
					jdbc.queryForObject("SELECT status FROM queue_entry WHERE tenant_id=? AND target_id=? AND id=?",
										String.class, tenant, target, first)));
		}
	}

	/**
	 * 서비스 키 교체 후에도 freetour 세션이 유지되는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void browserKeepsFreetourSessionAcrossServiceKeyRotation() throws Exception
	{
		startFreetour("key-1", SECRET, temporary.resolve("rotation-worker").toString());
		worker.runTenantOnce(tenant);
		int debugPort = freePort();
		String chrome = System.getenv().getOrDefault("TRAFFICGATE_CHROME_BIN",
													 "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome");
		browser = new ProcessBuilder(chrome, "--headless=new", "--no-first-run", "--no-default-browser-check",
									 "--remote-debugging-address=127.0.0.1", "--remote-debugging-port=" + debugPort,
									 "--user-data-dir=" + temporary.resolve("rotation-chrome"),
									 "http://127.0.0.1:" + GATE_PORT + "/waiting/index.html?route="
											 + routeToken).redirectOutput(ProcessBuilder.Redirect.DISCARD)
				.redirectError(ProcessBuilder.Redirect.DISCARD).start();
		try(DevTools dev = new DevTools(waitForPage(debugPort, "/waiting/")))
		{
			await(() -> jdbc.queryForObject("SELECT count(*) FROM queue_entry WHERE tenant_id=? AND target_id=?",
											Integer.class, tenant, target) == 1);
			worker.runTenantOnce(tenant);
			await(() -> dev.evaluate("document.querySelector('#position')?.textContent").equals("1"));
			UUID first = jdbc.queryForObject("SELECT id FROM queue_entry WHERE tenant_id=? AND target_id=?", UUID.class,
											 tenant, target);
			TenantContext.set(tenant);
			try
			{
				assertThat(queue.promoteNext(target)).contains(first);
				queue.dispatchNext(target);
			}
			finally
			{
				TenantContext.clear();
			}
			await(() -> dev.evaluate("location.origin").equals("http://127.0.0.1:" + targetPort));
			await(() -> dev.evaluate("document.querySelector('#gate-presence-status')?.textContent").equals("연결 확인됨"));
			assertThat(dev.evaluate("document.cookie.includes('__Host-freetour-gate=')")).isEqualTo("false");
			dev.evaluate("localStorage.setItem('trafficgate-rotation-test', 'kept'); 'ok'");
			var deadline = jdbc.queryForObject(
					"SELECT active_until FROM queue_entry WHERE tenant_id=? AND target_id=? AND id=?",
					java.sql.Timestamp.class, tenant, target, first);
			String adminOrigin = "http://127.0.0.1:" + GATE_PORT;
			String adminPath = adminOrigin + "/api/v1/admin/targets/" + target + "/service-keys";
			String request = json.writeValueAsString(java.util.Map.of("routeId", route, "serviceId", "freetour"));
			var issued = http.send(HttpRequest.newBuilder(URI.create(adminPath)).timeout(Duration.ofSeconds(5)).header(
												   "Authorization", "Bearer " + ADMIN_TOKEN).header("Origin", adminOrigin).header("Content-Type",
																																  "application/json")
										   .POST(HttpRequest.BodyPublishers.ofString(request)).build(),
								   HttpResponse.BodyHandlers.ofString());
			assertThat(issued.statusCode()).isEqualTo(200);
			var replacement = json.readTree(issued.body()).path("data");
			String replacementId = replacement.path("keyId").asText(), replacementSecret = replacement.path(
					"serviceSecret").asText();
			stop(freetour);
			freetour = null;
			startFreetour(replacementId, replacementSecret, temporary.resolve("rotation-worker").toString());
			dev.evaluate("window.__rotationBeforeReload = true; 'ok'");
			dev.command("Page.reload", json.createObjectNode());
			await(() ->
				  {
					  try
					  {
						  return dev.evaluate("typeof window.__rotationBeforeReload === 'undefined'").equals("true");
					  }
					  catch(IllegalStateException ignored)
					  {
						  return false;
					  }
				  });
			await(() -> dev.evaluate("document.querySelector('#gate-presence-status')?.textContent").equals("연결 확인됨"));
			assertThat(dev.evaluate("localStorage.getItem('trafficgate-rotation-test')")).isEqualTo("kept");
			var revoked = http.send(HttpRequest.newBuilder(URI.create(adminPath + "/key-1/revoke")).timeout(
											Duration.ofSeconds(5)).header("Authorization", "Bearer " + ADMIN_TOKEN).header("Origin",
																														   adminOrigin).header(
											"Content-Type", "application/json").POST(HttpRequest.BodyPublishers.ofString(request)).build(),
									HttpResponse.BodyHandlers.ofString());
			assertThat(revoked.statusCode()).isEqualTo(200);
			stop(freetour);
			freetour = null;
			startFreetour("key-1", SECRET, temporary.resolve("rotation-worker").toString());
			dev.command("Page.reload", json.createObjectNode());
			await(() ->
				  {
					  try
					  {
						  return dev.evaluate("document.body.innerText").contains("Traffic Gate unavailable");
					  }
					  catch(IllegalStateException ignored)
					  {
						  return false;
					  }
				  });
			assertThat(dev.evaluate("String(performance.getEntriesByType('navigation')[0]?.responseStatus)")).isEqualTo(
					"503");
			assertThat(jdbc.queryForObject("SELECT status FROM queue_entry WHERE tenant_id=? AND target_id=? AND id=?",
										   String.class, tenant, target, first)).isEqualTo("ACTIVE");
			stop(freetour);
			freetour = null;
			startFreetour(replacementId, replacementSecret, temporary.resolve("rotation-worker").toString());
			dev.command("Page.reload", json.createObjectNode());
			await(() ->
				  {
					  try
					  {
						  return dev.evaluate("document.querySelector('#gate-presence-status')?.textContent").equals(
								  "연결 확인됨");
					  }
					  catch(IllegalStateException ignored)
					  {
						  return false;
					  }
				  });
			assertThat(dev.evaluate("localStorage.getItem('trafficgate-rotation-test')")).isEqualTo("kept");
			assertThat(jdbc.queryForObject(
					"SELECT active_until FROM queue_entry WHERE tenant_id=? AND target_id=? AND id=?",
					java.sql.Timestamp.class, tenant, target, first)).isEqualTo(deadline);
			assertThat(jdbc.queryForObject("SELECT count(*) FROM queue_entry WHERE tenant_id=? AND target_id=?",
										   Integer.class, tenant, target)).isEqualTo(1);
			UUID next;
			TenantContext.set(tenant);
			try
			{
				next = queue.register(target, "rotation-next-visitor");
				queue.dispatchNext(target);
			}
			finally
			{
				TenantContext.clear();
			}
			await(() -> dev.evaluate("document.querySelector('#gate-exit')?.disabled").equals("false"));
			dev.evaluate("document.querySelector('#gate-exit').click(); 'ok'");
			await(() -> "RELEASED".equals(
					jdbc.queryForObject("SELECT status FROM queue_entry WHERE tenant_id=? AND target_id=? AND id=?",
										String.class, tenant, target, first)));
			try(ConfigurableApplicationContext automatic = new SpringApplicationBuilder(
					TrafficGateApplication.class).web(WebApplicationType.NONE).run(
					"--trafficgate.worker.tenants=" + tenant, "--trafficgate.worker.delay-ms=200",
					"--trafficgate.worker.auto-promote=true", "--spring.datasource.hikari.minimum-idle=0",
					"--spring.datasource.hikari.maximum-pool-size=2",
					"--trafficgate.security.code-encryption-key=AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA="))
			{
				await(() -> "RESERVED".equals(
						jdbc.queryForObject("SELECT status FROM queue_entry WHERE tenant_id=? AND target_id=? AND id=?",
											String.class, tenant, target, next)));
			}
		}
	}

	/**
	 * 키 교체 중 짧은 연결 종료가 입장과 대기 순서를 유지하는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void shortDisconnectDuringKeyRotationKeepsAdmissionAndQueueOrder() throws Exception
	{
		jdbc.update(
				"UPDATE target_guard SET presence_disconnect_enabled=true, presence_grace_seconds=12 WHERE tenant_id=? AND target_id=?",
				tenant, target);
		String workerState = temporary.resolve("short-grace-worker").toString();
		startFreetour("key-1", SECRET, workerState);
		try(DevTools dev = openWaitingBrowser("short-grace-chrome"))
		{
			UUID first = enterFreetour(dev);
			var deadline = jdbc.queryForObject(
					"SELECT active_until FROM queue_entry WHERE tenant_id=? AND target_id=? AND id=?",
					java.sql.Timestamp.class, tenant, target, first);
			JsonNode replacement = issueServiceKey();
			UUID next = registerWaitingVisitor("short-grace-next");
			try(ConfigurableApplicationContext automatic = startAutomaticWorker())
			{
				navigate(dev, "about:blank");
				await(() -> connectionCount(first) == 0);
				var disconnectedAt = jdbc.queryForObject(
						"SELECT presence_seen_at FROM queue_entry WHERE tenant_id=? AND target_id=? AND id=?",
						java.sql.Timestamp.class, tenant, target, first);
				stop(freetour);
				freetour = null;
				startFreetour(replacement.path("keyId").asText(), replacement.path("serviceSecret").asText(),
							  workerState);
				revokeOriginalServiceKey();
				navigate(dev, "http://127.0.0.1:" + targetPort + "/planner.html");
				await(() ->
					  {
						  try
						  {
							  return dev.evaluate("document.querySelector('#gate-presence-status')?.textContent")
									  .equals("연결 확인됨");
						  }
						  catch(IllegalStateException ignored)
						  {
							  return false;
						  }
					  });
				assertThat(
						jdbc.queryForObject("SELECT clock_timestamp() < CAST(? AS timestamptz) + interval '12 seconds'",
											Boolean.class, disconnectedAt)).isTrue();
				assertThat(connectionCount(first)).isEqualTo(1);
				await(() -> Boolean.TRUE.equals(jdbc.queryForObject(
						"SELECT clock_timestamp() >= CAST(? AS timestamptz) + interval '12 seconds'", Boolean.class,
						disconnectedAt)));
				assertThat(connectionCount(first)).isEqualTo(1);
				assertThat(
						jdbc.queryForObject("SELECT status FROM queue_entry WHERE tenant_id=? AND target_id=? AND id=?",
											String.class, tenant, target, first)).isEqualTo("ACTIVE");
				assertThat(
						jdbc.queryForObject("SELECT status FROM queue_entry WHERE tenant_id=? AND target_id=? AND id=?",
											String.class, tenant, target, next)).isEqualTo("WAITING");
				assertThat(jdbc.queryForObject(
						"SELECT active_until FROM queue_entry WHERE tenant_id=? AND target_id=? AND id=?",
						java.sql.Timestamp.class, tenant, target, first)).isEqualTo(deadline);
				await(() -> dev.evaluate("document.querySelector('#gate-exit')?.disabled").equals("false"));
				dev.evaluate("document.querySelector('#gate-exit').click(); 'ok'");
				await(() -> "RELEASED".equals(
						jdbc.queryForObject("SELECT status FROM queue_entry WHERE tenant_id=? AND target_id=? AND id=?",
											String.class, tenant, target, first)));
				await(() -> "RESERVED".equals(
						jdbc.queryForObject("SELECT status FROM queue_entry WHERE tenant_id=? AND target_id=? AND id=?",
											String.class, tenant, target, next)));
			}
		}
	}

	/**
	 * 키 교체 중 유예 시간을 넘는 연결 종료가 입장을 만료하고 다음 방문자를 승격하는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void disconnectBeyondGraceDuringKeyRotationExpiresAdmissionAndPromotesNext() throws Exception
	{
		jdbc.update(
				"UPDATE target_guard SET presence_disconnect_enabled=true, presence_grace_seconds=5 WHERE tenant_id=? AND target_id=?",
				tenant, target);
		String workerState = temporary.resolve("long-grace-worker").toString();
		startFreetour("key-1", SECRET, workerState);
		try(DevTools dev = openWaitingBrowser("long-grace-chrome"))
		{
			UUID first = enterFreetour(dev);
			JsonNode replacement = issueServiceKey();
			UUID next = registerWaitingVisitor("long-grace-next");
			try(ConfigurableApplicationContext automatic = startAutomaticWorker())
			{
				navigate(dev, "about:blank");
				await(() -> connectionCount(first) == 0);
				var disconnectedAt = jdbc.queryForObject(
						"SELECT presence_seen_at FROM queue_entry WHERE tenant_id=? AND target_id=? AND id=?",
						java.sql.Timestamp.class, tenant, target, first);
				stop(freetour);
				freetour = null;
				await(() -> "EXPIRED".equals(
						jdbc.queryForObject("SELECT status FROM queue_entry WHERE tenant_id=? AND target_id=? AND id=?",
											String.class, tenant, target, first)));
				assertThat(
						jdbc.queryForObject("SELECT clock_timestamp() >= CAST(? AS timestamptz) + interval '5 seconds'",
											Boolean.class, disconnectedAt)).isTrue();
				await(() -> "RESERVED".equals(
						jdbc.queryForObject("SELECT status FROM queue_entry WHERE tenant_id=? AND target_id=? AND id=?",
											String.class, tenant, target, next)));
				startFreetour(replacement.path("keyId").asText(), replacement.path("serviceSecret").asText(),
							  workerState);
				revokeOriginalServiceKey();
				navigate(dev, "http://127.0.0.1:" + targetPort + "/planner.html");
				await(() ->
					  {
						  try
						  {
							  return dev.evaluate("document.body.innerText").contains("Access denied");
						  }
						  catch(IllegalStateException ignored)
						  {
							  return false;
						  }
					  });
				assertThat(dev.evaluate(
						"String(performance.getEntriesByType('navigation')[0]?.responseStatus)")).isEqualTo("403");
				assertThat(
						jdbc.queryForObject("SELECT status FROM queue_entry WHERE tenant_id=? AND target_id=? AND id=?",
											String.class, tenant, target, first)).isEqualTo("EXPIRED");
				assertThat(
						jdbc.queryForObject("SELECT status FROM queue_entry WHERE tenant_id=? AND target_id=? AND id=?",
											String.class, tenant, target, next)).isEqualTo("RESERVED");
			}
		}
	}

	/**
	 * 로컬 관리자가 브라우저에서 대상을 생성·수정하는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void localAdminCreatesAndEditsTargetInBrowser() throws Exception
	{
		int debugPort = freePort();
		String chrome = System.getenv().getOrDefault("TRAFFICGATE_CHROME_BIN",
													 "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome");
		browser = new ProcessBuilder(chrome, "--headless=new", "--no-first-run", "--no-default-browser-check",
									 "--remote-debugging-address=127.0.0.1", "--remote-debugging-port=" + debugPort,
									 "--user-data-dir=" + temporary.resolve("admin-chrome"),
									 "http://127.0.0.1:" + GATE_PORT + "/admin/index.html").redirectOutput(
				ProcessBuilder.Redirect.DISCARD).redirectError(ProcessBuilder.Redirect.DISCARD).start();
		try(DevTools dev = new DevTools(waitForPage(debugPort, "/admin/")))
		{
			await(() -> dev.evaluate("Boolean(document.querySelector('#login-form'))").equals("true"));
			dev.evaluate("document.querySelector('#admin-token').value='" + ADMIN_TOKEN
								 + "'; document.querySelector('#login-form').requestSubmit(); 'ok'");
			await(() -> dev.evaluate("document.querySelectorAll('#targets article').length").equals("1"));
			await(() -> dev.evaluate("document.querySelector('#recovery-policy-status').textContent.includes('미적용')")
					.equals("true"));
			assertThat(dev.evaluate("document.querySelector('#recovery-policy-gate').textContent")).contains("꺼짐",
																											 "전체 Gate");
			assertThat(dev.evaluate("document.querySelector('#recovery-policy-activate').disabled")).isEqualTo("true");
			assertThat(jdbc.queryForObject(
					"SELECT recovery_requires_recheck FROM target_guard WHERE tenant_id=? AND target_id=?",
					Boolean.class, tenant, target)).isTrue();
			await(() -> dev.evaluate(
							"document.querySelector('#targets article')?.textContent.includes('직접 복구 제한: 적용됨')")
					.equals("true"));
			assertThat(dev.evaluate("document.querySelector('#health-monitor-status').textContent")).contains("단일 테넌트");
			var snapshot = new QueueHealthMonitor.MonitorSnapshot(UUID.randomUUID(), Instant.now(), true, true,
																  Instant.now(), 128, 128, 4, 128, 168, 40, 35, 2, 1, 2,
																  0, 0, 0, 0, 3, 1250, 250, true);
			doReturn(new QueueHealthMonitor.AdminView(true, snapshot)).when(healthMonitor).forCurrentAdmin();
			dev.evaluate("document.querySelector('#refresh').click(); 'ok'");
			await(() -> dev.evaluate("document.querySelector('#health-monitor-status').textContent")
					.contains("현재 포화 0.3초"));
			assertThat(dev.evaluate("document.querySelector('#health-monitor-status').textContent")).contains(
					"작업 128/128개", "누적 포화 3회, 1.3초");
			dev.evaluate(
					"document.querySelector('#targets input[name=capacity]').value='7'; document.querySelector('#targets input[name=waitingLimitEnabled]').click(); document.querySelector('#targets input[name=maxWaiting]').value='25'; document.querySelector('#targets input[name=useSeconds]').value='1200'; document.querySelector('#targets input[name=presenceDisconnectEnabled]').click(); document.querySelector('#targets input[name=presenceGraceSeconds]').value='45'; document.querySelector('#targets form').requestSubmit(); 'ok'");
			await(() -> jdbc.queryForObject("SELECT capacity FROM target_guard WHERE tenant_id = ? AND target_id = ?",
											Integer.class, tenant, target) == 7);
			assertThat(jdbc.queryForObject("SELECT use_seconds FROM target_guard WHERE tenant_id = ? AND target_id = ?",
										   Integer.class, tenant, target)).isEqualTo(1200);
			assertThat(jdbc.queryForObject("SELECT max_waiting FROM target_guard WHERE tenant_id = ? AND target_id = ?",
										   Integer.class, tenant, target)).isEqualTo(25);
			assertThat(jdbc.queryForObject(
					"SELECT waiting_limit_enabled FROM target_guard WHERE tenant_id = ? AND target_id = ?",
					Boolean.class, tenant, target)).isTrue();
			assertThat(jdbc.queryForObject(
					"SELECT presence_disconnect_enabled FROM target_guard WHERE tenant_id = ? AND target_id = ?",
					Boolean.class, tenant, target)).isTrue();
			assertThat(jdbc.queryForObject(
					"SELECT presence_grace_seconds FROM target_guard WHERE tenant_id = ? AND target_id = ?",
					Integer.class, tenant, target)).isEqualTo(45);
			assertThat(jdbc.queryForObject(
					"SELECT count(*) FROM admin_config_audit WHERE tenant_id = ? AND target_id = ? AND action = 'UPDATE'",
					Integer.class, tenant, target)).isEqualTo(1);
			dev.evaluate(
					"[...document.querySelectorAll('#targets button')].find(b => b.textContent === '활성 서비스 키 보기').click(); 'ok'");
			await(() -> dev.evaluate("document.querySelector('#targets')?.textContent.includes('키 ID: key-1')")
					.equals("true"));
			dev.evaluate(
					"window.confirm = () => true; [...document.querySelectorAll('#targets button')].find(b => b.textContent === '이 키 폐기').click(); 'ok'");
			await(() -> Boolean.FALSE.equals(jdbc.queryForObject(
					"SELECT active FROM target_service_key WHERE tenant_id=? AND target_id=? AND key_id='key-1'",
					Boolean.class, tenant, target)));
			await(() -> dev.evaluate("document.querySelector('#status').textContent.includes('폐기했습니다')")
					.equals("true"));
			jdbc.update(
					"INSERT INTO admin_config_audit (id,tenant_id,target_id,action,config_version,capacity,use_seconds,service_id,key_id) VALUES (?,?,?,'KEY_ISSUE',1,1,1800,?,?)",
					UUID.randomUUID(), tenant, target, "<img src=x onerror=alert(1)>", "legacy-key");
			dev.evaluate(
					"[...document.querySelectorAll('#targets button')].find(b => b.textContent === '키 변경 이력 보기').click(); 'ok'");
			await(() -> dev.evaluate("document.querySelector('#targets ol')?.textContent.includes('키 폐기')")
					.equals("true"));
			assertThat(dev.evaluate("document.querySelector('#targets ol').textContent")).contains("서비스 ID: freetour",
																								   "키 ID: key-1")
					.doesNotContain(SECRET);
			assertThat(dev.evaluate("document.querySelector('#targets ol img') === null")).isEqualTo("true");
			browserCreatedTarget = "created-" + UUID.randomUUID();
			dev.evaluate("document.querySelector('#create-form [name=targetId]').value='" + browserCreatedTarget + "'; "
								 + "document.querySelector('#create-form [name=landingUrl]').value='http://127.0.0.1:8787/trafficgate/landing'; "
								 + "document.querySelector('#create-form').requestSubmit(); 'ok'");
			await(() -> jdbc.queryForObject("SELECT count(*) FROM target_guard WHERE tenant_id = ? AND target_id = ?",
											Integer.class, tenant, browserCreatedTarget) == 1);
			await(() -> dev.evaluate("document.querySelector('#secret-output').textContent.includes('서비스 키:')")
					.equals("true"));
			assertThat(jdbc.queryForObject("SELECT capacity FROM target_guard WHERE tenant_id = ? AND target_id = ?",
										   Integer.class, tenant, browserCreatedTarget)).isEqualTo(10);
			assertThat(jdbc.queryForObject("SELECT max_waiting FROM target_guard WHERE tenant_id = ? AND target_id = ?",
										   Integer.class, tenant, browserCreatedTarget)).isEqualTo(100);
			assertThat(jdbc.queryForObject(
					"SELECT waiting_limit_enabled FROM target_guard WHERE tenant_id = ? AND target_id = ?",
					Boolean.class, tenant, browserCreatedTarget)).isFalse();
			assertThat(jdbc.queryForObject("SELECT use_seconds FROM target_guard WHERE tenant_id = ? AND target_id = ?",
										   Integer.class, tenant, browserCreatedTarget)).isEqualTo(1800);
		}
	}

	/**
	 * 관리자가 Gate 보고 상태를 확인하고 로그아웃 뒤 늦은 응답을 버리는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void administratorSeesReportedGateStatesAndLogoutDiscardsLateResponse() throws Exception
	{
		UUID recent = UUID.randomUUID(), stale = UUID.randomUUID(), unknown = UUID.randomUUID();
		jdbc.update(
				"INSERT INTO gate_instance_report (tenant_id,instance_id,application_version,recovery_protocol,preserve_enabled,worker_configured) VALUES (?,?,'<img src=x>','blocked-recheck-v1',true,true),(?,?,'test','blocked-recheck-v1',false,false)",
				tenant, recent, tenant, stale);
		jdbc.update(
				"UPDATE gate_instance_report SET last_seen_at=clock_timestamp()-interval '2 minutes' WHERE tenant_id=? AND instance_id=?",
				tenant, stale);
		jdbc.update("UPDATE gate_instance_report SET waiting_leases_enabled=true WHERE tenant_id=? AND instance_id=?",
					tenant, recent);
		jdbc.update("UPDATE gate_instance_report SET waiting_leases_enabled=false WHERE tenant_id=? AND instance_id=?",
					tenant, stale);
		jdbc.update(
				"INSERT INTO gate_instance_report (tenant_id,instance_id,application_version,recovery_protocol,preserve_enabled,worker_configured) VALUES (?,?,'old','blocked-recheck-v1',false,false)",
				tenant, unknown);
		try
		{
			int debugPort = freePort();
			String chrome = System.getenv().getOrDefault("TRAFFICGATE_CHROME_BIN",
														 "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome");
			browser = new ProcessBuilder(chrome, "--headless=new", "--no-first-run", "--no-default-browser-check",
										 "--remote-debugging-address=127.0.0.1", "--remote-debugging-port=" + debugPort,
										 "--user-data-dir=" + temporary.resolve("instances-chrome"),
										 "http://127.0.0.1:" + GATE_PORT + "/admin/index.html").redirectOutput(
					ProcessBuilder.Redirect.DISCARD).redirectError(ProcessBuilder.Redirect.DISCARD).start();
			try(DevTools dev = new DevTools(waitForPage(debugPort, "/admin/")))
			{
				await(() -> dev.evaluate("Boolean(document.querySelector('#login-form'))").equals("true"));
				dev.evaluate("document.querySelector('#admin-token').value='" + ADMIN_TOKEN
									 + "'; document.querySelector('#login-form').requestSubmit(); 'ok'");
				await(() -> dev.evaluate("document.querySelectorAll('#gate-instances .gate-instance').length")
						.equals("3"));
				assertThat(dev.evaluate("document.querySelector('#gate-instances').textContent")).contains("30초 이내 보고됨",
																										   "최근 보고 확인 불가",
																										   "대기 연결 리스 켜짐",
																										   "대기 연결 리스 꺼짐",
																										   "대기 연결 리스 알 수 없음",
																										   "작업 성공을 의미하지 않음");
				assertThat(dev.evaluate("document.querySelector('#gate-instances img') === null")).isEqualTo("true");
				dev.evaluate(
						"window.originalGateFetch=window.fetch; window.fetch=async (...args)=>{const r=await window.originalGateFetch(...args); if(!String(args[0]).endsWith('/gate-instances')) return r; const body=await r.json(); for(const item of body.data.instances) delete item.waitingLeasesEnabled; return new Response(JSON.stringify(body),{status:r.status,headers:r.headers})}; document.querySelector('#gate-instances-refresh').click(); 'ok'");
				await(() -> dev.evaluate(
								"document.querySelectorAll('#gate-instances .gate-instance').length===3 && [...document.querySelectorAll('#gate-instances .gate-instance')].every(x=>x.textContent.includes('대기 연결 리스 알 수 없음'))")
						.equals("true"));
				dev.evaluate("window.fetch=window.originalGateFetch; 'ok'");
				await(() -> dev.evaluate(
								"!document.querySelector('#gate-config-reload').disabled && document.querySelector('#gate-config-status').textContent !== '예상 목록을 확인하는 중입니다.'")
						.equals("true"));
				dev.evaluate(
						"window.instanceFetch=window.fetch; window.fetch=(...args)=>window.instanceFetch(...args).then(r=>String(args[0]).endsWith('/gate-instances')?new Promise(resolve=>{window.releaseInstances=()=>resolve(r)}):String(args[0]).endsWith('/gate-inventory')?new Promise(resolve=>{window.releaseInventory=()=>resolve(r)}):String(args[0]).endsWith('/gate-inventory/config')?new Promise(resolve=>{window.releaseGateConfig=()=>resolve(r)}):String(args[0]).endsWith('/gate-inventory/config/audit')?new Promise(resolve=>{window.releaseGateAudit=()=>resolve(r)}):r); document.querySelector('#gate-instances-refresh').click(); document.querySelector('#gate-config-reload').click(); document.querySelector('#gate-config-audit-button').click(); 'ok'");
				await(() -> dev.evaluate(
								"typeof window.releaseInstances === 'function' && typeof window.releaseInventory === 'function' && typeof window.releaseGateConfig === 'function' && typeof window.releaseGateAudit === 'function'")
						.equals("true"));
				dev.evaluate(
						"document.querySelector('#logout').click(); window.releaseInstances(); window.releaseInventory(); window.releaseGateConfig(); window.releaseGateAudit(); 'ok'");
				Thread.sleep(200);
				assertThat(dev.evaluate("document.querySelector('#gate-instances').textContent")).isEmpty();
				assertThat(dev.evaluate("document.querySelector('#gate-instances-status').textContent")).isEmpty();
				assertThat(dev.evaluate("document.querySelector('#gate-inventory').textContent")).isEmpty();
				assertThat(dev.evaluate("document.querySelector('#gate-inventory-status').textContent")).isEmpty();
				assertThat(dev.evaluate("document.querySelector('#gate-config-status').textContent")).isEmpty();
				assertThat(dev.evaluate("document.querySelector('#gate-config-audit').textContent")).isEmpty();
			}
		}
		finally
		{
			jdbc.update("DELETE FROM gate_instance_report WHERE tenant_id=? AND instance_id IN (?,?,?)", tenant, recent,
						stale, unknown);
		}
	}

	/**
	 * 관리자가 테넌트 복구 정책을 활성화하고 감사 결과를 확인하는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void administratorActivatesTenantRecoveryPolicyAndSeesAuditedResult() throws Exception
	{
		int port = freePort(), debugPort = freePort();
		String policyTenant = "browser-policy-" + UUID.randomUUID();
		try(ConfigurableApplicationContext app = new SpringApplicationBuilder(TrafficGateApplication.class).web(
				WebApplicationType.SERVLET).run("--server.port=" + port,
												"--trafficgate.public.origin=http://127.0.0.1:" + port,
												"--trafficgate.admin.enabled=true",
												"--trafficgate.admin.tenant=" + policyTenant,
												"--trafficgate.admin.token-hash=" + digest(ADMIN_TOKEN),
												"--trafficgate.worker.preserve-on-redis-unavailable=true",
												"--trafficgate.worker.auto-promote=false",
												"--trafficgate.worker.tenants=",
												"--trafficgate.instance-report.expected-slots=gate-a,gate-b",
												"--trafficgate.public.route-key-id=test-key",
												"--trafficgate.public.route-signing-key=AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=",
												"--trafficgate.public.visitor-hmac-key=AQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQE=",
												"--trafficgate.security.code-encryption-key=AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=",
												"--trafficgate.security.presence-signing-key=AQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQE="))
		{
			jdbc.update(
					"INSERT INTO gate_instance_report (tenant_id,instance_id,application_version,recovery_protocol,preserve_enabled,worker_configured,deployment_slot,last_seen_at) VALUES (?,?, 'test','blocked-recheck-v1',true,true,'gate-a',clock_timestamp()), (?,?, 'test','blocked-recheck-v1',false,false,'gate-a',clock_timestamp()), (?,?, 'test','blocked-recheck-v1',true,true,'gate-b',clock_timestamp()-interval '2 minutes'), (?,?, 'test','blocked-recheck-v1',true,true,NULL,clock_timestamp())",
					policyTenant, UUID.randomUUID(), policyTenant, UUID.randomUUID(), policyTenant, UUID.randomUUID(),
					policyTenant, UUID.randomUUID());
			String chrome = System.getenv().getOrDefault("TRAFFICGATE_CHROME_BIN",
														 "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome");
			browser = new ProcessBuilder(chrome, "--headless=new", "--no-first-run", "--no-default-browser-check",
										 "--remote-debugging-address=127.0.0.1", "--remote-debugging-port=" + debugPort,
										 "--user-data-dir=" + temporary.resolve("policy-chrome"),
										 "http://127.0.0.1:" + port + "/admin/index.html").redirectOutput(
					ProcessBuilder.Redirect.DISCARD).redirectError(ProcessBuilder.Redirect.DISCARD).start();
			try(DevTools dev = new DevTools(waitForPage(debugPort, "/admin/", port)))
			{
				TenantContext.set(policyTenant);
				await(() -> dev.evaluate("Boolean(document.querySelector('#login-form'))").equals("true"));
				dev.evaluate("document.querySelector('#admin-token').value='" + ADMIN_TOKEN
									 + "'; document.querySelector('#login-form').requestSubmit(); 'ok'");
				await(() -> dev.evaluate("document.querySelectorAll('#gate-inventory li').length").equals("2"));
				assertThat(dev.evaluate("document.querySelector('#gate-inventory').textContent")).contains("gate-a",
																										   "중복 보고 2개",
																										   "대기 리스 꺼짐 0개",
																										   "설정 알 수 없음 2개",
																										   "gate-b",
																										   "최근 보고 없음");
				assertThat(dev.evaluate("document.querySelector('#gate-inventory-status').textContent")).contains(
						"예상 밖 또는 식별자 없는 최근 보고 1개");
				dev.evaluate(
						"window.originalGateFetch=window.fetch; window.fetch=async (...args)=>{const r=await window.originalGateFetch(...args); if(!String(args[0]).endsWith('/gate-inventory')) return r; const body=await r.json(); for(const item of body.data.slots){delete item.recentWaitingLeasesDisabled; delete item.recentWaitingLeasesUnknown} return new Response(JSON.stringify(body),{status:r.status,headers:r.headers})}; document.querySelector('#gate-instances-refresh').click(); 'ok'");
				await(() -> dev.evaluate(
								"document.querySelector('#gate-inventory').textContent.includes('대기 리스 집계 확인 불가')")
						.equals("true"));
				dev.evaluate("window.fetch=window.originalGateFetch; 'ok'");
				await(() -> dev.evaluate("document.querySelector('#gate-config-status').textContent.includes('환경 설정')")
						.equals("true"));
				assertThat(dev.evaluate("document.querySelector('#gate-config-save').disabled")).isEqualTo("false");
				dev.evaluate(
						"document.querySelector('#gate-config-slots').value='gate-a\\ngate-c'; document.querySelector('#gate-config-slots').dispatchEvent(new Event('input')); 'ok'");
				assertThat(inventoryConfigs.save(policyTenant, 0, List.of("external"), UUID.randomUUID())).isTrue();
				dev.evaluate("document.querySelector('#gate-config-form').requestSubmit(); 'ok'");
				await(() -> dev.evaluate(
								"document.querySelector('#gate-config-status').textContent.includes('다른 설정이 저장')")
						.equals("true"));
				assertThat(dev.evaluate("document.querySelector('#gate-config-slots').value")).isEqualTo(
						"gate-a\ngate-c");
				assertThat(dev.evaluate("document.querySelector('#gate-config-save').disabled")).isEqualTo("true");
				dev.evaluate("document.querySelector('#gate-config-reload').click(); 'ok'");
				await(() -> dev.evaluate("document.querySelector('#gate-config-status').textContent.includes('입력을 유지')")
						.equals("true"));
				assertThat(dev.evaluate("document.querySelector('#gate-config-slots').value")).isEqualTo(
						"gate-a\ngate-c");
				dev.evaluate("document.querySelector('#gate-config-form').requestSubmit(); 'ok'");
				await(() -> jdbc.queryForObject("SELECT version FROM gate_inventory_config WHERE tenant_id=?",
												Long.class, policyTenant) == 2);
				dev.evaluate("document.querySelector('#gate-config-audit-button').click(); 'ok'");
				await(() -> dev.evaluate("document.querySelectorAll('#gate-config-audit li').length").equals("2"));
				assertThat(dev.evaluate("document.querySelector('#gate-config-audit').textContent")).contains("버전 2",
																											  "gate-c");
				dev.evaluate(
						"window.configFetch=window.fetch; window.fetch=(...args)=>window.configFetch(...args).then(r=>String(args[0]).endsWith('/gate-inventory/config') && args[1]?.method==='PUT'?new Promise(resolve=>{window.releaseConfig=()=>resolve(r)}):r); document.querySelector('#gate-config-slots').value='gate-a\\ngate-d'; document.querySelector('#gate-config-slots').dispatchEvent(new Event('input')); document.querySelector('#gate-config-form').requestSubmit(); 'ok'");
				await(() -> dev.evaluate("typeof window.releaseConfig === 'function'").equals("true"));
				dev.evaluate(
						"document.querySelector('#gate-config-slots').value='gate-a\\ngate-e'; document.querySelector('#gate-config-slots').dispatchEvent(new Event('input')); window.releaseConfig(); 'ok'");
				await(() -> dev.evaluate(
								"document.querySelector('#gate-config-status').textContent.includes('저장 중 추가한 입력')")
						.equals("true"));
				assertThat(dev.evaluate("document.querySelector('#gate-config-slots').value")).isEqualTo(
						"gate-a\ngate-e");
				dev.evaluate(
						"window.fetch=window.configFetch; document.querySelector('#gate-config-form').requestSubmit(); 'ok'");
				await(() -> dev.evaluate("document.querySelector('#gate-config-status').textContent.includes('버전 4')")
						.equals("true"));
				dev.evaluate(
						"window.fetch=(...args)=>window.configFetch(...args).then(r=>{if(String(args[0]).endsWith('/gate-inventory/config') && args[1]?.method==='PUT') throw new Error('response lost'); return r}); document.querySelector('#gate-config-slots').value='gate-a\\ngate-f'; document.querySelector('#gate-config-slots').dispatchEvent(new Event('input')); document.querySelector('#gate-config-form').requestSubmit(); 'ok'");
				await(() -> dev.evaluate(
								"document.querySelector('#gate-config-status').textContent.includes('저장 결과를 확인하지 못했습니다')")
						.equals("true"));
				assertThat(
						jdbc.queryForObject("SELECT version FROM gate_inventory_config WHERE tenant_id=?", Long.class,
											policyTenant)).isEqualTo(5L);
				assertThat(dev.evaluate("document.querySelector('#gate-config-save').disabled")).isEqualTo("true");
				dev.evaluate(
						"window.fetch=window.configFetch; document.querySelector('#gate-config-reload').click(); 'ok'");
				await(() -> dev.evaluate("document.querySelector('#gate-config-status').textContent.includes('버전 5')")
						.equals("true"));
				assertThat(dev.evaluate("document.querySelector('#gate-config-slots').value")).isEqualTo(
						"gate-a\ngate-f");
				dev.evaluate("document.querySelector('#gate-config-audit-button').click(); 'ok'");
				await(() -> dev.evaluate("Boolean(document.querySelector('[data-gate-config-restore=\"2\"]'))")
						.equals("true"));
				dev.evaluate(
						"document.querySelector('#gate-config-slots').value='unsaved'; document.querySelector('#gate-config-slots').dispatchEvent(new Event('input')); 'ok'");
				assertThat(
						dev.evaluate("document.querySelector('[data-gate-config-restore=\"2\"]').disabled")).isEqualTo(
						"true");
				dev.evaluate("document.querySelector('#gate-config-reset').click(); 'ok'");
				assertThat(dev.evaluate("document.querySelector('#gate-config-slots').value")).isEqualTo(
						"gate-a\ngate-f");
				for(int version = 5; version < 27; version++)
				{
					assertThat(inventoryConfigs.save(policyTenant, version,
													 version == 5 ? List.of() : List.of("history-" + version),
													 UUID.randomUUID())).isTrue();
				}
				dev.evaluate(
						"document.querySelector('#gate-config-reload').click(); document.querySelector('#gate-config-audit-button').click(); 'ok'");
				await(() -> dev.evaluate("document.querySelector('#gate-config-status').textContent.includes('버전 27')")
						.equals("true"));
				await(() -> dev.evaluate(
								"document.querySelectorAll('#gate-config-audit li').length === 20 && !document.querySelector('#gate-audit-older').disabled")
						.equals("true"));
				dev.evaluate("document.querySelector('#gate-audit-older').click(); 'ok'");
				await(() -> dev.evaluate("Boolean(document.querySelector('[data-gate-config-restore=\"2\"]'))")
						.equals("true"));
				assertThat(dev.evaluate("document.querySelector('#gate-audit-newer').disabled")).isEqualTo("false");
				dev.evaluate("document.querySelector('#gate-audit-newer').click(); 'ok'");
				await(() -> dev.evaluate("Boolean(document.querySelector('[data-gate-config-restore=\"27\"]'))")
						.equals("true"));
				dev.evaluate("document.querySelector('#gate-audit-older').click(); 'ok'");
				await(() -> dev.evaluate("Boolean(document.querySelector('[data-gate-config-restore=\"2\"]'))")
						.equals("true"));
				dev.evaluate("document.querySelector('[data-gate-config-restore=\"6\"]').click(); 'ok'");
				assertThat(dev.evaluate("document.querySelector('#gate-config-slots').value")).isEmpty();
				assertThat(inventoryConfigs.find(policyTenant).orElseThrow().version()).isEqualTo(27);
				dev.evaluate("document.querySelector('#gate-config-reset').click(); 'ok'");
				dev.evaluate("document.querySelector('[data-gate-config-restore=\"2\"]').click(); 'ok'");
				assertThat(dev.evaluate("document.querySelector('#gate-config-slots').value")).isEqualTo(
						"gate-a\ngate-c");
				assertThat(inventoryConfigs.find(policyTenant).orElseThrow().version()).isEqualTo(27);
				assertThat(
						inventoryConfigs.save(policyTenant, 27, List.of("external-again"), UUID.randomUUID())).isTrue();
				dev.evaluate("document.querySelector('#gate-config-form').requestSubmit(); 'ok'");
				await(() -> dev.evaluate(
								"document.querySelector('#gate-config-status').textContent.includes('다른 설정이 저장')")
						.equals("true"));
				assertThat(dev.evaluate("document.querySelector('#gate-config-slots').value")).isEqualTo(
						"gate-a\ngate-c");
				dev.evaluate("document.querySelector('#gate-config-reload').click(); 'ok'");
				await(() -> dev.evaluate("document.querySelector('#gate-config-status').textContent.includes('버전 28')")
						.equals("true"));
				dev.evaluate("document.querySelector('#gate-config-form').requestSubmit(); 'ok'");
				await(() -> dev.evaluate("document.querySelector('#gate-config-status').textContent.includes('버전 29')")
						.equals("true"));
				assertThat(inventoryConfigs.find(policyTenant).orElseThrow().slots()).containsExactly("gate-a",
																									  "gate-c");
				assertThat(inventoryConfigs.audit(policyTenant).get(0).version()).isEqualTo(29);
				assertThat(inventoryConfigs.audit(policyTenant).get(0).slots()).containsExactly("gate-a", "gate-c");
				await(() -> dev.evaluate(
								"document.querySelector('#recovery-policy-status').textContent.includes('미적용')")
						.equals("true"));
				assertThat(dev.evaluate("document.querySelector('#recovery-policy-gate').textContent")).contains(
						"현재 Gate", "전체 Gate");
				assertThat(dev.evaluate("document.querySelector('#recovery-policy-activate').disabled")).isEqualTo(
						"true");
				String recoveringTarget = UUID.randomUUID().toString();
				jdbc.update("INSERT INTO target_guard (tenant_id,target_id,capacity,state) VALUES (?,?,1,'RECOVERING')",
							policyTenant, recoveringTarget);
				dev.evaluate("document.querySelector('#recovery-policy-ack').click(); 'ok'");
				assertThat(dev.evaluate("document.querySelector('#recovery-policy-activate').disabled")).isEqualTo(
						"false");
				dev.evaluate("document.querySelector('#recovery-policy-activate').click(); 'ok'");
				await(() -> dev.evaluate(
								"document.querySelector('#recovery-policy-status').textContent.includes('적용이 거부되었습니다')")
						.equals("true"));
				assertThat(jdbc.queryForObject("SELECT count(*) FROM tenant_recovery_policy WHERE tenant_id=?",
											   Integer.class, policyTenant)).isZero();
				jdbc.update("DELETE FROM target_guard WHERE tenant_id=? AND target_id=?", policyTenant,
							recoveringTarget);
				dev.evaluate("document.querySelector('#recovery-policy-refresh').click(); 'ok'");
				await(() -> dev.evaluate(
								"document.querySelector('#recovery-policy-status').textContent.includes('미적용')")
						.equals("true"));
				dev.evaluate(
						"document.querySelector('#recovery-policy-ack').click(); document.querySelector('#recovery-policy-activate').click(); 'ok'");
				await(() -> dev.evaluate(
								"document.querySelector('#recovery-policy-status').textContent.includes('적용됨')")
						.equals("true"));
				assertThat(dev.evaluate("document.querySelector('#recovery-policy-audit').textContent")).contains("관리자",
																												  "이벤트 ID");
				assertThat(jdbc.queryForObject("SELECT count(*) FROM tenant_recovery_policy_audit WHERE tenant_id=?",
											   Integer.class, policyTenant)).isEqualTo(1);
				assertThat(dev.evaluate("document.querySelector('#recovery-policy-activate').disabled")).isEqualTo(
						"true");
				jdbc.update("DELETE FROM tenant_recovery_policy_audit WHERE tenant_id=?", policyTenant);
				dev.evaluate("document.querySelector('#recovery-policy-refresh').click(); 'ok'");
				await(() -> dev.evaluate(
								"document.querySelector('#recovery-policy-audit').textContent.includes('찾지 못했습니다')")
						.equals("true"));
				jdbc.update("DELETE FROM tenant_recovery_policy WHERE tenant_id=?", policyTenant);
				dev.evaluate("document.querySelector('#recovery-policy-refresh').click(); 'ok'");
				await(() -> dev.evaluate(
								"document.querySelector('#recovery-policy-status').textContent.includes('미적용')")
						.equals("true"));
				dev.evaluate(
						"window.policyFetch=window.fetch; window.fetch=(...args)=>window.policyFetch(...args).then(r=>{if(String(args[0]).endsWith('/recovery-policy') && args[1]?.method==='POST') throw new Error('response lost'); return r}); document.querySelector('#recovery-policy-ack').click(); document.querySelector('#recovery-policy-activate').click(); 'ok'");
				await(() -> dev.evaluate(
								"document.querySelector('#recovery-policy-status').textContent.includes('결과를 확인하지 못했습니다')")
						.equals("true"));
				assertThat(jdbc.queryForObject("SELECT count(*) FROM tenant_recovery_policy WHERE tenant_id=?",
											   Integer.class, policyTenant)).isEqualTo(1);
				assertThat(dev.evaluate("document.querySelector('#recovery-policy-activate').disabled")).isEqualTo(
						"true");
				dev.evaluate(
						"window.fetch=window.policyFetch; document.querySelector('#recovery-policy-refresh').click(); 'ok'");
				await(() -> dev.evaluate(
								"document.querySelector('#recovery-policy-audit').textContent.includes('이벤트 ID')")
						.equals("true"));
				dev.evaluate(
						"window.policyFetch=window.fetch; window.fetch=(...args)=>window.policyFetch(...args).then(r=>String(args[0]).endsWith('/recovery-policy')?new Promise(resolve=>{window.releasePolicy=()=>resolve(r)}):r); document.querySelector('#recovery-policy-refresh').click(); 'ok'");
				await(() -> dev.evaluate("typeof window.releasePolicy === 'function'").equals("true"));
				dev.evaluate("document.querySelector('#logout').click(); 'ok'");
				dev.evaluate("window.releasePolicy(); 'ok'");
				Thread.sleep(200);
				assertThat(dev.evaluate("document.querySelector('#recovery-policy-audit').textContent")).isEmpty();
				assertThat(dev.evaluate("document.querySelector('#recovery-policy-status').textContent")).isEmpty();
			}
		}
		finally
		{
			TenantContext.clear();
			stop(browser);
			browser = null;
			jdbc.update("DELETE FROM tenant_recovery_policy_audit WHERE tenant_id=?", policyTenant);
			jdbc.update("DELETE FROM tenant_recovery_policy WHERE tenant_id=?", policyTenant);
			jdbc.update("DELETE FROM gate_inventory_config_audit WHERE tenant_id=?", policyTenant);
			jdbc.update("DELETE FROM gate_inventory_config WHERE tenant_id=?", policyTenant);
			jdbc.update("DELETE FROM gate_instance_report WHERE tenant_id=?", policyTenant);
			jdbc.update("DELETE FROM target_guard WHERE tenant_id=?", policyTenant);
			redis.delete("trafficgate:admin-rate:{" + digest(policyTenant) + "}:client:" + digest("127.0.0.1"));
		}
	}

	/**
	 * 관리자가 1,000개가 넘는 경로를 이동하면서 수정 초안을 보존하는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void administratorCanNavigateBeyondAThousandRoutesAndPreserveDrafts() throws Exception
	{
		String prefix = "zpage-" + UUID.randomUUID() + "-";
		try
		{
			jdbc.update(
					"INSERT INTO target_guard (tenant_id,target_id,capacity) SELECT ?, ? || lpad(n::text,4,'0'), 1 FROM generate_series(1,1001) AS n",
					tenant, prefix);
			jdbc.update(
					"INSERT INTO public_gate_route (tenant_id,target_id,route_id,landing_url) SELECT tenant_id,target_id,gen_random_uuid(),'http://127.0.0.1:8787/trafficgate/landing' FROM target_guard WHERE tenant_id=? AND target_id LIKE ?",
					tenant, prefix + "%");
			int debugPort = freePort();
			String chrome = System.getenv().getOrDefault("TRAFFICGATE_CHROME_BIN",
														 "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome");
			browser = new ProcessBuilder(chrome, "--headless=new", "--no-first-run", "--no-default-browser-check",
										 "--remote-debugging-address=127.0.0.1", "--remote-debugging-port=" + debugPort,
										 "--user-data-dir=" + temporary.resolve("target-scope-chrome"),
										 "http://127.0.0.1:" + GATE_PORT + "/admin/index.html").redirectOutput(
					ProcessBuilder.Redirect.DISCARD).redirectError(ProcessBuilder.Redirect.DISCARD).start();
			try(DevTools dev = new DevTools(waitForPage(debugPort, "/admin/")))
			{
				await(() -> dev.evaluate("Boolean(document.querySelector('#login-form'))").equals("true"));
				dev.evaluate("document.querySelector('#admin-token').value='" + ADMIN_TOKEN
									 + "'; document.querySelector('#login-form').requestSubmit(); 'ok'");
				await(() -> dev.evaluate("document.querySelector('#target-scope')?.textContent.includes('1페이지')")
						.equals("true"));
				assertThat(dev.evaluate("document.querySelectorAll('#targets article').length")).isEqualTo("20");
				dev.evaluate(
						"document.querySelector('#targets input[name=capacity]').value='7'; document.querySelector('#targets input[name=capacity]').dispatchEvent(new Event('input',{bubbles:true})); document.querySelector('#targets input[name=serviceId]').value='draft-service'; document.querySelector('#targets input[name=serviceId]').dispatchEvent(new Event('input',{bubbles:true})); document.querySelector('#target-next').click(); 'ok'");
				await(() -> dev.evaluate("document.querySelector('#target-scope').textContent.includes('2페이지')")
						.equals("true"));
				jdbc.update(
						"UPDATE target_guard SET capacity=2,config_version=config_version+1 WHERE tenant_id=? AND target_id=?",
						tenant, target);
				await(() -> dev.evaluate("!document.querySelector('#target-previous').disabled").equals("true"));
				dev.evaluate("document.querySelector('#target-previous').click(); 'ok'");
				await(() -> dev.evaluate("document.querySelector('#target-scope').textContent.includes('1페이지')")
						.equals("true"));
				assertThat(dev.evaluate("document.querySelector('#targets input[name=capacity]').value")).isEqualTo(
						"7");
				assertThat(dev.evaluate("document.querySelector('#targets input[name=serviceId]').value")).isEqualTo(
						"draft-service");
				assertThat(
						dev.evaluate("document.querySelector('#targets .target-draft-notice').textContent")).contains(
						"다른 설정 변경");
				dev.evaluate("document.querySelector('#targets form').requestSubmit(); 'ok'");
				await(() -> dev.evaluate("document.querySelector('#status').textContent.includes('설정이 변경되었거나')")
						.equals("true"));
				assertThat(jdbc.queryForObject("SELECT capacity FROM target_guard WHERE tenant_id=? AND target_id=?",
											   Integer.class, tenant, target)).isEqualTo(2);
				dev.evaluate(
						"[...document.querySelectorAll('#targets form button')].find(b=>b.textContent==='작성 내용 버리고 최신 설정 보기').click(); 'ok'");
				await(() -> dev.evaluate("document.querySelector('#targets input[name=capacity]').value === '2'")
						.equals("true"));
				for(int page = 2; page <= 51; page++)
				{
					int expected = page;
					await(() -> dev.evaluate("!document.querySelector('#target-next').disabled").equals("true"));
					dev.evaluate("document.querySelector('#target-next').click(); 'ok'");
					await(() -> dev.evaluate(
									"document.querySelector('#target-scope').textContent.includes('" + expected + "페이지')")
							.equals("true"));
				}
				assertThat(dev.evaluate("document.querySelector('#targets').textContent")).contains(prefix + "1001");
				dev.evaluate(
						"const card=[...document.querySelectorAll('#targets article')].find(x=>x.querySelector('h3').textContent==='"
								+ prefix
								+ "1001'); card.querySelector('input[name=capacity]').value='3'; card.querySelector('input[name=capacity]').dispatchEvent(new Event('input',{bubbles:true})); card.querySelector('form').requestSubmit(); 'ok'");
				await(() -> jdbc.queryForObject("SELECT capacity FROM target_guard WHERE tenant_id=? AND target_id=?",
												Integer.class, tenant, prefix + "1001") == 3);
				// 앞선 51쪽 연속 조회가 소비한 이 테스트 테넌트의 요청 제한을 초기화한다.
				redis.delete("trafficgate:admin-rate:{" + digest(tenant) + "}:client:" + digest("127.0.0.1"));
				dev.evaluate(
						"window.clockFetch=window.fetch; window.clockUrl=''; window.clockHttpStatus=0; window.fetch=(url,options)=>{if(String(url).includes('/clock-status')) { window.clockUrl=String(url); return window.clockFetch(url,options).then(response=>{window.clockHttpStatus=response.status; return response;}); } return window.clockFetch(url,options);}; document.querySelector('#clock-auto-refresh').click(); 'ok'");
				try
				{
					await(() -> dev.evaluate(
									"document.querySelector('#clock-auto-status').textContent.includes('마지막 조회 성공')")
							.equals("true"));
				}
				catch(AssertionError failure)
				{
					throw new AssertionError(
							"clock status: " + dev.evaluate("document.querySelector('#clock-auto-status').textContent")
									+ "; HTTP status: " + dev.evaluate("window.clockHttpStatus") + "; hidden: "
									+ dev.evaluate("document.hidden"), failure);
				}
				assertThat(dev.evaluate(
						"new URL(window.clockUrl,location.href).searchParams.getAll('targetId').includes('" + prefix
								+ "1001')")).isEqualTo("true");
				await(() -> dev.evaluate("!document.querySelector('#target-first').disabled").equals("true"));
				dev.evaluate("document.querySelector('#target-first').click(); 'ok'");
				await(() -> dev.evaluate("document.querySelector('#target-scope').textContent.includes('1페이지')")
						.equals("true"));
				await(() -> dev.evaluate("!document.querySelector('#target-next').disabled").equals("true"));
				dev.evaluate(
						"window.pageFetch=window.fetch; window.fetch=(url,options)=>String(url).includes('/target-pages') ? new Promise(resolve=>{window.resolvePage=()=>resolve(new Response(JSON.stringify({success:true,data:{targets:[],nextCursor:null}}),{status:200,headers:{'Content-Type':'application/json'}}));}) : window.pageFetch(url,options); document.querySelector('#target-next').click(); 'ok'");
				await(() -> dev.evaluate("typeof window.resolvePage === 'function'").equals("true"));
				dev.evaluate("document.querySelector('#logout').click(); window.resolvePage(); 'ok'");
				Thread.sleep(300);
				assertThat(dev.evaluate("document.querySelector('#workspace').hidden")).isEqualTo("true");
				assertThat(dev.evaluate("document.querySelector('#targets').children.length")).isEqualTo("0");
				assertThat(dev.evaluate("document.querySelector('#status').textContent")).isEqualTo("연결을 해제했습니다.");
			}
		}
		finally
		{
			jdbc.update("DELETE FROM admin_config_audit WHERE tenant_id=? AND target_id LIKE ?", tenant, prefix + "%");
			jdbc.update("DELETE FROM public_gate_route WHERE tenant_id=? AND target_id LIKE ?", tenant, prefix + "%");
			jdbc.update("DELETE FROM target_guard WHERE tenant_id=? AND target_id LIKE ?", tenant, prefix + "%");
		}
	}

	/**
	 * 관리자가 기준 시점 이전에 등록된 입장만 추적할 수 있는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void administratorCanTrackOnlyAdmissionsRegisteredBeforeBaseline() throws Exception
	{
		long epoch = jdbc.queryForObject("SELECT epoch FROM target_guard WHERE tenant_id=? AND target_id=?", Long.class,
										 tenant, target);
		jdbc.update("UPDATE target_guard SET next_queue_sequence=1 WHERE tenant_id=? AND target_id=?", tenant, target);
		jdbc.update(
				"INSERT INTO queue_entry (id,tenant_id,target_id,visitor_id,status,queue_sequence,epoch,active_until) VALUES "
						+ "(?,?,?,'baseline-old','ACTIVE',1,?,clock_timestamp()+interval '10 minutes')",
				UUID.randomUUID(), tenant, target, epoch);
		int debugPort = freePort();
		String chrome = System.getenv().getOrDefault("TRAFFICGATE_CHROME_BIN",
													 "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome");
		browser = new ProcessBuilder(chrome, "--headless=new", "--no-first-run", "--no-default-browser-check",
									 "--remote-debugging-address=127.0.0.1", "--remote-debugging-port=" + debugPort,
									 "--user-data-dir=" + temporary.resolve("baseline-admin-chrome"),
									 "http://127.0.0.1:" + GATE_PORT + "/admin/index.html").redirectOutput(
				ProcessBuilder.Redirect.DISCARD).redirectError(ProcessBuilder.Redirect.DISCARD).start();
		try(DevTools dev = new DevTools(waitForPage(debugPort, "/admin/")))
		{
			await(() -> dev.evaluate("Boolean(document.querySelector('#login-form'))").equals("true"));
			dev.evaluate("document.querySelector('#admin-token').value='" + ADMIN_TOKEN
								 + "'; document.querySelector('#login-form').requestSubmit(); 'ok'");
			await(() -> dev.evaluate("document.querySelectorAll('#targets article').length").equals("1"));
			dev.evaluate(
					"[...document.querySelectorAll('#targets button')].find(button=>button.textContent==='입장 확인 기준 설정').click(); 'ok'");
			await(() -> dev.evaluate(
							"document.querySelectorAll('#targets section [aria-live]')[1]?.textContent.includes('기준 설정:')")
					.equals("true"));
			jdbc.update("UPDATE target_guard SET next_queue_sequence=2 WHERE tenant_id=? AND target_id=?", tenant,
						target);
			jdbc.update(
					"INSERT INTO queue_entry (id,tenant_id,target_id,visitor_id,status,queue_sequence,epoch,active_until) VALUES "
							+ "(?,?,?,'baseline-new','ACTIVE',2,?,clock_timestamp()+interval '1 day')",
					UUID.randomUUID(), tenant, target, epoch);
			dev.evaluate(
					"[...document.querySelectorAll('#targets button')].find(button=>button.textContent==='기준까지 등록된 입장 확인').click(); 'ok'");
			await(() -> dev.evaluate(
							"document.querySelectorAll('#targets section [aria-live]')[1]?.textContent.includes('ACTIVE 1명')")
					.equals("true"));
			jdbc.update(
					"UPDATE queue_entry SET status='RELEASED' WHERE tenant_id=? AND target_id=? AND visitor_id='baseline-old'",
					tenant, target);
			dev.evaluate(
					"[...document.querySelectorAll('#targets button')].find(button=>button.textContent==='기준까지 등록된 입장 확인').click(); 'ok'");
			await(() -> dev.evaluate(
							"document.querySelectorAll('#targets section [aria-live]')[1]?.textContent.includes('ACTIVE 입장이 없습니다')")
					.equals("true"));
			jdbc.update("UPDATE target_guard SET epoch=epoch+1,next_queue_sequence=0 WHERE tenant_id=? AND target_id=?",
						tenant, target);
			dev.evaluate(
					"[...document.querySelectorAll('#targets button')].find(button=>button.textContent==='기준까지 등록된 입장 확인').click(); 'ok'");
			await(() -> dev.evaluate(
							"document.querySelectorAll('#targets section [aria-live]')[1]?.textContent.includes('기준이 유효하지 않거나')")
					.equals("true"));
			assertThat(dev.evaluate(
					"[...document.querySelectorAll('#targets button')].find(button=>button.textContent==='기준까지 등록된 입장 확인').disabled")).isEqualTo(
					"true");
		}
	}

	/**
	 * 관리자가 입장 세션 기한을 조회할 수 있는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void administratorCanInspectSessionDeadlines() throws Exception
	{
		long epoch = jdbc.queryForObject("SELECT epoch FROM target_guard WHERE tenant_id=? AND target_id=?", Long.class,
										 tenant, target);
		jdbc.update(
				"INSERT INTO queue_entry (id,tenant_id,target_id,visitor_id,status,queue_sequence,epoch,active_until) VALUES "
						+ "(?,?,?,'deadline-one','ACTIVE',1,?,clock_timestamp()+interval '10 minutes'),(?,?,?,'deadline-missing','ACTIVE',2,?,NULL)",
				UUID.randomUUID(), tenant, target, epoch, UUID.randomUUID(), tenant, target, epoch);
		int debugPort = freePort();
		String chrome = System.getenv().getOrDefault("TRAFFICGATE_CHROME_BIN",
													 "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome");
		browser = new ProcessBuilder(chrome, "--headless=new", "--no-first-run", "--no-default-browser-check",
									 "--remote-debugging-address=127.0.0.1", "--remote-debugging-port=" + debugPort,
									 "--user-data-dir=" + temporary.resolve("deadline-admin-chrome"),
									 "http://127.0.0.1:" + GATE_PORT + "/admin/index.html").redirectOutput(
				ProcessBuilder.Redirect.DISCARD).redirectError(ProcessBuilder.Redirect.DISCARD).start();
		try(DevTools dev = new DevTools(waitForPage(debugPort, "/admin/")))
		{
			await(() -> dev.evaluate("Boolean(document.querySelector('#login-form'))").equals("true"));
			dev.evaluate("document.querySelector('#admin-token').value='" + ADMIN_TOKEN
								 + "'; document.querySelector('#login-form').requestSubmit(); 'ok'");
			await(() -> dev.evaluate("document.querySelectorAll('#targets article').length").equals("1"));
			dev.evaluate(
					"[...document.querySelectorAll('#targets button')].find(button=>button.textContent==='입장 종료 시각 확인').click(); 'ok'");
			try
			{
				await(() -> dev.evaluate(
								"document.querySelector('#targets section [aria-live]')?.textContent.includes('ACTIVE 2명')")
						.equals("true"));
			}
			catch(AssertionError error)
			{
				throw new AssertionError("deadline result: " + dev.evaluate(
						"document.querySelector('#targets section [aria-live]')?.textContent"), error);
			}
			String message = dev.evaluate("document.querySelector('#targets section [aria-live]').textContent");
			assertThat(message).contains("가장 늦은 종료", "종료 시각 누락 1명", "토큰별 입장은 구분하지 않으며");
			jdbc.update("UPDATE queue_entry SET status='RELEASED' WHERE tenant_id=? AND target_id=?", tenant, target);
			dev.evaluate(
					"[...document.querySelectorAll('#targets button')].find(button=>button.textContent==='입장 종료 시각 확인').click(); 'ok'");
			await(() -> dev.evaluate(
							"document.querySelector('#targets section [aria-live]')?.textContent.includes('ACTIVE 입장이 없습니다')")
					.equals("true"));
		}
	}

	/**
	 * 관리자가 만료 경로를 갱신하면서 수정 초안을 보존하는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void administratorCanRenewAnExpiredRouteAndKeepDrafts() throws Exception
	{
		jdbc.update(
				"UPDATE public_gate_route SET expires_at=clock_timestamp()-interval '1 day' WHERE tenant_id=? AND target_id=? AND route_id=?",
				tenant, target, route);
		int debugPort = freePort();
		String chrome = System.getenv().getOrDefault("TRAFFICGATE_CHROME_BIN",
													 "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome");
		browser = new ProcessBuilder(chrome, "--headless=new", "--no-first-run", "--no-default-browser-check",
									 "--remote-debugging-address=127.0.0.1", "--remote-debugging-port=" + debugPort,
									 "--user-data-dir=" + temporary.resolve("route-renewal"),
									 "http://127.0.0.1:" + GATE_PORT + "/admin/index.html").redirectOutput(
				ProcessBuilder.Redirect.DISCARD).redirectError(ProcessBuilder.Redirect.DISCARD).start();
		try(DevTools dev = new DevTools(waitForPage(debugPort, "/admin/")))
		{
			await(() -> dev.evaluate("Boolean(document.querySelector('#login-form'))").equals("true"));
			dev.evaluate("window.renewalEntry=''; window.renewalFixtureError=''; (async()=>{ const base='/api/v1/gates/"
								 + routeToken + "'; "
								 + "const visitor=await (await fetch(base+'/visitor',{credentials:'same-origin'})).json(); "
								 + "const response=await fetch(base+'/entries',{method:'POST',credentials:'same-origin',headers:{'X-XSRF-TOKEN':visitor.data.csrfToken}}); "
								 + "const value=await response.json(); if(!response.ok || !value.success) throw new Error('registration failed'); window.renewalEntry=value.data.entryId; "
								 + "})().catch(()=>{window.renewalFixtureError='failed';}); 'ok'");
			await(() -> !dev.evaluate("window.renewalEntry").isEmpty() || !dev.evaluate("window.renewalFixtureError")
					.isEmpty());
			assertThat(dev.evaluate("window.renewalFixtureError")).isEmpty();
			worker.runTenantOnce(tenant);
			dev.evaluate("document.querySelector('#admin-token').value='" + ADMIN_TOKEN
								 + "'; document.querySelector('#login-form').requestSubmit(); 'ok'");
			await(() -> dev.evaluate("document.querySelectorAll('#targets article').length").equals("1"));
			assertThat(dev.evaluate(
					"Boolean([...document.querySelectorAll('#targets button')].find(button=>button.textContent==='대기 주소 재발급'))")).isEqualTo(
					"true");
			assertThat(dev.evaluate("document.querySelector('#targets').textContent")).contains("만료");
			dev.evaluate(
					"document.querySelector('#targets input[name=capacity]').value='7'; document.querySelector('#targets input[name=capacity]').dispatchEvent(new Event('input',{bubbles:true})); [...document.querySelectorAll('#targets button')].find(button=>button.textContent==='대기 주소 재발급').click(); 'ok'");
			await(() -> dev.evaluate("document.querySelector('#status').textContent.includes('대상 서버')").equals("true"));
			assertThat(dev.evaluate("document.querySelector('#targets input[name=capacity]').value")).isEqualTo("7");
			assertThat(dev.evaluate(
					"Boolean(document.querySelector('#targets a[href*=\"/waiting/index.html\"]'))")).isEqualTo("true");
			URI waiting = URI.create(
					dev.evaluate("document.querySelector('#targets a[href*=\"/waiting/index.html\"]').href"));
			String newToken = java.net.URLDecoder.decode(waiting.getRawQuery().substring("route=".length()),
														 StandardCharsets.UTF_8);
			var response = http.send(HttpRequest.newBuilder(
							URI.create("http://127.0.0.1:" + GATE_PORT + "/api/v1/gates/" + newToken + "/visitor")).GET()
											 .build(), HttpResponse.BodyHandlers.discarding());
			assertThat(response.statusCode()).isEqualTo(200);
			dev.evaluate(
					"window.renewalStatus='pending'; (async()=>{const next=new URL(document.querySelector('#targets a[href*=\"/waiting/index.html\"]').href).searchParams.get('route'); "
							+ "const oldStatus=await (await fetch('/api/v1/gates/" + routeToken
							+ "/entries/me',{credentials:'same-origin'})).json(); "
							+ "const newStatus=await (await fetch('/api/v1/gates/'+next+'/entries/me',{credentials:'same-origin'})).json(); "
							+ "window.renewalStatus=oldStatus.success && newStatus.success && oldStatus.data.entryId===window.renewalEntry && newStatus.data.entryId===window.renewalEntry && newStatus.data.position===1 ? 'ok' : 'wrong'; "
							+ "})().catch(()=>{window.renewalStatus='error';}); 'ok'");
			await(() -> !dev.evaluate("window.renewalStatus").equals("pending"));
			assertThat(dev.evaluate("window.renewalStatus")).isEqualTo("ok");
			assertThat(jdbc.queryForObject("SELECT count(*) FROM queue_entry WHERE tenant_id=? AND target_id=?",
										   Integer.class, tenant, target)).isEqualTo(1);
			assertThat(jdbc.queryForObject(
					"SELECT expires_at>clock_timestamp()+interval '364 days' FROM public_gate_route WHERE tenant_id=? AND target_id=? AND route_id=?",
					Boolean.class, tenant, target, route)).isTrue();
			assertThat(jdbc.queryForObject(
					"SELECT count(*) FROM admin_config_audit WHERE tenant_id=? AND target_id=? AND action='ROUTE_RENEW' AND route_id=?",
					Integer.class, tenant, target, route)).isEqualTo(1);
		}
	}

	/**
	 * 관리자가 대기열 인원을 확인하고 새로고침하는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void administratorCanSeeQueueCountsAndRefreshThem() throws Exception
	{
		for(int i = 0; i < 3; i++)
		{
			jdbc.update(
					"INSERT INTO queue_entry (id,tenant_id,target_id,visitor_id,status,queue_sequence,epoch) SELECT ?,tenant_id,target_id,?,?,?,epoch FROM target_guard WHERE tenant_id=? AND target_id=?",
					UUID.randomUUID(), "status-" + i, List.of("WAITING", "RESERVED", "ACTIVE").get(i), i + 1, tenant,
					target);
		}
		int debugPort = freePort();
		String chrome = System.getenv().getOrDefault("TRAFFICGATE_CHROME_BIN",
													 "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome");
		browser = new ProcessBuilder(chrome, "--headless=new", "--no-first-run", "--no-default-browser-check",
									 "--remote-debugging-address=127.0.0.1", "--remote-debugging-port=" + debugPort,
									 "--user-data-dir=" + temporary.resolve("queue-status"),
									 "http://127.0.0.1:" + GATE_PORT + "/admin/index.html").redirectOutput(
				ProcessBuilder.Redirect.DISCARD).redirectError(ProcessBuilder.Redirect.DISCARD).start();
		try(DevTools dev = new DevTools(waitForPage(debugPort, "/admin/")))
		{
			await(() -> dev.evaluate("Boolean(document.querySelector('#login-form'))").equals("true"));
			dev.evaluate("document.querySelector('#admin-token').value='" + ADMIN_TOKEN
								 + "'; document.querySelector('#login-form').requestSubmit(); 'ok'");
			await(() -> dev.evaluate("document.querySelector('.queue-status')?.textContent.includes('대기 1명') === true")
					.equals("true"));
			assertThat(dev.evaluate("document.querySelector('.queue-status').textContent")).contains("예약 1명", "입장 1명",
																									 "조회 시점");
			jdbc.update(
					"UPDATE queue_entry SET status='RELEASED' WHERE tenant_id=? AND target_id=? AND status='ACTIVE'",
					tenant, target);
			dev.evaluate("document.querySelector('#refresh').click(); 'ok'");
			await(() -> dev.evaluate("document.querySelector('.queue-status')?.textContent.includes('입장 0명') === true")
					.equals("true"));
			dev.evaluate(
					"window.queueFetch=window.fetch; window.fetch=(url,options)=>String(url).includes('/queue-status') ? Promise.resolve(new Response('',{status:503})) : window.queueFetch(url,options); document.querySelector('#refresh').click(); 'ok'");
			await(() -> dev.evaluate(
							"document.querySelector('.queue-status')?.textContent.includes('불러오지 못했습니다') === true")
					.equals("true"));
			dev.evaluate(
					"window.failPage=false; window.fetch=(url,options)=>{if(String(url).includes('/queue-status')) return new Promise((resolve,reject)=>options.signal.addEventListener('abort',()=>reject(new DOMException('Aborted','AbortError')))); if(window.failPage && String(url).includes('/target-pages')) return Promise.resolve(new Response('',{status:503})); return window.queueFetch(url,options);}; document.querySelector('#refresh').click(); 'ok'");
			await(() -> dev.evaluate("document.querySelector('.queue-status')?.textContent.includes('불러오는 중') === true")
					.equals("true"));
			dev.evaluate("window.failPage=true; document.querySelector('#refresh').click(); 'ok'");
			await(() -> dev.evaluate("document.querySelector('#status').textContent.includes('(503)')").equals("true"));
			assertThat(dev.evaluate("document.querySelector('.queue-status').textContent")).contains("중단되었습니다");
		}
	}

	/**
	 * 관리자가 수정 초안을 잃지 않고 대상 접두사를 검색하는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void administratorCanSearchTargetPrefixesWithoutLosingDrafts() throws Exception
	{
		String marker = UUID.randomUUID().toString();
		String prefix = "find_" + marker + "_";
		String lookalike = "findX" + marker + "_0001";
		try
		{
			jdbc.update(
					"INSERT INTO target_guard (tenant_id,target_id,capacity) SELECT ?, ? || lpad(n::text,4,'0'), 1 FROM generate_series(1,25) AS n",
					tenant, prefix);
			jdbc.update(
					"INSERT INTO public_gate_route (tenant_id,target_id,route_id) SELECT tenant_id,target_id,gen_random_uuid() FROM target_guard WHERE tenant_id=? AND target_id LIKE ?",
					tenant, "find%" + marker + "%");
			jdbc.update("INSERT INTO target_guard (tenant_id,target_id,capacity) VALUES (?,?,1)", tenant, lookalike);
			jdbc.update("INSERT INTO public_gate_route (tenant_id,target_id,route_id) VALUES (?,?,?)", tenant,
						lookalike, UUID.randomUUID());
			int debugPort = freePort();
			String chrome = System.getenv().getOrDefault("TRAFFICGATE_CHROME_BIN",
														 "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome");
			browser = new ProcessBuilder(chrome, "--headless=new", "--no-first-run", "--no-default-browser-check",
										 "--remote-debugging-address=127.0.0.1", "--remote-debugging-port=" + debugPort,
										 "--user-data-dir=" + temporary.resolve("target-search-chrome"),
										 "http://127.0.0.1:" + GATE_PORT + "/admin/index.html").redirectOutput(
					ProcessBuilder.Redirect.DISCARD).redirectError(ProcessBuilder.Redirect.DISCARD).start();
			try(DevTools dev = new DevTools(waitForPage(debugPort, "/admin/")))
			{
				await(() -> dev.evaluate("Boolean(document.querySelector('#login-form'))").equals("true"));
				dev.evaluate("document.querySelector('#admin-token').value='" + ADMIN_TOKEN
									 + "'; document.querySelector('#login-form').requestSubmit(); 'ok'");
				await(() -> dev.evaluate("document.querySelector('#target-scope')?.textContent.includes('1페이지')")
						.equals("true"));
				dev.evaluate("document.querySelector('#target-prefix').value='" + prefix
									 + "'; document.querySelector('#target-search-form').requestSubmit(); 'ok'");
				await(() -> dev.evaluate(
								"document.querySelector('#target-scope').textContent.includes('검색: " + prefix + "')")
						.equals("true"));
				assertThat(dev.evaluate("document.querySelectorAll('#targets article').length")).isEqualTo("20");
				assertThat(dev.evaluate("document.querySelector('#targets').textContent")).doesNotContain(lookalike);
				await(() -> dev.evaluate("!document.querySelector('#target-next').disabled").equals("true"));
				dev.evaluate(
						"document.querySelector('#targets input[name=capacity]').value='7'; document.querySelector('#targets input[name=capacity]').dispatchEvent(new Event('input',{bubbles:true})); document.querySelector('#target-next').click(); 'ok'");
				await(() -> dev.evaluate("document.querySelector('#target-scope').textContent.includes('2페이지')")
						.equals("true"));
				assertThat(dev.evaluate("document.querySelectorAll('#targets article').length")).isEqualTo("5");
				dev.evaluate(
						"window.clockFetch=window.fetch; window.clockUrls=[]; window.fetch=(url,options)=>{if(String(url).includes('/clock-status')) window.clockUrls.push(String(url)); return window.clockFetch(url,options);}; document.querySelector('#clock-auto-refresh').click(); 'ok'");
				await(() -> dev.evaluate(
								"document.querySelector('#clock-auto-status').textContent.includes('마지막 조회 성공')")
						.equals("true"));
				assertThat(dev.evaluate(
						"(()=>{const ids=new URL(window.clockUrls.at(-1),location.href).searchParams.getAll('targetId'); return ids.length===5 && ids.every(id=>id.startsWith('"
								+ prefix + "'));})()")).isEqualTo("true");
				await(() -> dev.evaluate("!document.querySelector('#target-previous').disabled").equals("true"));
				dev.evaluate("document.querySelector('#target-previous').click(); 'ok'");
				await(() -> dev.evaluate("document.querySelector('#target-scope').textContent.includes('1페이지')")
						.equals("true"));
				assertThat(dev.evaluate("document.querySelector('#targets input[name=capacity]').value")).isEqualTo(
						"7");
				await(() -> dev.evaluate("!document.querySelector('#target-search-submit').disabled").equals("true"));
				dev.evaluate(
						"document.querySelector('#target-prefix').value='%'; document.querySelector('#target-search-form').requestSubmit(); 'ok'");
				assertThat(dev.evaluate("document.querySelector('#status').textContent")).contains("접두어 형식");
				assertThat(dev.evaluate("document.querySelector('#target-scope').textContent")).contains(
						"검색: " + prefix);
				dev.evaluate("window.clockUrls=[]; document.querySelector('#target-prefix').value='" + prefix
									 + "0025'; document.querySelector('#target-search-form').requestSubmit(); 'ok'");
				await(() -> dev.evaluate(
								"document.querySelector('#target-scope').textContent.includes('검색: " + prefix + "0025')")
						.equals("true"));
				assertThat(dev.evaluate("document.querySelectorAll('#targets article').length")).isEqualTo("1");
				await(() -> dev.evaluate(
						"window.clockUrls.some(url=>{const ids=new URL(url,location.href).searchParams.getAll('targetId'); return ids.length===1 && ids[0]==='"
								+ prefix + "0025';})").equals("true"));
				await(() -> dev.evaluate("!document.querySelector('#target-search-submit').disabled").equals("true"));
				dev.evaluate("document.querySelector('#target-prefix').value='no-match-" + marker
									 + "'; document.querySelector('#target-search-form').requestSubmit(); 'ok'");
				await(() -> dev.evaluate(
								"document.querySelector('#targets').textContent.includes('검색 조건에 맞는 활성 경로가 없습니다')")
						.equals("true"));
				assertThat(dev.evaluate("document.querySelector('#target-next').disabled")).isEqualTo("true");
				await(() -> dev.evaluate("!document.querySelector('#target-search-clear').disabled").equals("true"));
				dev.evaluate("document.querySelector('#target-search-clear').click(); 'ok'");
				await(() -> dev.evaluate(
								"document.querySelector('#target-scope').textContent.includes('검색:') === false")
						.equals("true"));
				assertThat(dev.evaluate("document.querySelector('#target-prefix').value")).isEmpty();
				await(() -> dev.evaluate("!document.querySelector('#target-search-submit').disabled").equals("true"));
				dev.evaluate("document.querySelector('#target-prefix').value='" + prefix
									 + "'; document.querySelector('#target-search-form').requestSubmit(); 'ok'");
				await(() -> dev.evaluate(
								"document.querySelector('#target-scope').textContent.includes('검색: " + prefix + "')")
						.equals("true"));
				assertThat(dev.evaluate("document.querySelector('#targets input[name=capacity]').value")).isEqualTo(
						"7");
			}
		}
		finally
		{
			jdbc.update("DELETE FROM public_gate_route WHERE tenant_id=? AND target_id LIKE ?", tenant,
						"find%" + marker + "%");
			jdbc.update("DELETE FROM target_guard WHERE tenant_id=? AND target_id LIKE ?", tenant,
						"find%" + marker + "%");
		}
	}

	/**
	 * 저장 중 변경한 내용이 충돌하는 초안으로 유지되는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void editsMadeDuringAnInFlightSaveRemainAsAConflictingDraft() throws Exception
	{
		int debugPort = freePort();
		String chrome = System.getenv().getOrDefault("TRAFFICGATE_CHROME_BIN",
													 "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome");
		browser = new ProcessBuilder(chrome, "--headless=new", "--no-first-run", "--no-default-browser-check",
									 "--remote-debugging-address=127.0.0.1", "--remote-debugging-port=" + debugPort,
									 "--user-data-dir=" + temporary.resolve("target-pending-save"),
									 "http://127.0.0.1:" + GATE_PORT + "/admin/index.html").redirectOutput(
				ProcessBuilder.Redirect.DISCARD).redirectError(ProcessBuilder.Redirect.DISCARD).start();
		try(DevTools dev = new DevTools(waitForPage(debugPort, "/admin/")))
		{
			await(() -> dev.evaluate("Boolean(document.querySelector('#login-form'))").equals("true"));
			dev.evaluate("document.querySelector('#admin-token').value='" + ADMIN_TOKEN
								 + "'; document.querySelector('#login-form').requestSubmit(); 'ok'");
			await(() -> dev.evaluate("document.querySelectorAll('#targets article').length").equals("1"));
			dev.evaluate(
					"window.originalFetch=window.fetch; window.fetch=async (url,options)=>{const response=await window.originalFetch(url,options); if(options?.method==='PUT' && String(url).includes('/api/v1/admin/targets/')) return await new Promise(resolve=>{window.resolveSave=()=>resolve(response);}); return response;}; var capacity=document.querySelector('#targets input[name=capacity]'); capacity.value='7'; capacity.dispatchEvent(new Event('input',{bubbles:true})); document.querySelector('#targets form').requestSubmit(); 'ok'");
			await(() -> dev.evaluate("typeof window.resolveSave === 'function'").equals("true"));
			assertThat(jdbc.queryForObject("SELECT capacity FROM target_guard WHERE tenant_id=? AND target_id=?",
										   Integer.class, tenant, target)).isEqualTo(7);
			dev.evaluate(
					"var capacity=document.querySelector('#targets input[name=capacity]'); capacity.value='8'; capacity.dispatchEvent(new Event('input',{bubbles:true})); window.resolveSave(); 'ok'");
			await(() -> dev.evaluate(
							"document.querySelector('#targets .target-draft-notice')?.textContent.includes('다른 설정 변경')")
					.equals("true"));
			assertThat(dev.evaluate("document.querySelector('#targets input[name=capacity]').value")).isEqualTo("8");
			assertThat(jdbc.queryForObject("SELECT capacity FROM target_guard WHERE tenant_id=? AND target_id=?",
										   Integer.class, tenant, target)).isEqualTo(7);
		}
	}

	/**
	 * 자동 시각 점검이 최대 길이 식별자 20개를 처리하는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void automaticClockChecksHandleTwentyMaximumLengthIdentifiers() throws Exception
	{
		String prefix = "~".repeat(124);
		try
		{
			jdbc.update(
					"INSERT INTO target_guard (tenant_id,target_id,capacity) SELECT ?, ? || lpad(n::text,4,'0'), 1 FROM generate_series(1,19) AS n",
					tenant, prefix);
			jdbc.update(
					"INSERT INTO public_gate_route (tenant_id,target_id,route_id) SELECT tenant_id,target_id,gen_random_uuid() FROM target_guard WHERE tenant_id=? AND target_id LIKE ?",
					tenant, prefix + "%");
			int debugPort = freePort();
			String chrome = System.getenv().getOrDefault("TRAFFICGATE_CHROME_BIN",
														 "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome");
			browser = new ProcessBuilder(chrome, "--headless=new", "--no-first-run", "--no-default-browser-check",
										 "--remote-debugging-address=127.0.0.1", "--remote-debugging-port=" + debugPort,
										 "--user-data-dir=" + temporary.resolve("clock-long-identifiers"),
										 "http://127.0.0.1:" + GATE_PORT + "/admin/index.html").redirectOutput(
					ProcessBuilder.Redirect.DISCARD).redirectError(ProcessBuilder.Redirect.DISCARD).start();
			try(DevTools dev = new DevTools(waitForPage(debugPort, "/admin/")))
			{
				await(() -> dev.evaluate("Boolean(document.querySelector('#login-form'))").equals("true"));
				dev.evaluate("document.querySelector('#admin-token').value='" + ADMIN_TOKEN
									 + "'; document.querySelector('#login-form').requestSubmit(); 'ok'");
				await(() -> dev.evaluate("document.querySelectorAll('#targets article').length").equals("20"));
				dev.evaluate(
						"window.clockFetch=window.fetch; window.clockUrl=''; window.fetch=(url,options)=>{if(String(url).includes('/clock-status')) window.clockUrl=String(url); return window.clockFetch(url,options);}; document.querySelector('#clock-auto-refresh').click(); 'ok'");
				await(() -> dev.evaluate(
								"document.querySelector('#clock-auto-status').textContent.includes('마지막 조회 성공')")
						.equals("true"));
				assertThat(Integer.parseInt(dev.evaluate("window.clockUrl.length"))).isLessThan(4000);
				assertThat(dev.evaluate(
						"new URL(window.clockUrl,location.href).searchParams.getAll('targetId').length")).isEqualTo(
						"20");
			}
		}
		finally
		{
			jdbc.update("DELETE FROM public_gate_route WHERE tenant_id=? AND target_id LIKE ?", tenant, prefix + "%");
			jdbc.update("DELETE FROM target_guard WHERE tenant_id=? AND target_id LIKE ?", tenant, prefix + "%");
		}
	}

	/**
	 * 관리자가 오래되거나 역행한 시각 확인 상태를 브라우저에서 확인하는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void administratorSeesStaleAndBackwardClockChecksInBrowser() throws Exception
	{
		jdbc.update(
				"UPDATE target_guard SET clock_checked_at=clock_timestamp()-interval '13 seconds' WHERE tenant_id=? AND target_id=?",
				tenant, target);
		int debugPort = freePort();
		String chrome = System.getenv().getOrDefault("TRAFFICGATE_CHROME_BIN",
													 "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome");
		browser = new ProcessBuilder(chrome, "--headless=new", "--no-first-run", "--no-default-browser-check",
									 "--remote-debugging-address=127.0.0.1", "--remote-debugging-port=" + debugPort,
									 "--user-data-dir=" + temporary.resolve("clock-status-chrome"),
									 "http://127.0.0.1:" + GATE_PORT + "/admin/index.html").redirectOutput(
				ProcessBuilder.Redirect.DISCARD).redirectError(ProcessBuilder.Redirect.DISCARD).start();
		try(DevTools dev = new DevTools(waitForPage(debugPort, "/admin/")))
		{
			await(() -> dev.evaluate("Boolean(document.querySelector('#login-form'))").equals("true"));
			dev.evaluate("document.querySelector('#admin-token').value='" + ADMIN_TOKEN
								 + "'; document.querySelector('#login-form').requestSubmit(); 'ok'");
			await(() -> dev.evaluate("document.querySelector('#targets')?.textContent.includes('시각 점검 지연')")
					.equals("true"));
			assertThat(dev.evaluate("document.querySelector('#targets .clock-check-status').textContent")).contains(
					"조회 시점");

			jdbc.update(
					"UPDATE target_guard SET clock_checked_at=clock_timestamp()+interval '60 seconds' WHERE tenant_id=? AND target_id=?",
					tenant, target);
			dev.evaluate("document.querySelector('#refresh').click(); 'ok'");
			await(() -> dev.evaluate("document.querySelector('#targets')?.textContent.includes('DB 시각이 마지막 확인보다 이전')")
					.equals("true"));

			jdbc.update("UPDATE target_guard SET clock_checked_at=clock_timestamp() WHERE tenant_id=? AND target_id=?",
						tenant, target);
			dev.evaluate("document.querySelector('#refresh').click(); 'ok'");
			await(() -> dev.evaluate(
							"Boolean(document.querySelector('#targets .clock-check-status')) && !document.querySelector('#targets .clock-check-status').textContent.includes('시각 점검 지연') && !document.querySelector('#targets .clock-check-status').textContent.includes('이전입니다')")
					.equals("true"));
			assertThat(
					dev.evaluate("document.querySelector('#targets .clock-check-status').textContent")).doesNotContain(
					"이전입니다");
		}
	}

	/**
	 * 자동 시각 점검이 수정 내용을 보존하고 요청 제한 시 재시도 간격을 늘리는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void automaticClockChecksPreserveEditsAndBackOffWhenRateLimited() throws Exception
	{
		int debugPort = freePort();
		String chrome = System.getenv().getOrDefault("TRAFFICGATE_CHROME_BIN",
													 "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome");
		browser = new ProcessBuilder(chrome, "--headless=new", "--no-first-run", "--no-default-browser-check",
									 "--remote-debugging-address=127.0.0.1", "--remote-debugging-port=" + debugPort,
									 "--user-data-dir=" + temporary.resolve("clock-auto-chrome"),
									 "http://127.0.0.1:" + GATE_PORT + "/admin/index.html").redirectOutput(
				ProcessBuilder.Redirect.DISCARD).redirectError(ProcessBuilder.Redirect.DISCARD).start();
		try(DevTools dev = new DevTools(waitForPage(debugPort, "/admin/")))
		{
			await(() -> dev.evaluate("Boolean(document.querySelector('#login-form'))").equals("true"));
			dev.evaluate("document.querySelector('#admin-token').value='" + ADMIN_TOKEN
								 + "'; document.querySelector('#login-form').requestSubmit(); 'ok'");
			await(() -> dev.evaluate("document.querySelectorAll('#targets article').length").equals("1"));
			assertThat(dev.evaluate("document.querySelector('#clock-auto-refresh').checked")).isEqualTo("false");
			dev.evaluate(
					"window.clockRequests=0; window.limitClock=false; window.originalFetch=window.fetch; window.fetch=(url,options)=>{if(String(url).includes('/clock-status')) {window.clockRequests++; if(window.limitClock) return Promise.resolve(new Response('{}',{status:429}));} return window.originalFetch(url,options);}; document.querySelector('#targets input[name=capacity]').value='7'; document.querySelector('#clock-auto-refresh').click(); 'ok'");
			await(() -> dev.evaluate("document.querySelector('#clock-auto-status').textContent.includes('마지막 조회 성공')")
					.equals("true"));
			dev.evaluate(
					"window.clockTestHidden=true; Object.defineProperty(document,'hidden',{configurable:true,get:()=>window.clockTestHidden}); document.dispatchEvent(new Event('visibilitychange')); 'ok'");
			int beforeHidden = Integer.parseInt(dev.evaluate("window.clockRequests"));
			Thread.sleep(5500);
			assertThat(Integer.parseInt(dev.evaluate("window.clockRequests"))).isEqualTo(beforeHidden);
			assertThat(dev.evaluate("document.querySelector('#clock-auto-status').textContent")).contains("숨겨져");
			dev.evaluate("window.clockTestHidden=false; document.dispatchEvent(new Event('visibilitychange')); 'ok'");
			await(() -> Integer.parseInt(dev.evaluate("window.clockRequests")) > beforeHidden);
			await(() -> dev.evaluate("document.querySelector('#clock-auto-status').textContent.includes('마지막 조회 성공')")
					.equals("true"));
			jdbc.update(
					"UPDATE target_guard SET clock_checked_at=clock_timestamp()-interval '13 seconds' WHERE tenant_id=? AND target_id=?",
					tenant, target);
			await(() -> dev.evaluate(
							"document.querySelector('#targets .clock-check-status')?.textContent.includes('시각 점검 지연')")
					.equals("true"));
			assertThat(dev.evaluate("document.querySelector('#targets input[name=capacity]').value")).isEqualTo("7");

			jdbc.update(
					"UPDATE target_guard SET clock_checked_at=clock_timestamp()-interval '130 seconds' WHERE tenant_id=? AND target_id=?",
					tenant, target);
			worker.runTenantOnce(tenant);
			await(() -> dev.evaluate(
							"document.querySelector('#targets .clock-check-status')?.textContent.includes('시각 차단 상태')")
					.equals("true"));
			assertThat(dev.evaluate("document.querySelector('#targets .clock-check-status').textContent")).contains(
					"목록을 새로고침");
			assertThat(dev.evaluate("document.querySelector('#targets input[name=capacity]').value")).isEqualTo("7");

			dev.evaluate("window.limitClock=true; 'ok'");
			await(() -> dev.evaluate("document.querySelector('#clock-auto-status').textContent.includes('60초 후')")
					.equals("true"));
			int requests = Integer.parseInt(dev.evaluate("window.clockRequests"));
			dev.evaluate(
					"window.clockTestHidden=true; document.dispatchEvent(new Event('visibilitychange')); window.clockTestHidden=false; document.dispatchEvent(new Event('visibilitychange')); 'ok'");
			Thread.sleep(300);
			assertThat(Integer.parseInt(dev.evaluate("window.clockRequests"))).isEqualTo(requests);
			assertThat(dev.evaluate("document.querySelector('#clock-auto-status').textContent")).contains("후 재시도");
			dev.evaluate("document.querySelector('#logout').click(); 'ok'");
			assertThat(dev.evaluate("document.querySelector('#clock-auto-refresh').checked")).isEqualTo("false");
			Thread.sleep(5500);
			assertThat(Integer.parseInt(dev.evaluate("window.clockRequests"))).isEqualTo(requests);
			assertThat(dev.evaluate("document.querySelector('#targets').children.length")).isEqualTo("0");
		}
	}

	/**
	 * 로그아웃 뒤 지연된 시각 응답이 관리 화면을 복원하지 못하는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void delayedClockResponseCannotRestoreUiAfterLogout() throws Exception
	{
		int debugPort = freePort();
		String chrome = System.getenv().getOrDefault("TRAFFICGATE_CHROME_BIN",
													 "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome");
		browser = new ProcessBuilder(chrome, "--headless=new", "--no-first-run", "--no-default-browser-check",
									 "--remote-debugging-address=127.0.0.1", "--remote-debugging-port=" + debugPort,
									 "--user-data-dir=" + temporary.resolve("clock-logout-chrome"),
									 "http://127.0.0.1:" + GATE_PORT + "/admin/index.html").redirectOutput(
				ProcessBuilder.Redirect.DISCARD).redirectError(ProcessBuilder.Redirect.DISCARD).start();
		try(DevTools dev = new DevTools(waitForPage(debugPort, "/admin/")))
		{
			await(() -> dev.evaluate("Boolean(document.querySelector('#login-form'))").equals("true"));
			dev.evaluate("document.querySelector('#admin-token').value='" + ADMIN_TOKEN
								 + "'; document.querySelector('#login-form').requestSubmit(); 'ok'");
			await(() -> dev.evaluate("document.querySelectorAll('#targets article').length").equals("1"));
			dev.evaluate(
					"window.originalFetch=window.fetch; window.fetch=(url,options)=>String(url).includes('/clock-status') ? new Promise(resolve=>{window.resolveClock=()=>resolve(new Response(JSON.stringify({success:true,data:[]}),{status:200,headers:{'Content-Type':'application/json'}}));}) : window.originalFetch(url,options); document.querySelector('#clock-auto-refresh').click(); 'ok'");
			await(() -> dev.evaluate("typeof window.resolveClock === 'function'").equals("true"));
			dev.evaluate("document.querySelector('#logout').click(); window.resolveClock(); 'ok'");
			Thread.sleep(300);
			assertThat(dev.evaluate("document.querySelector('#targets').children.length")).isEqualTo("0");
			assertThat(dev.evaluate("document.querySelector('#clock-auto-status').textContent")).isEqualTo(
					"자동 확인이 꺼져 있습니다.");
			assertThat(dev.evaluate("document.querySelector('#clock-auto-refresh').checked")).isEqualTo("false");
			assertThat(dev.evaluate("document.querySelector('#workspace').hidden")).isEqualTo("true");
		}
	}

	/**
	 * 자동 시각 조회가 한 탭에서 실행되고 탭 전환 후에도 재시도 대기를 보존하는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void automaticClockPollingUsesOneTabAndPreservesBackoffOnHandoff() throws Exception
	{
		int debugPort = freePort();
		String chrome = System.getenv().getOrDefault("TRAFFICGATE_CHROME_BIN",
													 "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome");
		browser = new ProcessBuilder(chrome, "--headless=new", "--no-first-run", "--no-default-browser-check",
									 "--remote-debugging-address=127.0.0.1", "--remote-debugging-port=" + debugPort,
									 "--user-data-dir=" + temporary.resolve("clock-two-tabs-chrome"),
									 "http://127.0.0.1:" + GATE_PORT + "/admin/index.html").redirectOutput(
				ProcessBuilder.Redirect.DISCARD).redirectError(ProcessBuilder.Redirect.DISCARD).start();
		try(DevTools first = new DevTools(waitForPage(debugPort, "/admin/index.html")))
		{
			await(() -> first.evaluate("Boolean(document.querySelector('#login-form'))").equals("true"));
			first.evaluate(
					"window.testHidden=false; Object.defineProperty(document,'hidden',{configurable:true,get:()=>window.testHidden}); document.querySelector('#admin-token').value='"
							+ ADMIN_TOKEN + "'; document.querySelector('#login-form').requestSubmit(); 'ok'");
			await(() -> first.evaluate("document.querySelectorAll('#targets article').length").equals("1"));
			first.evaluate(
					"window.clockRequests=0; window.limitClock=false; window.failureStatus=429; window.originalFetch=window.fetch; window.fetch=(url,options)=>{if(String(url).includes('/clock-status')) {window.clockRequests++; if(window.limitClock) return Promise.resolve(new Response('{}',{status:window.failureStatus}));} return window.originalFetch(url,options);}; document.querySelector('#clock-auto-refresh').click(); 'ok'");
			await(() -> first.evaluate("document.querySelector('#clock-auto-status').textContent.includes('마지막 조회 성공')")
					.equals("true"));
			var parameters = json.createObjectNode();
			parameters.put("url", "http://127.0.0.1:" + GATE_PORT + "/admin/index.html?second=1");
			first.command("Target.createTarget", parameters);
			try(DevTools second = new DevTools(waitForPage(debugPort, "/admin/index.html?second=1")))
			{
				await(() -> second.evaluate("Boolean(document.querySelector('#login-form'))").equals("true"));
				second.evaluate(
						"window.testHidden=false; Object.defineProperty(document,'hidden',{configurable:true,get:()=>window.testHidden}); document.querySelector('#admin-token').value='"
								+ ADMIN_TOKEN + "'; document.querySelector('#login-form').requestSubmit(); 'ok'");
				await(() -> second.evaluate("document.querySelectorAll('#targets article').length").equals("1"));
				second.evaluate(
						"window.clockRequests=0; window.limitClock=false; window.failureStatus=429; window.originalFetch=window.fetch; window.fetch=(url,options)=>{if(String(url).includes('/clock-status')) {window.clockRequests++; if(window.limitClock) return Promise.resolve(new Response('{}',{status:window.failureStatus}));} return window.originalFetch(url,options);}; document.querySelector('#clock-auto-refresh').click(); 'ok'");
				await(() -> (first.evaluate(
						"document.querySelector('#clock-auto-status').textContent.includes('마지막 조회 성공')").equals("true")
						&& second.evaluate("document.querySelector('#clock-auto-status').textContent.includes('다른 탭')")
						.equals("true")) || (second.evaluate(
						"document.querySelector('#clock-auto-status').textContent.includes('마지막 조회 성공')").equals("true")
						&& first.evaluate("document.querySelector('#clock-auto-status').textContent.includes('다른 탭')")
						.equals("true")));
				boolean firstIsLeader = first.evaluate(
						"document.querySelector('#clock-auto-status').textContent.includes('마지막 조회 성공')").equals(
						"true");
				DevTools leader = firstIsLeader ? first : second, follower = firstIsLeader ? second : first;
				assertThat(follower.evaluate("document.querySelector('#clock-auto-status').textContent")).contains(
						"자동 갱신되지 않습니다");
				int followerRequests = Integer.parseInt(follower.evaluate("window.clockRequests"));
				Thread.sleep(5500);
				assertThat(Integer.parseInt(follower.evaluate("window.clockRequests"))).isEqualTo(followerRequests);

				leader.evaluate("window.limitClock=true; 'ok'");
				await(() -> leader.evaluate(
						"document.querySelector('#clock-auto-status').textContent.includes('60초 후')").equals("true"));
				assertThat(leader.evaluate(
						"localStorage.getItem('trafficgate.admin.clock-status.retry-until.v1')")).matches("[0-9]+");
				leader.evaluate("window.testHidden=true; document.dispatchEvent(new Event('visibilitychange')); 'ok'");
				await(() -> follower.evaluate(
						"document.querySelector('#clock-auto-status').textContent.includes('후 재시도')").equals("true"));
				Thread.sleep(500);
				assertThat(Integer.parseInt(follower.evaluate("window.clockRequests"))).isEqualTo(followerRequests);
				follower.evaluate(
						"window.testHidden=true; document.dispatchEvent(new Event('visibilitychange')); window.realDateNow=Date.now; Date.now=()=>window.realDateNow()+61000; window.testHidden=false; document.dispatchEvent(new Event('visibilitychange')); 'ok'");
				await(() -> follower.evaluate(
								"document.querySelector('#clock-auto-status').textContent.includes('마지막 조회 성공')")
						.equals("true"));
				assertThat(Integer.parseInt(follower.evaluate("window.clockRequests"))).isGreaterThan(followerRequests);
				assertThat(leader.evaluate("document.querySelector('#clock-auto-status').textContent")).contains("숨겨져");
				follower.evaluate("window.failureStatus=401; window.limitClock=true; 'ok'");
				await(() -> follower.evaluate(
								"document.querySelector('#clock-auto-status').textContent.includes('인증을 확인할 수 없어')")
						.equals("true"));
				assertThat(follower.evaluate("document.querySelector('#clock-auto-refresh').checked")).isEqualTo(
						"false");
				leader.evaluate("window.testHidden=false; document.dispatchEvent(new Event('visibilitychange')); 'ok'");
				await(() -> leader.evaluate(
						"document.querySelector('#clock-auto-status').textContent.includes('후 재시도')").equals("true"));
				leader.evaluate(
						"localStorage.setItem('trafficgate.admin.clock-status.retry-until.v1',String(Date.now()+86400000)); window.testHidden=true; document.dispatchEvent(new Event('visibilitychange')); window.testHidden=false; document.dispatchEvent(new Event('visibilitychange')); 'ok'");
				await(() -> Long.parseLong(leader.evaluate(
						"Number(localStorage.getItem('trafficgate.admin.clock-status.retry-until.v1'))-Date.now()"))
						<= 60000);
				follower.evaluate(
						"window.limitClock=false; document.querySelector('#clock-auto-refresh').click(); 'ok'");
				await(() -> follower.evaluate(
						"document.querySelector('#clock-auto-status').textContent.includes('다른 탭')").equals("true"));
				try
				{
					leader.command("Page.close", json.createObjectNode());
				}
				catch(Exception ignored)
				{
				}
				await(() -> follower.evaluate(
								"document.querySelector('#clock-auto-status').textContent.includes('마지막 조회 성공')")
						.equals("true"));
			}
		}
	}

	/**
	 * 브라우저 간 조정 기능이 없는 경우 자동 시각 조회 상태를 안내하는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void automaticClockPollingExplainsMissingBrowserCoordination() throws Exception
	{
		int debugPort = freePort();
		String chrome = System.getenv().getOrDefault("TRAFFICGATE_CHROME_BIN",
													 "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome");
		browser = new ProcessBuilder(chrome, "--headless=new", "--no-first-run", "--no-default-browser-check",
									 "--remote-debugging-address=127.0.0.1", "--remote-debugging-port=" + debugPort,
									 "--user-data-dir=" + temporary.resolve("clock-no-lock-chrome"),
									 "http://127.0.0.1:" + GATE_PORT + "/admin/index.html").redirectOutput(
				ProcessBuilder.Redirect.DISCARD).redirectError(ProcessBuilder.Redirect.DISCARD).start();
		try(DevTools dev = new DevTools(waitForPage(debugPort, "/admin/")))
		{
			await(() -> dev.evaluate("Boolean(document.querySelector('#login-form'))").equals("true"));
			dev.evaluate("document.querySelector('#admin-token').value='" + ADMIN_TOKEN
								 + "'; document.querySelector('#login-form').requestSubmit(); 'ok'");
			await(() -> dev.evaluate("document.querySelectorAll('#targets article').length").equals("1"));
			dev.evaluate(
					"Object.defineProperty(navigator,'locks',{configurable:true,value:undefined}); Object.defineProperty(window,'localStorage',{configurable:true,get:()=>{throw new Error('unavailable');}}); document.querySelector('#clock-auto-refresh').click(); 'ok'");
			await(() -> dev.evaluate("document.querySelector('#clock-auto-status').textContent.includes('마지막 조회 성공')")
					.equals("true"));
			assertThat(dev.evaluate("document.querySelector('#clock-auto-status').textContent")).contains("탭 간 조정 미지원",
																										  "탭 간 재시도 대기 공유 불가");
			dev.evaluate(
					"document.querySelector('#clock-auto-refresh').click(); Object.defineProperty(navigator,'locks',{configurable:true,value:{request:()=>Promise.reject(new Error('denied'))}}); document.querySelector('#clock-auto-refresh').click(); 'ok'");
			await(() -> dev.evaluate("document.querySelector('#clock-auto-status').textContent.includes('마지막 조회 성공')")
					.equals("true"));
			assertThat(dev.evaluate("document.querySelector('#clock-auto-status').textContent")).contains("탭 간 조정 미지원",
																										  "탭 간 재시도 대기 공유 불가");
		}
	}

	/**
	 * 시각 사고가 변경되면 자동 점검이 재개 동작을 비활성화하는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void automaticClockChecksDisableResumeForAChangedIncident() throws Exception
	{
		jdbc.update(
				"UPDATE target_guard SET clock_checked_at=clock_timestamp()-interval '130 seconds' WHERE tenant_id=? AND target_id=?",
				tenant, target);
		worker.runTenantOnce(tenant);
		int debugPort = freePort();
		String chrome = System.getenv().getOrDefault("TRAFFICGATE_CHROME_BIN",
													 "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome");
		browser = new ProcessBuilder(chrome, "--headless=new", "--no-first-run", "--no-default-browser-check",
									 "--remote-debugging-address=127.0.0.1", "--remote-debugging-port=" + debugPort,
									 "--user-data-dir=" + temporary.resolve("clock-incident-chrome"),
									 "http://127.0.0.1:" + GATE_PORT + "/admin/index.html").redirectOutput(
				ProcessBuilder.Redirect.DISCARD).redirectError(ProcessBuilder.Redirect.DISCARD).start();
		try(DevTools dev = new DevTools(waitForPage(debugPort, "/admin/")))
		{
			await(() -> dev.evaluate("Boolean(document.querySelector('#login-form'))").equals("true"));
			dev.evaluate("document.querySelector('#admin-token').value='" + ADMIN_TOKEN
								 + "'; document.querySelector('#login-form').requestSubmit(); 'ok'");
			await(() -> dev.evaluate(
							"[...document.querySelectorAll('#targets button')].some(b=>b.textContent==='시각 확인 후 재개' && !b.disabled)")
					.equals("true"));
			dev.evaluate("document.querySelector('#clock-auto-refresh').click(); 'ok'");
			await(() -> dev.evaluate("document.querySelector('#clock-auto-status').textContent.includes('마지막 조회 성공')")
					.equals("true"));
			jdbc.update("UPDATE target_guard SET clock_incident_id=? WHERE tenant_id=? AND target_id=?",
						UUID.randomUUID(), tenant, target);
			await(() -> dev.evaluate(
							"[...document.querySelectorAll('#targets button')].some(b=>b.textContent==='시각 확인 후 재개' && b.disabled)")
					.equals("true"));
			assertThat(dev.evaluate("document.querySelector('#targets .clock-check-status').textContent")).contains(
					"목록을 새로고침");
			dev.evaluate("document.querySelector('#refresh').click(); 'ok'");
			await(() -> dev.evaluate(
							"[...document.querySelectorAll('#targets button')].some(b=>b.textContent==='시각 확인 후 재개' && !b.disabled)")
					.equals("true"));
		}
	}

	/**
	 * 관리자가 시각 차단 대상을 확인하고 브라우저에서 재개하는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void administratorCanReviewAndResumeAClockBlockedTargetInBrowser() throws Exception
	{
		jdbc.update(
				"UPDATE target_guard SET clock_checked_at=clock_timestamp()-interval '130 seconds' WHERE tenant_id=? AND target_id=?",
				tenant, target);
		worker.runTenantOnce(tenant);
		int debugPort = freePort();
		String chrome = System.getenv().getOrDefault("TRAFFICGATE_CHROME_BIN",
													 "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome");
		browser = new ProcessBuilder(chrome, "--headless=new", "--no-first-run", "--no-default-browser-check",
									 "--remote-debugging-address=127.0.0.1", "--remote-debugging-port=" + debugPort,
									 "--user-data-dir=" + temporary.resolve("clock-admin-chrome"),
									 "http://127.0.0.1:" + GATE_PORT + "/admin/index.html").redirectOutput(
				ProcessBuilder.Redirect.DISCARD).redirectError(ProcessBuilder.Redirect.DISCARD).start();
		try(DevTools dev = new DevTools(waitForPage(debugPort, "/admin/")))
		{
			await(() -> dev.evaluate("Boolean(document.querySelector('#login-form'))").equals("true"));
			dev.evaluate("document.querySelector('#admin-token').value='" + ADMIN_TOKEN
								 + "'; document.querySelector('#login-form').requestSubmit(); 'ok'");
			try
			{
				await(() -> dev.evaluate("document.querySelector('#targets')?.textContent.includes('시각 확인 후 재개')")
						.equals("true"));
			}
			catch(AssertionError failure)
			{
				throw new AssertionError("관리자 화면 상태: " + dev.evaluate("document.body.innerText"), failure);
			}
			assertThat(dev.evaluate("document.querySelector('#targets').textContent")).contains(
					"입장의 이용 종료 시각은 연장되지 않습니다.");
			dev.evaluate(
					"[...document.querySelectorAll('#targets button')].find(b => b.textContent === '시각 확인 후 재개').click(); 'ok'");
			await(() -> "RUNNING".equals(
					jdbc.queryForObject("SELECT state FROM target_guard WHERE tenant_id=? AND target_id=?",
										String.class, tenant, target)));
			assertThat(
					jdbc.queryForObject("SELECT count(*) FROM clock_recovery_event WHERE tenant_id=? AND target_id=?",
										Integer.class, tenant, target)).isEqualTo(1);
		}
	}

	/**
	 * 시각 재개 후 기한이 남은 freetour 입장의 쿠키와 이용 기한이 유지되는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 브라우저 흐름에 실패했을 때
	 */
	@Test
	void clockResumeKeepsValidFreetourSessionAndItsOriginalDeadline() throws Exception
	{
		startFreetour("key-1", SECRET, temporary.resolve("clock-freetour-state").toString());
		try(DevTools dev = openWaitingBrowser("clock-resume-session"))
		{
			UUID active = enterFreetour(dev);
			var deadline = jdbc.queryForObject(
					"SELECT active_until FROM queue_entry WHERE tenant_id=? AND target_id=? AND id=?",
					java.sql.Timestamp.class, tenant, target, active);
			jdbc.update(
					"UPDATE target_guard SET clock_checked_at=clock_timestamp()-interval '130 seconds' WHERE tenant_id=? AND target_id=?",
					tenant, target);
			worker.runTenantOnce(tenant);
			UUID incident = jdbc.queryForObject(
					"SELECT clock_incident_id FROM target_guard WHERE tenant_id=? AND target_id=?", UUID.class, tenant,
					target);
			assertThat(incident).isNotNull();
			TenantContext.set(tenant);
			try
			{
				clockSafety.resume(target, incident);
			}
			finally
			{
				TenantContext.clear();
			}
			worker.runTenantOnce(tenant);
			assertThat(jdbc.queryForObject(
					"SELECT active_until FROM queue_entry WHERE tenant_id=? AND target_id=? AND id=?",
					java.sql.Timestamp.class, tenant, target, active)).isEqualTo(deadline);
			dev.evaluate("window.beforeClockResumeReload=true; 'ok'");
			dev.command("Page.reload", json.createObjectNode());
			await(() -> dev.evaluate("typeof window.beforeClockResumeReload === 'undefined'").equals("true")
					&& dev.evaluate("document.querySelector('#gate-presence-status')?.textContent").equals("연결 확인됨"));
		}
	}

	/**
	 * 마지막 브라우저 연결 종료 후 입장이 만료되고 다음 방문자가 승격되는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void lastBrowserDisconnectExpiresAdmissionAndPromotesNextVisitor() throws Exception
	{
		jdbc.update(
				"UPDATE target_guard SET presence_disconnect_enabled=true, presence_grace_seconds=5 WHERE tenant_id=? AND target_id=?",
				tenant, target);
		startFreetour();
		worker.runTenantOnce(tenant);
		int debugPort = freePort();
		String chrome = System.getenv().getOrDefault("TRAFFICGATE_CHROME_BIN",
													 "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome");
		browser = new ProcessBuilder(chrome, "--headless=new", "--no-first-run", "--no-default-browser-check",
									 "--remote-debugging-address=127.0.0.1", "--remote-debugging-port=" + debugPort,
									 "--user-data-dir=" + temporary.resolve("disconnect-chrome"),
									 "http://127.0.0.1:" + GATE_PORT + "/waiting/index.html?route="
											 + routeToken).redirectOutput(ProcessBuilder.Redirect.DISCARD)
				.redirectError(ProcessBuilder.Redirect.DISCARD).start();
		UUID first, next;
		try(DevTools dev = new DevTools(waitForPage(debugPort, "/waiting/")))
		{
			await(() -> jdbc.queryForObject("SELECT count(*) FROM queue_entry WHERE tenant_id=? AND target_id=?",
											Integer.class, tenant, target) == 1);
			worker.runTenantOnce(tenant);
			first = jdbc.queryForObject("SELECT id FROM queue_entry WHERE tenant_id=? AND target_id=?", UUID.class,
										tenant, target);
			TenantContext.set(tenant);
			try
			{
				assertThat(queue.promoteNext(target)).contains(first);
				queue.dispatchNext(target);
			}
			finally
			{
				TenantContext.clear();
			}
			await(() -> dev.evaluate("location.origin").equals("http://127.0.0.1:" + targetPort));
			await(() -> dev.evaluate("document.querySelector('#gate-presence-status')?.textContent").equals("연결 확인됨"));
			TenantContext.set(tenant);
			try
			{
				next = queue.register(target, "next-disconnect-visitor");
				queue.dispatchNext(target);
			}
			finally
			{
				TenantContext.clear();
			}
			assertThat(jdbc.queryForObject(
					"SELECT count(*) FROM presence_connection WHERE tenant_id=? AND target_id=? AND entry_id=?",
					Integer.class, tenant, target, first)).isEqualTo(1);
		}
		stop(browser);
		browser = null;
		await(() -> jdbc.queryForObject(
				"SELECT count(*) FROM presence_connection WHERE tenant_id=? AND target_id=? AND entry_id=?",
				Integer.class, tenant, target, first) == 0);
		try(ConfigurableApplicationContext automatic = new SpringApplicationBuilder(TrafficGateApplication.class).web(
				WebApplicationType.NONE).run("--trafficgate.worker.tenants=" + tenant,
											 "--trafficgate.worker.delay-ms=200",
											 "--trafficgate.worker.auto-promote=true",
											 "--spring.datasource.hikari.minimum-idle=0",
											 "--spring.datasource.hikari.maximum-pool-size=2",
											 "--trafficgate.security.code-encryption-key=AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA="))
		{
			await(() -> "RESERVED".equals(
					jdbc.queryForObject("SELECT status FROM queue_entry WHERE tenant_id=? AND target_id=? AND id=?",
										String.class, tenant, target, next)));
		}
		assertThat(jdbc.queryForObject("SELECT status FROM queue_entry WHERE tenant_id=? AND target_id=? AND id=?",
									   String.class, tenant, target, first)).isEqualTo("EXPIRED");
	}

	/**
	 * 기본 설정에서 101번째 방문자도 대기열에 등록할 수 있는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void browserCanJoinAsTheOneHundredAndFirstWaitingVisitorByDefault() throws Exception
	{
		TenantContext.set(tenant);
		try
		{
			for(int i = 0; i < 100; i++)
			{
				queue.register(target, "waiting-" + i);
				queue.dispatchNext(target);
			}
		}
		finally
		{
			TenantContext.clear();
		}
		int debugPort = freePort();
		String chrome = System.getenv().getOrDefault("TRAFFICGATE_CHROME_BIN",
													 "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome");
		browser = new ProcessBuilder(chrome, "--headless=new", "--no-first-run", "--no-default-browser-check",
									 "--remote-debugging-address=127.0.0.1", "--remote-debugging-port=" + debugPort,
									 "--user-data-dir=" + temporary.resolve("large-queue-chrome"),
									 "http://127.0.0.1:" + GATE_PORT + "/waiting/index.html?route="
											 + routeToken).redirectOutput(ProcessBuilder.Redirect.DISCARD)
				.redirectError(ProcessBuilder.Redirect.DISCARD).start();
		try(DevTools dev = new DevTools(waitForPage(debugPort, "/waiting/")))
		{
			await(() -> jdbc.queryForObject(
					"SELECT count(*) FROM queue_entry WHERE tenant_id = ? AND target_id = ? AND status = 'WAITING'",
					Integer.class, tenant, target) == 101);
			worker.runTenantOnce(tenant);
			await(() -> dev.evaluate("document.querySelector('#position')?.textContent").equals("101"));
			assertThat(dev.evaluate("document.querySelector('#ahead')?.textContent")).isEqualTo("100");
		}
	}

	/**
	 * 대기열 동기화가 대기 중이면 브라우저가 자동 재시도하는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void browserAutomaticallyRetriesWhenQueueSynchronizationIsPending() throws Exception
	{
		TenantContext.set(tenant);
		try
		{
			queue.register(target, "previous-visitor");
		}
		finally
		{
			TenantContext.clear();
		}
		int debugPort = freePort();
		String chrome = System.getenv().getOrDefault("TRAFFICGATE_CHROME_BIN",
													 "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome");
		browser = new ProcessBuilder(chrome, "--headless=new", "--no-first-run", "--no-default-browser-check",
									 "--remote-debugging-address=127.0.0.1", "--remote-debugging-port=" + debugPort,
									 "--user-data-dir=" + temporary.resolve("retry-chrome"),
									 "http://127.0.0.1:" + GATE_PORT + "/waiting/index.html?route="
											 + routeToken).redirectOutput(ProcessBuilder.Redirect.DISCARD)
				.redirectError(ProcessBuilder.Redirect.DISCARD).start();
		try(DevTools dev = new DevTools(waitForPage(debugPort, "/waiting/")))
		{
			await(() -> dev.evaluate("document.querySelector('#message')?.textContent").contains("다시 시도"));
			assertThat(dev.evaluate("document.querySelector('#position')?.textContent")).isEqualTo("—");
			TenantContext.set(tenant);
			try
			{
				queue.dispatchNext(target);
			}
			finally
			{
				TenantContext.clear();
			}
			await(() -> jdbc.queryForObject(
					"SELECT count(*) FROM queue_entry WHERE tenant_id = ? AND target_id = ? AND status = 'WAITING'",
					Integer.class, tenant, target) == 2);
			worker.runTenantOnce(tenant);
			await(() -> dev.evaluate("document.querySelector('#position')?.textContent").equals("2"));
		}
	}

	/**
	 * 브라우저 SDK가 CSRF 제공 지연 후 입장 수락을 재시도하는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void browserSdkRetriesStalledCsrfProviderBeforeClaimingAdmission() throws Exception
	{
		int debugPort = freePort();
		String chrome = System.getenv().getOrDefault("TRAFFICGATE_CHROME_BIN",
													 "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome");
		browser = new ProcessBuilder(chrome, "--headless=new", "--no-first-run", "--no-default-browser-check",
									 "--remote-debugging-address=127.0.0.1", "--remote-debugging-port=" + debugPort,
									 "--user-data-dir=" + temporary.resolve("stalled-csrf-chrome"),
									 "http://127.0.0.1:" + GATE_PORT + "/waiting/index.html").redirectOutput(
				ProcessBuilder.Redirect.DISCARD).redirectError(ProcessBuilder.Redirect.DISCARD).start();
		try(DevTools dev = new DevTools(waitForPage(debugPort, "/waiting/")))
		{
			await(() -> dev.evaluate("document.querySelector('#retry')?.hidden === false").equals("true"));
			dev.evaluate("window.fixtureError=''; window.fixtureEntry=''; (async()=>{ " + "const base='/api/v1/gates/"
								 + routeToken + "'; "
								 + "const visitor=await (await fetch(base+'/visitor',{credentials:'same-origin'})).json(); window.fixtureCsrf=visitor.data.csrfToken; "
								 + "const response=await fetch(base+'/entries',{method:'POST',credentials:'same-origin',headers:{'X-XSRF-TOKEN':window.fixtureCsrf}}); "
								 + "const value=await response.json(); if(!response.ok || !value.success) throw new Error('registration failed'); window.fixtureEntry=value.data.entryId; "
								 + "})().catch(()=>{window.fixtureError='failed';}); 'ok'");
			await(() -> !dev.evaluate("window.fixtureEntry").isEmpty() || !dev.evaluate("window.fixtureError")
					.isEmpty());
			assertThat(dev.evaluate("window.fixtureError")).isEmpty();
			UUID entry = UUID.fromString(dev.evaluate("window.fixtureEntry"));
			TenantContext.set(tenant);
			try
			{
				queue.dispatchNext(target);
				assertThat(queue.promoteNext(target)).contains(entry);
				queue.dispatchNext(target);
			}
			finally
			{
				TenantContext.clear();
			}
			dev.evaluate(
					"window.csrfCalls=0; window.claimFetches=0; window.claimAdmissions=0; window.claimOutcome='pending'; "
							+ "import('/waiting/auto-claim.mjs').then(({createAutoClaim})=>{ "
							+ "const claim=createAutoClaim({routeToken:'" + routeToken
							+ "',requestTimeoutMs:100,retryDelay:async()=>{}, "
							+ "csrfToken:()=>++window.csrfCalls===1 ? new Promise(resolve=>{window.releaseToken=()=>resolve(window.fixtureCsrf);}) : window.fixtureCsrf, "
							+ "fetchImpl:(...args)=>{window.claimFetches++; return fetch(...args);}, onAdmitted:()=>{window.claimAdmissions++;}}); "
							+ "return claim({entryId:window.fixtureEntry,status:'RESERVED'}); }).then(()=>{window.claimOutcome='success';},()=>{window.claimOutcome='failed';}); 'ok'");
			await(() -> !dev.evaluate("window.claimOutcome").equals("pending"));
			assertThat(dev.evaluate("window.claimOutcome")).isEqualTo("success");
			assertThat(dev.evaluate("window.csrfCalls")).isEqualTo("2");
			assertThat(dev.evaluate("window.claimFetches")).isEqualTo("1");
			assertThat(dev.evaluate("window.claimAdmissions")).isEqualTo("1");
			assertThat(jdbc.queryForObject(
					"SELECT count(*) FROM queue_entry WHERE tenant_id=? AND target_id=? AND id=? AND status='RESERVED' AND claimed_at IS NOT NULL",
					Integer.class, tenant, target, entry)).isEqualTo(1);
			dev.evaluate("window.releaseToken(); 'ok'");
			Thread.sleep(200);
			assertThat(dev.evaluate("window.claimFetches")).isEqualTo("1");
			assertThat(dev.evaluate("window.claimAdmissions")).isEqualTo("1");
		}
	}

	/**
	 * 등록 응답 본문이 지연돼 재시도해도 대기 항목이 중복되지 않는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void browserRetriesAStalledRegistrationBodyWithoutDuplicatingItsPlace() throws Exception
	{
		int debugPort = freePort();
		String chrome = System.getenv().getOrDefault("TRAFFICGATE_CHROME_BIN",
													 "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome");
		browser = new ProcessBuilder(chrome, "--headless=new", "--no-first-run", "--no-default-browser-check",
									 "--remote-debugging-address=127.0.0.1", "--remote-debugging-port=" + debugPort,
									 "--user-data-dir=" + temporary.resolve("stalled-body-chrome"),
									 "http://127.0.0.1:" + GATE_PORT + "/waiting/index.html").redirectOutput(
				ProcessBuilder.Redirect.DISCARD).redirectError(ProcessBuilder.Redirect.DISCARD).start();
		try(DevTools dev = new DevTools(waitForPage(debugPort, "/waiting/")))
		{
			await(() -> dev.evaluate("document.querySelector('#retry')?.hidden === false").equals("true"));
			dev.evaluate(
					"window.originalFetch=window.fetch; window.registrationRequests=0; window.stalledRegistration=false; "
							+ "window.fetch=async (url,options) => { const response=await window.originalFetch(url,options); "
							+ "if(String(url).endsWith('/entries') && options?.method==='POST') { window.registrationRequests++; "
							+ "if(response.ok && !window.stalledRegistration) { window.stalledRegistration=true; "
							+ "return {ok:true,status:200,json:()=>new Promise((resolve,reject)=>options.signal.addEventListener('abort',()=>reject(new DOMException('Aborted','AbortError')),{once:true}))}; } } "
							+ "return response; }; history.replaceState(null,'','?route=" + routeToken
							+ "'); document.querySelector('#retry').click(); 'ok'");
			try
			{
				await(() -> dev.evaluate("window.stalledRegistration === true").equals("true"));
			}
			catch(AssertionError failure)
			{
				throw new AssertionError("browser state: " + dev.evaluate(
						"JSON.stringify({requests:window.registrationRequests,stalled:window.stalledRegistration,title:document.querySelector('#title')?.textContent,message:document.querySelector('#message')?.textContent})"),
										 failure);
			}
			await(() -> jdbc.queryForObject("SELECT count(*) FROM queue_entry WHERE tenant_id=? AND target_id=?",
											Integer.class, tenant, target) == 1);
			UUID original = jdbc.queryForObject("SELECT id FROM queue_entry WHERE tenant_id=? AND target_id=?",
												UUID.class, tenant, target);
			await(() -> dev.evaluate("document.querySelector('#message')?.textContent.includes('다시 시도') === true")
					.equals("true"));
			assertThat(dev.evaluate("document.querySelector('#position').textContent")).isEqualTo("—");
			await(() -> dev.evaluate("window.registrationRequests >= 2").equals("true"));
			worker.runTenantOnce(tenant);
			await(() -> dev.evaluate("document.querySelector('#position')?.textContent").equals("1"));
			assertThat(jdbc.queryForObject("SELECT count(*) FROM queue_entry WHERE tenant_id=? AND target_id=?",
										   Integer.class, tenant, target)).isEqualTo(1);
			assertThat(jdbc.queryForObject("SELECT id FROM queue_entry WHERE tenant_id=? AND target_id=?", UUID.class,
										   tenant, target)).isEqualTo(original);
		}
	}

	/**
	 * 대기 한도에 도달했을 때 순번 미부여를 안내하고 승격 후 재시도로 등록하는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void fullQueueExplainsNoPositionAndRetryJoinsAfterPromotion() throws Exception
	{
		jdbc.update(
				"UPDATE target_guard SET max_waiting = 1, waiting_limit_enabled = true WHERE tenant_id = ? AND target_id = ?",
				tenant, target);
		TenantContext.set(tenant);
		try
		{
			queue.register(target, "existing-visitor");
			queue.dispatchNext(target);
		}
		finally
		{
			TenantContext.clear();
		}
		int debugPort = freePort();
		String chrome = System.getenv().getOrDefault("TRAFFICGATE_CHROME_BIN",
													 "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome");
		browser = new ProcessBuilder(chrome, "--headless=new", "--no-first-run", "--no-default-browser-check",
									 "--remote-debugging-address=127.0.0.1", "--remote-debugging-port=" + debugPort,
									 "--user-data-dir=" + temporary.resolve("full-chrome"),
									 "http://127.0.0.1:" + GATE_PORT + "/waiting/index.html?route="
											 + routeToken).redirectOutput(ProcessBuilder.Redirect.DISCARD)
				.redirectError(ProcessBuilder.Redirect.DISCARD).start();
		try(DevTools dev = new DevTools(waitForPage(debugPort, "/waiting/")))
		{
			await(() -> dev.evaluate("document.querySelector('#title')?.textContent").contains("가득"));
			assertThat(dev.evaluate("document.querySelector('#message')?.textContent")).contains("순번이 부여되지 않았습니다");
			assertThat(dev.evaluate("document.querySelector('#retry')?.hidden")).isEqualTo("false");
			assertThat(jdbc.queryForObject("SELECT count(*) FROM queue_entry WHERE tenant_id = ? AND target_id = ?",
										   Integer.class, tenant, target)).isEqualTo(1);
			TenantContext.set(tenant);
			try
			{
				assertThat(queue.promoteNext(target)).isPresent();
				queue.dispatchNext(target);
			}
			finally
			{
				TenantContext.clear();
			}
			dev.evaluate("document.querySelector('#retry').click(); 'ok'");
			await(() -> jdbc.queryForObject("SELECT count(*) FROM queue_entry WHERE tenant_id = ? AND target_id = ?",
											Integer.class, tenant, target) == 2);
			worker.runTenantOnce(tenant);
			await(() -> dev.evaluate("document.querySelector('#position')?.textContent").equals("1"));
		}
	}

	/**
	 * 대기 페이지를 여는 Chrome과 DevTools 연결을 시작한다.
	 *
	 * @param profile 시험용 브라우저 프로필 이름
	 * @return 브라우저 디버깅 연결
	 * @throws Exception 브라우저 연결에 실패했을 때
	 */
	private DevTools openWaitingBrowser(String profile) throws Exception
	{
		worker.runTenantOnce(tenant);
		int debugPort = freePort();
		String chrome = System.getenv().getOrDefault("TRAFFICGATE_CHROME_BIN",
													 "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome");
		browser = new ProcessBuilder(chrome, "--headless=new", "--no-first-run", "--no-default-browser-check",
									 "--remote-debugging-address=127.0.0.1", "--remote-debugging-port=" + debugPort,
									 "--user-data-dir=" + temporary.resolve(profile),
									 "http://127.0.0.1:" + GATE_PORT + "/waiting/index.html?route="
											 + routeToken).redirectOutput(ProcessBuilder.Redirect.DISCARD)
				.redirectError(ProcessBuilder.Redirect.DISCARD).start();
		return new DevTools(waitForPage(debugPort, "/waiting/"));
	}

	/**
	 * 대기 방문자를 승격하고 freetour 자동 입장을 확인한다.
	 *
	 * @param dev 대기 페이지의 DevTools 연결
	 * @return 입장한 대기 항목 식별자
	 * @throws Exception 시험 흐름에 실패했을 때
	 */
	private UUID enterFreetour(DevTools dev) throws Exception
	{
		await(() -> jdbc.queryForObject("SELECT count(*) FROM queue_entry WHERE tenant_id=? AND target_id=?",
										Integer.class, tenant, target) == 1);
		worker.runTenantOnce(tenant);
		await(() -> dev.evaluate("document.querySelector('#position')?.textContent").equals("1"));
		UUID first = jdbc.queryForObject("SELECT id FROM queue_entry WHERE tenant_id=? AND target_id=?", UUID.class,
										 tenant, target);
		TenantContext.set(tenant);
		try
		{
			assertThat(queue.promoteNext(target)).contains(first);
			queue.dispatchNext(target);
		}
		finally
		{
			TenantContext.clear();
		}
		awaitTargetNavigation(dev, first);
		await(() -> dev.evaluate("document.querySelector('#gate-presence-status')?.textContent").equals("연결 확인됨"));
		assertThat(connectionCount(first)).isEqualTo(1);
		return first;
	}

	/**
	 * 대상 페이지로 이동할 때까지 기다리고 실패하면 대기 항목과 건강 상태를 진단한다.
	 *
	 * @param dev     시험용 Chrome DevTools 연결
	 * @param entryId 입장을 기다리는 대기 항목 식별자
	 * @throws Exception 브라우저 또는 DB 상태를 확인하지 못했을 때
	 */
	private void awaitTargetNavigation(DevTools dev, UUID entryId) throws Exception
	{
		long started = System.nanoTime();
		var initialHealth = jdbc.queryForMap(
				"SELECT clock_timestamp() AS observed_at, health_valid_until FROM target_guard "
						+ "WHERE tenant_id=? AND target_id=?", tenant, target);
		try
		{
			await(() -> dev.evaluate("location.origin").equals("http://127.0.0.1:" + targetPort));
		}
		catch(AssertionError failure)
		{
			try
			{
				var entryStatus = jdbc.queryForObject(
						"SELECT status FROM queue_entry WHERE tenant_id=? AND target_id=? AND id=?", String.class,
						tenant, target, entryId);
				var guard = jdbc.queryForMap("SELECT state, clock_timestamp() AS observed_at, health_valid_until, "
													 + "COALESCE(health_valid_until > clock_timestamp(), false) AS healthy, "
													 + "next_operation_sequence = applied_sequence AS synchronized FROM target_guard WHERE tenant_id=? AND target_id=?",
											 tenant, target);
				String browserState;
				try
				{
					browserState = dev.evaluate(
							"JSON.stringify({ready:document.readyState,message:document.querySelector('#message')?.textContent})");
				}
				catch(Exception diagnosticFailure)
				{
					failure.addSuppressed(diagnosticFailure);
					browserState = "unavailable";
				}
				throw new AssertionError("automatic entry timed out: entryStatus=" + entryStatus + ", guard=" + guard
												 + ", initialHealth=" + initialHealth + ", elapsedMillis="
												 + TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started)
												 + ", browser=" + browserState, failure);
			}
			catch(org.springframework.dao.DataAccessException diagnosticFailure)
			{
				failure.addSuppressed(diagnosticFailure);
				throw failure;
			}
		}
	}

	/**
	 * 로컬 관리자 API로 시험용 서비스 키를 발급한다.
	 *
	 * @return 발급 결과 JSON
	 * @throws Exception 요청 또는 파싱에 실패했을 때
	 */
	private JsonNode issueServiceKey() throws Exception
	{
		String origin = "http://127.0.0.1:" + GATE_PORT;
		String path = origin + "/api/v1/admin/targets/" + target + "/service-keys";
		String body = json.writeValueAsString(java.util.Map.of("routeId", route, "serviceId", "freetour"));
		var response = http.send(HttpRequest.newBuilder(URI.create(path)).timeout(Duration.ofSeconds(5)).header(
												 "Authorization", "Bearer " + ADMIN_TOKEN).header("Origin", origin).header("Content-Type",
																														   "application/json")
										 .POST(HttpRequest.BodyPublishers.ofString(body)).build(),
								 HttpResponse.BodyHandlers.ofString());
		assertThat(response.statusCode()).isEqualTo(200);
		return json.readTree(response.body()).path("data");
	}

	/**
	 * 기존 시험용 서비스 키를 로컬 관리자 API로 폐기한다.
	 *
	 * @throws Exception 요청 또는 응답 검증에 실패했을 때
	 */
	private void revokeOriginalServiceKey() throws Exception
	{
		String origin = "http://127.0.0.1:" + GATE_PORT;
		String path = origin + "/api/v1/admin/targets/" + target + "/service-keys/key-1/revoke";
		String body = json.writeValueAsString(java.util.Map.of("routeId", route, "serviceId", "freetour"));
		var response = http.send(HttpRequest.newBuilder(URI.create(path)).timeout(Duration.ofSeconds(5)).header(
												 "Authorization", "Bearer " + ADMIN_TOKEN).header("Origin", origin).header("Content-Type",
																														   "application/json")
										 .POST(HttpRequest.BodyPublishers.ofString(body)).build(),
								 HttpResponse.BodyHandlers.discarding());
		assertThat(response.statusCode()).isEqualTo(200);
	}

	/**
	 * 지정한 방문자를 시험 대기열에 등록한다.
	 *
	 * @param visitor 방문자 식별자
	 * @return 등록된 대기 항목 식별자
	 */
	private UUID registerWaitingVisitor(String visitor)
	{
		TenantContext.set(tenant);
		try
		{
			UUID id = queue.register(target, visitor);
			queue.dispatchNext(target);
			return id;
		}
		finally
		{
			TenantContext.clear();
		}
	}

	/**
	 * 자동 승격 작업자를 별도 애플리케이션 컨텍스트로 시작한다.
	 *
	 * @return 시작된 컨텍스트
	 */
	private ConfigurableApplicationContext startAutomaticWorker()
	{
		return new SpringApplicationBuilder(TrafficGateApplication.class).web(WebApplicationType.NONE).run(
				"--trafficgate.worker.tenants=" + tenant, "--trafficgate.worker.delay-ms=200",
				"--trafficgate.worker.auto-promote=true", "--trafficgate.worker.health-validity-seconds=120",
				"--spring.datasource.hikari.minimum-idle=0", "--spring.datasource.hikari.maximum-pool-size=2",
				"--trafficgate.security.code-encryption-key=AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=");
	}

	/**
	 * 입장 항목에 기록된 연결 수를 조회한다.
	 *
	 * @param admission 입장 항목 식별자
	 * @return 연결 수
	 */
	private int connectionCount(UUID admission)
	{
		return jdbc.queryForObject(
				"SELECT count(*) FROM presence_connection WHERE tenant_id=? AND target_id=? AND entry_id=?",
				Integer.class, tenant, target, admission);
	}

	/**
	 * 관리자 입장 기한 조회 결과를 가져온다.
	 *
	 * @param query 조회 문자열
	 * @return 응답 JSON
	 * @throws Exception 요청 또는 파싱에 실패했을 때
	 */
	private JsonNode sessionDeadlineSnapshot(String query) throws Exception
	{
		String path = "http://127.0.0.1:" + GATE_PORT + "/api/v1/admin/targets/" + target + "/session-deadlines";
		var response = http.send(HttpRequest.newBuilder(URI.create(path + (query == null ? "" : "?" + query))).timeout(
										 Duration.ofSeconds(5)).header("Authorization", "Bearer " + ADMIN_TOKEN).GET().build(),
								 HttpResponse.BodyHandlers.ofString());
		assertThat(response.statusCode()).isEqualTo(200);
		return json.readTree(response.body()).path("data");
	}

	/**
	 * 로컬 프록시의 상태를 조회한다.
	 *
	 * @param port   프록시 제어 포트
	 * @param secret 시험용 제어 비밀
	 * @return 응답 JSON
	 * @throws Exception 요청 또는 파싱에 실패했을 때
	 */
	private JsonNode localProxyStatus(int port, String secret) throws Exception
	{
		var response = http.send(HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + "/v1/status")).version(
										 HttpClient.Version.HTTP_1_1).header("Authorization", "Bearer " + secret).GET().build(),
								 HttpResponse.BodyHandlers.ofString());
		assertThat(response.statusCode()).isEqualTo(200);
		return json.readTree(response.body());
	}

	/**
	 * 로컬 프록시에 배포 제어 작업을 요청한다.
	 *
	 * @param port      프록시 제어 포트
	 * @param secret    시험용 제어 비밀
	 * @param processId 프록시 프로세스 식별자
	 * @param revision  예상 설정 버전
	 * @param node      대상 Worker 식별자
	 * @param action    요청할 작업
	 * @return HTTP 응답 상태
	 * @throws Exception 요청에 실패했을 때
	 */
	private int localProxyAction(int port, String secret, String processId, long revision, String node, String action)
			throws Exception
	{
		return http.send(HttpRequest.newBuilder(
										 URI.create("http://127.0.0.1:" + port + "/v1/nodes/" + node + "/" + action)).version(
										 HttpClient.Version.HTTP_1_1).header("Authorization", "Bearer " + secret).header(
										 "X-TrafficGate-Proxy-Process", processId).header("X-TrafficGate-Proxy-Revision",
																						  Long.toString(revision))
								 .POST(HttpRequest.BodyPublishers.noBody()).build(),
						 HttpResponse.BodyHandlers.discarding()).statusCode();
	}

	/**
	 * 로컬 전환 관찰 스크립트를 실행한다.
	 *
	 * @param environment 시험용 환경 설정
	 * @return 관찰 결과 JSON
	 * @throws Exception 실행 또는 파싱에 실패했을 때
	 */
	private JsonNode localCutoverObservation(java.util.Map<String, String> environment) throws Exception
	{
		var command = new ProcessBuilder("node", "scripts/observe-local-cutover.mjs").directory(
				new java.io.File("integrations/freetour-local")).redirectError(ProcessBuilder.Redirect.DISCARD);
		command.environment().putAll(environment);
		Process process = command.start();
		try
		{
			assertThat(process.waitFor(30, TimeUnit.SECONDS)).isTrue();
			String output = new String(process.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
			String phase = "unavailable";
			try
			{
				String reported = json.readTree(output).path("phase").asText();
				if(List.of("proxy_initial", "diagnostic_initial", "proxy_middle", "route_initial", "gate_baseline",
						   "diagnostic_final", "route_final", "proxy_final").contains(reported))
				{
					phase = reported;
				}
			}
			catch(Exception ignored)
			{
				// 관측 실패의 비정형 출력은 민감한 정보를 포함할 수 있어 표시하지 않는다.
			}
			assertThat(process.exitValue()).as("로컬 전환 관측 실패 단계: %s", phase).isZero();
			assertThat(output).doesNotContain(environment.get("TRAFFICGATE_CUTOVER_ADMIN_TOKEN"),
											  environment.get("TRAFFICGATE_ROUTE_TOKEN"),
											  environment.get("TRAFFICGATE_LOCAL_PROXY_CONTROL_SECRET"),
											  environment.get("TRAFFICGATE_DIAGNOSTIC_SECRETS"));
			return json.readTree(output);
		}
		finally
		{
			if(process.isAlive())
			{
				stop(process);
			}
		}
	}

	/**
	 * 브라우저를 지정된 주소로 이동한다.
	 *
	 * @param dev 브라우저 DevTools 연결
	 * @param url 이동할 주소
	 * @throws Exception 이동 명령에 실패했을 때
	 */
	private void navigate(DevTools dev, String url) throws Exception
	{
		var params = json.createObjectNode();
		params.put("url", url);
		dev.command("Page.navigate", params);
	}

	/**
	 * 시험 프록시의 대상 Worker를 전환한다.
	 *
	 * @param targetWorker 전환할 Worker 식별자
	 * @throws Exception 제어 요청에 실패했을 때
	 */
	private void switchTestProxy(String targetWorker) throws Exception
	{
		assertThat(http.send(HttpRequest.newBuilder(
											 URI.create("http://127.0.0.1:" + targetPort + "/__test/" + targetWorker))
									 .POST(HttpRequest.BodyPublishers.noBody()).build(),
							 HttpResponse.BodyHandlers.discarding()).statusCode()).isEqualTo(204);
	}

	/**
	 * 브라우저 응답이 예상 Worker에서 왔는지 확인한다.
	 *
	 * @param dev          브라우저 DevTools 연결
	 * @param targetWorker 예상 Worker 식별자
	 * @throws Exception 브라우저 확인에 실패했을 때
	 */
	private void assertWorkerResponse(DevTools dev, String targetWorker) throws Exception
	{
		dev.evaluate(
				"window.fixtureUpstream='pending'; fetch('/planner.html').then(r=>window.fixtureUpstream=r.status+':'+r.headers.get('X-Test-Upstream')).catch(()=>window.fixtureUpstream='error'); 'ok'");
		await(() -> !dev.evaluate("window.fixtureUpstream").equals("pending"));
		assertThat(dev.evaluate("window.fixtureUpstream")).isEqualTo("200:" + targetWorker);
	}

	/**
	 * 기본 시험 자격으로 freetour Worker를 시작한다.
	 *
	 * @throws Exception Worker 시작에 실패했을 때
	 */
	private void startFreetour() throws Exception
	{
		startFreetour("key-1", SECRET, ".wrangler/browser-test-state");
	}

	/**
	 * 지정한 서비스 키로 freetour Worker를 시작한다.
	 *
	 * @param keyId       시험용 서비스 키 식별자
	 * @param secret      시험용 서비스 비밀
	 * @param workerState Worker 로컬 저장 경로
	 * @throws Exception Worker 시작에 실패했을 때
	 */
	private void startFreetour(String keyId, String secret, String workerState) throws Exception
	{
		startFreetour(keyId, secret, workerState, routeToken, null);
	}

	/**
	 * 현재 및 이전 경로를 지정해 freetour Worker를 시작한다.
	 *
	 * @param keyId         시험용 서비스 키 식별자
	 * @param secret        시험용 서비스 비밀
	 * @param workerState   Worker 로컬 저장 경로
	 * @param currentRoute  현재 공개 경로 토큰
	 * @param previousRoute 이전 공개 경로 토큰, 없으면 null
	 * @throws Exception Worker 시작에 실패했을 때
	 */
	private void startFreetour(String keyId, String secret, String workerState, String currentRoute,
							   String previousRoute) throws Exception
	{
		freetour = launchFreetour(targetPort, keyId, secret, workerState, currentRoute, previousRoute, null);
	}

	/**
	 * 경로 교체 설정으로 freetour Worker를 시작한다.
	 *
	 * @param port           Worker 수신 포트
	 * @param keyId          시험용 서비스 키 식별자
	 * @param secret         시험용 서비스 비밀
	 * @param workerState    Worker 로컬 저장 경로
	 * @param currentRoute   현재 공개 경로 토큰
	 * @param previousRoute  이전 공개 경로 토큰, 없으면 null
	 * @param alternateRoute 교체 공개 경로 토큰, 없으면 null
	 * @return 시작된 Worker 프로세스
	 * @throws Exception Worker 시작에 실패했을 때
	 */
	private Process launchFreetour(int port, String keyId, String secret, String workerState, String currentRoute,
								   String previousRoute, String alternateRoute) throws Exception
	{
		return launchFreetour(port, keyId, secret, workerState, currentRoute, previousRoute, alternateRoute, null,
							  null);
	}

	/**
	 * 경로와 진단 설정으로 freetour Worker를 시작한다.
	 *
	 * @param port             Worker 수신 포트
	 * @param keyId            시험용 서비스 키 식별자
	 * @param secret           시험용 서비스 비밀
	 * @param workerState      Worker 로컬 저장 경로
	 * @param currentRoute     현재 공개 경로 토큰
	 * @param previousRoute    이전 공개 경로 토큰, 없으면 null
	 * @param alternateRoute   교체 공개 경로 토큰, 없으면 null
	 * @param diagnosticId     시험용 진단 인스턴스 식별자, 없으면 null
	 * @param diagnosticSecret 시험용 진단 비밀, 없으면 null
	 * @return 시작된 Worker 프로세스
	 * @throws Exception Worker 시작에 실패했을 때
	 */
	private Process launchFreetour(int port, String keyId, String secret, String workerState, String currentRoute,
								   String previousRoute, String alternateRoute, String diagnosticId,
								   String diagnosticSecret) throws Exception
	{
		var command = new ArrayList<>(
				List.of("node", "--import", "./scripts/sites-env.mjs", "./node_modules/wrangler/bin/wrangler.js", "dev",
						"--config", "dist/server/wrangler.json", "--local", "--persist-to", workerState, "--ip",
						"127.0.0.1", "--port", Integer.toString(port), "--inspector-port", "0"));
		for(String value : List.of("TRAFFICGATE_GATE_ORIGIN:http://127.0.0.1:" + GATE_PORT,
								   "TRAFFICGATE_ALLOW_INSECURE_LOCAL:true", "TRAFFICGATE_ROUTE_TOKEN:" + currentRoute,
								   "TRAFFICGATE_PRESENCE_ENABLED:true", "TRAFFICGATE_SERVICE_ID:freetour",
								   "TRAFFICGATE_KEY_ID:" + keyId, "TRAFFICGATE_SERVICE_SECRET:" + secret,
								   "TRAFFICGATE_SESSION_KEY:AQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQE="))
		{
			command.add("--var");
			command.add(value);
		}
		if(previousRoute != null)
		{
			command.add("--var");
			command.add("TRAFFICGATE_PREVIOUS_ROUTE_TOKEN:" + previousRoute);
		}
		if(alternateRoute != null)
		{
			command.add("--var");
			command.add("TRAFFICGATE_ALTERNATE_ROUTE_TOKEN:" + alternateRoute);
		}
		if(diagnosticId != null && diagnosticSecret != null)
		{
			command.add("--var");
			command.add("TRAFFICGATE_INSTANCE_ID:" + diagnosticId);
			command.add("--var");
			command.add("TRAFFICGATE_DIAGNOSTIC_SECRET:" + diagnosticSecret);
		}
		Process instance = new ProcessBuilder(command).directory(new java.io.File("integrations/freetour-local"))
				.redirectOutput(ProcessBuilder.Redirect.DISCARD).redirectError(ProcessBuilder.Redirect.DISCARD).start();
		try
		{
			await(() ->
				  {
					  try
					  {
						  return http.send(
								  HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + "/styles.css"))
										  .build(), HttpResponse.BodyHandlers.discarding()).statusCode() == 200;
					  }
					  catch(Exception e)
					  {
						  return false;
					  }
				  });
			return instance;
		}
		catch(Exception |
			  AssertionError failure)
		{
			stop(instance);
			throw failure;
		}
	}

	/**
	 * Gate 페이지의 Chrome 디버깅 대상이 준비될 때까지 기다린다.
	 *
	 * @param port     Chrome 디버깅 포트
	 * @param pagePath 기대할 페이지 경로
	 * @return DevTools WebSocket 주소
	 * @throws Exception Chrome 대상 조회에 실패했을 때
	 */
	private String waitForPage(int port, String pagePath) throws Exception
	{
		return waitForPage(port, pagePath, GATE_PORT);
	}

	/**
	 * 지정된 서버 페이지의 Chrome 디버깅 대상을 기다린다.
	 *
	 * @param port       Chrome 디버깅 포트
	 * @param pagePath   기대할 페이지 경로
	 * @param serverPort 페이지 서버 포트
	 * @return DevTools WebSocket 주소
	 * @throws Exception Chrome 대상 조회에 실패했을 때
	 */
	private String waitForPage(int port, String pagePath, int serverPort) throws Exception
	{
		String lastObservation = "not-attempted";
		for(int i = 0; i < 100; i++)
		{
			if(!browser.isAlive())
			{
				throw new IllegalStateException("browser exited");
			}
			try
			{
				String url = "http://127.0.0.1:" + port + "/json/list";
				var response = http.send(HttpRequest.newBuilder(URI.create(url)).timeout(Duration.ofSeconds(2)).build(),
										 HttpResponse.BodyHandlers.ofString());
				if(response.statusCode() != 200)
				{
					lastObservation = "http-" + response.statusCode();
					Thread.sleep(200);
					continue;
				}
				JsonNode result = json.readTree(response.body());
				if(!result.isArray())
				{
					lastObservation = "invalid-response";
					Thread.sleep(200);
					continue;
				}
				int pages = 0;
				for(JsonNode targetInfo : result)
				{
					if("page".equals(targetInfo.path("type").asText()))
					{
						pages++;
					}
					if("page".equals(targetInfo.path("type").asText()) && targetInfo.path("url").asText().startsWith(
							"http://127.0.0.1:" + serverPort + pagePath))
					{
						return targetInfo.path("webSocketDebuggerUrl").asText();
					}
				}
				lastObservation = "targets=" + result.size() + ", pages=" + pages + ", expectedPage=false";
			}
			catch(InterruptedException interrupted)
			{
				Thread.currentThread().interrupt();
				throw interrupted;
			}
			catch(Exception failure)
			{
				lastObservation = "unavailable:" + failure.getClass().getSimpleName();
			}
			Thread.sleep(200);
		}
		throw new AssertionError(
				"browser debugger unavailable; browserAlive=" + browser.isAlive() + ", observation=" + lastObservation);
	}

	/**
	 * 브라우저 흐름의 대기 조건 계약.
	 *
	 * @author changyeob lee(surisuri)
	 * @version 1.0 2026-11-03
	 */
	private interface Check
	{
		/**
		 * 브라우저 흐름의 대기 조건을 확인한다.
		 *
		 * @return 조건이 충족되면 true
		 * @throws Exception 조건을 확인하지 못했을 때
		 */
		boolean test() throws Exception;
	}

	/**
	 * 브라우저 흐름의 조건이 성립할 때까지 제한된 시간 동안 기다린다.
	 *
	 * @param check 확인할 조건
	 * @throws Exception 조건 확인이 실패했을 때
	 */
	private static void await(Check check) throws Exception
	{
		for(int i = 0; i < 100; i++)
		{
			if(check.test())
			{
				return;
			}
			Thread.sleep(200);
		}
		throw new AssertionError("timed out waiting for browser flow");
	}

	/**
	 * 독립 Gate의 시각 감시가 실제로 진행됐는지 확인하고 환경 시각 차단을 별도로 보고한다.
	 *
	 * @param before Gate 시작 전 마지막 시각 점검
	 * @throws Exception 저장소 조회나 대기 중 실패한 경우
	 */
	private void awaitGateClockAdvance(Instant before) throws Exception
	{
		long started = System.nanoTime();
		Map<String, Object> observation = Map.of();
		for(int i = 0; i < 100; i++)
		{
			observation = jdbc.queryForMap("SELECT state,clock_checked_at,"
												   + "EXTRACT(EPOCH FROM (clock_timestamp()-clock_checked_at)) AS clock_age_seconds,"
												   + "EXTRACT(EPOCH FROM (clock_blocked_at-clock_checked_at)) AS incident_gap_seconds "
												   + "FROM target_guard WHERE tenant_id=? AND target_id=?", tenant,
										   target);
			Instant checked = ((java.sql.Timestamp) observation.get("clock_checked_at")).toInstant();
			if(checked.isAfter(before))
			{
				return;
			}
			if("TIME_BLOCKED".equals(observation.get("state")))
			{
				throw new AssertionError("Gate clock safety blocked during startup; activeElapsedMillis="
												 + TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started)
												 + "; observation=" + observation);
			}
			Thread.sleep(200);
		}
		throw new AssertionError(
				"Gate clock did not advance during startup; activeElapsedMillis=" + TimeUnit.NANOSECONDS.toMillis(
						System.nanoTime() - started) + "; observation=" + observation);
	}

	/**
	 * 로컬 시험용 빈 포트를 조회한다.
	 *
	 * @return 할당 후 해제된 포트
	 */
	private static int freePort()
	{
		try(ServerSocket socket = new ServerSocket(0))
		{
			return socket.getLocalPort();
		}
		catch(Exception e)
		{
			throw new IllegalStateException(e);
		}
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
		catch(Exception e)
		{
			throw new IllegalStateException(e);
		}
	}

	/**
	 * 시험 프로세스를 종료하고 필요하면 강제 종료한다.
	 *
	 * @param process 종료할 프로세스, 없으면 null
	 * @throws Exception 종료 확인에 실패했을 때
	 */
	private static void stop(Process process) throws Exception
	{
		if(process != null)
		{
			process.destroy();
			if(!process.waitFor(5, TimeUnit.SECONDS))
			{
				process.destroyForcibly().waitFor(5, TimeUnit.SECONDS);
			}
		}
	}

	/**
	 * Chrome DevTools WebSocket을 이용한 브라우저 시험 제어기.
	 *
	 * @author changyeob lee(surisuri)
	 * @version 1.0 2026-11-03
	 */
	private final class DevTools implements AutoCloseable, WebSocket.Listener
	{
		/**
		 * DevTools 명령 식별자 생성 순번.
		 */
		private final AtomicInteger sequence = new AtomicInteger();
		/**
		 * 응답을 기다리는 DevTools 명령 목록.
		 */
		private final ConcurrentHashMap<Integer, CompletableFuture<JsonNode>> pending = new ConcurrentHashMap<>();
		/**
		 * 분할 수신된 WebSocket 메시지 조각.
		 */
		private final StringBuilder fragments = new StringBuilder();
		/**
		 * Chrome DevTools와 통신하는 WebSocket 연결.
		 */
		private final WebSocket socket;
		/**
		 * Chrome 디버깅 대상의 WebSocket 주소.
		 */
		private final URI debuggerUri;
		/**
		 * 관찰된 WebSocket 종료 코드.
		 */
		private volatile Integer closeCode;
		/**
		 * 관찰된 DevTools 연결 오류 유형.
		 */
		private volatile String socketError;

		/**
		 * 지정된 디버깅 대상에 WebSocket으로 연결한다.
		 *
		 * @param url Chrome 디버깅 대상 주소
		 * @throws Exception 연결을 열지 못했을 때
		 */
		DevTools(String url) throws Exception
		{
			debuggerUri = URI.create(url);
			socket = http.newWebSocketBuilder().buildAsync(debuggerUri, this).get(5, TimeUnit.SECONDS);
		}

		/**
		 * {@inheritDoc}
		 */
		@Override
		public void onOpen(WebSocket ws)
		{
			ws.request(1);
		}

		/**
		 * {@inheritDoc}
		 */
		@Override
		public CompletionStage<?> onText(WebSocket ws, CharSequence data, boolean last)
		{
			fragments.append(data);
			if(last)
			{
				try
				{
					JsonNode message = json.readTree(fragments.toString());
					CompletableFuture<JsonNode> future = pending.remove(message.path("id").asInt());
					if(future != null)
					{
						future.complete(message);
					}
				}
				catch(Exception e)
				{
					throw new IllegalStateException(e);
				}
				fragments.setLength(0);
			}
			ws.request(1);
			return null;
		}

		/**
		 * {@inheritDoc}
		 */
		@Override
		public CompletionStage<?> onClose(WebSocket ws, int statusCode, String reason)
		{
			closeCode = statusCode;
			pending.values().forEach(
					future -> future.completeExceptionally(new IllegalStateException("DevTools socket closed")));
			return null;
		}

		/**
		 * {@inheritDoc}
		 */
		@Override
		public void onError(WebSocket ws, Throwable error)
		{
			socketError = error.getClass().getSimpleName();
			pending.values().forEach(future -> future.completeExceptionally(error));
		}

		/**
		 * DevTools 명령을 보내고 응답을 기다린다.
		 *
		 * @param method DevTools 명령 이름
		 * @param params 명령 매개변수
		 * @return 명령 응답 JSON
		 * @throws Exception 전송 또는 응답에 실패했을 때
		 */
		JsonNode command(String method, JsonNode params) throws Exception
		{
			int id = sequence.incrementAndGet();
			var promise = new CompletableFuture<JsonNode>();
			pending.put(id, promise);
			var command = json.createObjectNode();
			command.put("id", id);
			command.put("method", method);
			command.set("params", params);
			try
			{
				socket.sendText(json.writeValueAsString(command), true).get(5, TimeUnit.SECONDS);
				JsonNode result = promise.get(5, TimeUnit.SECONDS);
				if(result.has("error"))
				{
					throw new IllegalStateException(result.path("error").toString());
				}
				return result;
			}
			catch(java.util.concurrent.ExecutionException failure)
			{
				throw new IllegalStateException(
						"Chrome DevTools communication failed; browserAlive=" + (browser != null && browser.isAlive())
								+ ", closeCode=" + closeCode + ", socketError=" + socketError + ", debugger="
								+ debuggerStatus(), failure);
			}
			finally
			{
				pending.remove(id);
			}
		}

		/**
		 * 민감한 URL을 출력하지 않고 디버깅 대상이 Chrome에 남아 있는지만 확인한다.
		 *
		 * @return 디버깅 대상의 존재 여부 또는 진단 실패 유형
		 */
		private String debuggerStatus()
		{
			try
			{
				URI list = new URI("http", null, debuggerUri.getHost(), debuggerUri.getPort(), "/json/list", null,
								   null);
				var response = http.send(HttpRequest.newBuilder(list).timeout(Duration.ofSeconds(2)).GET().build(),
										 HttpResponse.BodyHandlers.ofString());
				if(response.statusCode() != 200)
				{
					return "http-" + response.statusCode();
				}
				JsonNode pages = json.readTree(response.body());
				if(!pages.isArray())
				{
					return "invalid-response";
				}
				boolean targetPresent = false;
				for(JsonNode page : pages)
				{
					if(debuggerUri.toString().equals(page.path("webSocketDebuggerUrl").asText()))
					{
						targetPresent = true;
					}
				}
				return "targetPresent=" + targetPresent + ", targets=" + pages.size();
			}
			catch(InterruptedException interrupted)
			{
				Thread.currentThread().interrupt();
				return "interrupted";
			}
			catch(Exception diagnosticFailure)
			{
				return "unavailable:" + diagnosticFailure.getClass().getSimpleName();
			}
		}

		/**
		 * 브라우저 문맥에서 표현식을 실행한다.
		 *
		 * @param expression 실행할 JavaScript 표현식
		 * @return 표현식 결과 문자열
		 * @throws Exception 명령 실행 또는 평가에 실패했을 때
		 */
		String evaluate(String expression) throws Exception
		{
			var params = json.createObjectNode();
			params.put("expression", expression);
			params.put("returnByValue", true);
			JsonNode result = command("Runtime.evaluate", params).path("result");
			if(result.has("exceptionDetails"))
			{
				throw new IllegalStateException("browser evaluation failed: " + result.path("exceptionDetails")
						.path("text").asText());
			}
			return result.path("result").path("value").asText();
		}

		/**
		 * {@inheritDoc}
		 */
		@Override
		public void close()
		{
			socket.abort();
		}
	}
}
