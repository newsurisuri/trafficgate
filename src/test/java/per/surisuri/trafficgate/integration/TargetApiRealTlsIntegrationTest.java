/*
 * @(#)TargetApiRealTlsIntegrationTest.java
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

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import per.surisuri.trafficgate.application.queue.AdmissionService;
import per.surisuri.trafficgate.application.queue.QueueCoordinator;
import per.surisuri.trafficgate.application.queue.QueueWorker;
import per.surisuri.trafficgate.common.tenant.TenantContext;
import per.surisuri.trafficgate.external.redis.QueueRedisKeys;
import per.surisuri.trafficgate.external.security.GateRouteSigner;
import tools.jackson.databind.ObjectMapper;

import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLHandshakeException;
import javax.net.ssl.TrustManagerFactory;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyStore;
import java.security.MessageDigest;
import java.time.Duration;
import java.time.Instant;
import java.util.HexFormat;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * 로컬 TLS 연결에서 대상 서버의 인증과 입장 API를 검증한다.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-11
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT, properties = {"trafficgate.public.route-key-id=test-key", "trafficgate.public.route-signing-key=AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=", "trafficgate.public.visitor-hmac-key=AQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQE=", "trafficgate.security.code-encryption-key=AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=", "trafficgate.worker.auto-promote=false", "trafficgate.worker.health-validity-seconds=120", "trafficgate.target.require-https=true", "server.forward-headers-strategy=none"})
@EnabledIfEnvironmentVariable(named = "TRAFFICGATE_INTEGRATION_TESTS", matches = "true")
@EnabledIfEnvironmentVariable(named = "TRAFFICGATE_TLS_TESTS", matches = "true")
class TargetApiRealTlsIntegrationTest
{
	/**
	 * 시험용 서비스 인증 비밀.
	 */
	private static final String SERVICE_SECRET = "synthetic-tls-service-secret-for-test-123456";
	/**
	 * 임시 키 저장소에만 사용할 시험용 비밀번호.
	 */
	private static final char[] KEY_PASSWORD = "synthetic-test-only".toCharArray();
	/**
	 * 임시 인증서 저장 디렉터리.
	 */
	private static Path certificateDirectory;
	/**
	 * 임시 서버 키 저장소.
	 */
	private static Path keyStorePath;
	/**
	 * 시험에 사용할 DB 접근 템플릿.
	 */
	@Autowired
	private JdbcTemplate jdbc;
	/**
	 * 시험에 사용할 Redis 접근 템플릿.
	 */
	@Autowired
	private StringRedisTemplate redis;
	/**
	 * 시험 대상의 건강 확인 작업자.
	 */
	@Autowired
	private QueueWorker worker;
	/**
	 * 시험 방문자의 대기열 조정자.
	 */
	@Autowired
	private QueueCoordinator coordinator;
	/**
	 * 시험 방문자의 입장 처리 서비스.
	 */
	@Autowired
	private AdmissionService admissions;
	/**
	 * 시험용 공개 경로 토큰 서명기.
	 */
	@Autowired
	private GateRouteSigner signer;
	/**
	 * 시험 응답의 JSON 처리기.
	 */
	@Autowired
	private ObjectMapper json;
	/**
	 * TLS 서버에 할당된 로컬 포트.
	 */
	@LocalServerPort
	private int port;
	/**
	 * 시험 대상의 테넌트 식별자.
	 */
	private String tenant;
	/**
	 * 시험 대상 식별자.
	 */
	private String target;
	/**
	 * 시험용 입장 항목 식별자.
	 */
	private UUID entry;
	/**
	 * 시험용 대상 API 경로.
	 */
	private String targetPath;
	/**
	 * 시험용 입장 코드.
	 */
	private String code;

	/**
	 * 로컬 저장소를 확인하고 시험용 TLS 서버 인증서를 생성한다.
	 *
	 * @param registry 동적 속성 등록기
	 * @throws Exception 인증서 생성 또는 설정에 실패했을 때
	 */
	@DynamicPropertySource
	static void configure(DynamicPropertyRegistry registry) throws Exception
	{
		String db = System.getenv().getOrDefault("TRAFFICGATE_POSTGRES_URL", "jdbc:postgresql://127.0.0.1:5432/trafficgate");
		String redisHost = System.getenv().getOrDefault("TRAFFICGATE_REDIS_HOST", "127.0.0.1");
		if(!db.matches("jdbc:postgresql://127\\.0\\.0\\.1:[0-9]{1,5}/[A-Za-z0-9_-]+") || !redisHost.equals("127.0.0.1"))
		{
			throw new IllegalStateException("TLS integration test requires local dependencies");
		}
		certificateDirectory = Files.createTempDirectory("trafficgate-tls-test-");
		keyStorePath = certificateDirectory.resolve("server.p12");
		Path keytool = Path.of(System.getProperty("java.home"), "bin", "keytool");
		Process process = new ProcessBuilder(keytool.toString(), "-genkeypair", "-alias", "gate", "-keyalg", "EC", "-groupname", "secp256r1", "-validity", "1", "-dname", "CN=localhost", "-ext", "SAN=dns:localhost", "-storetype", "PKCS12", "-keystore", keyStorePath.toString(), "-storepass", new String(KEY_PASSWORD), "-keypass", new String(KEY_PASSWORD), "-noprompt").redirectOutput(ProcessBuilder.Redirect.DISCARD).redirectError(ProcessBuilder.Redirect.DISCARD).start();
		if(!process.waitFor(20, TimeUnit.SECONDS))
		{
			process.destroyForcibly().waitFor(5, TimeUnit.SECONDS);
			throw new IllegalStateException("test certificate generation timed out");
		}
		if(process.exitValue() != 0)
		{
			throw new IllegalStateException("test certificate generation failed");
		}
		registry.add("server.ssl.key-store", () -> keyStorePath.toUri().toString());
		registry.add("server.ssl.key-store-password", () -> new String(KEY_PASSWORD));
		registry.add("server.ssl.key-store-type", () -> "PKCS12");
	}

	/**
	 * 시험 대상과 대상 서비스 키, 입장 코드를 준비한다.
	 *
	 * @throws Exception 시험 자료 준비에 실패했을 때
	 */
	@BeforeEach
	void setup() throws Exception
	{
		tenant = UUID.randomUUID().toString();
		target = UUID.randomUUID().toString();
		UUID route = UUID.randomUUID();
		jdbc.update("INSERT INTO target_guard (tenant_id, target_id, capacity) VALUES (?, ?, 1)", tenant, target);
		jdbc.update("INSERT INTO public_gate_route (tenant_id, target_id, route_id) VALUES (?, ?, ?)", tenant, target, route);
		String digest = HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(SERVICE_SECRET.getBytes(StandardCharsets.UTF_8)));
		jdbc.update("INSERT INTO target_service_key (tenant_id, target_id, service_id, key_id, secret_hash) VALUES (?, ?, ?, ?, ?)", tenant, target, "shop", "key-1", digest);
		worker.runTenantOnce(tenant);
		TenantContext.set(tenant);
		try
		{
			entry = coordinator.register(target, "visitor-a");
			coordinator.dispatchNext(target);
			assertThat(coordinator.promoteNext(target)).contains(entry);
			coordinator.dispatchNext(target);
			code = admissions.claim(target, entry, "visitor-a", "claim-key").code();
		}
		finally
		{
			TenantContext.clear();
		}
		targetPath = "/api/v1/gates/" + signer.issue(tenant, target, route, Instant.now().plusSeconds(600)) + "/target";
	}

	/**
	 * 시험에서 생성한 테넌트의 DB·Redis 자료를 정리한다.
	 */
	@AfterEach
	void cleanup()
	{
		TenantContext.clear();
		if(tenant == null || target == null)
		{
			return;
		}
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
	}

	/**
	 * 시험용 인증서와 임시 디렉터리를 제거한다.
	 *
	 * @throws Exception 임시 파일 정리에 실패했을 때
	 */
	@AfterAll
	static void removeCertificate() throws Exception
	{
		if(keyStorePath != null)
		{
			Files.deleteIfExists(keyStorePath);
		}
		if(certificateDirectory != null)
		{
			Files.deleteIfExists(certificateDirectory);
		}
	}

	/**
	 * 신뢰된 localhost TLS에서 입장 API가 동작하고 신뢰·호스트 검증 실패는 차단되는지 확인한다.
	 *
	 * @throws Exception TLS 연결 또는 시험 요청에 실패했을 때
	 */
	@Test
	void trustedTlsExchangesVerifiesAndReleasesWhileInvalidTrustOrHostFails() throws Exception
	{
		HttpClient trusted = trustedClient();
		URI wrongHost = URI.create("https://127.0.0.1:" + port + targetPath + "/codes/exchange");
		HttpRequest wrongHostRequest = HttpRequest.newBuilder(wrongHost).timeout(Duration.ofSeconds(5)).POST(HttpRequest.BodyPublishers.ofString("{}")).build();
		assertThatThrownBy(() -> trusted.send(wrongHostRequest, HttpResponse.BodyHandlers.discarding())).isInstanceOf(SSLHandshakeException.class);
		URI validHost = URI.create("https://localhost:" + port + targetPath + "/codes/exchange");
		HttpRequest untrustedRequest = HttpRequest.newBuilder(validHost).timeout(Duration.ofSeconds(5)).POST(HttpRequest.BodyPublishers.ofString("{}")).build();
		assertThatThrownBy(() -> HttpClient.newHttpClient().send(untrustedRequest, HttpResponse.BodyHandlers.discarding())).isInstanceOf(SSLHandshakeException.class);

		HttpResponse<String> exchanged = post(trusted, "/codes/exchange", "{\"code\":\"" + code + "\"}", true);
		assertThat(exchanged.statusCode()).isEqualTo(200);
		assertThat(json.readTree(exchanged.body()).path("data").path("admissionId").asText()).isEqualTo(entry.toString());
		assertThat(post(trusted, "/admissions/" + entry + "/verify", "", false).statusCode()).isEqualTo(200);
		assertThat(post(trusted, "/admissions/" + entry + "/release", "", false).statusCode()).isEqualTo(200);
		assertThat(post(trusted, "/admissions/" + entry + "/verify", "", false).statusCode()).isEqualTo(403);
	}

	/**
	 * 생성한 인증서만 신뢰하는 TLS 클라이언트를 만든다.
	 *
	 * @return 호스트 이름 검증이 활성화된 시험용 HTTP 클라이언트
	 * @throws Exception 신뢰 저장소 또는 TLS 설정에 실패했을 때
	 */
	private static HttpClient trustedClient() throws Exception
	{
		KeyStore serverKeys = KeyStore.getInstance("PKCS12");
		try(var input = Files.newInputStream(keyStorePath))
		{
			serverKeys.load(input, KEY_PASSWORD);
		}
		KeyStore trust = KeyStore.getInstance("PKCS12");
		trust.load(null, null);
		trust.setCertificateEntry("gate", serverKeys.getCertificate("gate"));
		TrustManagerFactory factory = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
		factory.init(trust);
		SSLContext context = SSLContext.getInstance("TLS");
		context.init(null, factory.getTrustManagers(), null);
		return HttpClient.newBuilder().sslContext(context).connectTimeout(Duration.ofSeconds(5)).build();
	}

	/**
	 * 시험 대상 서비스 자격으로 HTTPS 요청을 보낸다.
	 *
	 * @param client   인증서를 신뢰하는 HTTP 클라이언트
	 * @param suffix   대상 API 경로 접미사
	 * @param body     요청 본문
	 * @param exchange 코드 교환 요청 여부
	 * @return HTTPS 응답
	 * @throws Exception 요청을 전송하지 못했을 때
	 */
	private HttpResponse<String> post(HttpClient client, String suffix, String body, boolean exchange) throws Exception
	{
		var request = HttpRequest.newBuilder(URI.create("https://localhost:" + port + targetPath
				                                                + suffix)).timeout(Duration.ofSeconds(5)).header("Authorization",
		                                                                                                         "Bearer "
				                                                                                                         + SERVICE_SECRET).header("X-TrafficGate-Service", "shop").header("X-TrafficGate-Key-Id", "key-1").header("Content-Type", "application/json");
		if(exchange)
		{
			request.header("Idempotency-Key", "tls-exchange-key");
		}
		return client.send(request.POST(HttpRequest.BodyPublishers.ofString(body)).build(), HttpResponse.BodyHandlers.ofString());
	}
}
