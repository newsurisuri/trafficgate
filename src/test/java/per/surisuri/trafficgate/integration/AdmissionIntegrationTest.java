/*
 * @(#)AdmissionIntegrationTest.java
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
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.support.TransactionTemplate;
import per.surisuri.trafficgate.application.queue.AdmissionService;
import per.surisuri.trafficgate.application.queue.QueueCoordinator;
import per.surisuri.trafficgate.application.queue.QueueRecoveryService;
import per.surisuri.trafficgate.application.queue.QueueWorker;
import per.surisuri.trafficgate.application.queue.TargetAuthenticationException;
import per.surisuri.trafficgate.application.queue.TargetAuthenticationService;
import per.surisuri.trafficgate.common.tenant.TenantContext;
import per.surisuri.trafficgate.domain.queue.AdmissionStatePort;
import per.surisuri.trafficgate.domain.queue.EAdmissionEligibility;
import per.surisuri.trafficgate.domain.queue.QueueProjectionInconsistentException;
import per.surisuri.trafficgate.external.redis.QueueRedisKeys;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.sql.Timestamp;
import java.util.HexFormat;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

/**
 * 입장 처리의 DB·Redis 통합 동작을 검증한다.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-03
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.NONE, properties = "trafficgate.security.code-encryption-key=AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=")
@EnabledIfEnvironmentVariable(named = "TRAFFICGATE_INTEGRATION_TESTS", matches = "true")
class AdmissionIntegrationTest
{
	/**
	 * 시험용 대상 서비스 비밀.
	 */
	private static final String SERVICE_SECRET = "synthetic-service-secret-for-test-only-123456";
	/**
	 * 입장 발급·교환·검증 서비스.
	 */
	@Autowired
	private AdmissionService admissions;
	/**
	 * 입장 상태 저장소 계약.
	 */
	@Autowired
	private AdmissionStatePort admissionState;
	/**
	 * 대상 서버 자격 인증 서비스.
	 */
	@Autowired
	private TargetAuthenticationService targetAuthentication;
	/**
	 * 대기열 등록·조회·승격 조정자.
	 */
	@Autowired
	private QueueCoordinator coordinator;
	/**
	 * 대기열 건강 확인과 복구 서비스.
	 */
	@Autowired
	private QueueRecoveryService recovery;
	/**
	 * 대기열 대상 처리 작업자.
	 */
	@Autowired
	private QueueWorker worker;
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
	 * 시험의 DB 트랜잭션 실행기.
	 */
	@Autowired
	private TransactionTemplate transactions;
	/**
	 * 시험 대상이 속한 테넌트 식별자.
	 */
	private String tenant;
	/**
	 * 시험 대상 식별자.
	 */
	private String target;
	/**
	 * 시험용 대기열 항목 식별자.
	 */
	private UUID entry;

	/**
	 * 시험에 사용할 대상, 서비스 키 및 저장소 상태를 준비한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@BeforeEach
	void setUp() throws Exception
	{
		tenant = UUID.randomUUID().toString();
		target = UUID.randomUUID().toString();
		jdbc.update("INSERT INTO target_guard (tenant_id, target_id, capacity) VALUES (?, ?, 1)", tenant, target);
		jdbc.update(
				"INSERT INTO target_service_key (tenant_id, target_id, service_id, key_id, secret_hash) VALUES (?, ?, ?, ?, ?)",
				tenant, target, "shop", "key-1", HexFormat.of().formatHex(
						MessageDigest.getInstance("SHA-256").digest(SERVICE_SECRET.getBytes(StandardCharsets.UTF_8))));
		worker.runTenantOnce(tenant);
		TenantContext.set(tenant);
		entry = coordinator.register(target, "visitor-a");
		coordinator.dispatchNext(target);
		assertThat(coordinator.promoteNext(target)).contains(entry);
		coordinator.dispatchNext(target);
	}

	/**
	 * 시험 테넌트 문맥과 저장소 자료를 정리한다.
	 */
	@AfterEach
	void cleanUp()
	{
		TenantContext.clear();
		for(long epoch = 1; epoch <= 8; epoch++)
		{
			QueueRedisKeys keys = QueueRedisKeys.of(tenant, target, epoch);
			redis.delete(List.of(keys.metadata(), keys.waiting()));
		}
		jdbc.update("DELETE FROM queue_recovery_event WHERE tenant_id = ? AND target_id = ?", tenant, target);
		jdbc.update("DELETE FROM queue_outbox WHERE tenant_id = ? AND target_id = ?", tenant, target);
		jdbc.update("DELETE FROM queue_entry WHERE tenant_id = ? AND target_id = ?", tenant, target);
		jdbc.update("DELETE FROM target_service_key WHERE tenant_id = ? AND target_id = ?", tenant, target);
		jdbc.update("DELETE FROM target_guard WHERE tenant_id = ? AND target_id = ?", tenant, target);
	}

	/**
	 * 입장 코드 발급·교환·검증의 신원 결합과 멱등성을 검증한다.
	 */
	@Test
	void claimExchangeAndVerifyAreBoundToIdentityAndAreIdempotent()
	{
		var first = admissions.claim(target, entry, "visitor-a", "claim-key");
		var retry = admissions.claim(target, entry, "visitor-a", "claim-key");
		assertThat(retry).isEqualTo(first);
		assertThatThrownBy(() -> admissions.claim(target, entry, "visitor-b", "claim-key")).isInstanceOf(
				IllegalStateException.class);
		assertThatThrownBy(() -> admissions.claim(target, entry, "visitor-a", "other-key")).isInstanceOf(
				IllegalStateException.class);
		assertThat(jdbc.queryForObject(
				"SELECT code_ciphertext FROM queue_entry WHERE tenant_id = ? AND target_id = ? AND id = ?",
				String.class, tenant, target, entry)).doesNotContain(first.code());
		var active = admissions.exchange(target, "shop", "key-1", SERVICE_SECRET, first.code(), "exchange-key");
		assertThat(active.admissionId()).isEqualTo(entry);
		assertThatThrownBy(() -> admissions.claim(target, entry, "visitor-a", "claim-key")).isInstanceOf(
				IllegalStateException.class);
		assertThat(
				admissions.exchange(target, "shop", "key-1", SERVICE_SECRET, first.code(), "exchange-key")).isEqualTo(
				active);
		assertThatThrownBy(() -> admissions.exchange(target, "shop", "key-1", SERVICE_SECRET, first.code(),
													 "other-key")).isInstanceOf(IllegalStateException.class);
		assertThat(admissions.verify(target, "shop", "key-1", SERVICE_SECRET, entry)).isEqualTo(active);
		assertThatThrownBy(
				() -> admissions.verify(target, "shop", "key-1", "wrong-secret-that-is-long-enough-for-this-test",
										entry)).isInstanceOf(IllegalStateException.class);
		TenantContext.set(UUID.randomUUID().toString());
		assertThatThrownBy(() -> admissions.verify(target, "shop", "key-1", SERVICE_SECRET, entry)).isInstanceOf(
				IllegalStateException.class);
	}

	/**
	 * 입장 자격별 상태와 기한 규칙이 구분되는지 검증한다.
	 */
	@Test
	void eligibilityModesKeepTheirSeparateDeadlineAndStatusRules()
	{
		jdbc.update("UPDATE target_guard SET health_valid_until = clock_timestamp() + interval '1 minute' "
							+ "WHERE tenant_id = ? AND target_id = ?", tenant, target);
		assertThat(eligible(EAdmissionEligibility.CLAIM)).isFalse();
		assertThat(eligible(EAdmissionEligibility.ACTIVE)).isFalse();
		assertThat(eligible(EAdmissionEligibility.RETRY)).isFalse();

		String code = admissions.claim(target, entry, "visitor-a", "claim-key").code();
		assertThat(eligible(EAdmissionEligibility.CLAIM)).isTrue();
		assertThat(eligible(EAdmissionEligibility.ACTIVE)).isFalse();
		assertThat(eligible(EAdmissionEligibility.RETRY)).isFalse();

		admissions.exchange(target, "shop", "key-1", SERVICE_SECRET, code, "exchange-key");
		assertThat(eligible(EAdmissionEligibility.CLAIM)).isFalse();
		assertThat(eligible(EAdmissionEligibility.ACTIVE)).isTrue();
		assertThat(eligible(EAdmissionEligibility.RETRY)).isTrue();

		jdbc.update("UPDATE queue_entry SET exchange_result_until = clock_timestamp() - interval '1 second' "
							+ "WHERE tenant_id = ? AND target_id = ? AND id = ?", tenant, target, entry);
		assertThat(eligible(EAdmissionEligibility.ACTIVE)).isTrue();
		assertThat(eligible(EAdmissionEligibility.RETRY)).isFalse();
		jdbc.update("UPDATE queue_entry SET active_until = clock_timestamp() - interval '1 second' "
							+ "WHERE tenant_id = ? AND target_id = ? AND id = ?", tenant, target, entry);
		assertThat(eligible(EAdmissionEligibility.ACTIVE)).isFalse();
		assertThat(eligible(EAdmissionEligibility.RETRY)).isFalse();
	}

	/**
	 * 지정한 입장 자격을 현재 시험 상태에서 확인한다.
	 *
	 * @param eligibility 검사할 자격 조건
	 * @return 자격을 만족하면 true
	 */
	private boolean eligible(EAdmissionEligibility eligibility)
	{
		Long epoch = jdbc.queryForObject("SELECT epoch FROM target_guard WHERE tenant_id = ? AND target_id = ?",
										 Long.class, tenant, target);
		return Boolean.TRUE.equals(transactions.execute(
				status -> admissionState.eligible(tenant, target, entry.toString(), epoch, eligibility)));
	}

	/**
	 * 발급·코드 기한이 지나면 입장할 수 없고 만료 처리가 정원을 반환하는지 검증한다.
	 */
	@Test
	void expiredClaimAndCodeCannotActivateAndExpirationReleasesCapacity()
	{
		jdbc.update(
				"UPDATE queue_entry SET claim_until = clock_timestamp() - interval '1 second' WHERE tenant_id = ? AND target_id = ? AND id = ?",
				tenant, target, entry);
		assertThatThrownBy(() -> admissions.claim(target, entry, "visitor-a", "claim-key")).isInstanceOf(
				IllegalStateException.class);
		assertThat(admissions.expireDue(target)).isEqualTo(1);
		assertThat(
				jdbc.queryForObject("SELECT status FROM queue_entry WHERE tenant_id = ? AND target_id = ? AND id = ?",
									String.class, tenant, target, entry)).isEqualTo("EXPIRED");
	}

	/**
	 * 작업자가 기한 지난 예약을 자동으로 만료하는지 검증한다.
	 */
	@Test
	void workerAutomaticallyExpiresOverdueReservations()
	{
		jdbc.update(
				"UPDATE queue_entry SET claim_until = clock_timestamp() - interval '1 second' WHERE tenant_id = ? AND target_id = ? AND id = ?",
				tenant, target, entry);
		TenantContext.clear();
		worker.runTenantOnce(tenant);
		assertThat(
				jdbc.queryForObject("SELECT status FROM queue_entry WHERE tenant_id = ? AND target_id = ? AND id = ?",
									String.class, tenant, target, entry)).isEqualTo("EXPIRED");
	}

	/**
	 * 교환 기한 또는 대상 건강 기한이 만료되면 요청을 거부하는지 검증한다.
	 */
	@Test
	void expiredExchangeWindowAndExpiredHealthFailClosed()
	{
		var claim = admissions.claim(target, entry, "visitor-a", "claim-key");
		jdbc.update(
				"UPDATE queue_entry SET exchange_until = clock_timestamp() - interval '1 second' WHERE tenant_id = ? AND target_id = ? AND id = ?",
				tenant, target, entry);
		assertThatThrownBy(() -> admissions.exchange(target, "shop", "key-1", SERVICE_SECRET, claim.code(),
													 "exchange-key")).isInstanceOf(IllegalStateException.class);
		assertThat(admissions.expireDue(target)).isEqualTo(1);
	}

	/**
	 * 대상 건강 기한이 만료되면 코드 발급과 교환을 차단하는지 검증한다.
	 */
	@Test
	void expiredHealthBlocksClaimAndExchange()
	{
		jdbc.update(
				"UPDATE target_guard SET health_valid_until = clock_timestamp() - interval '1 second' WHERE tenant_id = ? AND target_id = ?",
				tenant, target);
		assertThatThrownBy(() -> admissions.claim(target, entry, "visitor-a", "claim-key")).isInstanceOf(
				IllegalStateException.class);
		jdbc.update(
				"UPDATE target_guard SET health_valid_until = clock_timestamp() + interval '30 seconds' WHERE tenant_id = ? AND target_id = ?",
				tenant, target);
		String code = admissions.claim(target, entry, "visitor-a", "claim-key").code();
		jdbc.update(
				"UPDATE target_guard SET health_valid_until = clock_timestamp() - interval '1 second' WHERE tenant_id = ? AND target_id = ?",
				tenant, target);
		assertThatThrownBy(
				() -> admissions.exchange(target, "shop", "key-1", SERVICE_SECRET, code, "exchange-key")).isInstanceOf(
				IllegalStateException.class);
	}

	/**
	 * 코드 발급 기한이 끝나도 이미 발급된 코드의 원래 교환 기한이 유지되는지 검증한다.
	 */
	@Test
	void successfulClaimKeepsItsOriginalExchangeDeadlineAfterClaimWindowCloses()
	{
		var initial = admissions.claim(target, entry, "visitor-a", "claim-key");
		jdbc.update(
				"UPDATE queue_entry SET claim_until = clock_timestamp() - interval '1 second' WHERE tenant_id = ? AND target_id = ? AND id = ?",
				tenant, target, entry);
		assertThat(admissions.claim(target, entry, "visitor-a", "claim-key")).isEqualTo(initial);
		assertThat(admissions.exchange(target, "shop", "key-1", SERVICE_SECRET, initial.code(), "exchange-key")
						   .admissionId()).isEqualTo(entry);
	}

	/**
	 * 이용 시간이 코드 교환 시 시작되고 이후 검증으로 초기화되지 않는지 검증한다.
	 */
	@Test
	void admissionTimeStartsAtExchangeAndDoesNotRestartOnLaterVerification()
	{
		jdbc.update(
				"UPDATE target_guard SET use_seconds = 3, health_valid_until = clock_timestamp() + interval '30 seconds' "
						+ "WHERE tenant_id = ? AND target_id = ?", tenant, target);
		String code = admissions.claim(target, entry, "visitor-a", "claim-key").code();
		var exchanged = admissions.exchange(target, "shop", "key-1", SERVICE_SECRET, code, "exchange-key");

		assertThat(jdbc.queryForObject("SELECT active_until > clock_timestamp() AND "
											   + "active_until <= clock_timestamp() + interval '3 seconds' FROM queue_entry "
											   + "WHERE tenant_id = ? AND target_id = ? AND id = ?", Boolean.class,
									   tenant, target, entry)).isTrue();
		assertThat(admissions.verify(target, "shop", "key-1", SERVICE_SECRET, entry)).isEqualTo(exchanged);
		assertThat(admissions.exchange(target, "shop", "key-1", SERVICE_SECRET, code, "exchange-key")).isEqualTo(
				exchanged);

		await().atMost(8, TimeUnit.SECONDS).until(() -> Boolean.TRUE.equals(jdbc.queryForObject(
				"SELECT active_until <= clock_timestamp() FROM queue_entry WHERE tenant_id = ? AND target_id = ? AND id = ?",
				Boolean.class, tenant, target, entry)));
		assertThat(jdbc.queryForObject("SELECT health_valid_until > clock_timestamp() FROM target_guard "
											   + "WHERE tenant_id = ? AND target_id = ?", Boolean.class, tenant,
									   target)).isTrue();
		assertThatThrownBy(() -> admissions.verify(target, "shop", "key-1", SERVICE_SECRET, entry)).isInstanceOf(
				IllegalStateException.class);
		assertThat(admissions.expireDue(target)).isEqualTo(1);
	}

	/**
	 * 다른 인가 서비스가 기존 교환 결과를 재조회하지 못하는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void anotherAuthorizedServiceCannotRecoverAnExchangeResult() throws Exception
	{
		String otherSecret = "synthetic-second-service-secret-for-test-only";
		jdbc.update(
				"INSERT INTO target_service_key (tenant_id, target_id, service_id, key_id, secret_hash) VALUES (?, ?, ?, ?, ?)",
				tenant, target, "other-shop", "key-2", HexFormat.of().formatHex(
						MessageDigest.getInstance("SHA-256").digest(otherSecret.getBytes(StandardCharsets.UTF_8))));
		String code = admissions.claim(target, entry, "visitor-a", "claim-key").code();
		admissions.exchange(target, "shop", "key-1", SERVICE_SECRET, code, "exchange-key");
		assertThatThrownBy(() -> admissions.exchange(target, "other-shop", "key-2", otherSecret, code,
													 "exchange-key")).isInstanceOf(IllegalStateException.class);
		assertThat(admissions.verify(target, "other-shop", "key-2", otherSecret, entry).admissionId()).isEqualTo(entry);
	}

	/**
	 * Redis 유실 시 코드 교환과 입장 검증을 차단하는지 검증한다.
	 */
	@Test
	void redisLossBlocksExchangeAndVerify()
	{
		var claim = admissions.claim(target, entry, "visitor-a", "claim-key");
		long epoch = jdbc.queryForObject("SELECT epoch FROM target_guard WHERE tenant_id = ? AND target_id = ?",
										 Long.class, tenant, target);
		QueueRedisKeys keys = QueueRedisKeys.of(tenant, target, epoch);
		redis.delete(keys.metadata());
		assertThatThrownBy(() -> admissions.exchange(target, "shop", "key-1", SERVICE_SECRET, claim.code(),
													 "exchange-key")).isInstanceOf(IllegalStateException.class);
		assertThatThrownBy(() -> admissions.verify(target, "shop", "key-1", SERVICE_SECRET, entry)).isInstanceOf(
				IllegalStateException.class);
	}

	/**
	 * Redis 메타데이터 유실 후 활성 입장 검증이 차단되고 기존 입장이 보존되는지 검증한다.
	 */
	@Test
	void activeVerificationFailsClosedAndPreservesAdmissionAfterRedisMetadataLoss()
	{
		String code = admissions.claim(target, entry, "visitor-a", "claim-key").code();
		admissions.exchange(target, "shop", "key-1", SERVICE_SECRET, code, "exchange-key");
		long epoch = jdbc.queryForObject("SELECT epoch FROM target_guard WHERE tenant_id = ? AND target_id = ?",
										 Long.class, tenant, target);
		redis.delete(QueueRedisKeys.of(tenant, target, epoch).metadata());
		assertThatThrownBy(() -> admissions.verify(target, "shop", "key-1", SERVICE_SECRET, entry)).isInstanceOf(
				IllegalStateException.class);
		TenantContext.clear();
		worker.runTenantOnce(tenant);
		TenantContext.set(tenant);
		assertThatThrownBy(() -> admissions.verify(target, "shop", "key-1", SERVICE_SECRET, entry)).isInstanceOf(
				IllegalStateException.class);
		assertThat(state()).isEqualTo("REDIS_BLOCKED");
		assertThat(
				jdbc.queryForObject("SELECT status FROM queue_entry WHERE tenant_id = ? AND target_id = ? AND id = ?",
									String.class, tenant, target, entry)).isEqualTo("ACTIVE");
	}

	/**
	 * Redis의 첫 대기 항목 유실은 RESERVED claim을 거부하고 같은 세대를 차단한다.
	 */
	@Test
	void missingRedisHeadBlocksReservedClaimAndPreservesCapacityAndDeadline()
	{
		UUID follower = coordinator.register(target, "visitor-b");
		coordinator.dispatchNext(target);
		long epoch = jdbc.queryForObject("SELECT epoch FROM target_guard WHERE tenant_id=? AND target_id=?", Long.class,
										 tenant, target);
		Timestamp reservedDeadline = jdbc.queryForObject(
				"SELECT claim_until FROM queue_entry WHERE tenant_id=? AND target_id=? AND id=?", Timestamp.class,
				tenant, target, entry);
		redis.opsForZSet().remove(QueueRedisKeys.of(tenant, target, epoch).waiting(), follower.toString());

		assertThatThrownBy(() -> admissions.claim(target, entry, "visitor-a", "claim-key")).isInstanceOf(
				QueueProjectionInconsistentException.class);
		assertThat(state()).isEqualTo("REDIS_BLOCKED");
		assertThat(jdbc.queryForObject("SELECT epoch FROM target_guard WHERE tenant_id=? AND target_id=?", Long.class,
									   tenant, target)).isEqualTo(epoch);
		assertThat(jdbc.queryForObject("SELECT capacity FROM target_guard WHERE tenant_id=? AND target_id=?",
									   Integer.class, tenant, target)).isEqualTo(1);
		assertThat(jdbc.queryForObject("SELECT claim_until FROM queue_entry WHERE tenant_id=? AND target_id=? AND id=?",
									   Timestamp.class, tenant, target, entry)).isEqualTo(reservedDeadline);
		assertThat(status(entry)).isEqualTo("RESERVED");
		assertThat(status(follower)).isEqualTo("WAITING");
	}

	/**
	 * 이미 claim된 예약도 Redis 첫 대기 항목 유실 시 교환되지 않는다.
	 */
	@Test
	void missingRedisHeadBlocksReservedExchangeAndPreservesClaimState()
	{
		String code = admissions.claim(target, entry, "visitor-a", "claim-key").code();
		UUID follower = coordinator.register(target, "visitor-b");
		coordinator.dispatchNext(target);
		long epoch = jdbc.queryForObject("SELECT epoch FROM target_guard WHERE tenant_id=? AND target_id=?", Long.class,
										 tenant, target);
		Timestamp exchangeDeadline = jdbc.queryForObject(
				"SELECT exchange_until FROM queue_entry WHERE tenant_id=? AND target_id=? AND id=?", Timestamp.class,
				tenant, target, entry);
		redis.opsForZSet().remove(QueueRedisKeys.of(tenant, target, epoch).waiting(), follower.toString());

		assertThatThrownBy(
				() -> admissions.exchange(target, "shop", "key-1", SERVICE_SECRET, code, "exchange-key")).isInstanceOf(
				QueueProjectionInconsistentException.class);
		assertThat(state()).isEqualTo("REDIS_BLOCKED");
		assertThat(
				jdbc.queryForObject("SELECT exchange_until FROM queue_entry WHERE tenant_id=? AND target_id=? AND id=?",
									Timestamp.class, tenant, target, entry)).isEqualTo(exchangeDeadline);
		assertThat(status(entry)).isEqualTo("RESERVED");
		assertThat(status(follower)).isEqualTo("WAITING");
	}

	/**
	 * ACTIVE 재검증도 Redis 선두 유실 뒤 차단되고 활성 deadline을 보존한다.
	 */
	@Test
	void missingRedisHeadBlocksActiveVerificationAndPreservesDeadline()
	{
		String code = admissions.claim(target, entry, "visitor-a", "claim-key").code();
		admissions.exchange(target, "shop", "key-1", SERVICE_SECRET, code, "exchange-key");
		UUID follower = coordinator.register(target, "visitor-b");
		coordinator.dispatchNext(target);
		long epoch = jdbc.queryForObject("SELECT epoch FROM target_guard WHERE tenant_id=? AND target_id=?", Long.class,
										 tenant, target);
		Timestamp activeDeadline = jdbc.queryForObject(
				"SELECT active_until FROM queue_entry WHERE tenant_id=? AND target_id=? AND id=?", Timestamp.class,
				tenant, target, entry);
		redis.opsForZSet().remove(QueueRedisKeys.of(tenant, target, epoch).waiting(), follower.toString());

		assertThatThrownBy(() -> admissions.verify(target, "shop", "key-1", SERVICE_SECRET, entry)).isInstanceOf(
				QueueProjectionInconsistentException.class);
		assertThat(state()).isEqualTo("REDIS_BLOCKED");
		assertThat(
				jdbc.queryForObject("SELECT active_until FROM queue_entry WHERE tenant_id=? AND target_id=? AND id=?",
									Timestamp.class, tenant, target, entry)).isEqualTo(activeDeadline);
		assertThat(status(entry)).isEqualTo("ACTIVE");
		assertThat(status(follower)).isEqualTo("WAITING");
	}

	/**
	 * 현재 테스트 대상 guard의 저장 상태를 반환한다.
	 *
	 * @return 데이터베이스에 저장된 guard 상태
	 */
	private String state()
	{
		return jdbc.queryForObject("SELECT state FROM target_guard WHERE tenant_id=? AND target_id=?", String.class,
								   tenant, target);
	}

	/**
	 * 입장 항목의 현재 상태를 반환한다.
	 *
	 * @param id 입장 항목 식별자
	 * @return 데이터베이스에 저장된 항목 상태
	 */
	private String status(UUID id)
	{
		return jdbc.queryForObject("SELECT status FROM queue_entry WHERE tenant_id=? AND target_id=? AND id=?",
								   String.class, tenant, target, id);
	}

	/**
	 * 폐기된 서비스 키와 기한 지난 교환 결과를 다시 사용할 수 없는지 검증한다.
	 */
	@Test
	void revokedServiceKeyAndExpiredResultCannotBeReused()
	{
		String code = admissions.claim(target, entry, "visitor-a", "claim-key").code();
		admissions.exchange(target, "shop", "key-1", SERVICE_SECRET, code, "exchange-key");
		jdbc.update("UPDATE target_service_key SET active = false WHERE tenant_id = ? AND target_id = ? AND key_id = ?",
					tenant, target, "key-1");
		assertThatThrownBy(() -> admissions.verify(target, "shop", "key-1", SERVICE_SECRET, entry)).isInstanceOf(
				IllegalStateException.class);
		jdbc.update("UPDATE target_service_key SET active = true WHERE tenant_id = ? AND target_id = ? AND key_id = ?",
					tenant, target, "key-1");
		jdbc.update(
				"UPDATE queue_entry SET exchange_result_until = clock_timestamp() - interval '1 second' WHERE tenant_id = ? AND target_id = ? AND id = ?",
				tenant, target, entry);
		assertThatThrownBy(
				() -> admissions.exchange(target, "shop", "key-1", SERVICE_SECRET, code, "exchange-key")).isInstanceOf(
				IllegalStateException.class);
		assertThat(admissions.verify(target, "shop", "key-1", SERVICE_SECRET, entry).admissionId()).isEqualTo(entry);
		jdbc.update(
				"UPDATE queue_entry SET active_until = clock_timestamp() - interval '1 second' WHERE tenant_id = ? AND target_id = ? AND id = ?",
				tenant, target, entry);
		assertThatThrownBy(() -> admissions.verify(target, "shop", "key-1", SERVICE_SECRET, entry)).isInstanceOf(
				IllegalStateException.class);
		assertThat(admissions.expireDue(target)).isEqualTo(1);
	}

	/**
	 * 필터 인증 후 서비스 키가 폐기되면 입장 트랜잭션에서 다시 확인하는지 검증한다.
	 */
	@Test
	void revocationAfterFilterAuthenticationIsRecheckedInAdmissionTransaction()
	{
		String code = admissions.claim(target, entry, "visitor-a", "claim-key").code();
		admissions.exchange(target, "shop", "key-1", SERVICE_SECRET, code, "exchange-key");
		targetAuthentication.authenticate(target, "shop", "key-1", SERVICE_SECRET);
		jdbc.update(
				"UPDATE target_service_key SET active = false WHERE tenant_id = ? AND target_id = ? AND key_id = 'key-1'",
				tenant, target);
		assertThatThrownBy(() -> admissions.verify(target, "shop", "key-1", SERVICE_SECRET, entry)).isInstanceOf(
				TargetAuthenticationException.class);
		assertThat(
				jdbc.queryForObject("SELECT status FROM queue_entry WHERE tenant_id = ? AND target_id = ? AND id = ?",
									String.class, tenant, target, entry)).isEqualTo("ACTIVE");
	}

	/**
	 * 복구가 교환되지 않은 암호화 코드를 제거하는지 검증한다.
	 */
	@Test
	void recoveryRemovesUnexchangedEncryptedCode()
	{
		admissions.claim(target, entry, "visitor-a", "claim-key");
		long epoch = jdbc.queryForObject("SELECT epoch FROM target_guard WHERE tenant_id = ? AND target_id = ?",
										 Long.class, tenant, target);
		// Exercise legacy recovery mechanics independently of the P1 protected-reset fence.
		jdbc.update("UPDATE target_guard SET recovery_requires_recheck=false WHERE tenant_id=? AND target_id=?", tenant,
					target);
		assertThat(recovery.beginRecovery(target, epoch, UUID.randomUUID())).isTrue();
		assertThat(jdbc.queryForObject(
				"SELECT code_ciphertext IS NULL FROM queue_entry WHERE tenant_id = ? AND target_id = ? AND id = ?",
				Boolean.class, tenant, target, entry)).isTrue();
	}

	/**
	 * 인증된 입장 종료가 멱등이며 다음 정원을 반환하는지 검증한다.
	 */
	@Test
	void authenticatedReleaseIsIdempotentAndFreesTheNextPlace()
	{
		String code = admissions.claim(target, entry, "visitor-a", "claim-key").code();
		admissions.exchange(target, "shop", "key-1", SERVICE_SECRET, code, "exchange-key");
		UUID next = coordinator.register(target, "visitor-b");
		coordinator.dispatchNext(target);
		assertThat(coordinator.promoteNext(target)).isEmpty();
		assertThatThrownBy(
				() -> admissions.release(target, "shop", "key-1", "incorrect-secret-is-long-enough-for-this-test",
										 entry)).isInstanceOf(IllegalStateException.class);
		admissions.release(target, "shop", "key-1", SERVICE_SECRET, entry);
		admissions.release(target, "shop", "key-1", SERVICE_SECRET, entry);
		assertThat(coordinator.promoteNext(target)).contains(next);
		assertThatThrownBy(() -> admissions.verify(target, "shop", "key-1", SERVICE_SECRET, entry)).isInstanceOf(
				IllegalStateException.class);
	}

	/**
	 * 복구가 진행 중인 검증을 기다리고 이후 검증을 거부하는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void recoveryWaitsForInFlightVerificationAndRejectsLaterVerification() throws Exception
	{
		String code = admissions.claim(target, entry, "visitor-a", "claim-key").code();
		admissions.exchange(target, "shop", "key-1", SERVICE_SECRET, code, "exchange-key");
		long epoch = jdbc.queryForObject("SELECT epoch FROM target_guard WHERE tenant_id = ? AND target_id = ?",
										 Long.class, tenant, target);
		// This test covers waiting for an in-flight verification on an unprotected legacy target.
		jdbc.update("UPDATE target_guard SET recovery_requires_recheck=false WHERE tenant_id=? AND target_id=?", tenant,
					target);
		CountDownLatch verified = new CountDownLatch(1);
		CountDownLatch finish = new CountDownLatch(1);
		var executor = Executors.newFixedThreadPool(2);
		try
		{
			var verification = executor.submit(() ->
											   {
												   TenantContext.set(tenant);
												   try
												   {
													   transactions.executeWithoutResult(status ->
																						 {
																							 admissions.verify(target,
																											   "shop",
																											   "key-1",
																											   SERVICE_SECRET,
																											   entry);
																							 verified.countDown();
																							 try
																							 {
																								 if(!finish.await(5,
																												  TimeUnit.SECONDS))
																								 {
																									 throw new IllegalStateException(
																											 "test timed out");
																								 }
																							 }
																							 catch(InterruptedException exception)
																							 {
																								 Thread.currentThread()
																										 .interrupt();
																								 throw new IllegalStateException(
																										 exception);
																							 }
																						 });
												   }
												   finally
												   {
													   TenantContext.clear();
												   }
											   });
			assertThat(verified.await(5, TimeUnit.SECONDS)).isTrue();
			var transition = executor.submit(() ->
											 {
												 TenantContext.set(tenant);
												 try
												 {
													 return recovery.beginRecovery(target, epoch, UUID.randomUUID());
												 }
												 finally
												 {
													 TenantContext.clear();
												 }
											 });
			assertThatThrownBy(() -> transition.get(200, TimeUnit.MILLISECONDS)).isInstanceOf(TimeoutException.class);
			finish.countDown();
			verification.get(5, TimeUnit.SECONDS);
			assertThat(transition.get(5, TimeUnit.SECONDS)).isTrue();
			assertThatThrownBy(() -> admissions.verify(target, "shop", "key-1", SERVICE_SECRET, entry)).isInstanceOf(
					IllegalStateException.class);
		}
		finally
		{
			finish.countDown();
			executor.shutdownNow();
			executor.awaitTermination(5, TimeUnit.SECONDS);
		}
	}

	/**
	 * 서로 다른 멱등 키의 동시 교환에서 하나만 성공하는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void concurrentDifferentExchangeKeysProduceOneWinner() throws Exception
	{
		String code = admissions.claim(target, entry, "visitor-a", "claim-key").code();
		CountDownLatch start = new CountDownLatch(1);
		var executor = Executors.newFixedThreadPool(2);
		try
		{
			var first = executor.submit(() -> exchangeAfter(start, code, "exchange-a"));
			var second = executor.submit(() -> exchangeAfter(start, code, "exchange-b"));
			start.countDown();
			assertThat(List.of(first.get(10, TimeUnit.SECONDS),
							   second.get(10, TimeUnit.SECONDS))).containsExactlyInAnyOrder(true, false);
		}
		finally
		{
			executor.shutdownNow();
			executor.awaitTermination(5, TimeUnit.SECONDS);
		}
	}

	/**
	 * 만료와 교환이 경합해도 만료된 코드로 입장할 수 없는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void concurrentExpirationAndExchangeCannotActivateAnExpiredCode() throws Exception
	{
		String code = admissions.claim(target, entry, "visitor-a", "claim-key").code();
		jdbc.update(
				"UPDATE queue_entry SET exchange_until = clock_timestamp() - interval '1 second' WHERE tenant_id = ? AND target_id = ? AND id = ?",
				tenant, target, entry);
		CountDownLatch start = new CountDownLatch(1);
		var executor = Executors.newFixedThreadPool(2);
		try
		{
			var exchanged = executor.submit(() -> exchangeAfter(start, code, "exchange-key"));
			var expired = executor.submit(() ->
										  {
											  TenantContext.set(tenant);
											  try
											  {
												  start.await();
												  return admissions.expireDue(target);
											  }
											  finally
											  {
												  TenantContext.clear();
											  }
										  });
			start.countDown();
			assertThat(exchanged.get(10, TimeUnit.SECONDS)).isFalse();
			assertThat(expired.get(10, TimeUnit.SECONDS)).isEqualTo(1);
			assertThat(jdbc.queryForObject(
					"SELECT status FROM queue_entry WHERE tenant_id = ? AND target_id = ? AND id = ?", String.class,
					tenant, target, entry)).isEqualTo("EXPIRED");
		}
		finally
		{
			executor.shutdownNow();
			executor.awaitTermination(5, TimeUnit.SECONDS);
		}
	}

	/**
	 * 시작 신호 후 지정된 코드와 키로 교환을 시도한다.
	 *
	 * @param start 동시 실행 시작 신호
	 * @param code  교환할 입장 코드
	 * @param key   멱등 키
	 * @return 교환이 성공하면 true
	 * @throws InterruptedException 신호를 기다리다 중단됐을 때
	 */
	private boolean exchangeAfter(CountDownLatch start, String code, String key) throws InterruptedException
	{
		TenantContext.set(tenant);
		try
		{
			start.await();
			admissions.exchange(target, "shop", "key-1", SERVICE_SECRET, code, key);
			return true;
		}
		catch(IllegalStateException exception)
		{
			return false;
		}
		finally
		{
			TenantContext.clear();
		}
	}
}
