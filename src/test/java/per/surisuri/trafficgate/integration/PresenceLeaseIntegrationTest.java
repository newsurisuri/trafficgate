/*
 * @(#)PresenceLeaseIntegrationTest.java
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
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.transaction.support.TransactionTemplate;
import per.surisuri.trafficgate.TrafficGateApplication;
import per.surisuri.trafficgate.application.queue.AdmissionService;
import per.surisuri.trafficgate.application.queue.ClockSafetyService;
import per.surisuri.trafficgate.application.queue.PresenceValidationService;
import per.surisuri.trafficgate.application.queue.QueueCoordinator;
import per.surisuri.trafficgate.application.queue.QueueRecoveryService;
import per.surisuri.trafficgate.application.queue.QueueWorker;
import per.surisuri.trafficgate.application.queue.TargetHealthUnavailableException;
import per.surisuri.trafficgate.common.tenant.TenantContext;
import per.surisuri.trafficgate.domain.queue.AdminTargetPort;
import per.surisuri.trafficgate.domain.queue.GateRoute;
import per.surisuri.trafficgate.domain.queue.PresenceLeasePort;
import per.surisuri.trafficgate.domain.queue.QueueStatePort;
import per.surisuri.trafficgate.external.redis.QueueRedisKeys;

import java.util.List;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * 공유 리스와 입장 회수의 실제 DB 잠금 및 기한을 검증한다.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-04
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.NONE, properties = {
		"trafficgate.security.code-encryption-key=AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=",
		"trafficgate.worker.auto-promote=true", "trafficgate.worker.health-validity-seconds=120",
		"spring.datasource.hikari.minimum-idle=0", "spring.datasource.hikari.maximum-pool-size=4"})
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
@EnabledIfEnvironmentVariable(named = "TRAFFICGATE_INTEGRATION_TESTS", matches = "true")
class PresenceLeaseIntegrationTest
{
	/**
	 * 시험용 대상 서비스 비밀.
	 */
	private static final String SECRET = "synthetic-service-secret-for-test-only-123456";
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
	 * 입장 연결 자격 및 상태 검증 서비스.
	 */
	@Autowired
	PresenceValidationService presence;
	/**
	 * 입장 연결 리스 저장소 계약.
	 */
	@Autowired
	PresenceLeasePort leases;
	/**
	 * 대기열과 대상 상태 저장소 계약.
	 */
	@Autowired
	QueueStatePort queueState;
	/**
	 * 시험의 DB 트랜잭션 실행기.
	 */
	@Autowired
	TransactionTemplate transactions;
	/**
	 * 관리 대상 저장소 계약.
	 */
	@Autowired
	AdminTargetPort targets;
	/**
	 * 시각 사고 검증 및 재개 서비스.
	 */
	@Autowired
	ClockSafetyService clockSafety;
	/**
	 * 대기열 건강 확인과 복구 서비스.
	 */
	@Autowired
	QueueRecoveryService recovery;
	/**
	 * 시험 대상이 속한 테넌트 식별자.
	 */
	String tenant;
	/**
	 * 시험 대상 식별자.
	 */
	String target;
	/**
	 * 시험에 사용하는 공개 경로 정보.
	 */
	GateRoute route;
	/**
	 * 먼저 입장할 항목 식별자.
	 */
	UUID first;
	/**
	 * 다음에 승격할 항목 식별자.
	 */
	UUID next;
	/**
	 * 시험에 사용할 대기열 세대.
	 */
	long epoch;

	/**
	 * 입장 연결 시험에 사용할 대상과 자격을 준비한다.
	 *
	 * @throws Exception 시험 준비 또는 정리에 실패했을 때
	 */
	@BeforeEach
	void setup() throws Exception
	{
		tenant = UUID.randomUUID().toString();
		target = UUID.randomUUID().toString();
		UUID routeId = UUID.randomUUID();
		route = new GateRoute(tenant, target, routeId);
		jdbc.update(
				"INSERT INTO target_guard (tenant_id,target_id,capacity,presence_disconnect_enabled,presence_grace_seconds) VALUES (?,?,1,true,30)",
				tenant, target);
		jdbc.update("INSERT INTO public_gate_route (tenant_id,target_id,route_id,landing_url) VALUES (?,?,?,?)", tenant,
					target, routeId, "https://shop.example/landing");
		String hash = java.util.HexFormat.of().formatHex(java.security.MessageDigest.getInstance("SHA-256")
																 .digest(SECRET.getBytes(
																		 java.nio.charset.StandardCharsets.UTF_8)));
		jdbc.update(
				"INSERT INTO target_service_key (tenant_id,target_id,service_id,key_id,secret_hash) VALUES (?,?,?,?,?)",
				tenant, target, "shop", "key-1", hash);
		worker.runTenantOnce(tenant);
		TenantContext.set(tenant);
		first = queue.register(target, "first");
		queue.dispatchNext(target);
		assertThat(queue.promoteNext(target)).contains(first);
		queue.dispatchNext(target);
		String code = admissions.claim(target, first, "first", "claim-key").code();
		admissions.exchange(target, "shop", "key-1", SECRET, code, "exchange-key");
		next = queue.register(target, "next");
		queue.dispatchNext(target);
		epoch = jdbc.queryForObject("SELECT epoch FROM target_guard WHERE tenant_id=? AND target_id=?", Long.class,
									tenant, target);
	}

	/**
	 * 입장 연결 시험 자료와 테넌트 문맥을 정리한다.
	 */
	@AfterEach
	void cleanup()
	{
		TenantContext.clear();
		for(long i = 1; i <= 8; i++)
		{
			QueueRedisKeys keys = QueueRedisKeys.of(tenant, target, i);
			redis.delete(List.of(keys.metadata(), keys.waiting()));
		}
		jdbc.update("DELETE FROM public_gate_route WHERE tenant_id=? AND target_id=?", tenant, target);
		jdbc.update("DELETE FROM queue_recovery_event WHERE tenant_id=? AND target_id=?", tenant, target);
		jdbc.update("DELETE FROM clock_recovery_event WHERE tenant_id=? AND target_id=?", tenant, target);
		jdbc.update("DELETE FROM queue_outbox WHERE tenant_id=? AND target_id=?", tenant, target);
		jdbc.update("DELETE FROM queue_entry WHERE tenant_id=? AND target_id=?", tenant, target);
		jdbc.update("DELETE FROM target_service_key WHERE tenant_id=? AND target_id=?", tenant, target);
		jdbc.update("DELETE FROM target_guard WHERE tenant_id=? AND target_id=?", tenant, target);
	}

	/**
	 * 두 Gate의 연결이 마지막 연결 종료와 유예 기간까지 한 정원을 유지하는지 검증한다.
	 */
	@Test
	void twoGateConnectionsKeepOnePlaceUntilTheLastDisconnectAndGrace()
	{
		UUID one = UUID.randomUUID(), two = UUID.randomUUID();
		presence.open(route, first, epoch, one, 45);
		try(ConfigurableApplicationContext second = secondGate())
		{
			PresenceValidationService other = second.getBean(PresenceValidationService.class);
			other.open(route, first, epoch, two, 45);
			var both = transactions.execute(status -> targets.list()).get(0);
			assertThat(both.connectedAdmissions()).isEqualTo(1);
			assertThat(both.connectedConnections()).isEqualTo(2);
			jdbc.update("INSERT INTO public_gate_route (tenant_id,target_id,route_id) VALUES (?,?,?)", tenant, target,
						UUID.randomUUID());
			var paged = transactions.execute(status -> targets.listPage(null, null, null));
			assertThat(paged).hasSize(2).allSatisfy(item ->
													{
														assertThat(item.connectedAdmissions()).isEqualTo(1);
														assertThat(item.connectedConnections()).isEqualTo(2);
													});
			presence.close(route, first, epoch, one);
			var remaining = transactions.execute(status -> targets.list()).get(0);
			assertThat(remaining.connectedAdmissions()).isEqualTo(1);
			assertThat(remaining.connectedConnections()).isEqualTo(1);
			ageSeen("40 seconds");
			runWorker();
			assertThat(status(first)).isEqualTo("ACTIVE");
			assertThat(status(next)).isEqualTo("WAITING");
			other.close(route, first, epoch, two);
			ageSeen("40 seconds");
			runWorker();
			assertThat(status(first)).isEqualTo("EXPIRED");
			assertThat(status(next)).isEqualTo("RESERVED");
		}
	}

	/**
	 * 일시적으로 건강하지 않은 대상은 리스를 갱신하지 않고 복구할 수 있는지 검증한다.
	 */
	@Test
	void temporarilyUnhealthyTargetDoesNotRenewLeaseAndCanRecover()
	{
		UUID connection = UUID.randomUUID();
		presence.open(route, first, epoch, connection, 45);
		var oldExpiry = jdbc.queryForObject(
				"SELECT lease_until FROM presence_connection WHERE tenant_id=? AND target_id=? AND connection_id=?",
				java.sql.Timestamp.class, tenant, target, connection);
		jdbc.update(
				"UPDATE target_guard SET health_valid_until=clock_timestamp()-interval '1 second' WHERE tenant_id=? AND target_id=?",
				tenant, target);
		assertThatThrownBy(() -> presence.renew(route, first, epoch, connection, 45)).isInstanceOf(
				TargetHealthUnavailableException.class);
		assertThatThrownBy(() -> presence.open(route, first, epoch, UUID.randomUUID(), 45)).isInstanceOf(
				TargetHealthUnavailableException.class);
		assertThat(jdbc.queryForObject(
				"SELECT count(*) FROM presence_connection WHERE tenant_id=? AND target_id=? AND entry_id=?",
				Integer.class, tenant, target, first)).isEqualTo(1);
		assertThat(jdbc.queryForObject(
				"SELECT lease_until FROM presence_connection WHERE tenant_id=? AND target_id=? AND connection_id=?",
				java.sql.Timestamp.class, tenant, target, connection)).isEqualTo(oldExpiry);
		runWorker();
		presence.renew(route, first, epoch, connection, 45);
		assertThat(status(first)).isEqualTo("ACTIVE");
		assertThat(status(next)).isEqualTo("WAITING");
		jdbc.update(
				"UPDATE target_guard SET epoch=epoch+1, health_valid_until=clock_timestamp()-interval '1 second' WHERE tenant_id=? AND target_id=?",
				tenant, target);
		assertThatThrownBy(() -> presence.renew(route, first, epoch, connection, 45)).isExactlyInstanceOf(
				IllegalStateException.class);
	}

	/**
	 * 비정상 종료된 연결이 리스 만료 후 유예 시간을 가지며 기한 뒤에는 되살아나지 않는지 검증한다.
	 */
	@Test
	void crashedConnectionRetainsGraceAfterItsLeaseAndCannotReviveAfterDeadline()
	{
		UUID connection = UUID.randomUUID();
		presence.open(route, first, epoch, connection, 45);
		ageSeen("2 minutes");
		ageLease(connection, "10 seconds");
		runWorker();
		assertThat(status(first)).isEqualTo("ACTIVE");
		assertThat(admissions.verify(target, "shop", "key-1", SECRET, first).admissionId()).isEqualTo(first);
		presence.close(route, first, epoch, connection);
		assertThat(jdbc.queryForObject(
				"SELECT count(*) FROM presence_connection WHERE tenant_id=? AND target_id=? AND entry_id=?",
				Integer.class, tenant, target, first)).isEqualTo(1);
		ageLease(connection, "40 seconds");
		assertThatThrownBy(() -> admissions.verify(target, "shop", "key-1", SECRET, first)).isInstanceOf(
				IllegalStateException.class);
		assertThatThrownBy(() -> presence.renew(route, first, epoch, connection, 45)).isInstanceOf(
				IllegalStateException.class);
		assertThatThrownBy(() -> presence.close(route, first, epoch, connection)).isInstanceOf(
				IllegalStateException.class);
		runWorker();
		assertThat(status(first)).isEqualTo("EXPIRED");
		assertThat(status(next)).isEqualTo("RESERVED");
	}

	/**
	 * 작업자가 실행되기 전에도 최초 연결 기한이 적용되는지 검증한다.
	 */
	@Test
	void initialConnectionDeadlineIsEnforcedEvenBeforeTheWorkerPass()
	{
		ageSeen("40 seconds");
		assertThatThrownBy(() -> presence.open(route, first, epoch, UUID.randomUUID(), 45)).isInstanceOf(
				IllegalStateException.class);
		assertThatThrownBy(() -> admissions.verify(target, "shop", "key-1", SECRET, first)).isInstanceOf(
				IllegalStateException.class);
		runWorker();
		assertThat(status(first)).isEqualTo("EXPIRED");
		assertThat(status(next)).isEqualTo("RESERVED");
	}

	/**
	 * 다른 탭이 활성인 동안 만료 연결 기록이 유예 시간 이후에만 제거되는지 검증한다.
	 */
	@Test
	void expiredConnectionRecordsAreRemovedOnlyAfterTheirGraceWhileAnotherTabIsActive()
	{
		UUID expired = UUID.randomUUID(), live = UUID.randomUUID();
		presence.open(route, first, epoch, expired, 45);
		presence.open(route, first, epoch, live, 45);
		ageSeen("2 minutes");
		ageLease(expired, "10 seconds");
		runWorker();
		assertThat(jdbc.queryForObject(
				"SELECT count(*) FROM presence_connection WHERE tenant_id=? AND target_id=? AND entry_id=?",
				Integer.class, tenant, target, first)).isEqualTo(2);
		ageLease(expired, "40 seconds");
		runWorker();
		assertThat(jdbc.queryForObject(
				"SELECT count(*) FROM presence_connection WHERE tenant_id=? AND target_id=? AND entry_id=?",
				Integer.class, tenant, target, first)).isEqualTo(1);
		assertThat(status(first)).isEqualTo("ACTIVE");
		assertThat(status(next)).isEqualTo("WAITING");
	}

	/**
	 * 기한 이후 DB 변경으로 연결을 생성하거나 갱신할 수 없는지 검증한다.
	 */
	@Test
	void databaseMutationCannotCreateOrRenewAConnectionAfterTheDeadline()
	{
		UUID connection = UUID.randomUUID();
		presence.open(route, first, epoch, connection, 45);
		ageSeen("2 minutes");
		ageLease(connection, "40 seconds");
		assertThatThrownBy(() -> transactions.executeWithoutResult(status ->
																   {
																	   queueState.lock(tenant, target);
																	   leases.open(tenant, target, first, epoch,
																				   UUID.randomUUID(), 45);
																   })).isInstanceOf(RuntimeException.class);
		Boolean renewed = transactions.execute(status ->
											   {
												   queueState.lock(tenant, target);
												   return leases.renew(tenant, target, first, epoch, connection, 45);
											   });
		assertThat(renewed).isFalse();
		assertThat(jdbc.queryForObject(
				"SELECT count(*) FROM presence_connection WHERE tenant_id=? AND target_id=? AND entry_id=?",
				Integer.class, tenant, target, first)).isEqualTo(1);
	}

	/**
	 * 연결 감지 설정 변경이 기존 입장에 소급 적용되지 않는지 검증한다.
	 */
	@Test
	void changingTheSettingDoesNotRetroactivelyChangeAnExistingAdmission()
	{
		jdbc.update("UPDATE target_guard SET presence_disconnect_enabled=false WHERE tenant_id=? AND target_id=?",
					tenant, target);
		assertThat(jdbc.queryForObject(
				"SELECT presence_grace_seconds FROM queue_entry WHERE tenant_id=? AND target_id=? AND id=?",
				Integer.class, tenant, target, first)).isEqualTo(30);
		admissions.release(target, "shop", "key-1", SECRET, first);
		assertThat(queue.promoteNext(target)).contains(next);
		queue.dispatchNext(target);
		String code = admissions.claim(target, next, "next", "next-claim").code();
		admissions.exchange(target, "shop", "key-1", SECRET, code, "next-exchange");
		assertThat(jdbc.queryForObject(
				"SELECT presence_grace_seconds IS NULL AND presence_seen_at IS NULL FROM queue_entry "
						+ "WHERE tenant_id=? AND target_id=? AND id=?", Boolean.class, tenant, target, next)).isTrue();
		jdbc.update(
				"UPDATE target_guard SET presence_disconnect_enabled=true, presence_grace_seconds=5 WHERE tenant_id=? AND target_id=?",
				tenant, target);
		runWorker();
		assertThat(status(next)).isEqualTo("ACTIVE");
	}

	/**
	 * 연결 수와 리스 변경이 테넌트에 한정되는지 검증한다.
	 */
	@Test
	void connectionCountsAndLeaseChangesAreTenantScoped()
	{
		String otherTenant = UUID.randomUUID().toString();
		UUID otherEntry = UUID.randomUUID(), otherRoute = UUID.randomUUID(), otherConnection = UUID.randomUUID();
		jdbc.update("INSERT INTO target_guard (tenant_id,target_id,capacity) VALUES (?,?,1)", otherTenant, target);
		jdbc.update("INSERT INTO public_gate_route (tenant_id,target_id,route_id,landing_url) VALUES (?,?,?,?)",
					otherTenant, target, otherRoute, "https://other.example/landing");
		jdbc.update(
				"INSERT INTO queue_entry (id,tenant_id,target_id,visitor_id,status,queue_sequence,epoch,active_until) "
						+ "VALUES (?,?,?,'visitor','ACTIVE',1,1,clock_timestamp()+interval '1 minute')", otherEntry,
				otherTenant, target);
		jdbc.update("INSERT INTO presence_connection (tenant_id,target_id,entry_id,epoch,connection_id,lease_until) "
							+ "VALUES (?,?,?,1,?,clock_timestamp()+interval '1 minute')", otherTenant, target,
					otherEntry, otherConnection);
		try
		{
			var mine = transactions.execute(status -> targets.list()).get(0);
			assertThat(mine.connectedAdmissions()).isZero();
			assertThat(mine.connectedConnections()).isZero();
			assertThat(transactions.execute(status -> targets.listPage(null, null, null)).get(0)
							   .connectedConnections()).isZero();
			TenantContext.set(otherTenant);
			var other = transactions.execute(status -> targets.list()).get(0);
			assertThat(other.connectedAdmissions()).isEqualTo(1);
			assertThat(other.connectedConnections()).isEqualTo(1);
			assertThat(transactions.execute(status -> targets.listPage(null, null, null)).get(0)
							   .connectedConnections()).isEqualTo(1);
			assertThatThrownBy(() -> presence.open(route, first, epoch, UUID.randomUUID(), 45)).isInstanceOf(
					IllegalArgumentException.class);
		}
		finally
		{
			TenantContext.set(tenant);
			jdbc.update("DELETE FROM public_gate_route WHERE tenant_id=? AND target_id=?", otherTenant, target);
			jdbc.update("DELETE FROM queue_entry WHERE tenant_id=? AND target_id=?", otherTenant, target);
			jdbc.update("DELETE FROM target_guard WHERE tenant_id=? AND target_id=?", otherTenant, target);
		}
	}

	/**
	 * 재접속과 마지막 연결 종료의 경합에서 새 연결이 유실되지 않는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void reconnectAndLastCloseCannotLoseTheNewConnection() throws Exception
	{
		UUID old = UUID.randomUUID(), replacement = UUID.randomUUID();
		presence.open(route, first, epoch, old, 45);
		try(ConfigurableApplicationContext second = secondGate())
		{
			PresenceValidationService other = second.getBean(PresenceValidationService.class);
			var start = new CountDownLatch(1);
			var executor = Executors.newFixedThreadPool(2);
			try
			{
				var close = executor.submit(() ->
											{
												TenantContext.set(tenant);
												try
												{
													start.await();
													presence.close(route, first, epoch, old);
												}
												finally
												{
													TenantContext.clear();
												}
												return null;
											});
				var reconnect = executor.submit(() ->
												{
													TenantContext.set(tenant);
													try
													{
														start.await();
														other.open(route, first, epoch, replacement, 45);
													}
													finally
													{
														TenantContext.clear();
													}
													return null;
												});
				start.countDown();
				close.get(10, TimeUnit.SECONDS);
				reconnect.get(10, TimeUnit.SECONDS);
			}
			finally
			{
				executor.shutdownNow();
				executor.awaitTermination(5, TimeUnit.SECONDS);
			}
		}
		assertThat(jdbc.queryForObject(
				"SELECT count(*) FROM presence_connection WHERE tenant_id=? AND target_id=? AND entry_id=?",
				Integer.class, tenant, target, first)).isEqualTo(1);
		ageSeen("40 seconds");
		runWorker();
		assertThat(status(first)).isEqualTo("ACTIVE");
		assertThat(status(next)).isEqualTo("WAITING");
	}

	/**
	 * 시각 차이가 모든 Gate를 차단하고 같은 사고를 명시적으로 재개해야 하는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void clockGapBlocksAllGatesUntilTheSameIncidentIsExplicitlyResumed() throws Exception
	{
		UUID connection = UUID.randomUUID();
		presence.open(route, first, epoch, connection, 45);
		jdbc.update(
				"UPDATE target_guard SET clock_checked_at=clock_timestamp()-interval '130 seconds', health_valid_until=clock_timestamp()+interval '5 minutes' WHERE tenant_id=? AND target_id=?",
				tenant, target);
		jdbc.update(
				"UPDATE queue_entry SET active_until=clock_timestamp()+interval '5 minutes', presence_seen_at=clock_timestamp()-interval '100 seconds' WHERE tenant_id=? AND target_id=? AND id=?",
				tenant, target, first);
		var originalDeadline = jdbc.queryForObject(
				"SELECT active_until FROM queue_entry WHERE tenant_id=? AND target_id=? AND id=?",
				java.sql.Timestamp.class, tenant, target, first);
		ageLease(connection, "40 seconds");
		assertThatThrownBy(() -> admissions.expireDue(target)).isInstanceOf(IllegalStateException.class);
		assertThatThrownBy(() -> queue.promoteNext(target)).isInstanceOf(IllegalStateException.class);
		assertThatThrownBy(() -> admissions.verify(target, "shop", "key-1", SECRET, first)).isInstanceOf(
				IllegalStateException.class);
		assertThat(status(first)).isEqualTo("ACTIVE");
		try(ConfigurableApplicationContext second = secondGate())
		{
			var otherWorker = second.getBean(QueueWorker.class);
			var start = new CountDownLatch(1);
			var executor = Executors.newFixedThreadPool(2);
			try
			{
				var one = executor.submit(() ->
										  {
											  start.await();
											  worker.runTenantOnce(tenant);
											  return null;
										  });
				var two = executor.submit(() ->
										  {
											  start.await();
											  otherWorker.runTenantOnce(tenant);
											  return null;
										  });
				start.countDown();
				one.get(10, TimeUnit.SECONDS);
				two.get(10, TimeUnit.SECONDS);
			}
			finally
			{
				executor.shutdownNow();
				executor.awaitTermination(5, TimeUnit.SECONDS);
			}
		}
		assertThat(jdbc.queryForObject("SELECT state FROM target_guard WHERE tenant_id=? AND target_id=?", String.class,
									   tenant, target)).isEqualTo("TIME_BLOCKED");
		assertThat(jdbc.queryForObject("SELECT epoch FROM target_guard WHERE tenant_id=? AND target_id=?", Long.class,
									   tenant, target)).isEqualTo(epoch);
		assertThat(status(first)).isEqualTo("ACTIVE");
		assertThat(status(next)).isEqualTo("WAITING");
		UUID incident = jdbc.queryForObject(
				"SELECT clock_incident_id FROM target_guard WHERE tenant_id=? AND target_id=?", UUID.class, tenant,
				target);
		assertThatThrownBy(() -> clockSafety.resume(target, UUID.randomUUID())).isInstanceOf(RuntimeException.class);
		TenantContext.set(UUID.randomUUID().toString());
		assertThatThrownBy(() -> clockSafety.resume(target, incident)).isInstanceOf(RuntimeException.class);
		TenantContext.set(tenant);
		QueueRedisKeys keys = QueueRedisKeys.of(tenant, target, epoch);
		var metadata = redis.opsForHash().entries(keys.metadata());
		assertThat(metadata).isNotEmpty();
		redis.delete(keys.metadata());
		assertThatThrownBy(() -> clockSafety.resume(target, incident)).isInstanceOf(RuntimeException.class);
		assertThat(jdbc.queryForObject("SELECT state FROM target_guard WHERE tenant_id=? AND target_id=?", String.class,
									   tenant, target)).isEqualTo("TIME_BLOCKED");
		redis.opsForHash().putAll(keys.metadata(), metadata);
		Double waitingScore = redis.opsForZSet().score(keys.waiting(), next.toString());
		assertThat(waitingScore).isNotNull();
		redis.opsForZSet().remove(keys.waiting(), next.toString());
		assertThatThrownBy(() -> clockSafety.resume(target, incident)).isInstanceOf(RuntimeException.class);
		assertThat(jdbc.queryForObject("SELECT state FROM target_guard WHERE tenant_id=? AND target_id=?", String.class,
									   tenant, target)).isEqualTo("TIME_BLOCKED");
		redis.opsForZSet().add(keys.waiting(), next.toString(), waitingScore);
		clockSafety.resume(target, incident);
		assertThatThrownBy(() -> clockSafety.resume(target, incident)).isInstanceOf(RuntimeException.class);
		assertThat(jdbc.queryForObject(
				"SELECT count(*) FROM clock_recovery_event WHERE tenant_id=? AND target_id=? AND incident_id=?",
				Integer.class, tenant, target, incident)).isEqualTo(1);
		assertThat(
				jdbc.queryForObject("SELECT active_until FROM queue_entry WHERE tenant_id=? AND target_id=? AND id=?",
									java.sql.Timestamp.class, tenant, target, first)).isEqualTo(originalDeadline);
		assertThat(jdbc.queryForObject(
				"SELECT lease_until > clock_timestamp() FROM presence_connection WHERE tenant_id=? AND target_id=? AND entry_id=? AND connection_id=?",
				Boolean.class, tenant, target, first, connection)).isTrue();
		runWorker();
		assertThat(status(first)).isEqualTo("ACTIVE");
		assertThat(status(next)).isEqualTo("WAITING");
		assertThat(admissions.verify(target, "shop", "key-1", SECRET, first).admissionId()).isEqualTo(first);
		jdbc.update(
				"UPDATE target_guard SET clock_checked_at=clock_timestamp()-interval '130 seconds' WHERE tenant_id=? AND target_id=?",
				tenant, target);
		runWorker();
		UUID newerIncident = jdbc.queryForObject(
				"SELECT clock_incident_id FROM target_guard WHERE tenant_id=? AND target_id=?", UUID.class, tenant,
				target);
		assertThat(newerIncident).isNotEqualTo(incident);
		assertThatThrownBy(() -> clockSafety.resume(target, incident)).isInstanceOf(RuntimeException.class);
		assertThat(jdbc.queryForObject("SELECT state FROM target_guard WHERE tenant_id=? AND target_id=?", String.class,
									   tenant, target)).isEqualTo("TIME_BLOCKED");
	}

	/**
	 * 시각이 뒤로 이동하면 차단되고 이전 확인 시점보다 앞서는 재개를 거부하는지 검증한다.
	 */
	@Test
	void backwardClockIsBlockedAndCannotResumeBeforeThePreviousCheckpoint()
	{
		jdbc.update(
				"UPDATE target_guard SET clock_checked_at=clock_timestamp()+interval '5 minutes' WHERE tenant_id=? AND target_id=?",
				tenant, target);
		assertThatThrownBy(() -> admissions.expireDue(target)).isInstanceOf(IllegalStateException.class);
		runWorker();
		assertThat(jdbc.queryForObject("SELECT state FROM target_guard WHERE tenant_id=? AND target_id=?", String.class,
									   tenant, target)).isEqualTo("TIME_BLOCKED");
		UUID incident = jdbc.queryForObject(
				"SELECT clock_incident_id FROM target_guard WHERE tenant_id=? AND target_id=?", UUID.class, tenant,
				target);
		assertThatThrownBy(() -> clockSafety.resume(target, incident)).isInstanceOf(RuntimeException.class);
		assertThat(status(first)).isEqualTo("ACTIVE");
		assertThat(status(next)).isEqualTo("WAITING");
	}

	/**
	 * 시각 차단 중에도 절대 이용 기한이 지나면 복구 후 다음 대기자를 승격하는지 검증한다.
	 */
	@Test
	void clockResumeDoesNotExtendAdmissionDeadlineAndPromotesNextAfterExpiry()
	{
		jdbc.update(
				"UPDATE target_guard SET clock_checked_at=clock_timestamp()-interval '130 seconds' WHERE tenant_id=? AND target_id=?",
				tenant, target);
		jdbc.update(
				"UPDATE queue_entry SET active_until=clock_timestamp()-interval '5 seconds' WHERE tenant_id=? AND target_id=? AND id=?",
				tenant, target, first);
		var deadline = jdbc.queryForObject(
				"SELECT active_until FROM queue_entry WHERE tenant_id=? AND target_id=? AND id=?",
				java.sql.Timestamp.class, tenant, target, first);
		runWorker();
		UUID incident = jdbc.queryForObject(
				"SELECT clock_incident_id FROM target_guard WHERE tenant_id=? AND target_id=?", UUID.class, tenant,
				target);
		assertThat(incident).isNotNull();
		clockSafety.resume(target, incident);
		assertThat(
				jdbc.queryForObject("SELECT active_until FROM queue_entry WHERE tenant_id=? AND target_id=? AND id=?",
									java.sql.Timestamp.class, tenant, target, first)).isEqualTo(deadline);
		runWorker();
		assertThat(status(first)).isEqualTo("EXPIRED");
		assertThat(status(next)).isEqualTo("RESERVED");
	}

	/**
	 * 마지막 확인 전에 만료된 입장이 복구 후 되살아나지 않는지 검증한다.
	 */
	@Test
	void recoveryDoesNotReviveAdmissionsThatExpiredBeforeTheLastCheckpoint()
	{
		jdbc.update(
				"UPDATE target_guard SET clock_checked_at=clock_timestamp()-interval '130 seconds' WHERE tenant_id=? AND target_id=?",
				tenant, target);
		jdbc.update(
				"UPDATE queue_entry SET active_until=clock_timestamp()-interval '140 seconds' WHERE tenant_id=? AND target_id=? AND id=?",
				tenant, target, first);
		runWorker();
		UUID incident = jdbc.queryForObject(
				"SELECT clock_incident_id FROM target_guard WHERE tenant_id=? AND target_id=?", UUID.class, tenant,
				target);
		clockSafety.resume(target, incident);
		runWorker();
		assertThat(status(first)).isEqualTo("EXPIRED");
		assertThat(status(next)).isEqualTo("RESERVED");
	}

	/**
	 * 시각 재개가 이미 진행 중인 Redis 복구를 보존하는지 검증한다.
	 */
	@Test
	void clockResumePreservesAnAlreadyRunningRedisRecovery()
	{
		// Isolate clock-resume behavior from the protected direct-reset fence.
		jdbc.update("UPDATE target_guard SET recovery_requires_recheck=false WHERE tenant_id=? AND target_id=?", tenant,
					target);
		assertThat(recovery.beginRecovery(target, epoch, UUID.randomUUID())).isTrue();
		long recoveryEpoch = jdbc.queryForObject("SELECT epoch FROM target_guard WHERE tenant_id=? AND target_id=?",
												 Long.class, tenant, target);
		jdbc.update(
				"UPDATE target_guard SET clock_checked_at=clock_timestamp()-interval '130 seconds' WHERE tenant_id=? AND target_id=?",
				tenant, target);
		runWorker();
		assertThat(
				jdbc.queryForObject("SELECT clock_previous_state FROM target_guard WHERE tenant_id=? AND target_id=?",
									String.class, tenant, target)).isEqualTo("RECOVERING");
		UUID incident = jdbc.queryForObject(
				"SELECT clock_incident_id FROM target_guard WHERE tenant_id=? AND target_id=?", UUID.class, tenant,
				target);
		clockSafety.resume(target, incident);
		assertThat(jdbc.queryForObject("SELECT state FROM target_guard WHERE tenant_id=? AND target_id=?", String.class,
									   tenant, target)).isEqualTo("RECOVERING");
		runWorker();
		assertThat(jdbc.queryForObject("SELECT state FROM target_guard WHERE tenant_id=? AND target_id=?", String.class,
									   tenant, target)).isEqualTo("RUNNING");
		assertThat(jdbc.queryForObject("SELECT epoch FROM target_guard WHERE tenant_id=? AND target_id=?", Long.class,
									   tenant, target)).isEqualTo(recoveryEpoch);
	}

	/**
	 * 커밋된 미반영 outbox가 시각 재개 후 반영되는지 검증한다.
	 */
	@Test
	void committedPendingOutboxCanBeDispatchedAfterClockResume()
	{
		UUID third = queue.register(target, "third");
		jdbc.update(
				"UPDATE target_guard SET clock_checked_at=clock_timestamp()-interval '130 seconds' WHERE tenant_id=? AND target_id=?",
				tenant, target);
		runWorker();
		UUID incident = jdbc.queryForObject(
				"SELECT clock_incident_id FROM target_guard WHERE tenant_id=? AND target_id=?", UUID.class, tenant,
				target);
		clockSafety.resume(target, incident);
		runWorker();
		assertThat(status(first)).isEqualTo("ACTIVE");
		assertThat(status(next)).isEqualTo("WAITING");
		assertThat(status(third)).isEqualTo("WAITING");
		assertThat(redis.opsForZSet().range(QueueRedisKeys.of(tenant, target, epoch).waiting(), 0, -1)).containsExactly(
				next.toString(), third.toString());
	}

	/**
	 * @return 같은 저장소를 사용하는 두 번째 Gate 컨텍스트
	 */
	private ConfigurableApplicationContext secondGate()
	{
		return new SpringApplicationBuilder(TrafficGateApplication.class).web(WebApplicationType.NONE).run(
				"--spring.datasource.hikari.minimum-idle=0", "--spring.datasource.hikari.maximum-pool-size=2",
				"--trafficgate.worker.tenants=",
				"--trafficgate.security.code-encryption-key=AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=");
	}

	/**
	 * 시험 테넌트의 작업자를 실행하고 테넌트 문맥을 복원한다.
	 */
	private void runWorker()
	{
		TenantContext.clear();
		worker.runTenantOnce(tenant);
		TenantContext.set(tenant);
	}

	/**
	 * 입장 항목의 DB 상태를 조회한다.
	 *
	 * @param id 입장 항목 식별자
	 * @return DB 상태 이름
	 */
	private String status(UUID id)
	{
		return jdbc.queryForObject("SELECT status FROM queue_entry WHERE tenant_id=? AND target_id=? AND id=?",
								   String.class, tenant, target, id);
	}

	/**
	 * 시험 입장의 마지막 연결 관찰 시각을 과거로 설정한다.
	 *
	 * @param age DB interval 형식의 경과 시간
	 */
	private void ageSeen(String age)
	{
		jdbc.update(
				"UPDATE queue_entry SET presence_seen_at=clock_timestamp() - CAST(? AS interval) WHERE tenant_id=? AND target_id=? AND id=?",
				age, tenant, target, first);
	}

	/**
	 * 시험 연결의 리스 기한을 과거로 설정한다.
	 *
	 * @param connection 연결 식별자
	 * @param age        DB interval 형식의 경과 시간
	 */
	private void ageLease(UUID connection, String age)
	{
		jdbc.update(
				"UPDATE presence_connection SET lease_until=clock_timestamp() - CAST(? AS interval) WHERE tenant_id=? AND target_id=? AND entry_id=? AND connection_id=?",
				age, tenant, target, first, connection);
	}
}
