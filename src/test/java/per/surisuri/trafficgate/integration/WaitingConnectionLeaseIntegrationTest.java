/*
 * @(#)WaitingConnectionLeaseIntegrationTest.java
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
import org.springframework.transaction.support.TransactionTemplate;
import per.surisuri.trafficgate.TrafficGateApplication;
import per.surisuri.trafficgate.application.queue.ClockSafetyService;
import per.surisuri.trafficgate.application.queue.QueueCoordinator;
import per.surisuri.trafficgate.application.queue.QueueRecoveryService;
import per.surisuri.trafficgate.application.queue.QueueWorker;
import per.surisuri.trafficgate.application.queue.WaitingConnectionCleanupWorker;
import per.surisuri.trafficgate.application.queue.WaitingConnectionLeaseService;
import per.surisuri.trafficgate.application.queue.WaitingLivenessEvidenceService;
import per.surisuri.trafficgate.common.tenant.TenantContext;
import per.surisuri.trafficgate.domain.queue.EWaitingLivenessObservationState;
import per.surisuri.trafficgate.domain.queue.GateRoute;
import per.surisuri.trafficgate.domain.queue.QueueStatePort;
import per.surisuri.trafficgate.domain.queue.WaitingConnectionLease;
import per.surisuri.trafficgate.external.redis.QueueRedisKeys;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * 대기 연결 리스의 실제 DB 잠금과 Gate 간 공유를 검증한다.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-08
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.NONE, properties = {
		"trafficgate.worker.auto-promote=false", "trafficgate.worker.health-validity-seconds=120",
		"spring.datasource.hikari.minimum-idle=0", "spring.datasource.hikari.maximum-pool-size=4"})
@EnabledIfEnvironmentVariable(named = "TRAFFICGATE_INTEGRATION_TESTS", matches = "true")
class WaitingConnectionLeaseIntegrationTest
{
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
	 * 대기 WebSocket 연결 리스 서비스.
	 */
	@Autowired
	WaitingConnectionLeaseService leases;
	/**
	 * 시험에 사용할 대기 연결 정리 작업자.
	 */
	@Autowired
	WaitingConnectionCleanupWorker cleanupWorker;
	/**
	 * 대기열 건강 확인과 복구 서비스.
	 */
	@Autowired
	QueueRecoveryService recovery;
	/**
	 * 대기 연결 관찰 근거 조회 서비스.
	 */
	@Autowired
	WaitingLivenessEvidenceService evidence;
	/**
	 * 시각 사고 검증 및 재개 서비스.
	 */
	@Autowired
	ClockSafetyService clockSafety;
	/**
	 * 시험의 DB 트랜잭션 실행기.
	 */
	@Autowired
	TransactionTemplate transactions;
	/**
	 * 대기열과 대상 상태 저장소 계약.
	 */
	@Autowired
	QueueStatePort state;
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
	 * 시험용 대기열 항목 식별자.
	 */
	UUID entry;

	/**
	 * 대기 연결 시험에 사용할 대상과 테넌트 문맥을 준비한다.
	 */
	@BeforeEach
	void setup()
	{
		tenant = UUID.randomUUID().toString();
		target = UUID.randomUUID().toString();
		route = new GateRoute(tenant, target, UUID.randomUUID());
		jdbc.update("INSERT INTO target_guard (tenant_id,target_id,capacity) VALUES (?,?,1)", tenant, target);
		jdbc.update("INSERT INTO public_gate_route (tenant_id,target_id,route_id) VALUES (?,?,?)", tenant, target,
					route.routeId());
		worker.runTenantOnce(tenant);
		TenantContext.set(tenant);
		entry = queue.register(target, "visitor-a");
		queue.dispatchNext(target);
	}

	/**
	 * 정상 종료된 대기 WebSocket은 유예를 넘겨도 기존 대기 항목과 순번을 만료하지 않는지 검증한다.
	 */
	@Test
	void disconnectedWaitingVisitorKeepsItsPositionAfterGraceAndWorkerPass()
	{
		WaitingConnectionLease closed = leases.open(route, "visitor-a", 60);
		assertThat(leases.close(route, closed)).isTrue();
		jdbc.update(
				"UPDATE waiting_connection SET lease_until=clock_timestamp()-interval '2 hours', closed_at=clock_timestamp()-interval '2 hours' "
						+ "WHERE tenant_id=? AND target_id=? AND entry_id=? AND connection_id=?", tenant, target, entry,
				closed.connectionId());
		jdbc.update("UPDATE queue_entry SET waiting_liveness_anchor_at=clock_timestamp()-interval '2 hours' "
							+ "WHERE tenant_id=? AND target_id=? AND id=?", tenant, target, entry);
		UUID following = queue.register(target, "visitor-b");
		worker.runTenantOnce(tenant);

		assertThat(jdbc.queryForObject("SELECT status FROM queue_entry WHERE tenant_id=? AND target_id=? AND id=?",
									   String.class, tenant, target, entry)).isEqualTo("WAITING");
		assertThat(
				jdbc.queryForObject("SELECT queue_sequence FROM queue_entry WHERE tenant_id=? AND target_id=? AND id=?",
									Long.class, tenant, target, entry)).isLessThan(
				jdbc.queryForObject("SELECT queue_sequence FROM queue_entry WHERE tenant_id=? AND target_id=? AND id=?",
									Long.class, tenant, target, following));
		assertThat(jdbc.queryForObject("SELECT status FROM queue_entry WHERE tenant_id=? AND target_id=? AND id=?",
									   String.class, tenant, target, following)).isEqualTo("WAITING");
	}

	/**
	 * 시험 연결과 대기열 자료 및 테넌트 문맥을 정리한다.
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
		jdbc.update("DELETE FROM waiting_connection WHERE tenant_id=? AND target_id=?", tenant, target);
		jdbc.update("DELETE FROM public_gate_route WHERE tenant_id=? AND target_id=?", tenant, target);
		jdbc.update("DELETE FROM queue_recovery_event WHERE tenant_id=? AND target_id=?", tenant, target);
		jdbc.update("DELETE FROM clock_recovery_event WHERE tenant_id=? AND target_id=?", tenant, target);
		jdbc.update("DELETE FROM queue_outbox WHERE tenant_id=? AND target_id=?", tenant, target);
		jdbc.update("DELETE FROM queue_entry WHERE tenant_id=? AND target_id=?", tenant, target);
		jdbc.update("DELETE FROM target_guard WHERE tenant_id=? AND target_id=?", tenant, target);
	}

	/**
	 * 두 Gate 컨텍스트가 연결을 공유하면서 각자 소유한 리스만 종료하는지 검증한다.
	 */
	@Test
	void twoGateContextsShareConnectionsAndCloseOnlyTheirOwnLease()
	{
		WaitingConnectionLease first = leases.open(route, "visitor-a", 60);
		try(ConfigurableApplicationContext second = new SpringApplicationBuilder(TrafficGateApplication.class).web(
				WebApplicationType.NONE).run("--trafficgate.worker.auto-promote=false",
											 "--spring.datasource.hikari.minimum-idle=0",
											 "--spring.datasource.hikari.maximum-pool-size=2"))
		{
			WaitingConnectionLeaseService other = second.getBean(WaitingConnectionLeaseService.class);
			WaitingConnectionLease next = other.open(route, "visitor-a", 60);
			assertThat(next.entryId()).isEqualTo(entry);
			assertThat(leases.renew(route, first.epoch(), List.of(first, next), 60)).containsExactlyInAnyOrder(
					first.connectionId(), next.connectionId());
			assertThat(leases.close(route, first)).isTrue();
			assertThat(leases.close(route, first)).isFalse();
			assertThat(other.renew(route, first.epoch(), List.of(first, next), 60)).containsExactly(
					next.connectionId());
			assertThat(jdbc.queryForObject("SELECT count(*) FROM waiting_connection WHERE tenant_id=? AND target_id=? "
												   + "AND closed_at IS NULL AND lease_until>clock_timestamp()",
										   Integer.class, tenant, target)).isEqualTo(1);
		}
	}

	/**
	 * 연결 관찰이 대기열 상태를 변경하지 않고 기록된 리스를 설명하는지 검증한다.
	 */
	@Test
	void observationDescribesRecordedLeasesWithoutChangingQueueState()
	{
		jdbc.update(
				"UPDATE queue_entry SET waiting_liveness_anchor_at=clock_timestamp()-interval '10 minutes' WHERE tenant_id=? AND target_id=? AND id=?",
				tenant, target, entry);
		Duration grace = Duration.ofMinutes(5);
		assertThat(evidence.observe(route, List.of(entry), grace).get(0).state()).isEqualTo(
				EWaitingLivenessObservationState.INDETERMINATE);
		WaitingConnectionLease first = leases.open(route, "visitor-a", 60);
		WaitingConnectionLease second = leases.open(route, "visitor-a", 60);
		assertThat(leases.close(route, first)).isTrue();
		assertThat(evidence.observe(route, List.of(entry), grace).get(0).state()).isEqualTo(
				EWaitingLivenessObservationState.RECORDED_LIVE);
		assertThat(leases.close(route, second)).isTrue();
		assertThat(evidence.observe(route, List.of(entry), grace).get(0).state()).isEqualTo(
				EWaitingLivenessObservationState.RECORDED_GAP_WITHIN_GRACE);
		jdbc.update(
				"UPDATE waiting_connection SET lease_until=clock_timestamp()-interval '6 minutes' WHERE tenant_id=? AND target_id=? AND entry_id=?",
				tenant, target, entry);
		assertThat(leases.compactWaiting(route, 10)).isEqualTo(2);
		assertThat(evidence.observe(route, List.of(entry), grace).get(0).state()).isEqualTo(
				EWaitingLivenessObservationState.RECORDED_GAP_AT_LEAST_GRACE);
		assertThat(jdbc.queryForObject("SELECT status FROM queue_entry WHERE tenant_id=? AND target_id=? AND id=?",
									   String.class, tenant, target, entry)).isEqualTo("WAITING");
		leases.open(route, "visitor-a", 60);
		assertThat(evidence.observe(route, List.of(entry), grace).get(0).state()).isEqualTo(
				EWaitingLivenessObservationState.RECORDED_LIVE);
		jdbc.update("UPDATE queue_entry SET waiting_liveness_anchor_at=NULL WHERE tenant_id=? AND target_id=? AND id=?",
					tenant, target, entry);
		assertThat(evidence.observe(route, List.of(entry), grace).get(0).state()).isEqualTo(
				EWaitingLivenessObservationState.INDETERMINATE);
	}

	/**
	 * 활성 경로가 없어도 정리 작업이 종료 연결은 압축하고 살아 있는 연결은 보존하는지 검증한다.
	 */
	@Test
	void cleanupWorkerCompactsDisconnectedAndPreservesLiveConnectionsWithoutActiveRoute()
	{
		WaitingConnectionLease ended = leases.open(route, "visitor-a", 60);
		WaitingConnectionLease live = leases.open(route, "visitor-a", 60);
		assertThat(leases.close(route, ended)).isTrue();
		jdbc.update("UPDATE public_gate_route SET active=false WHERE tenant_id=? AND target_id=?", tenant, target);
		cleanupWorker.runTenantOnce(tenant);
		assertThat(jdbc.queryForObject(
				"SELECT count(*) FROM waiting_connection WHERE tenant_id=? AND target_id=? AND connection_id=?",
				Integer.class, tenant, target, ended.connectionId())).isZero();
		assertThat(jdbc.queryForObject(
				"SELECT count(*) FROM waiting_connection WHERE tenant_id=? AND target_id=? AND connection_id=?",
				Integer.class, tenant, target, live.connectionId())).isEqualTo(1);
		assertThat(jdbc.queryForObject(
				"SELECT count(*) FROM waiting_connection_checkpoint WHERE tenant_id=? AND target_id=? AND entry_id=?",
				Integer.class, tenant, target, entry)).isEqualTo(1);
	}

	/**
	 * 대상 페이지가 테넌트에 한정되고 정렬·제한되는지 검증한다.
	 */
	@Test
	void targetPagesAreTenantScopedOrderedAndBounded()
	{
		String first = target + "-a";
		String second = target + "-b";
		String foreignTenant = UUID.randomUUID().toString();
		jdbc.update("INSERT INTO target_guard (tenant_id,target_id,capacity) VALUES (?,?,1),(?,?,1),(?,?,1)", tenant,
					first, tenant, second, foreignTenant, "foreign");
		try
		{
			assertThat(recovery.targetPage("", 1)).containsExactly(target);
			assertThat(recovery.targetPage(target, 1)).containsExactly(first);
			assertThat(recovery.targetPage(first, 2)).containsExactly(second);
			assertThatThrownBy(() -> recovery.targetPage("", 0)).isInstanceOf(IllegalArgumentException.class);
		}
		finally
		{
			jdbc.update("DELETE FROM target_guard WHERE tenant_id=? AND target_id IN (?,?)", tenant, first, second);
			jdbc.update("DELETE FROM target_guard WHERE tenant_id=? AND target_id=?", foreignTenant, "foreign");
		}
	}

	/**
	 * Redis 메타데이터 유실 시 정리 작업이 연결을 압축하지 않는지 검증한다.
	 */
	@Test
	void cleanupWorkerDoesNotCompactWhenRedisMetadataIsLost()
	{
		WaitingConnectionLease ended = leases.open(route, "visitor-a", 60);
		assertThat(leases.close(route, ended)).isTrue();
		redis.delete(QueueRedisKeys.of(tenant, target, ended.epoch()).metadata());
		cleanupWorker.runTenantOnce(tenant);
		assertThat(jdbc.queryForObject(
				"SELECT count(*) FROM waiting_connection WHERE tenant_id=? AND target_id=? AND connection_id=?",
				Integer.class, tenant, target, ended.connectionId())).isEqualTo(1);
		assertThat(jdbc.queryForObject(
				"SELECT count(*) FROM waiting_connection_checkpoint WHERE tenant_id=? AND target_id=?", Integer.class,
				tenant, target)).isZero();
	}

	/**
	 * 비활성 연결 삭제와 대기 연결 압축이 함께 롤백되는지 검증한다.
	 */
	@Test
	void cleanupRollsBackInactiveDeletionAndWaitingCompactionTogether()
	{
		WaitingConnectionLease first = leases.open(route, "visitor-a", 60);
		leases.close(route, first);
		leases.compactWaiting(route, 10);
		assertThat(queue.promoteNext(target)).contains(entry);
		queue.dispatchNext(target);
		UUID next = queue.register(target, "visitor-b");
		queue.dispatchNext(target);
		WaitingConnectionLease ended = leases.open(route, "visitor-b", 60);
		leases.close(route, ended);
		assertThatThrownBy(() -> transactions.executeWithoutResult(status ->
																   {
																	   assertThat(leases.maintainTarget(target,
																										10)).isEqualTo(
																			   2);
																	   throw new IllegalStateException(
																			   "synthetic rollback");
																   })).isInstanceOf(IllegalStateException.class);
		assertThat(jdbc.queryForObject(
				"SELECT count(*) FROM waiting_connection_checkpoint WHERE tenant_id=? AND target_id=? AND entry_id=?",
				Integer.class, tenant, target, entry)).isEqualTo(1);
		assertThat(jdbc.queryForObject(
				"SELECT count(*) FROM waiting_connection_checkpoint WHERE tenant_id=? AND target_id=? AND entry_id=?",
				Integer.class, tenant, target, next)).isZero();
		assertThat(jdbc.queryForObject(
				"SELECT count(*) FROM waiting_connection WHERE tenant_id=? AND target_id=? AND connection_id=?",
				Integer.class, tenant, target, ended.connectionId())).isEqualTo(1);
	}

	/**
	 * 종료·만료·승격된 연결의 대기 리스를 갱신하지 못하는지 검증한다.
	 */
	@Test
	void closedExpiredAndPromotedConnectionsCannotRenew()
	{
		WaitingConnectionLease closed = leases.open(route, "visitor-a", 60);
		WaitingConnectionLease expired = leases.open(route, "visitor-a", 60);
		assertThat(leases.close(route, closed)).isTrue();
		jdbc.update(
				"UPDATE waiting_connection SET lease_until=clock_timestamp()-interval '1 second' WHERE tenant_id=? AND target_id=? AND connection_id=?",
				tenant, target, expired.connectionId());
		assertThat(leases.renew(route, closed.epoch(), List.of(closed, expired), 60)).isEmpty();
		WaitingConnectionLease live = leases.open(route, "visitor-a", 60);
		assertThat(queue.promoteNext(target)).contains(entry);
		queue.dispatchNext(target);
		assertThat(leases.renew(route, live.epoch(), List.of(live), 60)).isEmpty();
		assertThatThrownBy(() -> leases.open(route, "visitor-a", 60)).isInstanceOf(IllegalStateException.class);
	}

	/**
	 * 다른 테넌트·방문자·비활성 경로와 잘못된 묶음을 거부하는지 검증한다.
	 */
	@Test
	void foreignTenantWrongVisitorInactiveRouteAndBadBatchesAreRejected()
	{
		assertThatThrownBy(() -> leases.open(route, "visitor-b", 60)).isInstanceOf(IllegalStateException.class);
		assertThatThrownBy(
				() -> leases.open(new GateRoute(UUID.randomUUID().toString(), target, route.routeId()), "visitor-a",
								  60)).isInstanceOf(IllegalArgumentException.class);
		WaitingConnectionLease own = leases.open(route, "visitor-a", 60);
		assertThatThrownBy(() -> leases.renew(route, own.epoch(), List.of(own, own), 60)).isInstanceOf(
				IllegalArgumentException.class);
		assertThatThrownBy(() -> leases.renew(route, 1, List.of(), 60)).isInstanceOf(IllegalArgumentException.class);
		jdbc.update("UPDATE public_gate_route SET active=false WHERE tenant_id=? AND target_id=? AND route_id=?",
					tenant, target, route.routeId());
		assertThatThrownBy(() -> leases.renew(route, own.epoch(), List.of(own), 60)).isInstanceOf(
				IllegalStateException.class);
		assertThatThrownBy(() -> leases.open(route, "visitor-a", 60)).isInstanceOf(IllegalStateException.class);
	}

	/**
	 * 다른 항목 식별자나 이전 세대로 다른 연결을 갱신하지 못하는지 검증한다.
	 */
	@Test
	void mixedEntryIdentifiersAndOldEpochCannotRenewAnotherConnection()
	{
		WaitingConnectionLease first = leases.open(route, "visitor-a", 60);
		UUID secondEntry = queue.register(target, "visitor-b");
		queue.dispatchNext(target);
		WaitingConnectionLease second = leases.open(route, "visitor-b", 60);
		WaitingConnectionLease mismatched = new WaitingConnectionLease(secondEntry, first.connectionId(),
																	   first.epoch());
		assertThat(leases.renew(route, first.epoch(), List.of(mismatched, second), 60)).containsExactly(
				second.connectionId());
		WaitingConnectionLease wrongEpoch = new WaitingConnectionLease(first.entryId(), first.connectionId(),
																	   first.epoch() + 1);
		assertThatThrownBy(() -> leases.renew(route, wrongEpoch.epoch(), List.of(wrongEpoch), 60)).isInstanceOf(
				IllegalStateException.class);
		assertThatThrownBy(() -> leases.close(route, wrongEpoch)).isInstanceOf(IllegalStateException.class);
	}

	/**
	 * 리스 갱신이 최대 200개의 서로 다른 연결을 허용하는지 검증한다.
	 */
	@Test
	void renewalAcceptsAtMostTwoHundredDistinctConnections()
	{
		WaitingConnectionLease own = leases.open(route, "visitor-a", 60);
		List<WaitingConnectionLease> batch = new ArrayList<>();
		batch.add(own);
		for(int index = 1; index < 200; index++)
		{
			batch.add(new WaitingConnectionLease(entry, UUID.randomUUID(), own.epoch()));
		}
		assertThat(leases.renew(route, own.epoch(), batch, 60)).containsExactly(own.connectionId());
		batch.add(new WaitingConnectionLease(entry, UUID.randomUUID(), own.epoch()));
		assertThatThrownBy(() -> leases.renew(route, own.epoch(), batch, 60)).isInstanceOf(
				IllegalArgumentException.class);
	}

	/**
	 * 관찰 근거가 등록 시점부터 시작되고 활성·압축 연결을 결합하는지 검증한다.
	 */
	@Test
	void evidenceStartsAtRegistrationAndCombinesLiveAndCompactedConnections()
	{
		var initial = evidence.inspect(route, List.of(entry)).get(0);
		assertThat(initial.entryId()).isEqualTo(entry);
		assertThat(initial.initialAnchorAt()).isNotNull().isBeforeOrEqualTo(initial.observedAt());
		assertThat(initial.liveConnections()).isZero();
		assertThat(initial.lastEndedAt()).isNull();
		assertThat(coordinatorEntryAgain()).isEqualTo(entry);
		assertThat(evidence.inspect(route, List.of(entry)).get(0).initialAnchorAt()).isEqualTo(
				initial.initialAnchorAt());

		WaitingConnectionLease live = leases.open(route, "visitor-a", 60);
		WaitingConnectionLease closed = leases.open(route, "visitor-a", 60);
		assertThat(leases.close(route, closed)).isTrue();
		var closedEnd = leaseTime(closed.connectionId()).toInstant();
		assertThat(leases.compactWaiting(route, 10)).isEqualTo(1);
		var after = evidence.inspect(route, List.of(entry)).get(0);
		assertThat(after.liveConnections()).isEqualTo(1);
		assertThat(after.latestLiveUntil()).isAfter(after.observedAt());
		assertThat(after.lastEndedAt()).isEqualTo(closedEnd);
		assertThat(leases.close(route, live)).isTrue();
		var closedBoth = evidence.inspect(route, List.of(entry)).get(0);
		assertThat(closedBoth.liveConnections()).isZero();
		assertThat(closedBoth.latestLiveUntil()).isNull();
		assertThat(closedBoth.lastEndedAt()).isAfterOrEqualTo(closedEnd);
	}

	/**
	 * 종료된 연결의 보정된 미래 기한을 활성 연결이 아닌 종료로 판단하는지 검증한다.
	 */
	@Test
	void evidenceTreatsClosedFutureAdjustedDeadlineAsEndedNotLive()
	{
		WaitingConnectionLease closed = leases.open(route, "visitor-a", 60);
		assertThat(leases.close(route, closed)).isTrue();
		jdbc.update(
				"UPDATE waiting_connection SET lease_until=clock_timestamp()+interval '30 seconds' WHERE tenant_id=? AND target_id=? AND connection_id=?",
				tenant, target, closed.connectionId());
		var snapshot = evidence.inspect(route, List.of(entry)).get(0);
		assertThat(snapshot.liveConnections()).isZero();
		assertThat(snapshot.latestLiveUntil()).isNull();
		assertThat(snapshot.lastEndedAt()).isAfter(snapshot.observedAt());
	}

	/**
	 * 최대 200개 대기 항목의 근거를 같은 관찰 시각으로 조회하는지 검증한다.
	 */
	@Test
	void evidenceBatchesUpToTwoHundredWaitingEntriesAtOneObservedTime()
	{
		List<UUID> entries = new ArrayList<>();
		entries.add(entry);
		for(int index = 1; index < 200; index++)
		{
			entries.add(queue.register(target, "visitor-batch-" + index));
			queue.dispatchNext(target);
		}
		var snapshots = evidence.inspect(route, entries);
		assertThat(snapshots).hasSize(200).extracting(value -> value.entryId()).containsExactlyInAnyOrderElementsOf(
				entries);
		assertThat(snapshots).allSatisfy(value ->
										 {
											 assertThat(value.initialAnchorAt()).isNotNull();
											 assertThat(value.liveConnections()).isZero();
											 assertThat(value.observedAt()).isEqualTo(snapshots.get(0).observedAt());
										 });
		entries.add(UUID.randomUUID());
		assertThatThrownBy(() -> evidence.inspect(route, entries)).isInstanceOf(IllegalArgumentException.class);
	}

	/**
	 * 혼합되거나 이용 불가능한 대상을 거부하고 이전 자료의 알 수 없는 기준 시각을 보존하는지 검증한다.
	 */
	@Test
	void evidenceRejectsMixedOrUnavailableTargetsAndPreservesUnknownLegacyAnchor()
	{
		UUID second = queue.register(target, "visitor-b");
		queue.dispatchNext(target);
		var snapshots = evidence.inspect(route, List.of(entry, second));
		assertThat(snapshots).extracting(value -> value.entryId()).containsExactlyInAnyOrder(entry, second);
		assertThatThrownBy(() -> evidence.inspect(route, List.of(entry, entry))).isInstanceOf(
				IllegalArgumentException.class);
		assertThatThrownBy(() -> evidence.inspect(route, List.of(entry, UUID.randomUUID()))).isInstanceOf(
				IllegalStateException.class);
		assertThatThrownBy(() -> evidence.inspect(new GateRoute(UUID.randomUUID().toString(), target, route.routeId()),
												  List.of(entry))).isInstanceOf(IllegalArgumentException.class);
		jdbc.update("UPDATE queue_entry SET waiting_liveness_anchor_at=NULL WHERE tenant_id=? AND target_id=? AND id=?",
					tenant, target, entry);
		assertThat(evidence.inspect(route, List.of(entry)).get(0).initialAnchorAt()).isNull();
		queue.register(target, "visitor-pending");
		assertThatThrownBy(() -> evidence.inspect(route, List.of(entry))).isInstanceOf(IllegalStateException.class);
		queue.dispatchNext(target);
		redis.delete(QueueRedisKeys.of(tenant, target, snapshots.get(0).epoch()).metadata());
		assertThatThrownBy(() -> evidence.inspect(route, List.of(entry))).isInstanceOf(IllegalStateException.class);
	}

	/**
	 * Redis와 DB의 대기열 선두가 다르면 근거 조회를 거부하는지 검증한다.
	 */
	@Test
	void evidenceRejectsRedisAndDatabaseHeadMismatch()
	{
		UUID second = queue.register(target, "visitor-b");
		queue.dispatchNext(target);
		long epoch = jdbc.queryForObject("SELECT epoch FROM target_guard WHERE tenant_id=? AND target_id=?", Long.class,
										 tenant, target);
		redis.opsForZSet().remove(QueueRedisKeys.of(tenant, target, epoch).waiting(), entry.toString());
		assertThatThrownBy(() -> evidence.inspect(route, List.of(second))).isInstanceOf(IllegalStateException.class);
		assertThat(jdbc.queryForObject(
				"SELECT count(*) FROM queue_entry WHERE tenant_id=? AND target_id=? AND status='WAITING'",
				Integer.class, tenant, target)).isEqualTo(2);
	}

	/**
	 * 근거 조회와 만료가 다른 Gate 연결과 트랜잭션 잠금으로 직렬화되는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void evidenceAndExpirationInOneTransactionSerializeAgainstAnotherGateConnecting() throws Exception
	{
		CountDownLatch evidenceRead = new CountDownLatch(1), allowExpiration = new CountDownLatch(
				1), connectStarted = new CountDownLatch(1);
		var executor = Executors.newFixedThreadPool(2);
		try(ConfigurableApplicationContext second = new SpringApplicationBuilder(TrafficGateApplication.class).web(
				WebApplicationType.NONE).run("--trafficgate.worker.auto-promote=false",
											 "--spring.datasource.hikari.minimum-idle=0",
											 "--spring.datasource.hikari.maximum-pool-size=2"))
		{
			WaitingConnectionLeaseService other = second.getBean(WaitingConnectionLeaseService.class);
			var expire = executor.submit(() ->
										 {
											 TenantContext.set(tenant);
											 try
											 {
												 transactions.executeWithoutResult(status ->
																				   {
																					   assertThat(evidence.inspect(
																									   route, List.of(entry))
																										  .get(0)
																										  .liveConnections()).isZero();
																					   evidenceRead.countDown();
																					   try
																					   {
																						   if(!allowExpiration.await(5,
																													 TimeUnit.SECONDS))
																						   {
																							   throw new IllegalStateException(
																									   "test synchronization timed out");
																						   }
																					   }
																					   catch(InterruptedException exception)
																					   {
																						   Thread.currentThread()
																								   .interrupt();
																						   throw new IllegalStateException(
																								   exception);
																					   }
																					   var guard = state.lock(tenant,
																											  target)
																							   .orElseThrow();
																					   var item = state.findLive(tenant,
																												 target,
																												 "visitor-a",
																												 guard.epoch())
																							   .orElseThrow();
																					   // 시험에서만 만료 자격을 가정한다. 제품에는 자동 만료 호출자가 아직 없다.
																					   state.expireWaiting(tenant,
																										   target, item,
																										   guard);
																					   assertThat(
																							   state.isHealthy(tenant,
																											   target,
																											   guard.epoch())).isTrue();
																				   });
											 }
											 finally
											 {
												 TenantContext.clear();
											 }
											 return null;
										 });
			assertThat(evidenceRead.await(5, TimeUnit.SECONDS)).isTrue();
			var connect = executor.submit(() ->
										  {
											  TenantContext.set(tenant);
											  connectStarted.countDown();
											  try
											  {
												  return other.open(route, "visitor-a", 60);
											  }
											  finally
											  {
												  TenantContext.clear();
											  }
										  });
			assertThat(connectStarted.await(5, TimeUnit.SECONDS)).isTrue();
			assertThatThrownBy(() -> connect.get(250, TimeUnit.MILLISECONDS)).isInstanceOf(
					java.util.concurrent.TimeoutException.class);
			allowExpiration.countDown();
			expire.get(5, TimeUnit.SECONDS);
			assertThatThrownBy(() -> connect.get(5, TimeUnit.SECONDS)).hasCauseInstanceOf(IllegalStateException.class);
			assertThat(queue.dispatchNext(target)).isTrue();
			assertThat(jdbc.queryForObject("SELECT status FROM queue_entry WHERE tenant_id=? AND target_id=? AND id=?",
										   String.class, tenant, target, entry)).isEqualTo("EXPIRED");
			assertThat(jdbc.queryForObject("SELECT count(*) FROM waiting_connection WHERE tenant_id=? AND target_id=?",
										   Integer.class, tenant, target)).isZero();
		}
		finally
		{
			allowExpiration.countDown();
			executor.shutdownNow();
			executor.awaitTermination(5, TimeUnit.SECONDS);
		}
	}

	/**
	 * 커밋된 연결이 다른 Gate의 근거 조회 전에 표시되는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void committedConnectionIsVisibleBeforeAnotherGateCanInspect() throws Exception
	{
		CountDownLatch connectionWritten = new CountDownLatch(1), allowCommit = new CountDownLatch(
				1), inspectStarted = new CountDownLatch(1);
		var executor = Executors.newFixedThreadPool(2);
		try(ConfigurableApplicationContext second = new SpringApplicationBuilder(TrafficGateApplication.class).web(
				WebApplicationType.NONE).run("--trafficgate.worker.auto-promote=false",
											 "--spring.datasource.hikari.minimum-idle=0",
											 "--spring.datasource.hikari.maximum-pool-size=2"))
		{
			WaitingLivenessEvidenceService other = second.getBean(WaitingLivenessEvidenceService.class);
			var open = executor.submit(() ->
									   {
										   TenantContext.set(tenant);
										   try
										   {
											   return transactions.execute(status ->
																		   {
																			   var connection = leases.open(route,
																											"visitor-a",
																											60);
																			   connectionWritten.countDown();
																			   try
																			   {
																				   if(!allowCommit.await(5,
																										 TimeUnit.SECONDS))
																				   {
																					   throw new IllegalStateException(
																							   "test synchronization timed out");
																				   }
																			   }
																			   catch(InterruptedException exception)
																			   {
																				   Thread.currentThread().interrupt();
																				   throw new IllegalStateException(
																						   exception);
																			   }
																			   return connection;
																		   });
										   }
										   finally
										   {
											   TenantContext.clear();
										   }
									   });
			assertThat(connectionWritten.await(5, TimeUnit.SECONDS)).isTrue();
			var inspect = executor.submit(() ->
										  {
											  TenantContext.set(tenant);
											  inspectStarted.countDown();
											  try
											  {
												  return other.inspect(route, List.of(entry));
											  }
											  finally
											  {
												  TenantContext.clear();
											  }
										  });
			assertThat(inspectStarted.await(5, TimeUnit.SECONDS)).isTrue();
			assertThatThrownBy(() -> inspect.get(250, TimeUnit.MILLISECONDS)).isInstanceOf(
					java.util.concurrent.TimeoutException.class);
			allowCommit.countDown();
			assertThat(open.get(5, TimeUnit.SECONDS).entryId()).isEqualTo(entry);
			assertThat(inspect.get(5, TimeUnit.SECONDS).get(0).liveConnections()).isEqualTo(1);
		}
		finally
		{
			allowCommit.countDown();
			executor.shutdownNow();
			executor.awaitTermination(5, TimeUnit.SECONDS);
		}
	}

	/**
	 * 같은 시험 방문자의 대기 항목을 다시 조회하거나 등록한다.
	 *
	 * @return 해당 대기 항목 식별자
	 */
	private UUID coordinatorEntryAgain()
	{
		return queue.register(target, "visitor-a");
	}

	/**
	 * 건강하지 않은 대상이나 Redis 유실 시 리스를 연장하거나 종료하지 못하는지 검증한다.
	 */
	@Test
	void unhealthyTargetAndLostRedisCannotExtendOrCloseLeases()
	{
		WaitingConnectionLease connection = leases.open(route, "visitor-a", 60);
		var before = jdbc.queryForObject(
				"SELECT lease_until FROM waiting_connection WHERE tenant_id=? AND target_id=? AND connection_id=?",
				java.sql.Timestamp.class, tenant, target, connection.connectionId());
		jdbc.update(
				"UPDATE target_guard SET health_valid_until=clock_timestamp()-interval '1 second' WHERE tenant_id=? AND target_id=?",
				tenant, target);
		assertThatThrownBy(() -> leases.renew(route, connection.epoch(), List.of(connection), 60)).isInstanceOf(
				IllegalStateException.class);
		assertThatThrownBy(() -> leases.close(route, connection)).isInstanceOf(IllegalStateException.class);
		assertThatThrownBy(() -> leases.pruneInactive(route, 10)).isInstanceOf(IllegalStateException.class);
		assertThatThrownBy(() -> leases.compactWaiting(route, 10)).isInstanceOf(IllegalStateException.class);
		assertThat(jdbc.queryForObject(
				"SELECT lease_until FROM waiting_connection WHERE tenant_id=? AND target_id=? AND connection_id=?",
				java.sql.Timestamp.class, tenant, target, connection.connectionId())).isEqualTo(before);
		worker.runTenantOnce(tenant);
		redis.delete(QueueRedisKeys.of(tenant, target, connection.epoch()).metadata());
		assertThatThrownBy(() -> leases.renew(route, connection.epoch(), List.of(connection), 60)).isInstanceOf(
				IllegalStateException.class);
		assertThatThrownBy(() -> leases.close(route, connection)).isInstanceOf(IllegalStateException.class);
		assertThatThrownBy(() -> leases.pruneInactive(route, 10)).isInstanceOf(IllegalStateException.class);
		assertThatThrownBy(() -> leases.compactWaiting(route, 10)).isInstanceOf(IllegalStateException.class);
	}

	/**
	 * 동시 종료와 갱신으로 종료된 연결이 되살아나지 않는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void concurrentCloseAndRenewCannotResurrectAClosedConnection() throws Exception
	{
		WaitingConnectionLease connection = leases.open(route, "visitor-a", 60);
		CountDownLatch start = new CountDownLatch(1);
		var executor = Executors.newFixedThreadPool(2);
		try
		{
			var close = executor.submit(() ->
										{
											start.await();
											TenantContext.set(tenant);
											try
											{
												return leases.close(route, connection);
											}
											finally
											{
												TenantContext.clear();
											}
										});
			var renew = executor.submit(() ->
										{
											start.await();
											TenantContext.set(tenant);
											try
											{
												return leases.renew(route, connection.epoch(), List.of(connection), 60);
											}
											finally
											{
												TenantContext.clear();
											}
										});
			start.countDown();
			assertThat(close.get(10, TimeUnit.SECONDS)).isTrue();
			assertThat(renew.get(10, TimeUnit.SECONDS)).isSubsetOf(List.of(connection.connectionId()));
		}
		finally
		{
			executor.shutdownNow();
			executor.awaitTermination(5, TimeUnit.SECONDS);
		}
		assertThat(leases.renew(route, connection.epoch(), List.of(connection), 60)).isEmpty();
		assertThat(jdbc.queryForObject(
				"SELECT closed_at IS NOT NULL FROM waiting_connection WHERE tenant_id=? AND target_id=? AND connection_id=?",
				Boolean.class, tenant, target, connection.connectionId())).isTrue();
	}

	/**
	 * 승격이 경합해도 갱신 가능한 대기 리스가 남지 않는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void concurrentPromotionCannotLeaveARenewableWaitingLease() throws Exception
	{
		CountDownLatch start = new CountDownLatch(1);
		var executor = Executors.newFixedThreadPool(2);
		WaitingConnectionLease opened;
		try
		{
			var open = executor.submit(() ->
									   {
										   start.await();
										   TenantContext.set(tenant);
										   try
										   {
											   try
											   {
												   return leases.open(route, "visitor-a", 60);
											   }
											   catch(IllegalStateException exception)
											   {
												   return null;
											   }
										   }
										   finally
										   {
											   TenantContext.clear();
										   }
									   });
			var promote = executor.submit(() ->
										  {
											  start.await();
											  TenantContext.set(tenant);
											  try
											  {
												  return queue.promoteNext(target);
											  }
											  finally
											  {
												  TenantContext.clear();
											  }
										  });
			start.countDown();
			opened = open.get(10, TimeUnit.SECONDS);
			assertThat(promote.get(10, TimeUnit.SECONDS)).contains(entry);
		}
		finally
		{
			executor.shutdownNow();
			executor.awaitTermination(5, TimeUnit.SECONDS);
		}
		queue.dispatchNext(target);
		if(opened != null)
		{
			assertThat(leases.renew(route, opened.epoch(), List.of(opened), 60)).isEmpty();
		}
		assertThatThrownBy(() -> leases.open(route, "visitor-a", 60)).isInstanceOf(IllegalStateException.class);
		assertThat(jdbc.queryForObject("SELECT status FROM queue_entry WHERE tenant_id=? AND target_id=? AND id=?",
									   String.class, tenant, target, entry)).isEqualTo("RESERVED");
	}

	/**
	 * 시각 복구 시 종료 시각과 다른 세대를 바꾸지 않고 대기 리스 기한을 보정하는지 검증한다.
	 */
	@Test
	void clockResumeShiftsWaitingLeaseDeadlinesWithoutChangingClosedAtOrOtherEpochs()
	{
		WaitingConnectionLease reservedLease = leases.open(route, "visitor-a", 60);
		queue.register(target, "visitor-b");
		queue.dispatchNext(target);
		WaitingConnectionLease waiting = leases.open(route, "visitor-b", 60);
		WaitingConnectionLease closed = leases.open(route, "visitor-b", 60);
		assertThat(leases.close(route, closed)).isTrue();
		UUID oldEpochConnection = UUID.randomUUID();
		jdbc.update("INSERT INTO waiting_connection (tenant_id,target_id,entry_id,epoch,connection_id,lease_until) "
							+ "VALUES (?,?,?,?,?,clock_timestamp()-interval '120 seconds')", tenant, target,
					waiting.entryId(), waiting.epoch() + 1, oldEpochConnection);
		assertThat(queue.promoteNext(target)).contains(entry);
		queue.dispatchNext(target);
		jdbc.update(
				"UPDATE waiting_connection SET lease_until=clock_timestamp()-interval '120 seconds' WHERE tenant_id=? AND target_id=? AND connection_id IN (?,?)",
				tenant, target, waiting.connectionId(), reservedLease.connectionId());
		jdbc.update(
				"UPDATE waiting_connection SET lease_until=clock_timestamp()-interval '140 seconds', closed_at=clock_timestamp()-interval '140 seconds' "
						+ "WHERE tenant_id=? AND target_id=? AND connection_id=?", tenant, target,
				closed.connectionId());
		var beforeWaiting = leaseTime(waiting.connectionId());
		var beforeClosed = leaseTime(closed.connectionId());
		var closedAt = jdbc.queryForObject(
				"SELECT closed_at FROM waiting_connection WHERE tenant_id=? AND target_id=? AND connection_id=?",
				java.sql.Timestamp.class, tenant, target, closed.connectionId());
		var beforeReserved = leaseTime(reservedLease.connectionId());
		var beforeOtherEpoch = leaseTime(oldEpochConnection);
		var waitingAnchor = jdbc.queryForObject(
				"SELECT waiting_liveness_anchor_at FROM queue_entry WHERE tenant_id=? AND target_id=? AND id=?",
				java.sql.Timestamp.class, tenant, target, waiting.entryId());
		var reservedAnchor = jdbc.queryForObject(
				"SELECT waiting_liveness_anchor_at FROM queue_entry WHERE tenant_id=? AND target_id=? AND id=?",
				java.sql.Timestamp.class, tenant, target, reservedLease.entryId());
		jdbc.update(
				"UPDATE target_guard SET clock_checked_at=clock_timestamp()-interval '130 seconds' WHERE tenant_id=? AND target_id=?",
				tenant, target);
		worker.runTenantOnce(tenant);
		TenantContext.set(tenant);
		UUID incident = jdbc.queryForObject(
				"SELECT clock_incident_id FROM target_guard WHERE tenant_id=? AND target_id=?", UUID.class, tenant,
				target);
		assertThat(incident).isNotNull();

		clockSafety.resume(target, incident);

		Long shiftedMillis = jdbc.queryForObject(
				"SELECT shifted_millis FROM clock_recovery_event WHERE tenant_id=? AND target_id=? AND incident_id=?",
				Long.class, tenant, target, incident);
		assertThat(leaseTime(waiting.connectionId()).toInstant()).isEqualTo(
				beforeWaiting.toInstant().plusMillis(shiftedMillis));
		assertThat(leaseTime(closed.connectionId()).toInstant()).isEqualTo(
				beforeClosed.toInstant().plusMillis(shiftedMillis));
		assertThat(jdbc.queryForObject(
				"SELECT closed_at FROM waiting_connection WHERE tenant_id=? AND target_id=? AND connection_id=?",
				java.sql.Timestamp.class, tenant, target, closed.connectionId())).isEqualTo(closedAt);
		assertThat(leaseTime(reservedLease.connectionId())).isEqualTo(beforeReserved);
		assertThat(leaseTime(oldEpochConnection)).isEqualTo(beforeOtherEpoch);
		assertThat(jdbc.queryForObject(
				"SELECT waiting_liveness_anchor_at FROM queue_entry WHERE tenant_id=? AND target_id=? AND id=?",
				java.sql.Timestamp.class, tenant, target, waiting.entryId()).toInstant()).isEqualTo(
				waitingAnchor.toInstant().plusMillis(shiftedMillis));
		assertThat(jdbc.queryForObject(
				"SELECT waiting_liveness_anchor_at FROM queue_entry WHERE tenant_id=? AND target_id=? AND id=?",
				java.sql.Timestamp.class, tenant, target, reservedLease.entryId())).isEqualTo(reservedAnchor);
		assertThat(leaseTime(closed.connectionId()).toInstant()).isBefore(java.time.Instant.now());
	}

	/**
	 * 비활성 리스 정리가 대기 근거를 보존하고 제한된 양만 처리하는지 검증한다.
	 */
	@Test
	void inactiveLeaseCleanupPreservesWaitingEvidenceAndIsBounded()
	{
		WaitingConnectionLease first = leases.open(route, "visitor-a", 60);
		WaitingConnectionLease second = leases.open(route, "visitor-a", 60);
		WaitingConnectionLease live = leases.open(route, "visitor-a", 60);
		assertThat(leases.close(route, first)).isTrue();
		assertThat(leases.close(route, second)).isTrue();
		assertThat(leases.pruneInactive(route, 2)).isZero();
		assertThat(jdbc.queryForObject("SELECT count(*) FROM waiting_connection WHERE tenant_id=? AND target_id=?",
									   Integer.class, tenant, target)).isEqualTo(3);
		assertThat(queue.promoteNext(target)).contains(entry);
		queue.dispatchNext(target);

		assertThat(leases.pruneInactive(route, 1)).isEqualTo(1);
		assertThat(leases.pruneInactive(route, 2)).isEqualTo(1);
		assertThat(jdbc.queryForObject("SELECT count(*) FROM waiting_connection WHERE tenant_id=? AND target_id=?",
									   Integer.class, tenant, target)).isEqualTo(1);
		assertThat(leaseTime(live.connectionId()).toInstant()).isAfter(java.time.Instant.now());
		jdbc.update(
				"UPDATE waiting_connection SET lease_until=clock_timestamp()-interval '1 second' WHERE tenant_id=? AND target_id=? AND connection_id=?",
				tenant, target, live.connectionId());
		assertThat(leases.pruneInactive(route, 2)).isEqualTo(1);
	}

	/**
	 * 이전 세대의 만료 리스는 정리하되 잘못된 요청은 거부하는지 검증한다.
	 */
	@Test
	void inactiveLeaseCleanupCanRemoveExpiredOldEpochButRejectsInvalidRequests()
	{
		WaitingConnectionLease live = leases.open(route, "visitor-a", 60);
		UUID stale = UUID.randomUUID();
		jdbc.update("INSERT INTO waiting_connection (tenant_id,target_id,entry_id,epoch,connection_id,lease_until) "
							+ "VALUES (?,?,?,?,?,clock_timestamp()-interval '1 second')", tenant, target, entry,
					live.epoch() + 1, stale);
		assertThatThrownBy(() -> leases.pruneInactive(route, 0)).isInstanceOf(IllegalArgumentException.class);
		assertThatThrownBy(() -> leases.pruneInactive(route, 201)).isInstanceOf(IllegalArgumentException.class);
		assertThatThrownBy(
				() -> leases.pruneInactive(new GateRoute(UUID.randomUUID().toString(), target, route.routeId()),
										   2)).isInstanceOf(IllegalArgumentException.class);
		queue.register(target, "visitor-pending");
		assertThatThrownBy(() -> leases.pruneInactive(route, 2)).isInstanceOf(IllegalStateException.class);
		queue.dispatchNext(target);
		assertThat(leases.pruneInactive(route, 2)).isEqualTo(1);
		assertThat(jdbc.queryForObject(
				"SELECT count(*) FROM waiting_connection WHERE tenant_id=? AND target_id=? AND connection_id=?",
				Integer.class, tenant, target, live.connectionId())).isEqualTo(1);
	}

	/**
	 * 압축이 마지막 종료 시각을 보존하고 압축된 연결을 되살리지 않는지 검증한다.
	 */
	@Test
	void compactionKeepsLatestEndTimeAndNeverRevivesTheCompactedConnections()
	{
		WaitingConnectionLease closed = leases.open(route, "visitor-a", 60);
		WaitingConnectionLease expired = leases.open(route, "visitor-a", 60);
		WaitingConnectionLease live = leases.open(route, "visitor-a", 60);
		assertThat(leases.close(route, closed)).isTrue();
		jdbc.update(
				"UPDATE waiting_connection SET lease_until=clock_timestamp()-interval '30 seconds' WHERE tenant_id=? AND target_id=? AND connection_id=?",
				tenant, target, expired.connectionId());
		var closedEnd = leaseTime(closed.connectionId());
		var expiredEnd = leaseTime(expired.connectionId());

		assertThat(leases.compactWaiting(route, 1)).isEqualTo(1);
		assertThat(checkpointTime(entry, closed.epoch())).isEqualTo(expiredEnd);
		assertThat(leases.compactWaiting(route, 1)).isEqualTo(1);
		assertThat(checkpointTime(entry, closed.epoch())).isEqualTo(closedEnd);
		assertThat(leases.compactWaiting(route, 1)).isZero();
		assertThat(leases.renew(route, closed.epoch(), List.of(closed, expired, live), 60)).containsExactly(
				live.connectionId());
		assertThat(leases.close(route, closed)).isFalse();
		assertThat(jdbc.queryForObject("SELECT count(*) FROM waiting_connection WHERE tenant_id=? AND target_id=?",
									   Integer.class, tenant, target)).isEqualTo(1);
		WaitingConnectionLease fresh = leases.open(route, "visitor-a", 60);
		assertThat(fresh.connectionId()).isNotEqualTo(closed.connectionId()).isNotEqualTo(expired.connectionId());
		jdbc.update(
				"UPDATE waiting_connection SET lease_until=clock_timestamp()-interval '120 seconds' WHERE tenant_id=? AND target_id=? AND connection_id=?",
				tenant, target, fresh.connectionId());
		assertThat(leases.compactWaiting(route, 10)).isEqualTo(1);
		assertThat(checkpointTime(entry, closed.epoch())).isEqualTo(closedEnd);
	}

	/**
	 * 연결 압축과 체크포인트가 함께 롤백되는지 검증한다.
	 */
	@Test
	void compactionAndCheckpointAreRolledBackTogether()
	{
		WaitingConnectionLease closed = leases.open(route, "visitor-a", 60);
		assertThat(leases.close(route, closed)).isTrue();
		transactions.executeWithoutResult(status ->
										  {
											  assertThat(leases.compactWaiting(route, 10)).isEqualTo(1);
											  status.setRollbackOnly();
										  });
		assertThat(jdbc.queryForObject(
				"SELECT count(*) FROM waiting_connection WHERE tenant_id=? AND target_id=? AND connection_id=?",
				Integer.class, tenant, target, closed.connectionId())).isEqualTo(1);
		assertThat(jdbc.queryForObject(
				"SELECT count(*) FROM waiting_connection_checkpoint WHERE tenant_id=? AND target_id=?", Integer.class,
				tenant, target)).isZero();
	}

	/**
	 * 한 방문자의 여러 종료 연결을 묶어 압축하는지 검증한다.
	 */
	@Test
	void compactionGroupsSeveralEndedConnectionsForOneVisitor()
	{
		WaitingConnectionLease first = leases.open(route, "visitor-a", 60);
		WaitingConnectionLease second = leases.open(route, "visitor-a", 60);
		WaitingConnectionLease third = leases.open(route, "visitor-a", 60);
		assertThat(leases.close(route, first)).isTrue();
		assertThat(leases.close(route, second)).isTrue();
		assertThat(leases.close(route, third)).isTrue();
		var latest = java.util.stream.Stream.of(leaseTime(first.connectionId()), leaseTime(second.connectionId()),
												leaseTime(third.connectionId())).max(
				java.util.Comparator.naturalOrder()).orElseThrow();
		assertThat(leases.compactWaiting(route, 200)).isEqualTo(3);
		assertThat(checkpointTime(entry, first.epoch())).isEqualTo(latest);
		assertThat(jdbc.queryForObject(
				"SELECT count(*) FROM waiting_connection_checkpoint WHERE tenant_id=? AND target_id=? AND entry_id=?",
				Integer.class, tenant, target, entry)).isEqualTo(1);
	}

	/**
	 * 잘못된 압축 한도를 거부하고 다른 세대를 보존하는지 검증한다.
	 */
	@Test
	void compactionRejectsInvalidLimitsAndPreservesOtherEpochs()
	{
		WaitingConnectionLease own = leases.open(route, "visitor-a", 60);
		assertThat(leases.close(route, own)).isTrue();
		UUID otherEpoch = UUID.randomUUID();
		jdbc.update("INSERT INTO waiting_connection (tenant_id,target_id,entry_id,epoch,connection_id,lease_until) "
							+ "VALUES (?,?,?,?,?,clock_timestamp()-interval '1 minute')", tenant, target, entry,
					own.epoch() + 1, otherEpoch);
		assertThatThrownBy(() -> leases.compactWaiting(route, 0)).isInstanceOf(IllegalArgumentException.class);
		assertThatThrownBy(() -> leases.compactWaiting(route, 201)).isInstanceOf(IllegalArgumentException.class);
		assertThatThrownBy(
				() -> leases.compactWaiting(new GateRoute(UUID.randomUUID().toString(), target, route.routeId()),
											10)).isInstanceOf(IllegalArgumentException.class);
		assertThat(leases.compactWaiting(route, 10)).isEqualTo(1);
		assertThat(jdbc.queryForObject(
				"SELECT count(*) FROM waiting_connection WHERE tenant_id=? AND target_id=? AND connection_id=?",
				Integer.class, tenant, target, otherEpoch)).isEqualTo(1);
		assertThat(leases.compactWaiting(route, 10)).isZero();
	}

	/**
	 * 동시 종료와 압축이 원래 만료 기한을 보존하는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void concurrentCloseAndCompactionKeepTheOriginalExpiredDeadline() throws Exception
	{
		WaitingConnectionLease old = leases.open(route, "visitor-a", 60);
		jdbc.update(
				"UPDATE waiting_connection SET lease_until=clock_timestamp()-interval '30 seconds' WHERE tenant_id=? AND target_id=? AND connection_id=?",
				tenant, target, old.connectionId());
		var original = leaseTime(old.connectionId());
		CountDownLatch start = new CountDownLatch(1);
		var executor = Executors.newFixedThreadPool(2);
		try
		{
			var close = executor.submit(() ->
										{
											start.await();
											TenantContext.set(tenant);
											try
											{
												return leases.close(route, old);
											}
											finally
											{
												TenantContext.clear();
											}
										});
			var compact = executor.submit(() ->
										  {
											  start.await();
											  TenantContext.set(tenant);
											  try
											  {
												  return leases.compactWaiting(route, 10);
											  }
											  finally
											  {
												  TenantContext.clear();
											  }
										  });
			start.countDown();
			close.get(10, TimeUnit.SECONDS);
			assertThat(compact.get(10, TimeUnit.SECONDS)).isEqualTo(1);
		}
		finally
		{
			executor.shutdownNow();
			executor.awaitTermination(5, TimeUnit.SECONDS);
		}
		assertThat(checkpointTime(entry, old.epoch())).isEqualTo(original);
		assertThat(leases.renew(route, old.epoch(), List.of(old), 60)).isEmpty();
		assertThat(leases.close(route, old)).isFalse();
	}

	/**
	 * 비활성 정리가 리스와 체크포인트에 한도를 공유하는지 검증한다.
	 */
	@Test
	void inactiveCleanupSharesItsLimitAcrossLeasesAndCheckpoints()
	{
		jdbc.update("UPDATE target_guard SET capacity=2 WHERE tenant_id=? AND target_id=?", tenant, target);
		WaitingConnectionLease first = leases.open(route, "visitor-a", 60);
		assertThat(leases.close(route, first)).isTrue();
		queue.register(target, "visitor-b");
		queue.dispatchNext(target);
		WaitingConnectionLease second = leases.open(route, "visitor-b", 60);
		assertThat(leases.close(route, second)).isTrue();
		assertThat(leases.compactWaiting(route, 10)).isEqualTo(2);
		assertThat(queue.promoteNext(target)).contains(first.entryId());
		queue.dispatchNext(target);
		assertThat(queue.promoteNext(target)).contains(second.entryId());
		queue.dispatchNext(target);
		UUID stale = UUID.randomUUID();
		jdbc.update("INSERT INTO waiting_connection (tenant_id,target_id,entry_id,epoch,connection_id,lease_until) "
							+ "VALUES (?,?,?,?,?,clock_timestamp()-interval '1 second')", tenant, target,
					first.entryId(), first.epoch(), stale);
		assertThat(leases.pruneInactive(route, 2)).isEqualTo(2);
		assertThat(jdbc.queryForObject("SELECT count(*) FROM waiting_connection WHERE tenant_id=? AND target_id=?",
									   Integer.class, tenant, target)).isZero();
		assertThat(jdbc.queryForObject(
				"SELECT count(*) FROM waiting_connection_checkpoint WHERE tenant_id=? AND target_id=?", Integer.class,
				tenant, target)).isEqualTo(1);
		assertThat(leases.pruneInactive(route, 2)).isEqualTo(1);
	}

	/**
	 * 시각 복구가 압축된 종료 시각을 보존하고 대기 종료 후에만 정리하는지 검증한다.
	 */
	@Test
	void clockResumePreservesCompactedEndTimeAndPrunesItOnlyAfterWaitingEnds()
	{
		WaitingConnectionLease closed = leases.open(route, "visitor-a", 60);
		assertThat(leases.close(route, closed)).isTrue();
		assertThat(leases.compactWaiting(route, 10)).isEqualTo(1);
		jdbc.update(
				"UPDATE waiting_connection_checkpoint SET last_ended_at=clock_timestamp()-interval '140 seconds' WHERE tenant_id=? AND target_id=?",
				tenant, target);
		var before = checkpointTime(entry, closed.epoch());
		jdbc.update("INSERT INTO waiting_connection_checkpoint (tenant_id,target_id,entry_id,epoch,last_ended_at) "
							+ "VALUES (?,?,?,?,clock_timestamp()-interval '150 seconds')", tenant, target, entry,
					closed.epoch() + 1);
		var otherEpochBefore = checkpointTime(entry, closed.epoch() + 1);
		jdbc.update(
				"UPDATE target_guard SET clock_checked_at=clock_timestamp()-interval '130 seconds' WHERE tenant_id=? AND target_id=?",
				tenant, target);
		worker.runTenantOnce(tenant);
		TenantContext.set(tenant);
		UUID incident = jdbc.queryForObject(
				"SELECT clock_incident_id FROM target_guard WHERE tenant_id=? AND target_id=?", UUID.class, tenant,
				target);
		clockSafety.resume(target, incident);
		Long shift = jdbc.queryForObject(
				"SELECT shifted_millis FROM clock_recovery_event WHERE tenant_id=? AND target_id=? AND incident_id=?",
				Long.class, tenant, target, incident);
		assertThat(checkpointTime(entry, closed.epoch()).toInstant()).isEqualTo(before.toInstant().plusMillis(shift));
		assertThat(checkpointTime(entry, closed.epoch() + 1)).isEqualTo(otherEpochBefore);
		worker.runTenantOnce(tenant);
		TenantContext.set(tenant);
		assertThat(leases.pruneInactive(route, 10)).isEqualTo(1);
		assertThat(checkpointTime(entry, closed.epoch()).toInstant()).isEqualTo(before.toInstant().plusMillis(shift));
		assertThat(queue.promoteNext(target)).contains(entry);
		queue.dispatchNext(target);
		assertThat(leases.pruneInactive(route, 10)).isEqualTo(1);
		assertThat(jdbc.queryForObject(
				"SELECT count(*) FROM waiting_connection_checkpoint WHERE tenant_id=? AND target_id=?", Integer.class,
				tenant, target)).isZero();
	}

	/**
	 * 지정한 대기 항목의 연결 체크포인트 시각을 조회한다.
	 *
	 * @param entryId 대기 항목 식별자
	 * @param epoch   대기열 세대
	 * @return 마지막 연결 종료 시각
	 */
	private java.sql.Timestamp checkpointTime(UUID entryId, long epoch)
	{
		return jdbc.queryForObject(
				"SELECT last_ended_at FROM waiting_connection_checkpoint WHERE tenant_id=? AND target_id=? AND entry_id=? AND epoch=?",
				java.sql.Timestamp.class, tenant, target, entryId, epoch);
	}

	/**
	 * 시각 복구가 같은 대상 식별자를 가진 다른 테넌트의 기한을 바꾸지 않는지 검증한다.
	 */
	@Test
	void clockResumeDoesNotShiftAnotherTenantWithTheSameTargetId()
	{
		WaitingConnectionLease own = leases.open(route, "visitor-a", 60);
		String otherTenant = UUID.randomUUID().toString();
		UUID otherEntry = UUID.randomUUID(), otherConnection = UUID.randomUUID();
		try
		{
			jdbc.update("INSERT INTO target_guard (tenant_id,target_id,capacity) VALUES (?,?,1)", otherTenant, target);
			jdbc.update(
					"INSERT INTO queue_entry (id,tenant_id,target_id,visitor_id,status,queue_sequence,epoch,waiting_liveness_anchor_at) "
							+ "VALUES (?,?,?,'other','WAITING',1,?,clock_timestamp()-interval '120 seconds')",
					otherEntry, otherTenant, target, own.epoch());
			jdbc.update("INSERT INTO waiting_connection (tenant_id,target_id,entry_id,epoch,connection_id,lease_until) "
								+ "VALUES (?,?,?,?,?,clock_timestamp()-interval '120 seconds')", otherTenant, target,
						otherEntry, own.epoch(), otherConnection);
			jdbc.update("INSERT INTO waiting_connection_checkpoint (tenant_id,target_id,entry_id,epoch,last_ended_at) "
								+ "VALUES (?,?,?,?,clock_timestamp()-interval '140 seconds')", otherTenant, target,
						otherEntry, own.epoch());
			assertThatThrownBy(() -> evidence.inspect(route, List.of(otherEntry))).isInstanceOf(
					IllegalStateException.class);
			var otherBefore = jdbc.queryForObject(
					"SELECT lease_until FROM waiting_connection WHERE tenant_id=? AND target_id=? AND connection_id=?",
					java.sql.Timestamp.class, otherTenant, target, otherConnection);
			var otherCheckpointBefore = jdbc.queryForObject(
					"SELECT last_ended_at FROM waiting_connection_checkpoint WHERE tenant_id=? AND target_id=? AND entry_id=?",
					java.sql.Timestamp.class, otherTenant, target, otherEntry);
			var otherAnchorBefore = jdbc.queryForObject(
					"SELECT waiting_liveness_anchor_at FROM queue_entry WHERE tenant_id=? AND target_id=? AND id=?",
					java.sql.Timestamp.class, otherTenant, target, otherEntry);
			jdbc.update(
					"UPDATE target_guard SET clock_checked_at=clock_timestamp()-interval '130 seconds' WHERE tenant_id=? AND target_id=?",
					tenant, target);
			worker.runTenantOnce(tenant);
			TenantContext.set(tenant);
			UUID incident = jdbc.queryForObject(
					"SELECT clock_incident_id FROM target_guard WHERE tenant_id=? AND target_id=?", UUID.class, tenant,
					target);
			clockSafety.resume(target, incident);
			assertThat(jdbc.queryForObject(
					"SELECT lease_until FROM waiting_connection WHERE tenant_id=? AND target_id=? AND connection_id=?",
					java.sql.Timestamp.class, otherTenant, target, otherConnection)).isEqualTo(otherBefore);
			assertThat(jdbc.queryForObject(
					"SELECT last_ended_at FROM waiting_connection_checkpoint WHERE tenant_id=? AND target_id=? AND entry_id=?",
					java.sql.Timestamp.class, otherTenant, target, otherEntry)).isEqualTo(otherCheckpointBefore);
			assertThat(jdbc.queryForObject(
					"SELECT waiting_liveness_anchor_at FROM queue_entry WHERE tenant_id=? AND target_id=? AND id=?",
					java.sql.Timestamp.class, otherTenant, target, otherEntry)).isEqualTo(otherAnchorBefore);
		}
		finally
		{
			jdbc.update("DELETE FROM waiting_connection WHERE tenant_id=? AND target_id=?", otherTenant, target);
			jdbc.update("DELETE FROM queue_entry WHERE tenant_id=? AND target_id=?", otherTenant, target);
			jdbc.update("DELETE FROM target_guard WHERE tenant_id=? AND target_id=?", otherTenant, target);
		}
	}

	/**
	 * 비활성 리스 정리가 다른 테넌트의 행을 삭제하지 않는지 검증한다.
	 */
	@Test
	void inactiveLeaseCleanupDoesNotDeleteAnotherTenantsRows()
	{
		WaitingConnectionLease own = leases.open(route, "visitor-a", 60);
		assertThat(leases.close(route, own)).isTrue();
		assertThat(queue.promoteNext(target)).contains(entry);
		queue.dispatchNext(target);
		String otherTenant = UUID.randomUUID().toString();
		UUID otherEntry = UUID.randomUUID(), otherConnection = UUID.randomUUID();
		try
		{
			jdbc.update("INSERT INTO target_guard (tenant_id,target_id,capacity) VALUES (?,?,1)", otherTenant, target);
			jdbc.update("INSERT INTO queue_entry (id,tenant_id,target_id,visitor_id,status,queue_sequence,epoch) "
								+ "VALUES (?,?,?,'other','EXPIRED',1,?)", otherEntry, otherTenant, target, own.epoch());
			jdbc.update("INSERT INTO waiting_connection (tenant_id,target_id,entry_id,epoch,connection_id,lease_until) "
								+ "VALUES (?,?,?,?,?,clock_timestamp()-interval '1 second')", otherTenant, target,
						otherEntry, own.epoch(), otherConnection);
			jdbc.update("INSERT INTO waiting_connection_checkpoint (tenant_id,target_id,entry_id,epoch,last_ended_at) "
								+ "VALUES (?,?,?,?,clock_timestamp()-interval '2 seconds')", otherTenant, target,
						otherEntry, own.epoch());
			assertThat(leases.pruneInactive(route, 10)).isEqualTo(1);
			assertThat(jdbc.queryForObject(
					"SELECT count(*) FROM waiting_connection WHERE tenant_id=? AND target_id=? AND connection_id=?",
					Integer.class, otherTenant, target, otherConnection)).isEqualTo(1);
			assertThat(jdbc.queryForObject(
					"SELECT count(*) FROM waiting_connection_checkpoint WHERE tenant_id=? AND target_id=? AND entry_id=?",
					Integer.class, otherTenant, target, otherEntry)).isEqualTo(1);
		}
		finally
		{
			jdbc.update("DELETE FROM waiting_connection WHERE tenant_id=? AND target_id=?", otherTenant, target);
			jdbc.update("DELETE FROM queue_entry WHERE tenant_id=? AND target_id=?", otherTenant, target);
			jdbc.update("DELETE FROM target_guard WHERE tenant_id=? AND target_id=?", otherTenant, target);
		}
	}

	/**
	 * Redis 메타데이터가 없으면 시각 복구가 리스 기한을 보정하지 않는지 검증한다.
	 */
	@Test
	void clockResumeDoesNotShiftLeasesWhenRedisMetadataIsMissing()
	{
		WaitingConnectionLease own = leases.open(route, "visitor-a", 60);
		var before = leaseTime(own.connectionId());
		jdbc.update(
				"UPDATE target_guard SET clock_checked_at=clock_timestamp()-interval '130 seconds' WHERE tenant_id=? AND target_id=?",
				tenant, target);
		worker.runTenantOnce(tenant);
		TenantContext.set(tenant);
		UUID incident = jdbc.queryForObject(
				"SELECT clock_incident_id FROM target_guard WHERE tenant_id=? AND target_id=?", UUID.class, tenant,
				target);
		redis.delete(QueueRedisKeys.of(tenant, target, own.epoch()).metadata());
		assertThatThrownBy(() -> clockSafety.resume(target, incident)).isInstanceOf(IllegalStateException.class);
		assertThat(leaseTime(own.connectionId())).isEqualTo(before);
		assertThat(jdbc.queryForObject("SELECT state FROM target_guard WHERE tenant_id=? AND target_id=?", String.class,
									   tenant, target)).isEqualTo("TIME_BLOCKED");
	}

	/**
	 * 시각 복구가 이전 대기 항목의 없는 기준 시각을 임의로 만들지 않는지 검증한다.
	 */
	@Test
	void clockResumeDoesNotInventAnAnchorForLegacyWaitingEntry()
	{
		jdbc.update("UPDATE queue_entry SET waiting_liveness_anchor_at=NULL WHERE tenant_id=? AND target_id=? AND id=?",
					tenant, target, entry);
		jdbc.update(
				"UPDATE target_guard SET clock_checked_at=clock_timestamp()-interval '130 seconds' WHERE tenant_id=? AND target_id=?",
				tenant, target);
		worker.runTenantOnce(tenant);
		TenantContext.set(tenant);
		UUID incident = jdbc.queryForObject(
				"SELECT clock_incident_id FROM target_guard WHERE tenant_id=? AND target_id=?", UUID.class, tenant,
				target);
		clockSafety.resume(target, incident);
		assertThat(jdbc.queryForObject(
				"SELECT waiting_liveness_anchor_at FROM queue_entry WHERE tenant_id=? AND target_id=? AND id=?",
				java.sql.Timestamp.class, tenant, target, entry)).isNull();
	}

	/**
	 * 감사 삽입에 실패하면 시각 복구의 대기 리스 보정도 롤백되는지 검증한다.
	 */
	@Test
	void clockResumeRollsBackWaitingLeaseShiftWhenAuditInsertFails()
	{
		WaitingConnectionLease own = leases.open(route, "visitor-a", 60);
		WaitingConnectionLease closed = leases.open(route, "visitor-a", 60);
		assertThat(leases.close(route, closed)).isTrue();
		assertThat(leases.compactWaiting(route, 10)).isEqualTo(1);
		var checkpointBefore = checkpointTime(entry, own.epoch());
		var before = leaseTime(own.connectionId());
		var anchorBefore = jdbc.queryForObject(
				"SELECT waiting_liveness_anchor_at FROM queue_entry WHERE tenant_id=? AND target_id=? AND id=?",
				java.sql.Timestamp.class, tenant, target, entry);
		jdbc.update(
				"UPDATE target_guard SET clock_checked_at=clock_timestamp()-interval '130 seconds' WHERE tenant_id=? AND target_id=?",
				tenant, target);
		worker.runTenantOnce(tenant);
		TenantContext.set(tenant);
		UUID incident = jdbc.queryForObject(
				"SELECT clock_incident_id FROM target_guard WHERE tenant_id=? AND target_id=?", UUID.class, tenant,
				target);
		jdbc.update(
				"INSERT INTO clock_recovery_event (id,tenant_id,target_id,incident_id,checked_at,blocked_at,resumed_at,previous_state,shifted_millis) "
						+ "SELECT ?,tenant_id,target_id,clock_incident_id,clock_checked_at,clock_blocked_at,clock_timestamp(),clock_previous_state,0 "
						+ "FROM target_guard WHERE tenant_id=? AND target_id=?", UUID.randomUUID(), tenant, target);
		assertThatThrownBy(() -> clockSafety.resume(target, incident)).isInstanceOf(
				org.springframework.dao.DataAccessException.class);
		assertThat(leaseTime(own.connectionId())).isEqualTo(before);
		assertThat(checkpointTime(entry, own.epoch())).isEqualTo(checkpointBefore);
		assertThat(jdbc.queryForObject(
				"SELECT waiting_liveness_anchor_at FROM queue_entry WHERE tenant_id=? AND target_id=? AND id=?",
				java.sql.Timestamp.class, tenant, target, entry)).isEqualTo(anchorBefore);
		assertThat(jdbc.queryForObject("SELECT state FROM target_guard WHERE tenant_id=? AND target_id=?", String.class,
									   tenant, target)).isEqualTo("TIME_BLOCKED");
	}

	/**
	 * 지정한 연결의 리스 기한을 조회한다.
	 *
	 * @param connection 연결 식별자
	 * @return DB에 저장된 리스 기한
	 */
	private java.sql.Timestamp leaseTime(UUID connection)
	{
		return jdbc.queryForObject(
				"SELECT lease_until FROM waiting_connection WHERE tenant_id=? AND target_id=? AND connection_id=?",
				java.sql.Timestamp.class, tenant, target, connection);
	}
}
