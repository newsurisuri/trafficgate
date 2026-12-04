/*
 * @(#)QueueHealthMonitorIntegrationTest.java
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
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;
import per.surisuri.trafficgate.application.queue.QueueCoordinator;
import per.surisuri.trafficgate.application.queue.QueueHealthMonitor;
import per.surisuri.trafficgate.application.queue.QueueRecoveryService;
import per.surisuri.trafficgate.application.queue.QueueWorker;
import per.surisuri.trafficgate.domain.queue.QueueStatePort;
import per.surisuri.trafficgate.external.redis.QueueRedisKeys;

import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 별도 건강 확인도 실제 DB·Redis 및 테넌트 경계를 지킨다.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-05
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.NONE, properties = {"trafficgate.worker.tenants=",
																				   "trafficgate.health-monitor.enabled=false",
																				   "trafficgate.security.code-encryption-key=AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=",
																				   "spring.datasource.hikari.minimum-idle=0",
																				   "spring.datasource.hikari.maximum-pool-size=4"})
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
@EnabledIfEnvironmentVariable(named = "TRAFFICGATE_INTEGRATION_TESTS", matches = "true")
class QueueHealthMonitorIntegrationTest
{
	/**
	 * 시험 대상이 속한 테넌트 식별자.
	 */
	private final String tenant = "health-monitor-" + UUID.randomUUID();
	/**
	 * 격리 검증에 사용할 다른 테넌트 식별자.
	 */
	private final String otherTenant = "health-monitor-" + UUID.randomUUID();
	/**
	 * 시험 대상 식별자.
	 */
	private static final String TARGET = "target";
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
	 * 대기열 건강 확인과 복구 서비스.
	 */
	@Autowired
	QueueRecoveryService recovery;
	/**
	 * 대기열 등록 API.
	 */
	@Autowired
	QueueCoordinator coordinator;
	/**
	 * 잠금 경합을 재현하는 시험 트랜잭션 관리자.
	 */
	@Autowired
	PlatformTransactionManager transactionManager;
	/**
	 * 합성 outbox 작업을 만드는 실제 대기열 상태 저장소.
	 */
	@Autowired
	QueueStatePort state;
	/**
	 * 작업자용 입장 서비스.
	 */
	@Autowired
	per.surisuri.trafficgate.application.queue.AdmissionService admissions;

	/**
	 * 시험 대상과 테넌트 문맥을 정리한다.
	 */
	@AfterEach
	void cleanup()
	{
		for(String owner : List.of(tenant, otherTenant))
		{
			List<String> keys = new ArrayList<>();
			for(long epoch = 1; epoch <= 8; epoch++)
			{
				QueueRedisKeys queue = QueueRedisKeys.of(owner, TARGET, epoch);
				keys.add(queue.metadata());
				keys.add(queue.waiting());
			}
			redis.delete(keys);
			jdbc.update("DELETE FROM queue_recovery_event WHERE tenant_id=?", owner);
			jdbc.update("DELETE FROM clock_recovery_event WHERE tenant_id=?", owner);
			jdbc.update("DELETE FROM queue_outbox WHERE tenant_id=?", owner);
			jdbc.update("DELETE FROM queue_entry WHERE tenant_id=?", owner);
			jdbc.update("DELETE FROM target_guard WHERE tenant_id=?", owner);
		}
	}

	/**
	 * 독립 건강 모니터가 작업자 실행 없이 올바른 테넌트를 갱신하는지 검증한다.
	 */
	@Test
	void independentlyRefreshesTheCorrectTenantWithoutAWorkerPass()
	{
		initialize(tenant);
		initialize(otherTenant);
		jdbc.update(
				"UPDATE target_guard SET health_valid_until=clock_timestamp()-interval '1 second' WHERE target_id=? AND tenant_id IN (?,?)",
				TARGET, tenant, otherTenant);
		runMonitor(tenant);
		assertThat(healthy(tenant)).isTrue();
		assertThat(healthy(otherTenant)).isFalse();
	}

	/**
	 * Redis 메타데이터가 없으면 건강 상태를 갱신하거나 세대를 바꾸지 않는지 검증한다.
	 */
	@Test
	void missingRedisMetadataCannotRefreshHealthOrChangeTheEpoch()
	{
		initialize(tenant);
		long epoch = epoch(tenant);
		redis.delete(QueueRedisKeys.of(tenant, TARGET, epoch).metadata());
		jdbc.update(
				"UPDATE target_guard SET health_valid_until=clock_timestamp()-interval '1 second' WHERE tenant_id=? AND target_id=?",
				tenant, TARGET);
		runMonitor(tenant);
		assertThat(healthy(tenant)).isFalse();
		assertThat(state(tenant)).isEqualTo("REDIS_BLOCKED");
		assertThat(epoch(tenant)).isEqualTo(epoch);
		assertThat(jdbc.queryForObject(
				"SELECT recovery_requires_recheck FROM target_guard WHERE tenant_id=? AND target_id=?", Boolean.class,
				tenant, TARGET)).isTrue();
	}

	/**
	 * 시각 불연속이 대상을 차단하고 모니터만으로 재개하지 못하는지 검증한다.
	 */
	@Test
	void clockDiscontinuityBlocksAndMonitorCannotResumeTheTarget()
	{
		initialize(tenant);
		long epoch = epoch(tenant);
		jdbc.update(
				"UPDATE target_guard SET clock_checked_at=clock_timestamp()-interval '130 seconds' WHERE tenant_id=? AND target_id=?",
				tenant, TARGET);
		runMonitor(tenant);
		assertThat(state(tenant)).isEqualTo("TIME_BLOCKED");
		runMonitor(tenant);
		assertThat(state(tenant)).isEqualTo("TIME_BLOCKED");
		assertThat(healthy(tenant)).isFalse();
		assertThat(epoch(tenant)).isEqualTo(epoch);
	}

	/**
	 * 미반영 outbox가 건강 갱신을 막는지 검증한다.
	 */
	@Test
	void pendingOutboxPreventsHealthRefresh()
	{
		initialize(tenant);
		long epoch = epoch(tenant);
		jdbc.update(
				"UPDATE target_guard SET health_valid_until=clock_timestamp()-interval '1 second', next_operation_sequence=next_operation_sequence+1 WHERE tenant_id=? AND target_id=?",
				tenant, TARGET);
		runMonitor(tenant);
		assertThat(healthy(tenant)).isFalse();
		assertThat(state(tenant)).isEqualTo("RUNNING");
		assertThat(epoch(tenant)).isEqualTo(epoch);
	}

	/**
	 * Redis 선두 유실 시 건강을 복원하거나 대기 항목을 버리지 않는지 검증한다.
	 */
	@Test
	void missingRedisQueueHeadDoesNotRestoreHealthOrDiscardTheWaitingEntry()
	{
		initialize(tenant);
		long epoch = epoch(tenant);
		UUID entry = UUID.randomUUID();
		jdbc.update(
				"INSERT INTO queue_entry (id,tenant_id,target_id,visitor_id,status,queue_sequence,epoch) VALUES (?,?,?,'visitor','WAITING',1,?)",
				entry, tenant, TARGET, epoch);
		jdbc.update(
				"UPDATE target_guard SET health_valid_until=clock_timestamp()-interval '1 second', next_queue_sequence=1 WHERE tenant_id=? AND target_id=?",
				tenant, TARGET);
		runMonitor(tenant);
		assertThat(healthy(tenant)).isFalse();
		assertThat(jdbc.queryForObject("SELECT status FROM queue_entry WHERE tenant_id=? AND target_id=? AND id=?",
									   String.class, tenant, TARGET, entry)).isEqualTo("WAITING");
		assertThat(epoch(tenant)).isEqualTo(epoch);
	}

	/**
	 * 건강 모니터가 기한을 갱신해도 건강한 만료 예약이 작업자 후보에 남는다.
	 *
	 * @throws Exception 두 작업자 경합을 기다리지 못한 경우
	 */
	@Test
	void healthyExpiredReservationRemainsWorkerDueWhileMonitorRefreshesHealth() throws Exception
	{
		initialize(tenant);
		long currentEpoch = epoch(tenant);
		UUID entry = UUID.randomUUID();
		UUID activeEntry = UUID.randomUUID();
		jdbc.update(
				"INSERT INTO queue_entry (id,tenant_id,target_id,visitor_id,status,queue_sequence,epoch,claim_until) "
						+ "VALUES (?,?,?,'visitor','RESERVED',1,?,clock_timestamp()-interval '1 second')", entry,
				tenant, TARGET, currentEpoch);
		jdbc.update(
				"INSERT INTO queue_entry (id,tenant_id,target_id,visitor_id,status,queue_sequence,epoch,active_until) "
						+ "VALUES (?,?,?,'active-visitor','ACTIVE',2,?,clock_timestamp()-interval '1 second')",
				activeEntry, tenant, TARGET, currentEpoch);
		jdbc.update("UPDATE target_guard SET health_valid_until=clock_timestamp()-interval '1 second', "
							+ "clock_checked_at=clock_timestamp() WHERE tenant_id=? AND target_id=?", tenant, TARGET);
		assertThat(candidates(tenant, false)).contains(TARGET); // health probe가 만료 예약과 함께 처리되기 시작한다.
		assertThat(workerCandidates(tenant, false)).contains(TARGET);
		// The health probe and worker race on the same target while its queue work remains due.
		ExecutorService concurrent = Executors.newFixedThreadPool(2);
		CountDownLatch start = new CountDownLatch(1);
		try
		{
			Future<?> probe = concurrent.submit(() ->
												{
													start.await();
													runMonitor(tenant);
													return null;
												});
			Future<?> maintenance = concurrent.submit(() ->
													  {
														  start.await();
														  worker.runTenantOnce(tenant);
														  return null;
													  });
			start.countDown();
			probe.get(5, TimeUnit.SECONDS);
			maintenance.get(5, TimeUnit.SECONDS);
		}
		finally
		{
			concurrent.shutdownNow();
		}
		// A concurrent monitor may hold the target through the worker's SKIP LOCKED clock check.
		worker.runTenantOnce(tenant);
		assertThat(healthy(tenant)).isTrue();
		assertThat(jdbc.queryForObject("SELECT status FROM queue_entry WHERE tenant_id=? AND target_id=? AND id=?",
									   String.class, tenant, TARGET, entry)).isEqualTo("EXPIRED");
		assertThat(jdbc.queryForObject("SELECT status FROM queue_entry WHERE tenant_id=? AND target_id=? AND id=?",
									   String.class, tenant, TARGET, activeEntry)).isEqualTo("EXPIRED");
	}

	/**
	 * RELEASED 잔여 presence 연결이 모니터 갱신 중에도 작업자 후보가 되어 정리되는지 검증한다.
	 *
	 * @throws Exception 두 작업자 경합을 기다리지 못한 경우
	 */
	@Test
	void releasedStalePresenceRemainsWorkerDueDuringMonitorActivity() throws Exception
	{
		initialize(tenant);
		long currentEpoch = epoch(tenant);
		UUID entry = UUID.randomUUID();
		UUID connection = UUID.randomUUID();
		jdbc.update("INSERT INTO queue_entry (id,tenant_id,target_id,visitor_id,status,queue_sequence,epoch) "
							+ "VALUES (?,?,?,'legacy-visitor','RELEASED',1,?)", entry, tenant, TARGET, currentEpoch);
		jdbc.update("INSERT INTO presence_connection (tenant_id,target_id,entry_id,epoch,connection_id,lease_until) "
							+ "VALUES (?,?,?,?,?,clock_timestamp()-interval '1 minute')", tenant, TARGET, entry,
					currentEpoch, connection);
		jdbc.update("UPDATE target_guard SET health_valid_until=clock_timestamp()+interval '1 hour', "
							+ "clock_checked_at=clock_timestamp() WHERE tenant_id=? AND target_id=?", tenant, TARGET);

		assertThat(jdbc.queryForObject("SELECT count(*) FROM presence_connection WHERE tenant_id=? AND target_id=?",
									   Integer.class, tenant, TARGET)).isEqualTo(1);
		assertThat(workerCandidates(tenant, false)).contains(TARGET);

		ExecutorService concurrent = Executors.newFixedThreadPool(2);
		CountDownLatch start = new CountDownLatch(1);
		try
		{
			Future<?> monitor = concurrent.submit(() ->
												  {
													  start.await();
													  runMonitor(tenant);
													  return null;
												  });
			Future<?> maintenance = concurrent.submit(() ->
													  {
														  start.await();
														  worker.runTenantOnce(tenant);
														  return null;
													  });
			start.countDown();
			monitor.get(5, TimeUnit.SECONDS);
			maintenance.get(5, TimeUnit.SECONDS);
		}
		finally
		{
			concurrent.shutdownNow();
		}

		assertThat(healthy(tenant)).isTrue();
		assertThat(jdbc.queryForObject(
				"SELECT count(*) FROM presence_connection WHERE tenant_id=? AND target_id=? AND entry_id=?",
				Integer.class, tenant, TARGET, entry)).isZero();
		assertThat(workerCandidates(tenant, false)).doesNotContain(TARGET);
		worker.runTenantOnce(tenant);
		assertThat(jdbc.queryForObject(
				"SELECT count(*) FROM presence_connection WHERE tenant_id=? AND target_id=? AND entry_id=?",
				Integer.class, tenant, TARGET, entry)).isZero();
	}

	/**
	 * 건강한 만석 대상에서도 승격 설정과 무관하게 pending outbox를 순서대로 투영한다.
	 */
	@Test
	void healthyPendingOutboxIsDispatchedInOrderWithPromotionDisabledAndFullCapacity()
	{
		initialize(tenant);
		long currentEpoch = epoch(tenant);
		UUID active = UUID.randomUUID();
		jdbc.update(
				"INSERT INTO queue_entry (id,tenant_id,target_id,visitor_id,status,queue_sequence,epoch,active_until) "
						+ "VALUES (?,?,?,'already-active','ACTIVE',1,?,clock_timestamp()+interval '1 hour')", active,
				tenant, TARGET, currentEpoch);
		jdbc.update(
				"UPDATE target_guard SET next_queue_sequence=1, health_valid_until=clock_timestamp()+interval '1 hour', "
						+ "clock_checked_at=clock_timestamp() WHERE tenant_id=? AND target_id=?", tenant, TARGET);

		per.surisuri.trafficgate.common.tenant.TenantContext.set(tenant);
		List<UUID> enqueued;
		try
		{
			enqueued = new TransactionTemplate(transactionManager).execute(status ->
																		   {
																			   var firstGuard = state.lock(tenant,
																										   TARGET)
																					   .orElseThrow();
																			   UUID first = state.register(tenant,
																										   TARGET,
																										   "pending-first",
																										   firstGuard);
																			   var secondGuard = state.lock(tenant,
																											TARGET)
																					   .orElseThrow();
																			   UUID second = state.register(tenant,
																											TARGET,
																											"pending-second",
																											secondGuard);
																			   return List.of(first, second);
																		   });
		}
		finally
		{
			per.surisuri.trafficgate.common.tenant.TenantContext.clear();
		}

		assertThat(enqueued).hasSize(2);
		assertThat(workerCandidates(tenant, false)).contains(TARGET);
		assertThat(workerCandidates(tenant, true)).contains(TARGET);
		QueueWorker noPromotion = new QueueWorker(recovery, coordinator, admissions, "", false, 1, false);
		try
		{
			noPromotion.runTenantOnce(tenant);
		}
		finally
		{
			noPromotion.stop();
		}

		assertThat(jdbc.queryForList("SELECT state FROM queue_outbox WHERE tenant_id=? AND target_id=? AND epoch=? "
											 + "ORDER BY operation_sequence", String.class, tenant, TARGET,
									 currentEpoch)).containsExactly("COMPLETED", "COMPLETED");
		assertThat(jdbc.queryForObject("SELECT applied_sequence FROM target_guard WHERE tenant_id=? AND target_id=?",
									   Long.class, tenant, TARGET)).isEqualTo(2L);
		assertThat(redis.opsForZSet()
						   .range(QueueRedisKeys.of(tenant, TARGET, currentEpoch).waiting(), 0, -1)).containsExactly(
				enqueued.get(0).toString(), enqueued.get(1).toString());
		assertThat(jdbc.queryForObject(
				"SELECT count(*) FROM queue_entry WHERE tenant_id=? AND target_id=? AND status='ACTIVE'", Integer.class,
				tenant, TARGET)).isEqualTo(1);
		assertThat(healthy(tenant)).isTrue();

		UUID foreignEntry = UUID.randomUUID();
		jdbc.update("INSERT INTO target_guard (tenant_id,target_id,capacity,health_valid_until,clock_checked_at) "
							+ "VALUES (?, ?, 1, clock_timestamp()+interval '1 hour', clock_timestamp())", otherTenant,
					TARGET);
		jdbc.update("INSERT INTO queue_entry (id,tenant_id,target_id,visitor_id,status,queue_sequence,epoch) "
							+ "VALUES (?,?,?,'foreign-pending','WAITING',1,1)", foreignEntry, otherTenant, TARGET);
		jdbc.update(
				"INSERT INTO queue_outbox (id,tenant_id,target_id,epoch,operation_sequence,entry_id,operation,payload_digest) "
						+ "VALUES (?,?,?,1,1,?,'ENQUEUE','synthetic')", UUID.randomUUID(), otherTenant, TARGET,
				foreignEntry);
		jdbc.update(
				"INSERT INTO target_guard (tenant_id,target_id,capacity,epoch,state,health_valid_until,clock_checked_at) "
						+ "VALUES (?, 'old-epoch-pending', 1, 2, 'RUNNING', clock_timestamp()+interval '1 hour', clock_timestamp())",
				tenant);
		UUID staleEpochEntry = UUID.randomUUID();
		jdbc.update("INSERT INTO queue_entry (id,tenant_id,target_id,visitor_id,status,queue_sequence,epoch) "
							+ "VALUES (?,?,'old-epoch-pending','stale-pending','WAITING',1,1)", staleEpochEntry,
					tenant);
		jdbc.update(
				"INSERT INTO queue_outbox (id,tenant_id,target_id,epoch,operation_sequence,entry_id,operation,payload_digest) "
						+ "VALUES (?,?, 'old-epoch-pending',1,1,?,'ENQUEUE','synthetic')", UUID.randomUUID(), tenant,
				staleEpochEntry);
		assertThat(workerCandidates(tenant, false)).doesNotContain(TARGET, "old-epoch-pending");
		assertThat(workerCandidates(otherTenant, false)).contains(TARGET);
	}

	/**
	 * 건강한 대상의 빈 정원·대기자도 건강 모니터 갱신과 함께 자동 승격된다.
	 */
	@Test
	void healthyWaitingTargetWithFreeCapacityIsWorkerDueDuringMonitorActivity()
	{
		initialize(tenant);
		per.surisuri.trafficgate.common.tenant.TenantContext.set(tenant);
		UUID visitor;
		try
		{
			visitor = coordinator.register(TARGET, "waiting-visitor");
		}
		finally
		{
			per.surisuri.trafficgate.common.tenant.TenantContext.clear();
		}
		jdbc.update("UPDATE target_guard SET health_valid_until=clock_timestamp()+interval '1 hour', "
							+ "clock_checked_at=clock_timestamp() WHERE tenant_id=? AND target_id=?", tenant, TARGET);
		runMonitor(tenant);
		assertThat(healthy(tenant)).isTrue();
		assertThat(candidates(tenant, false)).isEmpty();
		assertThat(workerCandidates(tenant, true)).contains(TARGET);

		worker.runTenantOnce(tenant);
		assertThat(jdbc.queryForObject("SELECT status FROM queue_entry WHERE tenant_id=? AND target_id=? AND id=?",
									   String.class, tenant, TARGET, visitor)).isEqualTo("RESERVED");
	}

	/**
	 * 후보 조회는 빠르게 진행하고, 대상별 시계 잠금은 SKIP LOCKED로 경합을 피한다.
	 *
	 * @throws Exception 시험용 행 잠금을 만들지 못한 경우
	 */
	@Test
	void lockedDueTargetIsSkippedWithoutBlockingAndRetriedNextPass() throws Exception
	{
		initialize(tenant);
		jdbc.update("UPDATE target_guard SET health_valid_until=clock_timestamp()+interval '1 hour' "
							+ "WHERE tenant_id=? AND target_id=?", tenant, TARGET);
		per.surisuri.trafficgate.common.tenant.TenantContext.set(tenant);
		UUID pendingEntry;
		try
		{
			pendingEntry = coordinator.register(TARGET, "locked-pending");
		}
		finally
		{
			per.surisuri.trafficgate.common.tenant.TenantContext.clear();
		}
		assertThat(workerCandidates(tenant, false)).contains(TARGET);
		ExecutorService executor = Executors.newSingleThreadExecutor();
		try
		{
			new TransactionTemplate(transactionManager).execute(status ->
																{
																	jdbc.queryForObject(
																			"SELECT target_id FROM target_guard WHERE tenant_id=? AND target_id=? FOR UPDATE",
																			String.class, tenant, TARGET);
																	Future<Boolean> skipped = executor.submit(() ->
																											  {
																												  per.surisuri.trafficgate.common.tenant.TenantContext.set(
																														  tenant);
																												  try
																												  {
																													  return recovery.checkClockSnapshot(
																																	  TARGET,
																																	  false)
																															  .isEmpty();
																												  }
																												  finally
																												  {
																													  per.surisuri.trafficgate.common.tenant.TenantContext.clear();
																												  }
																											  });
																	try
																	{
																		assertThat(skipped.get(2,
																							   TimeUnit.SECONDS)).isTrue();
																	}
																	catch(Exception exception)
																	{
																		throw new IllegalStateException(exception);
																	}
																	return null;
																});
			QueueWorker noPromotion = new QueueWorker(recovery, coordinator, admissions, "", false, 1, false);
			try
			{
				noPromotion.runTenantOnce(tenant);
			}
			finally
			{
				noPromotion.stop();
			}
			assertThat(state(tenant)).isEqualTo("RUNNING");
			assertThat(jdbc.queryForObject(
					"SELECT state FROM queue_outbox WHERE tenant_id=? AND target_id=? AND entry_id=?", String.class,
					tenant, TARGET, pendingEntry)).isEqualTo("COMPLETED");
			assertThat(redis.opsForZSet().range(QueueRedisKeys.of(tenant, TARGET, epoch(tenant)).waiting(), 0,
												-1)).containsExactly(pendingEntry.toString());
		}
		finally
		{
			executor.shutdownNow();
		}
	}

	/**
	 * 257·512 경계 페이지가 테넌트 한정 키셋으로 유한한 쿼리 수에 조회된다.
	 */
	@Test
	void workerCandidateKeysetPagesCover257And512DueTargetsWithinTenant()
	{
		for(int i = 0; i < 512; i++)
		{
			String targetId = String.format("page-%03d", i);
			jdbc.update("INSERT INTO target_guard (tenant_id,target_id,capacity,health_valid_until) "
								+ "VALUES (?,?,1,clock_timestamp()+interval '1 hour')", tenant, targetId);
			jdbc.update(
					"INSERT INTO queue_entry (id,tenant_id,target_id,visitor_id,status,queue_sequence,epoch,claim_until) "
							+ "VALUES (?,?,?,'visitor','RESERVED',1,1,clock_timestamp()-interval '1 second')",
					UUID.randomUUID(), tenant, targetId);
		}
		jdbc.update("INSERT INTO target_guard (tenant_id,target_id,capacity,health_valid_until) "
							+ "VALUES (?, 'page-999-other', 1, clock_timestamp()+interval '1 hour')", otherTenant);
		jdbc.update(
				"INSERT INTO queue_entry (id,tenant_id,target_id,visitor_id,status,queue_sequence,epoch,claim_until) "
						+ "VALUES (?,?, 'page-999-other','visitor','RESERVED',1,1,clock_timestamp()-interval '1 second')",
				UUID.randomUUID(), otherTenant);

		long started = System.nanoTime();
		List<String> found = new ArrayList<>();
		String cursor = "";
		int queries = 0;
		while(true)
		{
			List<String> page = workerCandidates(tenant, false, cursor);
			queries++;
			if(page.isEmpty())
			{
				break;
			}
			found.addAll(page);
			cursor = page.get(page.size() - 1);
			if(queries == 1)
			{
				// A target that becomes due behind the cursor is picked up when the next worker pass resets it.
				jdbc.update("INSERT INTO target_guard (tenant_id,target_id,capacity,health_valid_until) "
									+ "VALUES (?, 'page-100-new', 1, clock_timestamp()+interval '1 hour')", tenant);
				jdbc.update(
						"INSERT INTO queue_entry (id,tenant_id,target_id,visitor_id,status,queue_sequence,epoch,claim_until) "
								+ "VALUES (?,?, 'page-100-new','visitor','RESERVED',1,1,clock_timestamp()-interval '1 second')",
						UUID.randomUUID(), tenant);
			}
		}
		List<String> nextPass = workerCandidates(tenant, false);
		queries++;
		long elapsedMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started);
		assertThat(found).hasSize(512).contains("page-256", "page-511").doesNotContain("page-999-other");
		assertThat(nextPass).contains("page-100-new");
		assertThat(queries).isEqualTo(4); // 3 keyset reads for 512 due rows plus one fresh-pass query.
		assertThat(elapsedMillis).isLessThan(5000);
	}

	/**
	 * 지정한 테넌트의 시험 대상을 초기화한다.
	 *
	 * @param owner 테넌트 식별자
	 */
	private void initialize(String owner)
	{
		jdbc.update("INSERT INTO target_guard (tenant_id,target_id,capacity) VALUES (?,?,1)", owner, TARGET);
		worker.runTenantOnce(owner);
		assertThat(state(owner)).isEqualTo("RUNNING");
	}

	/**
	 * 지정한 테넌트의 건강 모니터를 한 차례 실행한다.
	 *
	 * @param owner 테넌트 식별자
	 */
	private void runMonitor(String owner)
	{
		var monitor = new QueueHealthMonitor(recovery, owner, false, 2, 8, 8, 2000, 200);
		try
		{
			monitor.runOnce();
		}
		finally
		{
			monitor.stop();
		}
	}

	/**
	 * 지정 테넌트에서 건강 모니터 후보를 조회한다.
	 *
	 * @param owner   시험 테넌트
	 * @param promote 미사용 호환 인자
	 * @return 건강 확인이 필요한 대상
	 */
	private List<String> candidates(String owner, boolean promote)
	{
		per.surisuri.trafficgate.common.tenant.TenantContext.set(owner);
		try
		{
			return recovery.healthCandidates("", 256, 0);
		}
		finally
		{
			per.surisuri.trafficgate.common.tenant.TenantContext.clear();
		}
	}

	/**
	 * 지정 테넌트에서 첫 작업자 후보 페이지를 조회한다.
	 *
	 * @param owner   시험 테넌트
	 * @param promote 자동 승격 활성화 여부
	 * @return 작업 대상 식별자
	 */
	private List<String> workerCandidates(String owner, boolean promote)
	{
		return workerCandidates(owner, promote, "");
	}

	/**
	 * 지정 테넌트에서 작업자 후보 페이지를 조회한다.
	 *
	 * @param owner       시험 테넌트
	 * @param promote     자동 승격 활성화 여부
	 * @param afterTarget 이전 페이지 마지막 대상
	 * @return 작업 대상 식별자
	 */
	private List<String> workerCandidates(String owner, boolean promote, String afterTarget)
	{
		per.surisuri.trafficgate.common.tenant.TenantContext.set(owner);
		try
		{
			return recovery.workerCandidates(afterTarget, 256, 0, promote);
		}
		finally
		{
			per.surisuri.trafficgate.common.tenant.TenantContext.clear();
		}
	}

	/**
	 * 시험 대상의 건강 기한을 확인한다.
	 *
	 * @param owner 테넌트 식별자
	 * @return 건강 기한이 유효하면 true
	 */
	private boolean healthy(String owner)
	{
		return Boolean.TRUE.equals(jdbc.queryForObject(
				"SELECT health_valid_until > clock_timestamp() FROM target_guard WHERE tenant_id=? AND target_id=?",
				Boolean.class, owner, TARGET));
	}

	/**
	 * 시험 대상의 현재 세대를 조회한다.
	 *
	 * @param owner 테넌트 식별자
	 * @return 대기열 세대
	 */
	private long epoch(String owner)
	{
		return jdbc.queryForObject("SELECT epoch FROM target_guard WHERE tenant_id=? AND target_id=?", Long.class,
								   owner, TARGET);
	}

	/**
	 * 시험 대상의 현재 상태를 조회한다.
	 *
	 * @param owner 테넌트 식별자
	 * @return 대상 상태 이름
	 */
	private String state(String owner)
	{
		return jdbc.queryForObject("SELECT state FROM target_guard WHERE tenant_id=? AND target_id=?", String.class,
								   owner, TARGET);
	}
}
