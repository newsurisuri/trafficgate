/*
 * @(#)IndependentWorkerTenantContextIntegrationTest.java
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
package per.surisuri.trafficgate.application.queue;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.util.ReflectionTestUtils;
import per.surisuri.trafficgate.common.tenant.TenantContext;
import per.surisuri.trafficgate.domain.queue.ETargetGuardState;
import per.surisuri.trafficgate.domain.queue.QueueWorkerSnapshot;
import per.surisuri.trafficgate.domain.queue.RecoverySnapshot;

import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * 독립 작업자 풀의 오염 차단과 중첩 호출의 문맥 복원을 검증한다.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-13
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.NONE, properties = {
		"trafficgate.health-monitor.enabled=false", "trafficgate.worker.tenants=",
		"trafficgate.worker.auto-promote=false", "trafficgate.waiting-cleanup.enabled=false"})
@EnabledIfEnvironmentVariable(named = "TRAFFICGATE_INTEGRATION_TESTS", matches = "true")
class IndependentWorkerTenantContextIntegrationTest
{
	/**
	 * 실제 대기열 복구 및 건강 확인 서비스.
	 */
	@Autowired
	private QueueRecoveryService recovery;
	/**
	 * 실제 대기열 조정 서비스.
	 */
	@Autowired
	private QueueCoordinator coordinator;
	/**
	 * 실제 입장 서비스.
	 */
	@Autowired
	private AdmissionService admissions;
	/**
	 * 격리된 시험 DB.
	 */
	@Autowired
	private JdbcTemplate jdbc;
	/**
	 * 격리된 시험 Redis.
	 */
	@Autowired
	private StringRedisTemplate redis;

	/**
	 * 오염된 QueueWorker 풀이 업무를 차단하고 정리 후 재사용되는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void queueWorkerRejectsContaminationThenReusesCleanThreads() throws Exception
	{
		String a = "tg6-a-" + UUID.randomUUID(), b = "tg6-b-" + UUID.randomUUID();
		String key = "tg6:test:" + UUID.randomUUID();
		insertTargets(a);
		insertTargets(b);
		assertThat(countState(b, "RUNNING")).isEqualTo(2);
		redis.opsForValue().set(key, "synthetic-a");
		var worker = new QueueWorker(recovery, coordinator, admissions, "", false, 2, false);
		CountDownLatch release = new CountDownLatch(1);
		try
		{
			ExecutorService pool = (ExecutorService) ReflectionTestUtils.getField(worker, "targetWorkers");
			contaminateOneAndHoldOther(pool, a, release);
			TenantContext.set(a);
			worker.runTenantOnce(b);
			assertThat(TenantContext.requireTenantId()).isEqualTo(a);
			release.countDown();
			assertThat(countState(a, "RUNNING")).isEqualTo(2);
			assertThat(redis.opsForValue().get(key)).isEqualTo("synthetic-a");
			worker.runTenantOnce(b);
			assertThat(countState(b, "TIME_BLOCKED")).isEqualTo(2);
			assertThat(countState(a, "RUNNING")).isEqualTo(2);
			assertThat(TenantContext.requireTenantId()).isEqualTo(a);
			// 다음 실행이 두 작업자 스레드를 실제로 다시 사용하도록 합성 상태를 준비한다.
			jdbc.update("UPDATE target_guard SET state='RUNNING', clock_checked_at=clock_timestamp(), "
								+ "clock_blocked_at=NULL, clock_previous_state=NULL, clock_incident_id=NULL, "
								+ "health_valid_until=clock_timestamp()-interval '1 second' WHERE tenant_id=?", b);
			worker.runTenantOnce(b);
			assertThat(TenantContext.requireTenantId()).isEqualTo(a);
			assertThat(probe(pool, null)).containsExactly("empty", "empty");
		}
		finally
		{
			release.countDown();
			TenantContext.clear();
			worker.stop();
			deleteTargets(a);
			deleteTargets(b);
			redis.delete(key);
		}
	}

	/**
	 * 오염된 건강 확인 풀이 업무를 차단하고 정리 후 재사용되는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void healthMonitorRejectsContaminationThenReusesCleanThreads() throws Exception
	{
		String a = "tg6-a-" + UUID.randomUUID(), b = "tg6-b-" + UUID.randomUUID();
		String key = "tg6:test:" + UUID.randomUUID();
		insertTargets(a);
		insertTargets(b);
		redis.opsForValue().set(key, "synthetic-a");
		var monitor = new QueueHealthMonitor(recovery, b, false, 2, 8, 8, 2000, 200);
		CountDownLatch release = new CountDownLatch(1);
		try
		{
			ExecutorService pool = (ExecutorService) ReflectionTestUtils.getField(monitor, "workers");
			contaminateOneAndHoldOther(pool, a, release);
			TenantContext.set(a);
			monitor.runOnce();
			assertThat(TenantContext.requireTenantId()).isEqualTo(a);
			pool.submit(() ->
						{
						}).get(10, TimeUnit.SECONDS);
			release.countDown();
			assertThat(probe(pool, null)).containsExactly("empty", "empty");
			assertThat(countState(b, "RUNNING")).isGreaterThanOrEqualTo(1);
			assertThat(countState(a, "RUNNING")).isEqualTo(2);
			assertThat(redis.opsForValue().get(key)).isEqualTo("synthetic-a");
			TenantContext.set(b);
			assertThat(monitor.forCurrentAdmin().metrics().failed()).isEqualTo(1);
			TenantContext.set(a);
			monitor.runOnce();
			assertThat(probe(pool, null)).containsExactly("empty", "empty");
			assertThat(countState(b, "TIME_BLOCKED")).isEqualTo(2);
			assertThat(countState(a, "RUNNING")).isEqualTo(2);
			assertThat(TenantContext.requireTenantId()).isEqualTo(a);
		}
		finally
		{
			release.countDown();
			TenantContext.clear();
			monitor.stop();
			deleteTargets(a);
			deleteTargets(b);
			redis.delete(key);
		}
	}

	/**
	 * 독립 건강 확인 발송 스레드가 잔여 문맥을 차단하고 다음 발송에 재사용되는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void healthDispatcherRejectsContaminationThenReusesCleanThread() throws Exception
	{
		String a = "tg6-a-" + UUID.randomUUID(), b = "tg6-b-" + UUID.randomUUID();
		insertTargets(a);
		insertTargets(b);
		var monitor = new QueueHealthMonitor(recovery, b, false, 2, 8, 8, 2000, 200);
		try
		{
			ExecutorService scheduler = (ExecutorService) ReflectionTestUtils.getField(monitor, "scheduler");
			ExecutorService workers = (ExecutorService) ReflectionTestUtils.getField(monitor, "workers");
			scheduler.submit(() -> TenantContext.set(a)).get(10, TimeUnit.SECONDS);
			scheduler.submit(() -> ReflectionTestUtils.invokeMethod(monitor, "runOnceSafely")).get(10,
																								   TimeUnit.SECONDS);
			assertThat(scheduler.submit(TenantContext::currentTenantId).get(10, TimeUnit.SECONDS)).isEmpty();
			assertThat(countState(b, "RUNNING")).isEqualTo(2);
			assertThat(countState(a, "RUNNING")).isEqualTo(2);
			TenantContext.set(b);
			assertThat(monitor.forCurrentAdmin().metrics().dispatchFailures()).isEqualTo(1);
			TenantContext.clear();
			scheduler.submit(() -> ReflectionTestUtils.invokeMethod(monitor, "runOnceSafely")).get(10,
																								   TimeUnit.SECONDS);
			assertThat(probe(workers, null)).containsExactly("empty", "empty");
			assertThat(countState(b, "TIME_BLOCKED")).isEqualTo(2);
			assertThat(countState(a, "RUNNING")).isEqualTo(2);
		}
		finally
		{
			TenantContext.clear();
			monitor.stop();
			deleteTargets(a);
			deleteTargets(b);
		}
	}

	/**
	 * 같은 대상 식별자의 두 테넌트를 실제 저장소에서 병렬 처리하고 문맥 정리를 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void parallelTenantsOperateOnSeparateDatabaseRows() throws Exception
	{
		String a = "tg6-a-" + UUID.randomUUID(), b = "tg6-b-" + UUID.randomUUID();
		String key = "tg6:test:" + UUID.randomUUID();
		insertTargets(a);
		insertTargets(b);
		redis.opsForValue().set(key, "synthetic");
		var worker = new QueueWorker(recovery, coordinator, admissions, "", false, 2, false);
		ExecutorService callers = Executors.newFixedThreadPool(2);
		CountDownLatch ready = new CountDownLatch(2), release = new CountDownLatch(1);
		try
		{
			Future<?> first = callers.submit(() ->
											 {
												 ready.countDown();
												 release.await();
												 worker.runTenantOnce(a);
												 return null;
											 });
			Future<?> second = callers.submit(() ->
											  {
												  ready.countDown();
												  release.await();
												  worker.runTenantOnce(b);
												  return null;
											  });
			assertThat(ready.await(10, TimeUnit.SECONDS)).isTrue();
			release.countDown();
			first.get(10, TimeUnit.SECONDS);
			second.get(10, TimeUnit.SECONDS);
			assertThat(countState(a, "TIME_BLOCKED")).isEqualTo(2);
			assertThat(countState(b, "TIME_BLOCKED")).isEqualTo(2);
			assertThat(redis.opsForValue().get(key)).isEqualTo("synthetic");
			assertThat(probe((ExecutorService) ReflectionTestUtils.getField(worker, "targetWorkers"),
							 null)).containsExactly("empty", "empty");
		}
		finally
		{
			release.countDown();
			callers.shutdownNow();
			worker.stop();
			deleteTargets(a);
			deleteTargets(b);
			redis.delete(key);
		}
	}

	/**
	 * 병렬 A/B 처리 중 예외가 발생해도 각 작업 문맥과 풀 재사용이 안전한지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void parallelTenantsAndExceptionLeaveNoContextOnPoolReuse() throws Exception
	{
		var service = mock(QueueRecoveryService.class);
		Set<String> observed = ConcurrentHashMap.newKeySet();
		CountDownLatch entered = new CountDownLatch(2), release = new CountDownLatch(1);
		when(service.workerCandidates("", 256, 0, false)).thenReturn(List.of("bad", "ok"));
		when(service.checkClockSnapshots(anyList(), org.mockito.ArgumentMatchers.eq(true))).thenAnswer(call ->
																									   {
																										   observed.add(
																												   TenantContext.requireTenantId());
																										   entered.countDown();
																										   if(!release.await(
																												   10,
																												   TimeUnit.SECONDS))
																										   {
																											   throw new IllegalStateException(
																													   "test timeout");
																										   }
																										   if("tenant-a".equals(
																												   TenantContext.requireTenantId()))
																										   {
																											   throw new IllegalStateException(
																													   "synthetic batch failure");
																										   }
																										   @SuppressWarnings("unchecked") List<String> targets = call.getArgument(
																												   0);
																										   return targets.stream()
																												   .map(target -> new QueueWorkerSnapshot(
																														   target,
																														   new RecoverySnapshot(
																																   ETargetGuardState.RUNNING,
																																   1,
																																   null,
																																   false),
																														   false))
																												   .toList();
																									   });
		when(service.checkClockSnapshot(anyString(), org.mockito.ArgumentMatchers.eq(true))).thenAnswer(call ->
																										{
																											if("bad".equals(
																													call.getArgument(
																															0)))
																											{
																												jdbc.queryForObject(
																														"SELECT 1 / 0",
																														Integer.class);
																											}
																											return Optional.empty();
																										});
		var worker = new QueueWorker(service, mock(QueueCoordinator.class), mock(AdmissionService.class), "", false, 2,
									 false);
		ExecutorService callers = Executors.newFixedThreadPool(2);
		try
		{
			Future<?> first = callers.submit(() -> worker.runTenantOnce("tenant-a"));
			Future<?> second = callers.submit(() -> worker.runTenantOnce("tenant-b"));
			assertThat(entered.await(10, TimeUnit.SECONDS)).isTrue();
			release.countDown();
			first.get(10, TimeUnit.SECONDS);
			second.get(10, TimeUnit.SECONDS);
			assertThat(observed).containsExactlyInAnyOrder("tenant-a", "tenant-b");
			ExecutorService pool = (ExecutorService) ReflectionTestUtils.getField(worker, "targetWorkers");
			assertThat(probe(pool, null)).containsExactly("empty", "empty");
		}
		finally
		{
			release.countDown();
			callers.shutdownNow();
			worker.stop();
		}
	}

	/**
	 * 건강 확인에서 실제 DB 오류가 발생해도 실패를 집계하고 스레드 문맥을 정리하는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void healthMonitorClearsThreadsAndMetricsAfterDatabaseError() throws Exception
	{
		var service = mock(QueueRecoveryService.class);
		Set<String> observed = ConcurrentHashMap.newKeySet();
		CountDownLatch entered = new CountDownLatch(2), release = new CountDownLatch(1);
		when(service.healthCandidates(anyString(), anyInt(), anyInt())).thenReturn(List.of("bad", "ok"));
		when(service.checkClockSnapshot(anyString(), org.mockito.ArgumentMatchers.eq(true))).thenAnswer(call ->
																										{
																											observed.add(
																													TenantContext.requireTenantId());
																											entered.countDown();
																											if(!release.await(
																													10,
																													TimeUnit.SECONDS))
																											{
																												throw new IllegalStateException(
																														"test timeout");
																											}
																											return Optional.of(
																													new RecoverySnapshot(
																															ETargetGuardState.RUNNING,
																															1,
																															null,
																															false));
																										});
		when(service.refreshHealth(anyString(), org.mockito.ArgumentMatchers.eq(false))).thenAnswer(call ->
																									{
																										if("bad".equals(
																												call.getArgument(
																														0)))
																										{
																											jdbc.queryForObject(
																													"SELECT 1 / 0",
																													Integer.class);
																										}
																										return EQueueHealthRefresh.NO_DUE_WORK;
																									});
		var monitor = new QueueHealthMonitor(service, "tenant-b", false, 2, 8, 8, 2000, 200);
		try
		{
			monitor.runOnce();
			assertThat(entered.await(10, TimeUnit.SECONDS)).isTrue();
			release.countDown();
			ExecutorService pool = (ExecutorService) ReflectionTestUtils.getField(monitor, "workers");
			assertThat(probe(pool, null)).containsExactly("empty", "empty");
			assertThat(observed).containsExactly("tenant-b");
			TenantContext.set("tenant-b");
			var metrics = monitor.forCurrentAdmin().metrics();
			assertThat(metrics.pending()).isZero();
			assertThat(metrics.failed()).isEqualTo(1);
			assertThat(metrics.clockSkipped()).isZero();
			assertThat(metrics.refreshed()).isEqualTo(1);
		}
		finally
		{
			release.countDown();
			TenantContext.clear();
			monitor.stop();
		}
	}

	/**
	 * 한 스레드에 잔여 문맥을 남기고 다른 스레드를 붙잡아 진입 순서를 고정한다.
	 *
	 * @param pool    대상 작업자 풀
	 * @param tenant  주입할 합성 테넌트
	 * @param release 붙잡은 스레드를 해제할 신호
	 * @throws Exception 실행 또는 대기에 실패했을 때
	 */
	private static void contaminateOneAndHoldOther(ExecutorService pool, String tenant, CountDownLatch release)
			throws Exception
	{
		CountDownLatch both = new CountDownLatch(2);
		Future<?> contaminated = pool.submit(() ->
											 {
												 TenantContext.set(tenant);
												 both.countDown();
												 if(!both.await(10, TimeUnit.SECONDS))
												 {
													 throw new IllegalStateException("test timeout");
												 }
												 return null;
											 });
		pool.submit(() ->
					{
						both.countDown();
						if(!release.await(10, TimeUnit.SECONDS))
						{
							throw new IllegalStateException("test timeout");
						}
						return null;
					});
		assertThat(both.await(10, TimeUnit.SECONDS)).isTrue();
		contaminated.get(10, TimeUnit.SECONDS);
	}

	/**
	 * 각 풀 스레드에 동시에 진입해 지정한 오염을 설정하거나 현재 문맥을 관찰한다.
	 *
	 * @param pool   대상 작업자 풀
	 * @param tenant 설정할 합성 테넌트, 관찰만 하면 null
	 * @return 두 스레드가 관찰한 문맥
	 * @throws Exception 실행 또는 대기에 실패했을 때
	 */
	private static List<String> probe(ExecutorService pool, String tenant) throws Exception
	{
		CountDownLatch both = new CountDownLatch(2), release = new CountDownLatch(1);
		Callable<String> action = () ->
		{
			if(tenant != null)
			{
				TenantContext.set(tenant);
			}
			both.countDown();
			if(!release.await(10, TimeUnit.SECONDS))
			{
				throw new IllegalStateException("test timeout");
			}
			return TenantContext.currentTenantId().orElse("empty");
		};
		Future<String> first = pool.submit(action), second = pool.submit(action);
		try
		{
			assertThat(both.await(10, TimeUnit.SECONDS)).isTrue();
		}
		finally
		{
			release.countDown();
		}
		return List.of(first.get(10, TimeUnit.SECONDS), second.get(10, TimeUnit.SECONDS));
	}

	/**
	 * 동일 식별자의 만료된 시계 상태 대상 두 개를 합성 테넌트에 생성한다.
	 *
	 * @param tenant 시험 테넌트
	 */
	private void insertTargets(String tenant)
	{
		for(String target : List.of("one", "two"))
		{
			jdbc.update(
					"INSERT INTO target_guard (tenant_id,target_id,capacity,clock_checked_at) VALUES (?,?,1,clock_timestamp()-interval '1 minute')",
					tenant, target);
		}
	}

	/**
	 * 합성 테넌트의 특정 상태 대상 수를 조회한다.
	 *
	 * @param tenant 시험 테넌트
	 * @param state  조회할 상태
	 * @return 해당 상태 대상 수
	 */
	private int countState(String tenant, String state)
	{
		return jdbc.queryForObject("SELECT count(*) FROM target_guard WHERE tenant_id=? AND state=?", Integer.class,
								   tenant, state);
	}

	/**
	 * 합성 테넌트의 시험 대상만 제거한다.
	 *
	 * @param tenant 시험 테넌트
	 */
	private void deleteTargets(String tenant)
	{
		jdbc.update("DELETE FROM queue_recovery_event WHERE tenant_id=?", tenant);
		jdbc.update("DELETE FROM clock_recovery_event WHERE tenant_id=?", tenant);
		jdbc.update("DELETE FROM target_guard WHERE tenant_id=?", tenant);
	}
}
