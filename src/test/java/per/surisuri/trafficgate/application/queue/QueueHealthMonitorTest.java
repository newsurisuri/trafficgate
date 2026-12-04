/*
 * @(#)QueueHealthMonitorTest.java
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
import per.surisuri.trafficgate.common.tenant.TenantContext;
import per.surisuri.trafficgate.domain.queue.ETargetGuardState;
import per.surisuri.trafficgate.domain.queue.QueueProjectionInconsistentException;
import per.surisuri.trafficgate.domain.queue.QueueProjectionUnavailableException;
import per.surisuri.trafficgate.domain.queue.RecoverySnapshot;

import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Gate 건강 확인의 작업 제한과 테넌트 문맥을 검증한다.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-05
 */
class QueueHealthMonitorTest
{
	/**
	 * 보존 정책의 건강 검사가 Redis 단절을 관측하면 작업자를 굶기지 않고 같은 세대를 차단한다.
	 *
	 * @throws Exception 실행 중인 건강 모니터 작업을 기다리지 못한 경우
	 */
	@Test
	void preservingHealthCheckBlocksObservedEpochWhenRedisIsUnavailable() throws Exception
	{
		var recovery = mock(QueueRecoveryService.class);
		var blocked = new CountDownLatch(1);
		when(recovery.healthCandidates(anyString(), anyInt(), anyInt())).thenReturn(List.of("target"));
		when(recovery.checkClockSnapshot("target", true)).thenReturn(
				Optional.of(new RecoverySnapshot(ETargetGuardState.RUNNING, 7, null, false)));
		when(recovery.refreshHealth("target", false)).thenThrow(new QueueProjectionUnavailableException());
		when(recovery.blockRedis("target", 7)).thenAnswer(call ->
														  {
															  blocked.countDown();
															  return true;
														  });
		var monitor = new QueueHealthMonitor(recovery, "tenant", false, 1, 2, 1, 2000, 200, true);
		try
		{
			monitor.runOnce();
			assertThat(blocked.await(5, TimeUnit.SECONDS)).isTrue();
		}
		finally
		{
			monitor.stop();
		}
		verify(recovery).blockRedis("target", 7);
	}

	/**
	 * 이전 설정이 꺼져 있어도 건강 검사 전송 실패에서 관측 세대를 차단한다.
	 *
	 * @throws Exception 건강 검사 작업의 완료를 기다리지 못한 경우
	 */
	@Test
	void unavailableHealthCheckBlocksWhenPreservationSettingIsFalse() throws Exception
	{
		var recovery = mock(QueueRecoveryService.class);
		var blocked = new CountDownLatch(1);
		when(recovery.healthCandidates(anyString(), anyInt(), anyInt())).thenReturn(List.of("target"));
		when(recovery.checkClockSnapshot("target", true)).thenReturn(
				Optional.of(new RecoverySnapshot(ETargetGuardState.RUNNING, 8, null, false)));
		when(recovery.refreshHealth("target", false)).thenThrow(new QueueProjectionUnavailableException());
		when(recovery.blockRedis("target", 8)).thenAnswer(call ->
														  {
															  blocked.countDown();
															  return true;
														  });
		var monitor = new QueueHealthMonitor(recovery, "tenant", false, 1, 2, 1, 2000, 200, false);
		try
		{
			monitor.runOnce();
			assertThat(blocked.await(5, TimeUnit.SECONDS)).isTrue();
		}
		finally
		{
			monitor.stop();
		}
		verify(recovery).blockRedis("target", 8);
	}

	/**
	 * 확인된 투영 불일치를 발견한 건강 검사도 대상 epoch를 차단한다.
	 *
	 * @throws Exception 건강 검사 작업의 완료를 기다리지 못한 경우
	 */
	@Test
	void inconsistentHealthCheckBlocksObservedEpoch() throws Exception
	{
		var recovery = mock(QueueRecoveryService.class);
		var blocked = new CountDownLatch(1);
		when(recovery.healthCandidates(anyString(), anyInt(), anyInt())).thenReturn(List.of("target"));
		when(recovery.checkClockSnapshot("target", true)).thenReturn(
				Optional.of(new RecoverySnapshot(ETargetGuardState.RUNNING, 9, null, false)));
		when(recovery.refreshHealth("target", false)).thenThrow(new QueueProjectionInconsistentException());
		when(recovery.blockRedis("target", 9)).thenAnswer(call ->
														  {
															  blocked.countDown();
															  return true;
														  });
		var monitor = new QueueHealthMonitor(recovery, "tenant", false, 1, 2, 1, 2000, 200, false);
		try
		{
			monitor.runOnce();
			assertThat(blocked.await(5, TimeUnit.SECONDS)).isTrue();
		}
		finally
		{
			monitor.stop();
		}
		verify(recovery).blockRedis("target", 9);
	}

	/**
	 * 테넌트 목록 조회가 실패해도 호출 전 문맥을 복원한다.
	 */
	@Test
	void restoresCallerTenantAfterCandidateLookupFailure()
	{
		var recovery = mock(QueueRecoveryService.class);
		when(recovery.healthCandidates(anyString(), anyInt(), anyInt())).thenAnswer(call ->
																					{
																						assertThat(
																								TenantContext.requireTenantId()).isEqualTo(
																								"worker-tenant");
																						throw new IllegalStateException(
																								"synthetic");
																					});
		var monitor = new QueueHealthMonitor(recovery, "worker-tenant", false, 1, 2, 1, 2000, 200);
		TenantContext.set("caller-tenant");
		try
		{
			monitor.runOnce();
			assertThat(TenantContext.requireTenantId()).isEqualTo("caller-tenant");
		}
		finally
		{
			TenantContext.clear();
			monitor.stop();
		}
	}

	/**
	 * 병렬 건강 확인이 테넌트 격리를 유지하고 호출자의 문맥을 정리하는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void parallelChecksPreserveTenantIsolationAndClearTheCaller() throws Exception
	{
		var recovery = mock(QueueRecoveryService.class);
		Set<String> tenants = ConcurrentHashMap.newKeySet();
		CountDownLatch checked = new CountDownLatch(2);
		when(recovery.healthCandidates(anyString(), anyInt(), anyInt())).thenReturn(List.of("same-target"));
		when(recovery.checkClockSnapshot("same-target", true)).thenAnswer(call ->
																		  {
																			  tenants.add(
																					  TenantContext.requireTenantId());
																			  checked.countDown();
																			  return Optional.of(new RecoverySnapshot(
																					  ETargetGuardState.RUNNING, 1,
																					  null, false));
																		  });
		var monitor = new QueueHealthMonitor(recovery, "tenant-a,tenant-b", false, 2, 4, 1, 2000, 200);
		try
		{
			monitor.runOnce();
			assertThat(checked.await(5, TimeUnit.SECONDS)).isTrue();
			assertThat(tenants).containsExactlyInAnyOrder("tenant-a", "tenant-b");
			assertThatThrownBy(TenantContext::requireTenantId).isInstanceOf(IllegalStateException.class);
		}
		finally
		{
			monitor.stop();
		}
		verify(recovery, times(2)).refreshHealth("same-target", false);
	}

	/**
	 * 작업 큐가 제한되고 같은 대상이 중복 제출되지 않는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void queueIsBoundedAndDoesNotSubmitTheSameTargetTwice() throws Exception
	{
		var recovery = mock(QueueRecoveryService.class);
		CountDownLatch entered = new CountDownLatch(1), release = new CountDownLatch(1);
		when(recovery.healthCandidates(anyString(), anyInt(), anyInt())).thenReturn(List.of("target-a", "target-b"));
		when(recovery.checkClockSnapshot(anyString(), eq(true))).thenAnswer(call ->
																			{
																				entered.countDown();
																				release.await(5, TimeUnit.SECONDS);
																				return Optional.empty();
																			});
		var monitor = new QueueHealthMonitor(recovery, "tenant", false, 1, 2, 2, 2000, 200);
		try
		{
			monitor.runOnce();
			assertThat(entered.await(5, TimeUnit.SECONDS)).isTrue();
			monitor.runOnce();
			verify(recovery, times(1)).healthCandidates(anyString(), anyInt(), anyInt());
			TenantContext.set("tenant");
			try
			{
				var snapshot = monitor.forCurrentAdmin().metrics();
				assertThat(snapshot.saturated()).isTrue();
				assertThat(snapshot.pending()).isEqualTo(2);
				assertThat(snapshot.runningTasks()).isEqualTo(1);
				assertThat(snapshot.saturationEvents()).isEqualTo(1);
			}
			finally
			{
				TenantContext.clear();
			}
		}
		finally
		{
			release.countDown();
			monitor.stop();
		}
		verify(recovery, times(2)).checkClockSnapshot(anyString(), eq(true));
		verify(recovery, never()).refreshHealth(anyString(), org.mockito.ArgumentMatchers.anyBoolean());
		TenantContext.set("tenant");
		try
		{
			var snapshot = monitor.forCurrentAdmin().metrics();
			assertThat(snapshot.pending()).isZero();
			assertThat(snapshot.completed()).isEqualTo(2);
			assertThat(snapshot.clockSkipped()).isEqualTo(2);
			assertThat(snapshot.saturated()).isFalse();
		}
		finally
		{
			TenantContext.clear();
		}
	}

	/**
	 * 잘못된 작업 한도 설정을 거부하는지 검증한다.
	 */
	@Test
	void invalidBoundsAreRejected()
	{
		var recovery = mock(QueueRecoveryService.class);
		assertThatThrownBy(() -> new QueueHealthMonitor(recovery, "tenant", true, 4, 3, 64, 2000, 200)).isInstanceOf(
				IllegalArgumentException.class);
		assertThatThrownBy(() -> new QueueHealthMonitor(recovery, "tenant", true, 4, 128, 257, 2000, 200)).isInstanceOf(
				IllegalArgumentException.class);
	}

	/**
	 * 이미 처리 중인 대상을 다시 대기열에 넣지 않는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void inFlightTargetIsNotQueuedAgain() throws Exception
	{
		var recovery = mock(QueueRecoveryService.class);
		CountDownLatch entered = new CountDownLatch(1), release = new CountDownLatch(1);
		when(recovery.healthCandidates(anyString(), anyInt(), anyInt())).thenReturn(List.of("target"));
		when(recovery.checkClockSnapshot("target", true)).thenAnswer(call ->
																	 {
																		 entered.countDown();
																		 release.await(5, TimeUnit.SECONDS);
																		 return Optional.empty();
																	 });
		var monitor = new QueueHealthMonitor(recovery, "tenant", false, 1, 2, 1, 2000, 200);
		try
		{
			monitor.runOnce();
			assertThat(entered.await(5, TimeUnit.SECONDS)).isTrue();
			monitor.runOnce();
		}
		finally
		{
			release.countDown();
			monitor.stop();
		}
		verify(recovery, times(2)).healthCandidates(anyString(), anyInt(), anyInt());
		verify(recovery, times(1)).checkClockSnapshot("target", true);
	}

	/**
	 * 대상 커서가 첫 페이지만 반복 조회하지 않고 순환하는지 검증한다.
	 */
	@Test
	void candidateCursorWrapsInsteadOfRepeatedlyScanningTheFirstPage()
	{
		var recovery = mock(QueueRecoveryService.class);
		when(recovery.healthCandidates(eq(""), anyInt(), anyInt())).thenReturn(List.of("a"));
		when(recovery.healthCandidates(eq("a"), anyInt(), anyInt())).thenReturn(List.of("z"));
		when(recovery.healthCandidates(eq("z"), anyInt(), anyInt())).thenReturn(List.of());
		var monitor = new QueueHealthMonitor(recovery, "tenant", false, 1, 8, 1, 2000, 200);
		try
		{
			monitor.runOnce();
			monitor.runOnce();
			monitor.runOnce();
		}
		finally
		{
			monitor.stop();
		}
		var order = org.mockito.Mockito.inOrder(recovery);
		order.verify(recovery).healthCandidates(eq(""), anyInt(), anyInt());
		order.verify(recovery).healthCandidates(eq("a"), anyInt(), anyInt());
		order.verify(recovery).healthCandidates(eq("z"), anyInt(), anyInt());
		order.verify(recovery).healthCandidates(eq(""), anyInt(), anyInt());
	}

	/**
	 * 가득 찬 큐가 다음 테넌트 조회를 영구히 막지 않는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void aFullQueueDoesNotKeepTheNextTenantFromBeingScanned() throws Exception
	{
		var recovery = mock(QueueRecoveryService.class);
		Set<String> scanned = ConcurrentHashMap.newKeySet();
		CountDownLatch entered = new CountDownLatch(1), release = new CountDownLatch(1);
		when(recovery.healthCandidates(anyString(), anyInt(), anyInt())).thenAnswer(call ->
																					{
																						scanned.add(
																								TenantContext.requireTenantId());
																						return List.of("target");
																					});
		when(recovery.checkClockSnapshot("target", true)).thenAnswer(call ->
																	 {
																		 entered.countDown();
																		 release.await(5, TimeUnit.SECONDS);
																		 return Optional.empty();
																	 });
		var monitor = new QueueHealthMonitor(recovery, "tenant-a,tenant-b", false, 1, 1, 1, 2000, 200);
		try
		{
			monitor.runOnce();
			assertThat(entered.await(5, TimeUnit.SECONDS)).isTrue();
			monitor.runOnce();
			release.countDown();
			org.awaitility.Awaitility.await().atMost(Duration.ofSeconds(3)).untilAsserted(() ->
																						  {
																							  monitor.runOnce();
																							  assertThat(
																									  scanned).contains(
																									  "tenant-b");
																						  });
		}
		finally
		{
			release.countDown();
			monitor.stop();
		}
	}

	/**
	 * 대상이 없는 테넌트도 회당 조회 수가 제한되고 결국 순회되는지 검증한다.
	 */
	@Test
	void emptyTenantsAreAlsoLimitedPerTickAndEventuallyVisited()
	{
		var recovery = mock(QueueRecoveryService.class);
		Set<String> scanned = ConcurrentHashMap.newKeySet();
		String tenants = java.util.stream.IntStream.range(0, 50).mapToObj(i -> "tenant-" + i).collect(
				java.util.stream.Collectors.joining(","));
		when(recovery.healthCandidates(anyString(), anyInt(), anyInt())).thenAnswer(call ->
																					{
																						scanned.add(
																								TenantContext.requireTenantId());
																						return List.of();
																					});
		var monitor = new QueueHealthMonitor(recovery, tenants, false, 1, 2, 1, 2000, 200);
		try
		{
			monitor.runOnce();
			assertThat(scanned).hasSize(32);
			monitor.runOnce();
			assertThat(scanned).hasSize(50);
		}
		finally
		{
			monitor.stop();
		}
	}

	/**
	 * 관리자가 공유 지표나 다른 테넌트의 전역 지표를 읽지 못하는지 검증한다.
	 */
	@Test
	void administratorCannotReadSharedOrOtherTenantsGlobalCounters()
	{
		var recovery = mock(QueueRecoveryService.class);
		var single = new QueueHealthMonitor(recovery, "tenant-a", false, 1, 2, 1, 2000, 200);
		var shared = new QueueHealthMonitor(recovery, "tenant-a,tenant-b", false, 1, 2, 1, 2000, 200);
		try
		{
			assertThatThrownBy(single::forCurrentAdmin).isInstanceOf(IllegalStateException.class);
			TenantContext.set("tenant-a");
			assertThat(single.forCurrentAdmin().available()).isTrue();
			assertThat(single.forCurrentAdmin().metrics().capacity()).isEqualTo(2);
			assertThat(shared.forCurrentAdmin().available()).isFalse();
			assertThat(shared.forCurrentAdmin().metrics()).isNull();
			TenantContext.set("tenant-b");
			assertThat(single.forCurrentAdmin().available()).isFalse();
			assertThat(single.forCurrentAdmin().metrics()).isNull();
			assertThat(shared.forCurrentAdmin().metrics()).isNull();
		}
		finally
		{
			TenantContext.clear();
			single.stop();
			shared.stop();
		}
	}

	/**
	 * 건강 확인 실패와 후보 조회 실패를 별도로 집계하는지 검증한다.
	 */
	@Test
	void failedChecksAndFailedCandidateQueriesAreCountedSeparately()
	{
		var recovery = mock(QueueRecoveryService.class);
		when(recovery.healthCandidates(anyString(), anyInt(), anyInt())).thenReturn(List.of("target")).thenThrow(
				new IllegalStateException("synthetic query failure"));
		when(recovery.checkClockSnapshot("target", true)).thenThrow(
				new IllegalStateException("synthetic check failure"));
		var monitor = new QueueHealthMonitor(recovery, "tenant", false, 1, 2, 1, 2000, 200);
		try
		{
			monitor.runOnce();
			monitor.runOnce();
		}
		finally
		{
			monitor.stop();
		}
		TenantContext.set("tenant");
		try
		{
			var snapshot = monitor.forCurrentAdmin().metrics();
			assertThat(snapshot.failed()).isEqualTo(1);
			assertThat(snapshot.dispatchFailures()).isEqualTo(1);
			assertThat(snapshot.completed()).isEqualTo(1);
			assertThat(snapshot.pending()).isZero();
		}
		finally
		{
			TenantContext.clear();
		}
	}

	/**
	 * 종료 대기가 중단돼도 대기·실행 중인 작업을 집계하는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void interruptedShutdownAccountsForQueuedAndRunningTasks() throws Exception
	{
		var recovery = mock(QueueRecoveryService.class);
		CountDownLatch entered = new CountDownLatch(1), release = new CountDownLatch(1);
		when(recovery.healthCandidates(anyString(), anyInt(), anyInt())).thenReturn(List.of("a", "b"));
		when(recovery.checkClockSnapshot(anyString(), eq(true))).thenAnswer(call ->
																			{
																				entered.countDown();
																				try
																				{
																					release.await();
																				}
																				catch(InterruptedException exception)
																				{
																					Thread.currentThread().interrupt();
																				}
																				return Optional.empty();
																			});
		var monitor = new QueueHealthMonitor(recovery, "tenant", false, 1, 2, 2, 2000, 200);
		var interruptRestored = new java.util.concurrent.atomic.AtomicBoolean();
		try
		{
			monitor.runOnce();
			assertThat(entered.await(5, TimeUnit.SECONDS)).isTrue();
			Thread shutdown = new Thread(() ->
										 {
											 Thread.currentThread().interrupt();
											 monitor.stop();
											 interruptRestored.set(Thread.currentThread().isInterrupted());
										 });
			shutdown.start();
			shutdown.join(5000);
			assertThat(shutdown.isAlive()).isFalse();
			assertThat(interruptRestored).isTrue();
			org.awaitility.Awaitility.await().atMost(Duration.ofSeconds(5)).untilAsserted(() ->
																						  {
																							  TenantContext.set(
																									  "tenant");
																							  try
																							  {
																								  var snapshot = monitor.forCurrentAdmin()
																										  .metrics();
																								  assertThat(
																										  snapshot.pending()).isZero();
																								  assertThat(
																										  snapshot.runningTasks()).isZero();
																								  assertThat(
																										  snapshot.cancelled()).isEqualTo(
																										  1);
																								  assertThat(
																										  snapshot.completed()).isEqualTo(
																										  1);
																							  }
																							  finally
																							  {
																								  TenantContext.clear();
																							  }
																						  });
		}
		finally
		{
			release.countDown();
			monitor.stop();
		}
	}
}
