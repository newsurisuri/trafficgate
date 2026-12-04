/*
 * @(#)QueueWorkerClockSnapshotTest.java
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
import org.springframework.dao.QueryTimeoutException;
import per.surisuri.trafficgate.common.tenant.TenantContext;
import per.surisuri.trafficgate.domain.queue.ETargetGuardState;
import per.surisuri.trafficgate.domain.queue.QueueProjectionUnavailableException;
import per.surisuri.trafficgate.domain.queue.RecoverySnapshot;

import java.util.List;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * 작업자가 시각 검사에서 반환된 상태를 안전하게 사용하는지 검증한다.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-15
 */
class QueueWorkerClockSnapshotTest
{
	/**
	 * 처리 가능한 실행 상태의 관측값.
	 */
	private static final RecoverySnapshot RUNNING = new RecoverySnapshot(ETargetGuardState.RUNNING, 7, null, false);

	/**
	 * 정상 경로는 시각 검사에 포함된 상태를 사용한다.
	 */
	@Test
	void normalTargetUsesClockSnapshotWithoutASecondRead()
	{
		var recovery = mock(QueueRecoveryService.class);
		var coordinator = mock(QueueCoordinator.class);
		when(recovery.workerCandidates("", 256, 0, false)).thenReturn(List.of("target"));
		when(recovery.checkClockSnapshot("target", true)).thenReturn(Optional.of(RUNNING));
		when(recovery.refreshHealth("target", false)).thenReturn(EQueueHealthRefresh.NO_DUE_WORK);
		var worker = new QueueWorker(recovery, coordinator, mock(AdmissionService.class), "", false, 1, false);
		try
		{
			worker.runTenantOnce("tenant");
			verify(coordinator).dispatchNext("target");
			verify(recovery).refreshHealth("target", false);
			verify(recovery, never()).snapshot(anyString());
		}
		finally
		{
			worker.stop();
		}
	}

	/**
	 * 잠금 경합과 시각 검사 예외는 다른 대상에 영향을 주지 않는다.
	 */
	@Test
	void skippedClockAndClockExceptionsDoNotStopOtherTargets()
	{
		var recovery = mock(QueueRecoveryService.class);
		var coordinator = mock(QueueCoordinator.class);
		when(recovery.workerCandidates("", 256, 0, false)).thenReturn(List.of("locked", "failed", "last"));
		when(recovery.checkClockSnapshot("locked", true)).thenReturn(Optional.empty());
		when(recovery.checkClockSnapshot("failed", true)).thenThrow(new QueryTimeoutException("synthetic"));
		when(recovery.checkClockSnapshot("last", true)).thenReturn(Optional.of(RUNNING));
		when(recovery.refreshHealth("last", false)).thenReturn(EQueueHealthRefresh.NO_DUE_WORK);
		var worker = new QueueWorker(recovery, coordinator, mock(AdmissionService.class), "", false, 1, true);
		try
		{
			worker.runTenantOnce("tenant");
			verify(coordinator, never()).dispatchNext("locked");
			verify(coordinator, never()).dispatchNext("failed");
			verify(coordinator).dispatchNext("last");
			verify(recovery, never()).blockRedis(anyString(), anyLong());
		}
		finally
		{
			worker.stop();
		}
	}

	/**
	 * 장애 전이는 관측된 세대를 전달해 다시 확인한다.
	 */
	@Test
	void failureCarriesObservedEpochToTheLockedTransition()
	{
		var recovery = mock(QueueRecoveryService.class);
		var coordinator = mock(QueueCoordinator.class);
		when(recovery.workerCandidates("", 256, 0, false)).thenReturn(List.of("target"));
		when(recovery.checkClockSnapshot("target", true)).thenReturn(Optional.of(RUNNING));
		when(coordinator.dispatchNext("target")).thenThrow(new QueueProjectionUnavailableException());
		when(recovery.blockRedis("target", 7)).thenReturn(false);
		var worker = new QueueWorker(recovery, coordinator, mock(AdmissionService.class), "", false, 1, true);
		try
		{
			worker.runTenantOnce("tenant");
			verify(recovery).blockRedis("target", 7);
			verify(recovery, never()).beginRecovery(anyString(), anyLong(), any());
			verify(recovery, never()).reconcileRedisBlock(anyString(), anyLong());
		}
		finally
		{
			worker.stop();
		}
	}

	/**
	 * 일시적인 DB 실패는 Redis 장애로 분류하지 않는다.
	 */
	@Test
	void transientDatabaseFailureDoesNotStartRecoveryOrBlockRedis()
	{
		for(boolean preserve : new boolean[]{false, true})
		{
			var recovery = mock(QueueRecoveryService.class);
			var coordinator = mock(QueueCoordinator.class);
			when(recovery.workerCandidates("", 256, 0, false)).thenReturn(List.of("target"));
			when(recovery.checkClockSnapshot("target", preserve)).thenReturn(Optional.of(RUNNING));
			when(coordinator.dispatchNext("target")).thenThrow(new QueryTimeoutException("synthetic"));
			var worker = new QueueWorker(recovery, coordinator, mock(AdmissionService.class), "", false, 1, preserve);
			try
			{
				worker.runTenantOnce("tenant");
				verify(recovery, never()).blockRedis(anyString(), anyLong());
				verify(recovery, never()).beginRecovery(anyString(), anyLong(), any());
			}
			finally
			{
				worker.stop();
			}
		}
	}

	/**
	 * 차단 상태 재조정은 매번 관측 세대를 전달한다.
	 */
	@Test
	void blockedSnapshotPassesEpochToEachReconciliation()
	{
		var recovery = mock(QueueRecoveryService.class);
		when(recovery.workerCandidates("", 256, 0, false)).thenReturn(List.of("target"));
		when(recovery.checkClockSnapshot("target", true)).thenReturn(
				Optional.of(new RecoverySnapshot(ETargetGuardState.REDIS_BLOCKED, 9, null, false)));
		when(recovery.reconcileRedisBlock("target", 9)).thenReturn(false, true);
		var worker = new QueueWorker(recovery, mock(QueueCoordinator.class), mock(AdmissionService.class), "", false, 1,
									 true);
		try
		{
			worker.runTenantOnce("tenant");
			verify(recovery, times(2)).reconcileRedisBlock("target", 9);
			verify(recovery, never()).snapshot(anyString());
		}
		finally
		{
			worker.stop();
		}
	}

	/**
	 * 모든 대상을 한 회차에 처리하고 호출자 문맥을 복원한다.
	 */
	@Test
	void processesAllTargetsAndRestoresTenantContext()
	{
		var recovery = mock(QueueRecoveryService.class);
		var targets = java.util.stream.IntStream.range(0, 300).mapToObj(i -> "target-" + i).toList();
		when(recovery.workerCandidates("", 256, 0, false)).thenReturn(targets.subList(0, 256));
		when(recovery.workerCandidates(targets.get(255), 256, 0, false)).thenReturn(targets.subList(256, 300));
		when(recovery.checkClockSnapshot(anyString(), eq(true))).thenAnswer(call ->
																			{
																				assertThat(
																						TenantContext.requireTenantId()).isEqualTo(
																						"worker");
																				return Optional.empty();
																			});
		var worker = new QueueWorker(recovery, mock(QueueCoordinator.class), mock(AdmissionService.class), "", false, 2,
									 false);
		TenantContext.set("caller");
		try
		{
			worker.runTenantOnce("worker");
			verify(recovery).checkClockSnapshot("target-299", true);
			verify(recovery, times(300)).checkClockSnapshot(anyString(), eq(true));
			verify(recovery, never()).targetPage(anyString(), anyInt());
			assertThat(TenantContext.requireTenantId()).isEqualTo("caller");
		}
		finally
		{
			TenantContext.clear();
			worker.stop();
		}
	}
}
