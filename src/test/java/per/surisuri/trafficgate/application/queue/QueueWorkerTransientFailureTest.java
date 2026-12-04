/*
 * @(#)QueueWorkerTransientFailureTest.java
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
import org.springframework.dao.CannotAcquireLockException;
import org.springframework.dao.QueryTimeoutException;
import org.springframework.transaction.CannotCreateTransactionException;
import org.springframework.transaction.TransactionTimedOutException;
import per.surisuri.trafficgate.common.tenant.TenantContext;
import per.surisuri.trafficgate.domain.queue.ETargetGuardState;
import per.surisuri.trafficgate.domain.queue.QueueProjectionInconsistentException;
import per.surisuri.trafficgate.domain.queue.QueueProjectionUnavailableException;
import per.surisuri.trafficgate.domain.queue.RecoverySnapshot;

import java.util.List;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * 일시적인 DB 경합이 데이터 초기화로 이어지지 않아야 한다.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-05
 */
class QueueWorkerTransientFailureTest
{
	/**
	 * 작업자 직접 호출은 정상과 오류 모두에서 기존 테넌트 문맥을 복원한다.
	 */
	@Test
	void restoresCallerTenantAfterSuccessfulAndFailedPasses()
	{
		var recovery = mock(QueueRecoveryService.class);
		var worker = new QueueWorker(recovery, mock(QueueCoordinator.class), mock(AdmissionService.class), "", true, 2,
									 false);
		when(recovery.workerCandidates("", 256, 0, false)).thenAnswer(call ->
																	  {
																		  assertThat(
																				  TenantContext.requireTenantId()).isEqualTo(
																				  "worker-tenant");
																		  return List.of();
																	  }).thenThrow(
				new IllegalStateException("synthetic"));
		TenantContext.set("caller-tenant");
		try
		{
			worker.runTenantOnce("worker-tenant");
			assertThat(TenantContext.requireTenantId()).isEqualTo("caller-tenant");
			assertThatThrownBy(() -> worker.runTenantOnce("worker-tenant")).isInstanceOf(IllegalStateException.class);
			assertThat(TenantContext.requireTenantId()).isEqualTo("caller-tenant");
		}
		finally
		{
			TenantContext.clear();
			worker.stop();
		}
	}

	/**
	 * DB 시간 초과와 잠금 실패로 Redis 복구를 시작하지 않는지 검증한다.
	 */
	@Test
	void databaseTimeoutsAndLockFailuresDoNotStartRedisRecovery()
	{
		for(RuntimeException failure : List.of(new QueryTimeoutException("test"),
											   new CannotAcquireLockException("test"),
											   new CannotCreateTransactionException("test"),
											   new TransactionTimedOutException("test"),
											   new QueueSynchronizationPendingException()))
		{
			var recovery = mock(QueueRecoveryService.class);
			var coordinator = mock(QueueCoordinator.class);
			var admissions = mock(AdmissionService.class);
			when(recovery.workerCandidates("", 256, 0, false)).thenReturn(List.of("target"));
			when(recovery.checkClockSnapshot("target", true)).thenReturn(
					Optional.of(new RecoverySnapshot(ETargetGuardState.RUNNING, 1, null, false)));
			when(coordinator.dispatchNext("target")).thenThrow(failure);
			var worker = new QueueWorker(recovery, coordinator, admissions, "", true, 2, false);
			try
			{
				worker.runTenantOnce("tenant");
				verify(coordinator).dispatchNext("target");
				verify(recovery, never()).beginRecovery(eq("target"), anyLong(), any());
				verify(recovery, never()).blockRedis(eq("target"), anyLong());
				verify(recovery, never()).refreshHealth(eq("target"), org.mockito.ArgumentMatchers.anyBoolean());
			}
			finally
			{
				worker.stop();
			}
		}
	}

	/**
	 * 보존 설정이 켜진 경우 Redis 연결 오류가 기존 세대를 버리지 않고 차단하는지 검증한다.
	 */
	@Test
	void redisTransportFailureBlocksWithoutDiscardingTheEpochWhenEnabled()
	{
		var recovery = mock(QueueRecoveryService.class);
		var coordinator = mock(QueueCoordinator.class);
		var admissions = mock(AdmissionService.class);
		when(recovery.workerCandidates("", 256, 0, false)).thenReturn(List.of("target"));
		when(recovery.checkClockSnapshot("target", true)).thenReturn(
				Optional.of(new RecoverySnapshot(ETargetGuardState.RUNNING, 1, null, false)));
		when(coordinator.dispatchNext("target")).thenThrow(new QueueProjectionUnavailableException());
		var worker = new QueueWorker(recovery, coordinator, admissions, "", true, 2, true);
		try
		{
			worker.runTenantOnce("tenant");
			verify(coordinator).dispatchNext("target");
			verify(recovery).blockRedis("target", 1);
			verify(recovery, never()).beginRecovery(eq("target"), anyLong(), any());
			verify(recovery, never()).reconcileRedisBlock(eq("target"), anyLong());
		}
		finally
		{
			worker.stop();
		}
	}

	/**
	 * 전송 장애는 보존 설정이 꺼져 있어도 세대와 outbox를 유지하도록 차단한다.
	 */
	@Test
	void redisTransportFailureBlocksWhenPreservationSettingIsFalse()
	{
		var recovery = mock(QueueRecoveryService.class);
		var coordinator = mock(QueueCoordinator.class);
		when(recovery.workerCandidates("", 256, 0, false)).thenReturn(List.of("target"));
		when(recovery.checkClockSnapshot("target", true)).thenReturn(
				Optional.of(new RecoverySnapshot(ETargetGuardState.RUNNING, 3, null, false)));
		when(coordinator.dispatchNext("target")).thenThrow(new QueueProjectionUnavailableException());
		var worker = new QueueWorker(recovery, coordinator, mock(AdmissionService.class), "", true, 1, false);
		try
		{
			worker.runTenantOnce("tenant");
			verify(recovery).blockRedis("target", 3);
			verify(recovery, never()).beginRecovery(eq("target"), anyLong(), any());
		}
		finally
		{
			worker.stop();
		}
	}

	/**
	 * 확인된 투영 불일치는 보호된 세대를 직접 초기화하지 않고 차단 후 재확인한다.
	 */
	@Test
	void confirmedProjectionLossBlocksAndReconcilesWhenPreservationSettingIsFalse()
	{
		var recovery = mock(QueueRecoveryService.class);
		var coordinator = mock(QueueCoordinator.class);
		when(recovery.workerCandidates("", 256, 0, false)).thenReturn(List.of("target"));
		when(recovery.checkClockSnapshot("target", true)).thenReturn(
				Optional.of(new RecoverySnapshot(ETargetGuardState.RUNNING, 4, null, false)));
		when(coordinator.dispatchNext("target")).thenThrow(new QueueProjectionInconsistentException());
		when(recovery.blockRedis("target", 4)).thenReturn(true);
		when(recovery.reconcileRedisBlock("target", 4)).thenReturn(true);
		when(recovery.snapshot("target")).thenReturn(
				new RecoverySnapshot(ETargetGuardState.REDIS_BLOCKED, 4, null, false));
		var worker = new QueueWorker(recovery, coordinator, mock(AdmissionService.class), "", true, 1, false);
		try
		{
			worker.runTenantOnce("tenant");
			verify(recovery).blockRedis("target", 4);
			verify(recovery).reconcileRedisBlock("target", 4);
			verify(recovery, never()).beginRecovery(eq("target"), anyLong(), any());
		}
		finally
		{
			worker.stop();
		}
	}

	/**
	 * 보존 설정이 켜진 경우 분류되지 않은 장애가 기존 세대를 버리지 않는지 검증한다.
	 */
	@Test
	void unclassifiedFailuresDoNotDiscardTheEpochWhenPreservationIsEnabled()
	{
		var recovery = mock(QueueRecoveryService.class);
		var coordinator = mock(QueueCoordinator.class);
		var admissions = mock(AdmissionService.class);
		when(recovery.workerCandidates("", 256, 0, false)).thenReturn(List.of("target"));
		when(recovery.checkClockSnapshot("target", true)).thenReturn(
				Optional.of(new RecoverySnapshot(ETargetGuardState.RUNNING, 1, null, false)));
		when(coordinator.dispatchNext("target")).thenThrow(new IllegalStateException("uncertain failure"));
		var worker = new QueueWorker(recovery, coordinator, admissions, "", true, 2, true);
		try
		{
			worker.runTenantOnce("tenant");
			verify(coordinator).dispatchNext("target");
			verify(recovery).blockRedis("target", 1);
			verify(recovery, never()).beginRecovery(eq("target"), anyLong(), any());
			verify(recovery, never()).reconcileRedisBlock(eq("target"), anyLong());
		}
		finally
		{
			worker.stop();
		}
	}
}
