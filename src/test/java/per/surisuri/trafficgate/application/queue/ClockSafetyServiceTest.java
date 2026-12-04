/*
 * @(#)ClockSafetyServiceTest.java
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

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.AbstractPlatformTransactionManager;
import org.springframework.transaction.support.DefaultTransactionStatus;
import per.surisuri.trafficgate.common.tenant.TenantContext;
import per.surisuri.trafficgate.domain.queue.ClockIncident;
import per.surisuri.trafficgate.domain.queue.ClockSafetyPort;
import per.surisuri.trafficgate.domain.queue.EQueueOperationType;
import per.surisuri.trafficgate.domain.queue.ETargetGuardState;
import per.surisuri.trafficgate.domain.queue.QueueGuard;
import per.surisuri.trafficgate.domain.queue.QueueMaintenancePort;
import per.surisuri.trafficgate.domain.queue.QueueOperation;
import per.surisuri.trafficgate.domain.queue.QueueRecoveryProjectionPort;
import per.surisuri.trafficgate.domain.queue.QueueStatePort;

import java.time.Instant;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

/**
 * 시각 안전 복구 서비스의 동작을 검증한다.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-05
 */
class ClockSafetyServiceTest
{
	/**
	 * 시험 후 테넌트 문맥을 정리한다.
	 */
	@AfterEach
	void clear()
	{
		TenantContext.clear();
	}

	/**
	 * 현재 Gate와 DB의 시각 차이가 허용 범위를 벗어나면 재개를 거부하는지 검증한다.
	 */
	@Test
	void resumeRefusesWhenTheCurrentGateAndDatabaseClocksDiffer()
	{
		var port = mock(ClockSafetyPort.class);
		UUID incident = UUID.randomUUID();
		Instant now = Instant.now();
		when(port.lock("tenant", "target")).thenReturn(Optional.of(
				new ClockIncident(incident, ETargetGuardState.RUNNING, 1, now.minusSeconds(120),
								  now.minusSeconds(60))));
		when(port.databaseTime()).thenReturn(now.minusSeconds(10));
		TenantContext.set("tenant");
		assertThatThrownBy(
				() -> new ClockSafetyService(port, mock(QueueStatePort.class), mock(QueueRecoveryService.class),
											 mock(per.surisuri.trafficgate.domain.queue.QueueProjectionPort.class),
											 transactionManager()).resume("target", incident)).isInstanceOf(
				AdminRequestException.class);
		verify(port, never()).shiftEntries(eq("tenant"), eq("target"), anyLong(), any(), anyLong());
		verify(port, never()).shiftConnections(eq("tenant"), eq("target"), anyLong(), any(), anyLong());
		verify(port, never()).shiftWaitingConnections(eq("tenant"), eq("target"), anyLong(), anyLong());
		verify(port, never()).shiftWaitingCheckpoints(eq("tenant"), eq("target"), anyLong(), anyLong());
		verify(port, never()).shiftWaitingAnchors(eq("tenant"), eq("target"), anyLong(), anyLong());
	}

	/**
	 * 미반영 outbox가 있으면 Redis 선두만으로 안전성을 알 수 없어 재개하지 않는다.
	 */
	@Test
	void resumeRefusesUncertainPendingProjection()
	{
		var port = mock(ClockSafetyPort.class);
		var state = mock(QueueStatePort.class);
		var recovery = mock(QueueRecoveryService.class);
		UUID incident = UUID.randomUUID();
		Instant now = Instant.now();
		when(port.lock("tenant", "target")).thenReturn(Optional.of(
				new ClockIncident(incident, ETargetGuardState.RUNNING, 1, now.minusSeconds(120),
								  now.minusSeconds(60))));
		when(port.databaseTime()).thenReturn(now);
		when(state.lock("tenant", "target")).thenReturn(
				Optional.of(new QueueGuard(ETargetGuardState.TIME_BLOCKED, 1, 1, 0, false, 2, 2, 1, false)));
		when(recovery.reconcileTimeBlockedOutbox("target", 1, incident)).thenReturn(
				QueueRecoveryService.EClockReconcileOutcome.PROOF_MISMATCH);
		TenantContext.set("tenant");
		assertThatThrownBy(() -> new ClockSafetyService(port, state, recovery,
														mock(per.surisuri.trafficgate.domain.queue.QueueProjectionPort.class),
														transactionManager()).resume("target", incident)).isInstanceOf(
				AdminRequestException.class);
		verify(port, never()).shiftEntries(eq("tenant"), eq("target"), anyLong(), any(), anyLong());
		verify(port, never()).resume(any(), any(), any(), any(), anyLong());
	}

	/**
	 * 대상 잠금 아래 연속된 여러 outbox 작업을 순서대로 재생한 뒤 투영을 확인한다.
	 */
	@Test
	void reconcileReplaysMultipleContiguousPendingOperations()
	{
		var port = mock(ClockSafetyPort.class);
		var state = mock(QueueStatePort.class);
		var projection = mock(per.surisuri.trafficgate.domain.queue.QueueProjectionPort.class);
		var maintenance = mock(QueueMaintenancePort.class);
		var recoveryProjection = mock(QueueRecoveryProjectionPort.class);
		UUID incident = UUID.randomUUID();
		Instant now = Instant.now();
		var first = new QueueOperation(UUID.randomUUID().toString(), UUID.randomUUID().toString(), 1, 1, 1,
									   EQueueOperationType.ENQUEUE, "digest-one");
		var second = new QueueOperation(UUID.randomUUID().toString(), UUID.randomUUID().toString(), 2, 2, 1,
										EQueueOperationType.ENQUEUE, "digest-two");
		when(port.lock("tenant", "target")).thenReturn(Optional.of(
				new ClockIncident(incident, ETargetGuardState.RUNNING, 1, now.minusSeconds(120),
								  now.minusSeconds(60))));
		when(state.lock("tenant", "target")).thenReturn(
				Optional.of(new QueueGuard(ETargetGuardState.TIME_BLOCKED, 1, 2, 0, false, 2, 2, 0, false)),
				Optional.of(new QueueGuard(ETargetGuardState.TIME_BLOCKED, 1, 2, 0, false, 2, 2, 1, false)),
				Optional.of(new QueueGuard(ETargetGuardState.TIME_BLOCKED, 1, 2, 0, false, 2, 2, 2, false)));
		when(state.pending("tenant", "target", 1)).thenReturn(Optional.of(first), Optional.of(second),
															  Optional.empty());
		when(projection.matchesPaged(eq("tenant"), eq("target"), eq(1L), eq(2L), any())).thenReturn(true);
		TenantContext.set("tenant");
		var recovery = new QueueRecoveryService(maintenance, state, projection, recoveryProjection, port, 5);
		assertThat(recovery.reconcileTimeBlockedOutbox("target", 1, incident)).isEqualTo(
				QueueRecoveryService.EClockReconcileOutcome.PROGRESSED);
		assertThat(recovery.reconcileTimeBlockedOutbox("target", 1, incident)).isEqualTo(
				QueueRecoveryService.EClockReconcileOutcome.PROGRESSED);
		assertThat(recovery.reconcileTimeBlockedOutbox("target", 1, incident)).isEqualTo(
				QueueRecoveryService.EClockReconcileOutcome.READY);
		var order = org.mockito.Mockito.inOrder(projection, state);
		order.verify(projection).apply("tenant", "target", first);
		order.verify(state).complete("tenant", "target", first);
		order.verify(projection).apply("tenant", "target", second);
		order.verify(state).complete("tenant", "target", second);
		verify(port, org.mockito.Mockito.times(3)).lock("tenant", "target");
	}

	/**
	 * DB 잠금에 실패하면 Redis나 기한을 변경하지 않는다.
	 */
	@Test
	void resumeDoesNotTouchRedisWhenDatabaseLockFails()
	{
		var port = mock(ClockSafetyPort.class);
		var state = mock(QueueStatePort.class);
		var recovery = mock(QueueRecoveryService.class);
		UUID incident = UUID.randomUUID();
		Instant now = Instant.now();
		when(port.lock("tenant", "target")).thenReturn(Optional.of(
				new ClockIncident(incident, ETargetGuardState.RUNNING, 1, now.minusSeconds(120),
								  now.minusSeconds(60))));
		when(port.databaseTime()).thenReturn(now);
		when(state.lock("tenant", "target")).thenThrow(new IllegalStateException("database unavailable"));
		TenantContext.set("tenant");
		assertThatThrownBy(() -> new ClockSafetyService(port, state, recovery,
														mock(per.surisuri.trafficgate.domain.queue.QueueProjectionPort.class),
														transactionManager()).resume("target", incident)).isInstanceOf(
				IllegalStateException.class);
		verifyNoInteractions(recovery);
		verify(port, never()).resume(any(), any(), any(), any(), anyLong());
	}

	/**
	 * 페이지 증명이 무효이면 이용 기한을 보정하거나 재개하지 않는다.
	 */
	@Test
	void resumeRejectsFailedPagedProofWithoutShiftingDeadlines()
	{
		var port = mock(ClockSafetyPort.class);
		var state = mock(QueueStatePort.class);
		var recovery = mock(QueueRecoveryService.class);
		UUID incident = UUID.randomUUID();
		Instant now = Instant.now();
		when(port.lock("tenant", "target")).thenReturn(Optional.of(
				new ClockIncident(incident, ETargetGuardState.RUNNING, 1, now.minusSeconds(120),
								  now.minusSeconds(60))));
		when(port.databaseTime()).thenReturn(now);
		when(state.lock("tenant", "target")).thenReturn(
				Optional.of(new QueueGuard(ETargetGuardState.TIME_BLOCKED, 1, 1, 0, false, 1001, 1001, 1001, false)));
		when(recovery.reconcileTimeBlockedOutbox("target", 1, incident)).thenReturn(
				QueueRecoveryService.EClockReconcileOutcome.PROOF_MISMATCH);
		TenantContext.set("tenant");
		assertThatThrownBy(() -> new ClockSafetyService(port, state, recovery,
														mock(per.surisuri.trafficgate.domain.queue.QueueProjectionPort.class),
														transactionManager()).resume("target", incident)).isInstanceOf(
				AdminRequestException.class);
		verify(port, never()).shiftEntries(any(), any(), anyLong(), any(), anyLong());
		verify(port, never()).resume(any(), any(), any(), any(), anyLong());
	}

	/**
	 * 독립 실행 트랜잭션 템플릿을 위한 무자원 시험 트랜잭션 관리자.
	 *
	 * @return 테스트용 트랜잭션 관리자
	 */
	private static AbstractPlatformTransactionManager transactionManager()
	{
		return new AbstractPlatformTransactionManager()
		{
			@Override
			protected Object doGetTransaction()
			{
				return new Object();
			}

			@Override
			protected void doBegin(Object transaction, TransactionDefinition definition)
			{
			}

			@Override
			protected void doCommit(DefaultTransactionStatus status)
			{
			}

			@Override
			protected void doRollback(DefaultTransactionStatus status)
			{
			}
		};
	}

}
