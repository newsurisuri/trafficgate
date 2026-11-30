/*
 * @(#)QueueWorkerBlockedReconciliationLoggingTest.java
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

import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;
import per.surisuri.trafficgate.domain.queue.ETargetGuardState;
import per.surisuri.trafficgate.domain.queue.QueueProjectionUnavailableException;
import per.surisuri.trafficgate.domain.queue.RecoverySnapshot;

import java.util.List;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * 차단된 Redis 재조정의 경고 기록을 검증한다.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-08
 */
class QueueWorkerBlockedReconciliationLoggingTest
{
	/**
	 * 연결 불가 재조정이 계속되면서 대상마다 경고를 남기지 않는지 검증한다.
	 */
	@Test
	void repeatedDisconnectedReconciliationsContinueWithoutOneWarningPerTarget()
	{
		var recovery = mock(QueueRecoveryService.class);
		when(recovery.workerCandidates("", 256, 0, false)).thenReturn(List.of("target-alpha", "target-beta"));
		when(recovery.checkClockSnapshot(anyString(), eq(true))).thenReturn(Optional.of(new RecoverySnapshot(ETargetGuardState.REDIS_BLOCKED, 7, null, false)));
		when(recovery.reconcileRedisBlock(anyString(), eq(7L))).thenThrow(new QueueProjectionUnavailableException());
		var worker = new QueueWorker(recovery, mock(QueueCoordinator.class), mock(AdmissionService.class), "", true, 2, true);
		Logger logger = (Logger) LoggerFactory.getLogger(QueueWorker.class);
		var appender = new ListAppender<ILoggingEvent>();
		appender.start();
		logger.addAppender(appender);
		try
		{
			for(int i = 0; i < 8; i++)
			{
				worker.runTenantOnce("private-tenant");
			}
			verify(recovery, times(16)).reconcileRedisBlock(anyString(), eq(7L));
			verify(recovery, times(16)).checkClockSnapshot(anyString(), eq(true));
			verify(recovery, never()).snapshot(anyString());
			verify(recovery, never()).beginRecovery(anyString(), org.mockito.ArgumentMatchers.anyLong(), org.mockito.ArgumentMatchers.any());
			var warnings = appender.list.stream().filter(event -> event.getLevel().isGreaterOrEqual(ch.qos.logback.classic.Level.WARN)).toList();
			assertThat(warnings).hasSize(1);
			assertThat(warnings.get(0).getFormattedMessage()).contains("blocked reconciliation unavailable").doesNotContain("private-tenant", "target-alpha", "target-beta");
		}
		finally
		{
			worker.stop();
			logger.detachAppender(appender);
			appender.stop();
		}
	}

	/**
	 * 예상하지 못한 차단 재조정 오류가 일반 실패 로그에 기록되는지 검증한다.
	 */
	@Test
	void unexpectedBlockedReconciliationFailuresStillUseTheGenericFailureLog()
	{
		var recovery = mock(QueueRecoveryService.class);
		when(recovery.workerCandidates("", 256, 0, false)).thenReturn(List.of("target"));
		when(recovery.checkClockSnapshot("target", true)).thenReturn(Optional.of(new RecoverySnapshot(ETargetGuardState.REDIS_BLOCKED, 7, null, false)));
		when(recovery.reconcileRedisBlock("target", 7)).thenThrow(new IllegalStateException("test"));
		var worker = new QueueWorker(recovery, mock(QueueCoordinator.class), mock(AdmissionService.class), "", true, 2, true);
		Logger logger = (Logger) LoggerFactory.getLogger(QueueWorker.class);
		var appender = new ListAppender<ILoggingEvent>();
		appender.start();
		logger.addAppender(appender);
		try
		{
			worker.runTenantOnce("tenant");
			verify(recovery).reconcileRedisBlock("target", 7);
			verify(recovery, never()).snapshot(anyString());
			verify(recovery, never()).beginRecovery(anyString(), org.mockito.ArgumentMatchers.anyLong(), org.mockito.ArgumentMatchers.any());
			assertThat(appender.list).anyMatch(event ->
					                                   event.getFormattedMessage().contains("Queue worker target processing failed")
							                                   && event.getFormattedMessage().contains("IllegalStateException"));
		}
		finally
		{
			worker.stop();
			logger.detachAppender(appender);
			appender.stop();
		}
	}
}
