/*
 * @(#)WaitingConnectionCleanupWorkerTest.java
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
import per.surisuri.trafficgate.common.tenant.TenantContext;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

/**
 * 대기 연결 정리 작업의 테넌트 경계와 실행 제한을 검증한다.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-08
 */
class WaitingConnectionCleanupWorkerTest
{
	/**
	 * 정리 대상 조회의 정상·실패 경로에서 호출자의 테넌트를 보존한다.
	 */
	@Test
	void restoresCallerTenantAfterSuccessfulAndFailedPasses()
	{
		var recovery = mock(QueueRecoveryService.class);
		var leases = mock(WaitingConnectionLeaseService.class);
		when(recovery.targetPage("", 2)).thenAnswer(call ->
													{
														assertThat(TenantContext.requireTenantId()).isEqualTo(
																"worker-tenant");
														return List.of();
													}).thenThrow(new IllegalStateException("synthetic"));
		var worker = new WaitingConnectionCleanupWorker(recovery, leases, "", false, 2, 20, 60000);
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
		}
	}

	/**
	 * 제한된 페이지 순회가 오류 이후 계속되고 테넌트 문맥을 누출하지 않는지 검증한다.
	 */
	@Test
	void boundedPagesContinueAfterAnErrorAndWrapWithoutLeakingTenant()
	{
		var recovery = mock(QueueRecoveryService.class);
		var leases = mock(WaitingConnectionLeaseService.class);
		when(recovery.targetPage("", 2)).thenReturn(List.of("a", "b"));
		when(recovery.targetPage("b", 2)).thenReturn(List.of("c"));
		when(leases.maintainTarget("a", 20)).thenThrow(new IllegalStateException("synthetic"));
		when(leases.maintainTarget("b", 20)).thenAnswer(call ->
														{
															assertThat(TenantContext.requireTenantId()).isEqualTo(
																	"tenant");
															return 0;
														});
		var worker = new WaitingConnectionCleanupWorker(recovery, leases, "", false, 2, 20, 60000);
		worker.runTenantOnce("tenant");
		verify(leases).maintainTarget("a", 20);
		verify(leases).maintainTarget("b", 20);
		assertThat(TenantContext.currentTenantId()).isEmpty();
		worker.runTenantOnce("tenant");
		verify(leases).maintainTarget("c", 20);
		worker.runTenantOnce("tenant");
		verify(recovery, times(2)).targetPage("", 2);
		assertThat(TenantContext.currentTenantId()).isEmpty();
	}

	/**
	 * 정리 스케줄러가 꺼져 있으면 설정된 테넌트를 처리하지 않는지 검증한다.
	 */
	@Test
	void disabledSchedulerDoesNotProcessConfiguredTenants()
	{
		var recovery = mock(QueueRecoveryService.class);
		var leases = mock(WaitingConnectionLeaseService.class);
		var worker = new WaitingConnectionCleanupWorker(recovery, leases, "tenant", false, 2, 20, 60000);
		worker.scheduled();
		verifyNoInteractions(recovery, leases);
	}

	/**
	 * 유효하지 않은 정리 작업 한도와 간격을 거부하는지 검증한다.
	 */
	@Test
	void invalidCleanupBudgetsAndIntervalsAreRejected()
	{
		var recovery = mock(QueueRecoveryService.class);
		var leases = mock(WaitingConnectionLeaseService.class);
		assertThatThrownBy(
				() -> new WaitingConnectionCleanupWorker(recovery, leases, "", true, 0, 20, 60000)).isInstanceOf(
				IllegalArgumentException.class);
		assertThatThrownBy(
				() -> new WaitingConnectionCleanupWorker(recovery, leases, "", true, 2, 201, 60000)).isInstanceOf(
				IllegalArgumentException.class);
		assertThatThrownBy(
				() -> new WaitingConnectionCleanupWorker(recovery, leases, "", true, 2, 20, 999)).isInstanceOf(
				IllegalArgumentException.class);
	}

	/**
	 * 실패한 대상의 요약에 테넌트와 대상 식별자를 포함하지 않는지 검증한다.
	 */
	@Test
	void failingTargetsProduceOneSummaryWithoutTargetOrTenantIdentifiers()
	{
		var recovery = mock(QueueRecoveryService.class);
		var leases = mock(WaitingConnectionLeaseService.class);
		List<String> targets = List.of("private-target-a", "private-target-b", "private-target-c");
		when(recovery.targetPage("", 3)).thenReturn(targets);
		for(String target : targets)
		{
			when(leases.maintainTarget(target, 20)).thenThrow(new IllegalStateException("private failure detail"));
		}
		var worker = new WaitingConnectionCleanupWorker(recovery, leases, "", false, 3, 20, 60000);
		Logger logger = (Logger) LoggerFactory.getLogger(WaitingConnectionCleanupWorker.class);
		var events = new ListAppender<ILoggingEvent>();
		events.start();
		logger.addAppender(events);
		try
		{
			worker.runTenantOnce("private-tenant");
			assertThat(events.list).hasSize(1);
			assertThat(events.list.get(0).getFormattedMessage()).contains("failedTargets=3", "IllegalStateException")
					.doesNotContain("private-tenant", "private-target", "private failure detail");
		}
		finally
		{
			logger.detachAppender(events);
			events.stop();
		}
	}
}
