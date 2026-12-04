/*
 * @(#)GateInstanceReporterTest.java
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
import org.mockito.ArgumentCaptor;
import per.surisuri.trafficgate.common.tenant.TenantContext;
import per.surisuri.trafficgate.domain.queue.GateInstanceReport;
import per.surisuri.trafficgate.domain.queue.GateInstanceReportPort;

import java.time.Instant;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

/**
 * Gate 보고 작업의 설정과 테넌트 문맥 처리를 검증한다.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-08
 */
class GateInstanceReporterTest
{
	/**
	 * 보고 실패가 발생해도 실행 전 테넌트 문맥을 복원한다.
	 */
	@Test
	void reporterUsesConfiguredTenantAndRestoresContextAfterFailure()
	{
		var port = mock(GateInstanceReportPort.class);
		var worker = mock(QueueWorker.class);
		when(worker.scheduledState()).thenReturn(new QueueWorker.ScheduleSnapshot(null, null));
		doAnswer(invocation ->
				 {
					 assertThat(TenantContext.requireTenantId()).isEqualTo("tenant-a");
					 throw new IllegalStateException("synthetic failure");
				 }).when(port).publish(eq("tenant-a"), any());
		var reporter = new GateInstanceReporter(port, worker, true, "tenant-a", false, "gate-a", false);
		TenantContext.set("caller-tenant");
		try
		{
			assertThatThrownBy(reporter::reportOnce).isInstanceOf(IllegalStateException.class);
			assertThat(TenantContext.requireTenantId()).isEqualTo("caller-tenant");
		}
		finally
		{
			TenantContext.clear();
			reporter.stop();
		}
	}

	/**
	 * 기존 문맥이 없는 실행 스레드도 보고 이후 빈 상태로 되돌린다.
	 */
	@Test
	void reporterClearsTenantAfterSuccess()
	{
		var port = mock(GateInstanceReportPort.class);
		var worker = mock(QueueWorker.class);
		when(worker.scheduledState()).thenReturn(new QueueWorker.ScheduleSnapshot(null, null));
		doAnswer(invocation ->
				 {
					 assertThat(TenantContext.requireTenantId()).isEqualTo("tenant-a");
					 return null;
				 }).when(port).publish(eq("tenant-a"), any());
		var reporter = new GateInstanceReporter(port, worker, true, "tenant-a", false, "gate-a", false);
		try
		{
			TenantContext.clear();
			reporter.reportOnce();
			assertThat(TenantContext.currentTenantId()).isEmpty();
		}
		finally
		{
			TenantContext.clear();
			reporter.stop();
		}
	}

	/**
	 * 보고가 비활성이면 저장소에 기록하지 않는지 검증한다.
	 */
	@Test
	void disabledReporterDoesNotWrite()
	{
		var port = mock(GateInstanceReportPort.class);
		var worker = mock(QueueWorker.class);
		var reporter = new GateInstanceReporter(port, worker, false, "", false, "", false);
		try
		{
			reporter.reportOnce();
			verifyNoInteractions(port, worker);
		}
		finally
		{
			reporter.stop();
		}
	}

	/**
	 * 설정된 테넌트와 해당 프로세스 관측값만 보고하는지 검증한다.
	 */
	@Test
	void reportsOnlyConfiguredTenantAndProcessObservations()
	{
		var port = mock(GateInstanceReportPort.class);
		var worker = mock(QueueWorker.class);
		Instant start = Instant.parse("2026-01-01T00:00:00Z");
		when(worker.scheduledState()).thenReturn(new QueueWorker.ScheduleSnapshot(start, null));
		when(worker.configuredForTenant("tenant-a")).thenReturn(true);
		var reporter = new GateInstanceReporter(port, worker, true, "tenant-a", true, "gate-a", true);
		try
		{
			reporter.reportOnce();
			reporter.reportOnce();
			var capture = ArgumentCaptor.forClass(GateInstanceReport.class);
			verify(port, times(2)).publish(eq("tenant-a"), capture.capture());
			assertThat(capture.getAllValues().get(0).instanceId()).isEqualTo(capture.getAllValues().get(1)
					                                                                 .instanceId());
			assertThat(capture.getValue().preserveEnabled()).isTrue();
			assertThat(capture.getValue().workerConfigured()).isTrue();
			assertThat(capture.getValue().workerStartedAt()).isEqualTo(start);
			assertThat(capture.getValue().workerFinishedAt()).isNull();
			assertThat(capture.getValue().deploymentSlot()).isEqualTo("gate-a");
			assertThat(capture.getValue().waitingLeasesEnabled()).isTrue();
		}
		finally
		{
			reporter.stop();
		}
	}

	/**
	 * 보고 활성화에 명시적인 유효 테넌트가 필요한지 검증한다.
	 */
	@Test
	void enabledReporterRequiresExplicitValidTenant()
	{
		assertThatThrownBy(() -> new GateInstanceReporter(mock(GateInstanceReportPort.class), mock(QueueWorker.class), true, "", false, "", false)).isInstanceOf(IllegalArgumentException.class);
		assertThatThrownBy(() -> new GateInstanceReporter(mock(GateInstanceReportPort.class), mock(QueueWorker.class), true, "tenant-a", false, "not valid", false)).isInstanceOf(IllegalArgumentException.class);
	}

	/**
	 * 대기 리스 비활성 설정을 알 수 없는 상태와 구분해 보고하는지 검증한다.
	 */
	@Test
	void reportsDisabledWaitingLeasesWithoutTreatingItAsUnknown()
	{
		var port = mock(GateInstanceReportPort.class);
		var worker = mock(QueueWorker.class);
		when(worker.scheduledState()).thenReturn(new QueueWorker.ScheduleSnapshot(null, null));
		var reporter = new GateInstanceReporter(port, worker, true, "tenant-a", false, "gate-a", false);
		try
		{
			reporter.reportOnce();
			var capture = ArgumentCaptor.forClass(GateInstanceReport.class);
			verify(port).publish(eq("tenant-a"), capture.capture());
			assertThat(capture.getValue().waitingLeasesEnabled()).isFalse();
		}
		finally
		{
			reporter.stop();
		}
	}
}
