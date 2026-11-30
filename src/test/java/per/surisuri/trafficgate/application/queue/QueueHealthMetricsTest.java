/*
 * @(#)QueueHealthMetricsTest.java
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

import java.util.concurrent.atomic.AtomicLong;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * 대기열 건강 작업 지표와 포화 집계를 검증한다.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-05
 */
class QueueHealthMetricsTest
{
	/**
	 * 정원이 찬 구간만 포화 시간으로 측정하는지 검증한다.
	 */
	@Test
	void fullIntervalsAreMeasuredWithoutCountingTimeBelowCapacity()
	{
		var clock = new AtomicLong();
		var metrics = new QueueHealthMetrics(2, clock::get);
		assertThat(metrics.reserve()).isTrue();
		metrics.started();
		clock.set(1_000_000_000L);
		assertThat(metrics.reserve()).isTrue();
		metrics.started();
		clock.set(2_000_000_000L);
		assertThat(metrics.reserve()).isFalse();
		clock.set(3_000_000_000L);
		var ongoing = metrics.snapshot();
		assertThat(ongoing.saturated()).isTrue();
		assertThat(ongoing.currentSaturationNanos()).isEqualTo(2_000_000_000L);
		clock.set(5_000_000_000L);
		metrics.completed(QueueHealthMetrics.EOutcome.REFRESHED);
		clock.set(6_000_000_000L);
		assertThat(metrics.snapshot().saturationNanos()).isEqualTo(4_000_000_000L);
		clock.set(7_000_000_000L);
		assertThat(metrics.reserve()).isTrue();
		metrics.started();
		clock.set(10_000_000_000L);
		metrics.completed(QueueHealthMetrics.EOutcome.CLOCK_SKIPPED);
		clock.set(12_000_000_000L);
		var finalState = metrics.snapshot();
		assertThat(finalState.saturationNanos()).isEqualTo(7_000_000_000L);
		assertThat(finalState.saturationEvents()).isEqualTo(2);
		assertThat(finalState.currentSaturationNanos()).isZero();
		assertThat(finalState.pending()).isEqualTo(1);
		assertThat(finalState.running()).isEqualTo(1);
		assertThat(finalState.refreshed()).isEqualTo(1);
		assertThat(finalState.clockSkipped()).isEqualTo(1);
	}

	/**
	 * 거부와 취소가 작업 예약을 해제하는지 검증한다.
	 */
	@Test
	void rejectionAndCancellationReleaseTheirReservations()
	{
		var clock = new AtomicLong(100);
		var metrics = new QueueHealthMetrics(1, clock::get);
		assertThat(metrics.reserve()).isTrue();
		clock.set(200);
		metrics.rejected();
		clock.set(300);
		assertThat(metrics.reserve()).isTrue();
		clock.set(500);
		metrics.cancelled();
		metrics.duplicate();
		clock.set(700);
		var snapshot = metrics.snapshot();
		assertThat(snapshot.pending()).isZero();
		assertThat(snapshot.rejected()).isEqualTo(1);
		assertThat(snapshot.cancelled()).isEqualTo(1);
		assertThat(snapshot.duplicates()).isEqualTo(1);
		assertThat(snapshot.saturationNanos()).isEqualTo(300);
		assertThatThrownBy(metrics::cancelled).isInstanceOf(IllegalStateException.class);
	}

	/**
	 * 동시 작업자가 예약을 누락하거나 작업 정원을 초과하지 않는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void concurrentWorkersDoNotLoseReservationsOrExceedCapacity() throws Exception
	{
		var metrics = new QueueHealthMetrics(4);
		var executor = java.util.concurrent.Executors.newFixedThreadPool(8);
		var start = new java.util.concurrent.CountDownLatch(1);
		var tasks = new java.util.ArrayList<java.util.concurrent.Future<?>>();
		try
		{
			for(int i = 0; i < 8; i++)
			{
				tasks.add(executor.submit(() ->
										  {
											  start.await();
											  for(int n = 0; n < 1000; n++)
											  {
												  if(metrics.reserve())
												  {
													  metrics.started();
													  metrics.completed(QueueHealthMetrics.EOutcome.REFRESHED);
												  }
											  }
											  return null;
										  }));
			}
			start.countDown();
			for(var task : tasks)
			{
				task.get(10, java.util.concurrent.TimeUnit.SECONDS);
			}
		}
		finally
		{
			executor.shutdownNow();
			executor.awaitTermination(5, java.util.concurrent.TimeUnit.SECONDS);
		}
		var snapshot = metrics.snapshot();
		assertThat(snapshot.pending()).isZero();
		assertThat(snapshot.running()).isZero();
		assertThat(snapshot.peakPending()).isLessThanOrEqualTo(4);
		assertThat(snapshot.submitted()).isEqualTo(snapshot.completed()).isEqualTo(snapshot.refreshed());
		assertThat(snapshot.saturationNanos()).isGreaterThanOrEqualTo(0);
	}
}
