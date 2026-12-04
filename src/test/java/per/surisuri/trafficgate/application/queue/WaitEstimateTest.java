/*
 * @(#)WaitEstimateTest.java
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
import per.surisuri.trafficgate.domain.queue.QueueEtaSnapshot;

import java.time.Instant;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 대기 시간 추정 규칙을 검증한다.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-03
 */
class WaitEstimateTest
{
	/**
	 * 최근 승격 간격과 대기 순번으로 대기 시간을 추정하는지 검증한다.
	 */
	@Test
	void calculatesFromRecentPromotionIntervalsAndQueuePosition()
	{
		assertThat(WaitEstimate.seconds(1, List.of(5_000L, 15_000L, 25_000L))).isEqualTo(10);
		assertThat(WaitEstimate.seconds(3, List.of(5_000L, 15_000L, 25_000L))).isEqualTo(30);
		assertThat(WaitEstimate.seconds(1, List.of(1_000L, 1_000L, 61_000L))).isEqualTo(42);
	}

	/**
	 * 관측이 부족하거나 오래됐거나 유효하지 않으면 추정하지 않는지 검증한다.
	 */
	@Test
	void insufficientStaleOrInvalidMeasurementsDoNotPretendToBePredictions()
	{
		assertThat(WaitEstimate.seconds(1, List.of())).isNull();
		assertThat(WaitEstimate.seconds(1, List.of(1_000L, 2_000L))).isNull();
		assertThat(WaitEstimate.seconds(1, List.of(1_000L, 2_000L, 3_000L))).isNull();
		assertThat(WaitEstimate.seconds(1, List.of(100_000L, 110_000L, 120_000L))).isNull();
		assertThat(WaitEstimate.seconds(0, List.of(1_000L, 11_000L, 21_000L))).isNull();
		assertThat(WaitEstimate.seconds(1, List.of(15_000L, 5_000L, 25_000L))).isNull();
		assertThat(WaitEstimate.seconds(Long.MAX_VALUE, List.of(1_000L, 11_000L, 21_000L))).isNull();
	}

	/**
	 * 정원과 활성 기한은 ETA를 늦추며 예약 점유나 오래된 스냅샷은 결과를 알 수 없게 처리하는지 검증한다.
	 */
	@Test
	void usesCapacityAndAbsoluteActiveDeadlinesConservatively()
	{
		var now = Instant.now();
		var snapshot = new QueueEtaSnapshot(2, 0, 2, List.of(now.plusSeconds(90), now.plusSeconds(180)), now);
		var samples = List.of(5_000L, 15_000L, 25_000L);
		assertThat(WaitEstimate.seconds(1, samples, snapshot)).isEqualTo(90);
		assertThat(WaitEstimate.seconds(2, samples, snapshot)).isEqualTo(90);
		assertThat(WaitEstimate.seconds(1, samples,
										new QueueEtaSnapshot(2, 0, 2, List.of(now.plusSeconds(90)), now))).isNull();
		assertThat(WaitEstimate.seconds(1, samples, new QueueEtaSnapshot(2, 0, 0, List.of(), now))).isEqualTo(10);
		assertThat(WaitEstimate.seconds(1, samples,
										new QueueEtaSnapshot(2, 1, 1, List.of(now.plusSeconds(90)), now))).isNull();
		assertThat(WaitEstimate.seconds(1, samples,
										new QueueEtaSnapshot(1, 0, 1, List.of(), now.minusSeconds(30)))).isNull();
		assertThat(WaitEstimate.seconds(1, samples, new QueueEtaSnapshot(2, 0, 2, List.of(), now))).isNull();
	}
}
