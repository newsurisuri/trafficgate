/*
 * @(#)WaitingLivenessObservationTest.java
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
package per.surisuri.trafficgate.domain.queue;

import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * 기록된 대기 연결 근거의 상태 분류를 검증한다.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-09
 */
class WaitingLivenessObservationTest
{
	/**
	 * 시험에 사용할 기준 시각.
	 */
	private static final Instant NOW = Instant.parse("2026-01-01T12:00:00Z");
	/**
	 * 시험에 사용할 연결 종료 유예 시간.
	 */
	private static final Duration GRACE = Duration.ofMinutes(5);
	/**
	 * 시험에 사용할 대기 항목 식별자.
	 */
	private static final UUID ENTRY = UUID.randomUUID();

	/**
	 * 지정한 연결 기록으로 관찰 근거를 만든다.
	 *
	 * @param anchor 최초 관찰 기준 시각
	 * @param live   살아 있는 연결 수
	 * @param until  마지막 유효 기한
	 * @param ended  마지막 연결 종료 시각
	 * @return 시험용 관찰 근거
	 */
	private WaitingLivenessEvidence evidence(Instant anchor, long live, Instant until, Instant ended)
	{
		return new WaitingLivenessEvidence(ENTRY, 1, NOW, anchor, live, until, ended);
	}

	/**
	 * 이전에 종료된 연결이 있어도 살아 있는 리스를 관찰하는지 검증한다.
	 */
	@Test
	void observesLiveLeaseEvenWithOlderEndedConnections()
	{
		var result = WaitingLivenessObservation.from(
				evidence(NOW.minusSeconds(600), 1, NOW.plusSeconds(30), NOW.minusSeconds(400)), GRACE);
		assertThat(result.state()).isEqualTo(EWaitingLivenessObservationState.RECORDED_LIVE);
		assertThat(result.entryId()).isEqualTo(ENTRY);
		assertThat(result.observedAt()).isEqualTo(NOW);
	}

	/**
	 * 연결 종료 유예 시간이 정확히 지난 경계를 구분하는지 검증한다.
	 */
	@Test
	void distinguishesElapsedGraceAtExactBoundary()
	{
		var within = WaitingLivenessObservation.from(evidence(NOW.minusSeconds(600), 0, null, NOW.minusSeconds(299)),
													 GRACE);
		var elapsed = WaitingLivenessObservation.from(evidence(NOW.minusSeconds(600), 0, null, NOW.minusSeconds(300)),
													  GRACE);
		assertThat(within.state()).isEqualTo(EWaitingLivenessObservationState.RECORDED_GAP_WITHIN_GRACE);
		assertThat(elapsed.state()).isEqualTo(EWaitingLivenessObservationState.RECORDED_GAP_AT_LEAST_GRACE);
	}

	/**
	 * 누락되거나 이전 형식의 근거만으로 연결 종료를 단정하지 않는지 검증한다.
	 */
	@Test
	void doesNotInferDisconnectionFromMissingOrLegacyEvidence()
	{
		assertThat(WaitingLivenessObservation.from(evidence(NOW.minusSeconds(600), 0, null, null), GRACE)
						   .state()).isEqualTo(EWaitingLivenessObservationState.INDETERMINATE);
		assertThat(WaitingLivenessObservation.from(evidence(null, 0, null, NOW.minusSeconds(600)), GRACE)
						   .state()).isEqualTo(EWaitingLivenessObservationState.INDETERMINATE);
	}

	/**
	 * 미래 시각이나 상충되는 근거를 판단 불가로 분류하는지 검증한다.
	 */
	@Test
	void treatsFutureOrContradictoryEvidenceAsIndeterminate()
	{
		assertThat(WaitingLivenessObservation.from(evidence(NOW.plusSeconds(1), 0, null, NOW.minusSeconds(600)), GRACE)
						   .state()).isEqualTo(EWaitingLivenessObservationState.INDETERMINATE);
		assertThat(WaitingLivenessObservation.from(evidence(NOW.minusSeconds(600), 0, null, NOW.plusSeconds(1)), GRACE)
						   .state()).isEqualTo(EWaitingLivenessObservationState.INDETERMINATE);
		assertThat(WaitingLivenessObservation.from(evidence(NOW.minusSeconds(600), 1, null, null), GRACE)
						   .state()).isEqualTo(EWaitingLivenessObservationState.INDETERMINATE);
		assertThat(WaitingLivenessObservation.from(evidence(NOW.minusSeconds(600), 0, NOW.plusSeconds(1), null), GRACE)
						   .state()).isEqualTo(EWaitingLivenessObservationState.INDETERMINATE);
		assertThat(WaitingLivenessObservation.from(evidence(NOW.minusSeconds(600), 1, NOW, null), GRACE)
						   .state()).isEqualTo(EWaitingLivenessObservationState.INDETERMINATE);
		assertThat(WaitingLivenessObservation.from(evidence(NOW.minusSeconds(600), -1, null, null), GRACE)
						   .state()).isEqualTo(EWaitingLivenessObservationState.INDETERMINATE);
		assertThat(
				WaitingLivenessObservation.from(evidence(NOW.minusSeconds(300), 0, null, NOW.minusSeconds(600)), GRACE)
						.state()).isEqualTo(EWaitingLivenessObservationState.INDETERMINATE);
		assertThat(WaitingLivenessObservation.from(
						evidence(NOW.minusSeconds(300), 1, NOW.plusSeconds(10), NOW.minusSeconds(600)), GRACE)
						   .state()).isEqualTo(EWaitingLivenessObservationState.INDETERMINATE);
	}

	/**
	 * 유효하지 않은 연결 유예 시간을 거부하는지 검증한다.
	 */
	@Test
	void rejectsInvalidGrace()
	{
		var data = evidence(NOW.minusSeconds(600), 0, null, NOW.minusSeconds(600));
		assertThatThrownBy(() -> WaitingLivenessObservation.from(data, Duration.ZERO)).isInstanceOf(
				IllegalArgumentException.class);
		assertThatThrownBy(() -> WaitingLivenessObservation.from(data, Duration.ofSeconds(-1))).isInstanceOf(
				IllegalArgumentException.class);
		assertThatThrownBy(() -> WaitingLivenessObservation.from(data, null)).isInstanceOf(
				IllegalArgumentException.class);
		assertThatThrownBy(() -> WaitingLivenessObservation.from(null, GRACE)).isInstanceOf(
				IllegalArgumentException.class);
	}
}
