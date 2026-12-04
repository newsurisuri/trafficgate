/*
 * @(#)QueueEntryTest.java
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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * 대기 항목의 상태 전이를 검증한다.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-03
 */
class QueueEntryTest
{
	/**
	 * 시험에 사용할 시작 시각.
	 */
	private static final Instant START = Instant.parse("2026-11-03T00:00:00Z");
	/**
	 * 시험에 사용할 입장 코드 발급 기간.
	 */
	private static final Duration CLAIM_WINDOW = Duration.ofSeconds(15);
	/**
	 * 시험에 사용할 입장 코드 교환 기간.
	 */
	private static final Duration EXCHANGE_WINDOW = Duration.ofSeconds(30);
	/**
	 * 시험에 사용할 입장 이용 기간.
	 */
	private static final Duration USE_WINDOW = Duration.ofMinutes(30);

	/**
	 * 방문자가 대기부터 입장 종료까지 상태를 전이하는지 검증한다.
	 */
	@Test
	void visitorProgressesFromWaitingToRelease()
	{
		QueueEntry entry = QueueEntry.waiting("tenant-a", "target-a", "visitor-a");

		entry.reserve(START, CLAIM_WINDOW);
		entry.claim(START.plusSeconds(14), EXCHANGE_WINDOW);
		entry.activate(START.plusSeconds(20), USE_WINDOW);

		assertThat(entry.status()).isEqualTo(EQueueStatus.ACTIVE);
		assertThat(entry.activeUntil()).isEqualTo(START.plusSeconds(20).plus(USE_WINDOW));

		entry.release();
		assertThat(entry.status()).isEqualTo(EQueueStatus.RELEASED);
	}

	/**
	 * 코드 발급 후 전체 교환 시간이 주어지고 재시도로 연장되지 않는지 검증한다.
	 */
	@Test
	void claimGetsFullExchangeWindowAndRetryDoesNotExtendIt()
	{
		QueueEntry entry = QueueEntry.waiting("tenant-a", "target-a", "visitor-a");
		entry.reserve(START, CLAIM_WINDOW);

		entry.claim(START.plusSeconds(14), EXCHANGE_WINDOW);
		entry.claim(START.plusSeconds(20), EXCHANGE_WINDOW);

		assertThat(entry.exchangeUntil()).isEqualTo(START.plusSeconds(44));
		entry.activate(START.plusSeconds(43), USE_WINDOW);
		assertThat(entry.status()).isEqualTo(EQueueStatus.ACTIVE);
	}

	/**
	 * 발급과 교환 기한에 도달한 요청을 거부하는지 검증한다.
	 */
	@Test
	void claimAndExchangeAtTheirDeadlinesAreRejected()
	{
		QueueEntry lateClaim = QueueEntry.waiting("tenant-a", "target-a", "visitor-a");
		lateClaim.reserve(START, CLAIM_WINDOW);
		assertThatThrownBy(() -> lateClaim.claim(START.plus(CLAIM_WINDOW), EXCHANGE_WINDOW)).isInstanceOf(
				IllegalStateException.class);

		QueueEntry lateExchange = QueueEntry.waiting("tenant-a", "target-a", "visitor-b");
		lateExchange.reserve(START, CLAIM_WINDOW);
		lateExchange.claim(START.plusSeconds(1), EXCHANGE_WINDOW);
		assertThatThrownBy(() -> lateExchange.activate(START.plusSeconds(31), USE_WINDOW)).isInstanceOf(
				IllegalStateException.class);
		assertThat(lateExchange.status()).isEqualTo(EQueueStatus.RESERVED);
	}

	/**
	 * 미발급 예약과 활성 입장이 각각의 기한에만 만료되는지 검증한다.
	 */
	@Test
	void unclaimedOrActiveEntryExpiresOnlyWhenItsDeadlineArrives()
	{
		QueueEntry reserved = QueueEntry.waiting("tenant-a", "target-a", "visitor-a");
		reserved.reserve(START, CLAIM_WINDOW);
		assertThat(reserved.expireIfDue(START.plusSeconds(14))).isFalse();
		assertThat(reserved.expireIfDue(START.plusSeconds(15))).isTrue();
		assertThat(reserved.status()).isEqualTo(EQueueStatus.EXPIRED);

		QueueEntry active = QueueEntry.waiting("tenant-a", "target-a", "visitor-b");
		active.reserve(START, CLAIM_WINDOW);
		active.claim(START.plusSeconds(1), EXCHANGE_WINDOW);
		active.activate(START.plusSeconds(2), USE_WINDOW);
		assertThat(active.expireIfDue(START.plusSeconds(2).plus(USE_WINDOW))).isTrue();
		assertThat(active.status()).isEqualTo(EQueueStatus.EXPIRED);
	}

	/**
	 * 발급된 예약이 최초 발급 기한이 아닌 교환 기한에 만료되는지 검증한다.
	 */
	@Test
	void claimedReservationExpiresAtExchangeDeadlineRatherThanInitialClaimDeadline()
	{
		QueueEntry entry = QueueEntry.waiting("tenant-a", "target-a", "visitor-a");
		entry.reserve(START, CLAIM_WINDOW);
		entry.claim(START.plusSeconds(14), EXCHANGE_WINDOW);

		assertThat(entry.expireIfDue(START.plusSeconds(15))).isFalse();
		assertThat(entry.expireIfDue(START.plusSeconds(44))).isTrue();
		assertThat(entry.status()).isEqualTo(EQueueStatus.EXPIRED);
	}

	/**
	 * 허용되지 않은 상태 전이와 불완전한 식별자를 거부하는지 검증한다.
	 */
	@Test
	void invalidTransitionsAndIncompleteIdentityAreRejected()
	{
		assertThatThrownBy(() -> QueueEntry.waiting(" ", "target-a", "visitor-a")).isInstanceOf(
				IllegalArgumentException.class);
		QueueEntry entry = QueueEntry.waiting("tenant-a", "target-a", "visitor-a");
		assertThatThrownBy(() -> entry.activate(START, USE_WINDOW)).isInstanceOf(IllegalStateException.class);
		assertThatThrownBy(() -> entry.reserve(START, Duration.ZERO)).isInstanceOf(IllegalArgumentException.class);
		entry.reserve(START, CLAIM_WINDOW);
		entry.claim(START.plusSeconds(1), EXCHANGE_WINDOW);
		entry.activate(START.plusSeconds(2), USE_WINDOW);
		entry.release();
		assertThatThrownBy(() -> entry.reserve(START.plusSeconds(3), CLAIM_WINDOW)).isInstanceOf(
				IllegalStateException.class);
	}
}
