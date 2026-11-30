/*
 * @(#)PresenceLoadClockTest.java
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
package per.surisuri.trafficgate.integration;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 입장 연결 부하와 시각 안전 동작을 검증한다.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-05
 */
class PresenceLoadClockTest
{
	/**
	 * 일반적인 샘플링 지연을 시각 불연속으로 판단하지 않는지 검증한다.
	 */
	@Test
	void normalSamplingJitterIsNotADiscontinuity()
	{
		assertThat(PresenceLoadClock.hasDiscontinuity(2000, 2030, 2010)).isFalse();
		assertThat(PresenceLoadClock.hasOffset(200)).isFalse();
	}

	/**
	 * DB와 호스트 시각의 급격한 변화를 각각 감지하는지 검증한다.
	 */
	@Test
	void databaseTimeJumpAndHostTimeJumpAreDetected()
	{
		assertThat(PresenceLoadClock.hasDiscontinuity(1000, 130000, 130000)).isTrue();
		assertThat(PresenceLoadClock.hasDiscontinuity(2000, 2000, 9300)).isTrue();
		assertThat(PresenceLoadClock.hasDiscontinuity(2000, 9300, 2000)).isTrue();
	}

	/**
	 * 호스트와 DB의 지속적인 시각 차이를 양방향으로 감지하는지 검증한다.
	 */
	@Test
	void persistentHostDatabaseOffsetIsDetectedInEitherDirection()
	{
		assertThat(PresenceLoadClock.hasOffset(5000)).isTrue();
		assertThat(PresenceLoadClock.hasOffset(-5000)).isTrue();
		assertThat(PresenceLoadClock.hasOffset(4999)).isFalse();
	}
}
