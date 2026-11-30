/*
 * @(#)PresenceLoadClock.java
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

/**
 * 부하 시험의 시각 표본이 비교 가능한지 판단한다.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-05
 */
final class PresenceLoadClock
{
	/**
	 * 시각 차이를 판단할 시험 기준(밀리초).
	 */
	private static final long LIMIT_MS = 5000;

	/**
	 * 유틸리티 클래스의 인스턴스 생성을 막는다.
	 */
	private PresenceLoadClock()
	{
	}

	/**
	 * 단조 시각·DB 시각·호스트 시각 간격의 불연속을 확인한다.
	 *
	 * @param elapsedGapMs 단조 시각의 경과 밀리초
	 * @param dbGapMs      DB 시각의 경과 밀리초
	 * @param hostGapMs    호스트 시각의 경과 밀리초
	 * @return 허용 범위를 넘는 시각 차이가 있으면 true
	 */
	static boolean hasDiscontinuity(long elapsedGapMs, long dbGapMs, long hostGapMs)
	{
		return Math.abs(dbGapMs - elapsedGapMs) >= LIMIT_MS || Math.abs(dbGapMs - hostGapMs) >= LIMIT_MS;
	}

	/**
	 * DB와 호스트 사이의 시각 차이를 확인한다.
	 *
	 * @param dbToHostMs DB와 호스트의 시각 차이(밀리초)
	 * @return 허용 범위 이상의 차이가 있으면 true
	 */
	static boolean hasOffset(long dbToHostMs)
	{
		return Math.abs(dbToHostMs) >= LIMIT_MS;
	}
}
