/*
 * @(#)WaitingLivenessObservation.java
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

import java.time.Duration;
import java.time.Instant;
import java.util.UUID;

/**
 * DB 관찰 시점의 기록 분류. 이 결과만으로 대기 만료를 결정해서는 안 된다.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-09
 */
public record WaitingLivenessObservation(UUID entryId,
                                         long epoch,
                                         Instant observedAt,
										 EWaitingLivenessObservationState state)
{
	/**
	 * 기록된 연결 근거와 유예 시간으로 관찰 상태를 분류한다. 결과만으로 만료를 결정하지 않는다.
	 *
	 * @param evidence DB에서 관찰한 연결 근거
	 * @param grace    연결 종료 후 유예 시간
	 * @return 기록된 연결 상태의 분류
	 * @throws IllegalArgumentException 근거나 유예 시간이 유효하지 않을 때
	 */
	public static WaitingLivenessObservation from(WaitingLivenessEvidence evidence, Duration grace)
	{
		validateGrace(grace);
        if(evidence == null || evidence.entryId() == null || evidence.epoch() < 1 || evidence.observedAt() == null)
        {
            throw new IllegalArgumentException("invalid waiting evidence");
        }
		Instant now = evidence.observedAt();
		Instant anchor = evidence.initialAnchorAt();
		Instant liveUntil = evidence.latestLiveUntil();
		Instant ended = evidence.lastEndedAt();
		long live = evidence.liveConnections();
		EWaitingLivenessObservationState state;
        if(anchor == null || anchor.isAfter(now) || live < 0 || (ended != null && (ended.isAfter(now) || ended.isBefore(anchor))) || (live == 0 && liveUntil != null) || (live > 0 && (liveUntil == null
                || !liveUntil.isAfter(now))))
        {
            state = EWaitingLivenessObservationState.INDETERMINATE;
        }
        else
        {
            if(live > 0)
            {
                state = EWaitingLivenessObservationState.RECORDED_LIVE;
            }
            else
            {
                if(ended == null)
                {
                    state = EWaitingLivenessObservationState.INDETERMINATE;
                }
                else
                {
                    if(Duration.between(ended, now).compareTo(grace) < 0)
                    {
                        state = EWaitingLivenessObservationState.RECORDED_GAP_WITHIN_GRACE;
                    }
                    else
                    {
                        state = EWaitingLivenessObservationState.RECORDED_GAP_AT_LEAST_GRACE;
                    }
                }
            }
        }
		return new WaitingLivenessObservation(evidence.entryId(), evidence.epoch(), now, state);
	}

	/**
	 * 유예 시간이 양수인지 확인한다.
	 *
	 * @param grace 검사할 유예 시간
	 * @throws IllegalArgumentException 값이 없거나 양수가 아닐 때
	 */
	public static void validateGrace(Duration grace)
	{
		if(grace == null || grace.isZero() || grace.isNegative())
			throw new IllegalArgumentException("invalid grace period");
	}
}
