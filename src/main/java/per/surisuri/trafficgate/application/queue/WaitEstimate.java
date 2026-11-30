/*
 * @(#)WaitEstimate.java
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

import per.surisuri.trafficgate.domain.queue.QueueEtaSnapshot;

import java.time.Instant;
import java.util.List;

/**
 * 최근 입장 예약 간격의 지수 이동 평균. 관측이 부족하거나 오래되면 추정하지 않는다.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-03
 */
public final class WaitEstimate
{
	/**
	 * 입장 예약 간격 이동 평균의 가중치.
	 */
	private static final double ALPHA = 0.3;
	/**
	 * 표시할 수 있는 최대 예상 대기 시간(초).
	 */
	private static final long MAX_SECONDS = 7 * 24 * 60 * 60;

	/**
	 * 유틸리티 클래스의 인스턴스 생성을 막는다.
	 */
	private WaitEstimate()
	{
	}

	/**
	 * 최근 예약 관측의 시간 간격으로 대기 시간을 추정한다.
	 *
	 * @param position   현재 대기 순번
	 * @param agesMillis 최근 예약부터 오래된 예약 순서의 경과 밀리초
	 * @return 추정 초, 관측이 부족하거나 유효하지 않으면 null
	 */
	public static Long seconds(long position, List<Long> agesMillis)
	{
		if(position < 1 || agesMillis == null || agesMillis.size() < 3 || agesMillis.size() > 32)
		{
			return null;
		}
		for(int i = 0; i < agesMillis.size(); i++)
		{
			Long age = agesMillis.get(i);
			if(age == null || age < 0 || (i > 0 && age < agesMillis.get(i - 1)))
			{
				return null;
			}
		}
		if(agesMillis.get(agesMillis.size() - 1) - agesMillis.get(0) < 10_000)
		{
			return null;
		}
		double mean = agesMillis.get(agesMillis.size() - 1) - agesMillis.get(agesMillis.size() - 2);
		for(int i = agesMillis.size() - 3; i >= 0; i--)
		{
			mean = ALPHA * (agesMillis.get(i + 1) - agesMillis.get(i)) + (1 - ALPHA) * mean;
		}
		if(mean <= 0 || agesMillis.get(0) > Math.max(60_000, 4 * mean))
		{
			return null;
		}
		double estimate = Math.ceil(position * mean / 1000.0);
		return estimate < 1 || estimate > MAX_SECONDS ? null : (long) estimate;
	}

	/**
	 * 현재 슬롯 여유, 관측된 승격 처리율, ACTIVE 절대 기한을 함께 계산한다.
	 *
	 * @param position   1부터 시작하는 대기 순번
	 * @param agesMillis 오름차순으로 정렬된 최근 승격 경과 시간
	 * @param snapshot   현재 정원과 점유 스냅샷
	 * @return 참고용 예상 시간(초); 근거가 부족하면 {@code null}
	 * @author changyeob lee(surisuri)
	 * @version 1.0 2026-11-15
	 */
	public static Long seconds(long position, List<Long> agesMillis, QueueEtaSnapshot snapshot)
	{
		if(snapshot == null || position < 1 || snapshot.capacity() < 1 || snapshot.observedAt() == null
				|| snapshot.reservedCount() > 0 || snapshot.observedAt().isBefore(Instant.now().minusSeconds(15)))
		{
			return null;
		}
		Long throughput = seconds(position, agesMillis);
		if(throughput == null)
		{
			return null;
		}
		// 저장소는 NULL 기한을 생략하므로 모든 ACTIVE 행이 목록에 있어야 한다.
		// 특히 목록이 비어도 activeCount가 0일 때만 전체 결과로 볼 수 있다.
		if(snapshot.activeUntil().size() != snapshot.activeCount())
		{
			return null;
		}
		long free = snapshot.capacity() - snapshot.activeCount();
		// 기한이 없는 항목으로는 정원 한 자리가 언제 비는지 증명할 수 없다.
		long releaseDelay = 0;
		// 직접 증명할 수 있는 것은 다음 한 자리가 비는 시점뿐이다. 이후 회전은 관측된 승격
		// 처리량으로 계산하며, 현재 기한을 늘려 잡는 계산은 실제 연장을 잘못 암시한다.
		if(free <= 0)
		{
			long releasesNeeded = snapshot.activeCount() - snapshot.capacity() + 1;
			if(snapshot.activeUntil().size() < releasesNeeded)
			{
				return null;
			}
			Instant deadline = snapshot.activeUntil().stream().filter(java.util.Objects::nonNull).sorted().skip(
					releasesNeeded - 1).findFirst().orElse(null);
			if(deadline == null || deadline.isBefore(snapshot.observedAt()))
			{
				return null;
			}
			releaseDelay = Math.max(0, deadline.getEpochSecond() - snapshot.observedAt().getEpochSecond());
		}
		long estimate = Math.max(throughput, releaseDelay);
		return estimate <= MAX_SECONDS ? estimate : null;
	}
}
