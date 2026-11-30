/*
 * @(#)QueueEtaSnapshot.java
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

import java.time.Instant;
import java.util.List;

/**
 * 대기열의 예상 해제 시각을 계산할 때 사용하는 테넌트·대상 범위의 제한된 참고 스냅샷이다.
 * ETA 근거가 완전하려면 {@code activeUntil}에 {@code activeCount}로 집계된 모든 행의
 * null이 아닌 절대 기한이 포함되어야 한다. 따라서 ACTIVE 항목이 0개면 기한 목록은 비어 있어야 한다.
 * 기한이 하나라도 없으면 ETA 근거가 불완전하다.
 *
 * @param capacity      관측 시점의 대상 입장 정원
 * @param reservedCount 다음 슬롯 시각을 예측할 수 없는 현재 RESERVED 입장 수
 * @param activeCount   현재 ACTIVE 점유 수
 * @param activeUntil   조회 순서대로 정렬된 ACTIVE 절대 종료 시각
 * @param observedAt    점유와 기한을 관측한 데이터베이스 시각
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-15
 */
public record QueueEtaSnapshot(int capacity,
                               long reservedCount,
                               long activeCount,
                               List<Instant> activeUntil,
							   Instant observedAt)
{
	/**
	 * 호출자가 관측 스냅샷을 바꾸지 못하도록 제한된 기한 분포를 복사한다.
	 *
	 * @param capacity      관측 시점의 대상 입장 정원
	 * @param reservedCount 다음 슬롯 시각을 예측할 수 없는 현재 RESERVED 입장 수
	 * @param activeCount   현재 ACTIVE 점유 수
	 * @param activeUntil   조회 순서대로 정렬된 ACTIVE 절대 종료 시각
	 * @param observedAt    점유와 기한을 관측한 데이터베이스 시각
	 * @author changyeob lee(surisuri)
	 * @version 1.0 2026-11-15
	 */
	public QueueEtaSnapshot
	{
		activeUntil = List.copyOf(activeUntil);
	}
}
