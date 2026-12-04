/*
 * @(#)QueueProjectionPort.java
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

import java.util.List;
import java.util.Optional;
import java.util.UUID;

/**
 * Redis 대기열의 원자적 확인과 반영 계약.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-03
 */
public interface QueueProjectionPort
{
	/**
	 * 세대와 적용 순번을 확인하고 Redis 대기열의 선두를 반환한다.
	 *
	 * @param tenantId        테넌트 식별자
	 * @param targetId        대상 식별자
	 * @param epoch           대상 대기열 세대
	 * @param appliedSequence DB에 완료된 마지막 작업 순번
	 * @return 대기 선두 식별자, 대기자가 없으면 빈 값
	 */
	Optional<UUID> head(String tenantId, String targetId, long epoch, long appliedSequence);

	/**
	 * 메타데이터와 대기 항목 수가 일치하는지 확인한다.
	 *
	 * @param tenantId        테넌트 식별자
	 * @param targetId        대상 식별자
	 * @param epoch           대기열 세대
	 * @param appliedSequence DB에 완료된 마지막 작업 순번
	 * @param expectedCount   DB 대기 인원
	 * @return 인원이 일치하면 true
	 */
	boolean countMatches(String tenantId, String targetId, long epoch, long appliedSequence, long expectedCount);

	/**
	 * 대상 DB 행 잠금과 Redis 변경 감시 아래 대기 페이지 전체를 비교한다.
	 *
	 * @param tenantId        테넌트 식별자
	 * @param targetId        대상 식별자
	 * @param epoch           대기열 세대
	 * @param appliedSequence DB 적용 순번
	 * @param page            순번 다음 최대 512개 항목을 반환하는 조회 함수
	 * @return 전체 비교와 변경 감시가 모두 성공하면 true
	 */
	boolean matchesPaged(String tenantId, String targetId, long epoch, long appliedSequence,
						 java.util.function.LongFunction<List<QueueItem>> page);

	/**
	 * 순서가 정해진 동기화 작업을 멱등하게 반영한다.
	 *
	 * @param tenantId  테넌트 식별자
	 * @param targetId  대상 식별자
	 * @param operation 세대와 순번이 포함된 대기열 작업
	 */
	void apply(String tenantId, String targetId, QueueOperation operation);
}
