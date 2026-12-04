/*
 * @(#)QueueAssembler.java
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
package per.surisuri.trafficgate.external.repository;

import per.surisuri.trafficgate.domain.queue.EQueueOperationType;
import per.surisuri.trafficgate.domain.queue.EQueueStatus;
import per.surisuri.trafficgate.domain.queue.ETargetGuardState;
import per.surisuri.trafficgate.domain.queue.QueueGuard;
import per.surisuri.trafficgate.domain.queue.QueueItem;
import per.surisuri.trafficgate.domain.queue.QueueOperation;
import per.surisuri.trafficgate.domain.queue.QueueVisitorStatus;

/**
 * 저장소의 평탄한 조회 결과를 도메인 값으로 바꾼다.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-03
 */
public final class QueueAssembler
{
	/**
	 * 유틸리티 클래스의 인스턴스 생성을 막는다.
	 */
	private QueueAssembler()
	{
	}

	/**
	 * 대상 상태 조회 행을 도메인 값으로 변환한다.
	 *
	 * @param row 대상 상태 조회 행
	 * @return 도메인 대상 상태
	 */
	public static QueueGuard guard(QueueGuardRow row)
	{
		return new QueueGuard(ETargetGuardState.valueOf(row.state()), row.epoch(), row.capacity(), row.maxWaiting(),
							  row.waitingLimitEnabled(), row.nextQueueSequence(), row.nextOperationSequence(),
							  row.appliedSequence(), row.healthy());
	}

	/**
	 * 대기 항목 조회 행을 도메인 값으로 변환한다.
	 *
	 * @param row 대기 항목 조회 행
	 * @return 도메인 대기 항목
	 */
	public static QueueItem item(QueueItemRow row)
	{
		return new QueueItem(row.id(), row.queueSequence(), EQueueStatus.valueOf(row.status()));
	}

	/**
	 * outbox 조회 행을 도메인 작업으로 변환한다.
	 *
	 * @param row outbox 조회 행
	 * @return 도메인 대기열 작업
	 * @throws IllegalStateException 작업 종류가 유효하지 않은 경우
	 */
	public static QueueOperation operation(QueueOperationRow row)
	{
		EQueueOperationType operation;
		try
		{
			operation = EQueueOperationType.valueOf(row.operation());
		}
		catch(IllegalArgumentException |
			  NullPointerException exception)
		{
			throw new IllegalStateException("outbox operation is invalid", exception);
		}
		return new QueueOperation(row.id(), row.entryId(), row.queueSequence(), row.operationSequence(), row.epoch(),
								  operation, row.payloadDigest());
	}

	/**
	 * 방문자 상태 조회 행을 도메인 값으로 변환한다.
	 *
	 * @param row 방문자 상태 조회 행
	 * @return 도메인 방문자 상태
	 */
	public static QueueVisitorStatus visitorStatus(QueueVisitorStatusRow row)
	{
		return new QueueVisitorStatus(row.visitorId(), row.entryId(), EQueueStatus.valueOf(row.status()),
									  row.position());
	}
}
