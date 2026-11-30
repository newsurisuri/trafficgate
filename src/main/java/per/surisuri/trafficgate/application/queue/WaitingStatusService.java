/*
 * @(#)WaitingStatusService.java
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

import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

import java.util.List;
import java.util.Map;

/**
 * 선행 반영이 대기 중이면 읽기 잠금을 해제하고 별도 트랜잭션에서 조정한다.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-03
 */
@Service
public class WaitingStatusService
{
	/**
	 * 대기 상태 조회 및 동기화의 최대 시도 횟수.
	 */
	private static final int MAX_ATTEMPTS = 3;
	/**
	 * 대기열 등록·조회·승격 조정자.
	 */
	private final QueueCoordinator queue;

	/**
	 * 대기 상태 조회와 투영 반영을 조정할 서비스를 만든다.
	 *
	 * @param queue 대기열 조정자
	 */
	public WaitingStatusService(QueueCoordinator queue)
	{
		this.queue = queue;
	}

	/**
	 * 투영 반영이 남아 있으면 제한된 횟수만큼 반영 후 상태를 재조회한다.
	 *
	 * @param target   대상 식별자
	 * @param visitors 조회할 방문자 식별자 목록
	 * @return 방문자별 대기 상태
	 * @throws QueueSynchronizationPendingException 재시도 후에도 투영 반영이 대기 중일 때
	 */
	@Transactional(propagation = Propagation.NEVER)
	public Map<String, QueueStatus> statuses(String target, List<String> visitors)
	{
		for(int attempt = 0; attempt < MAX_ATTEMPTS; attempt++)
		{
			try
			{
				return queue.statuses(target, visitors);
			}
			catch(QueueSynchronizationPendingException pending)
			{
				if(attempt == MAX_ATTEMPTS - 1)
				{
					throw pending;
				}
				queue.dispatchNext(target);
			}
		}
		throw new IllegalStateException("waiting status unavailable");
	}
}
