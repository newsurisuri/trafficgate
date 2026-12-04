/*
 * @(#)QueueRegistrationService.java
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

import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;
import per.surisuri.trafficgate.common.tenant.TenantContext;

import java.util.UUID;

/**
 * 확정된 선행 작업만 별도 트랜잭션에서 조정한 다음 대기 등록을 재시도한다.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-03
 */
@Service
public class QueueRegistrationService
{
	/**
	 * 대기열 등록·조회·승격 조정자.
	 */
	private final QueueCoordinator queue;
	/**
	 * 대상별 대기 등록 순서 제어기.
	 */
	private final QueueRegistrationTurnstile turnstile;
	/**
	 * 대기 등록 조정의 최대 시도 횟수.
	 */
	private final int maxAttempts;

	/**
	 * 대기 등록과 선행 작업 조정을 연결한다.
	 *
	 * @param queue       대기 등록 및 선행 작업 조정 서비스
	 * @param turnstile   테넌트와 대상별 등록 순서 제어기
	 * @param maxAttempts 선행 작업 조정을 포함한 최대 등록 시도 횟수(1부터 10까지)
	 * @throws IllegalArgumentException 최대 시도 횟수가 허용 범위를 벗어난 경우
	 */
	public QueueRegistrationService(QueueCoordinator queue, QueueRegistrationTurnstile turnstile,
									@Value("${trafficgate.public.registration-max-attempts:6}") int maxAttempts)
	{
		if(maxAttempts < 1 || maxAttempts > 10)
		{
			throw new IllegalArgumentException("invalid registration attempt limit");
		}
		this.queue = queue;
		this.turnstile = turnstile;
		this.maxAttempts = maxAttempts;
	}

	/**
	 * 현재 테넌트의 대상에 방문자를 등록하거나 기존 대기 항목을 반환한다.
	 * 기존 트랜잭션에는 참여하지 않으며 선행 작업 조정은 등록보다 먼저 독립적으로 커밋된다.
	 *
	 * @param target  대기열 대상 식별자
	 * @param visitor 방문자 식별자
	 * @return 새로 생성했거나 기존에 존재하는 대기 항목 식별자
	 * @throws IllegalStateException                테넌트 문맥이 없거나 대기열을 사용할 수 없는 경우
	 * @throws QueueSynchronizationPendingException 최대 시도 후에도 선행 작업 반영이 필요한 경우
	 */
	@Transactional(propagation = Propagation.NEVER)
	public UUID register(String target, String visitor)
	{
		return turnstile.executeWithTurn(TenantContext.requireTenantId(), target,
										 () -> registerWithRetries(target, visitor));
	}

	/**
	 * 대기 등록을 제한된 횟수만큼 재시도한다.
	 *
	 * @param target  대상 식별자
	 * @param visitor 방문자 식별자
	 * @return 등록된 대기 항목 식별자
	 */
	private UUID registerWithRetries(String target, String visitor)
	{
		for(int attempt = 0; attempt < maxAttempts; attempt++)
		{
			try
			{
				return queue.register(target, visitor);
			}
			catch(QueueSynchronizationPendingException pending)
			{
				if(attempt == maxAttempts - 1)
				{
					throw pending;
				}
				queue.dispatchNext(target);
			}
		}
		throw new IllegalStateException("registration unavailable");
	}
}
