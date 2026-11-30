/*
 * @(#)PresenceValidationService.java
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
import per.surisuri.trafficgate.domain.queue.GateRoute;

import java.util.UUID;

/**
 * 읽기 잠금을 해제한 뒤 선행 outbox를 반영하고 입장 상태를 재검증한다.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-04
 */
@Service
public class PresenceValidationService
{
	/**
	 * 입장 연결 검증의 최대 시도 횟수.
	 */
	private static final int MAX_ATTEMPTS = 3;
	/**
	 * 입장 연결 리스의 트랜잭션 처리기.
	 */
	private final PresenceLeaseTransaction leases;
	/**
	 * 대기열 등록·조회·승격 조정자.
	 */
	private final QueueCoordinator queue;

	/**
	 * 선행 반영과 연결 리스 처리를 조정한다.
	 *
	 * @param leases 개별 연결 리스 트랜잭션
	 * @param queue  선행 outbox 반영 조정자
	 */
	public PresenceValidationService(PresenceLeaseTransaction leases, QueueCoordinator queue)
	{
		this.leases = leases;
		this.queue = queue;
	}

	/**
	 * 유효한 입장의 연결 리스를 생성한다.
	 *
	 * @param route        입장과 연결된 대상 경로
	 * @param admissionId  입장 식별자
	 * @param epoch        입장 세대
	 * @param connectionId 연결 식별자
	 * @param leaseSeconds 리스 유효 시간(초)
	 */
	@Transactional(propagation = Propagation.NEVER)
	public void open(GateRoute route, UUID admissionId, long epoch, UUID connectionId, int leaseSeconds)
	{
		run(route, () -> leases.open(route, admissionId, epoch, connectionId, leaseSeconds));
	}

	/**
	 * 유효한 기존 연결의 리스 기한을 갱신한다.
	 *
	 * @param route        입장과 연결된 대상 경로
	 * @param admissionId  입장 식별자
	 * @param epoch        입장 세대
	 * @param connectionId 연결 식별자
	 * @param leaseSeconds 리스 유효 시간(초)
	 */
	@Transactional(propagation = Propagation.NEVER)
	public void renew(GateRoute route, UUID admissionId, long epoch, UUID connectionId, int leaseSeconds)
	{
		run(route, () -> leases.renew(route, admissionId, epoch, connectionId, leaseSeconds));
	}

	/**
	 * 유효한 입장에 속한 연결의 종료를 기록한다.
	 *
	 * @param route        입장과 연결된 대상 경로
	 * @param admissionId  입장 식별자
	 * @param epoch        입장 세대
	 * @param connectionId 연결 식별자
	 */
	@Transactional(propagation = Propagation.NEVER)
	public void close(GateRoute route, UUID admissionId, long epoch, UUID connectionId)
	{
		run(route, () -> leases.close(route, admissionId, epoch, connectionId));
	}

	/**
	 * 동기화가 밀린 경우 선행 outbox를 반영하고 제한된 횟수만큼 재시도한다.
	 *
	 * @param route  처리할 대상 경로
	 * @param action 실행할 리스 처리
	 */
	private void run(GateRoute route, Runnable action)
	{
		for(int attempt = 0; attempt < MAX_ATTEMPTS; attempt++)
		{
			try
			{
				action.run();
				return;
			}
			catch(QueueSynchronizationPendingException pending)
			{
				if(attempt == MAX_ATTEMPTS - 1)
				{
					throw pending;
				}
				queue.dispatchNext(route.targetId());
			}
		}
	}
}
