/*
 * @(#)PresenceLeaseTransaction.java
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
import org.springframework.transaction.annotation.Transactional;
import per.surisuri.trafficgate.common.tenant.TenantContext;
import per.surisuri.trafficgate.domain.queue.GateRoute;
import per.surisuri.trafficgate.domain.queue.PresenceLeasePort;
import per.surisuri.trafficgate.domain.queue.QueueStatePort;

import java.util.UUID;

/**
 * 대상 배타 잠금 아래 현재 입장 검증과 연결 리스 변경을 원자적으로 수행한다.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-04
 */
@Service
public class PresenceLeaseTransaction
{
	/**
	 * 대기열과 대상 상태 저장소 계약.
	 */
	private final QueueStatePort state;
	/**
	 * 입장 연결 리스 처리 서비스.
	 */
	private final PresenceAdmissionService admission;
	/**
	 * 입장 연결 리스 저장소 계약.
	 */
	private final PresenceLeasePort leases;

	/**
	 * 입장 검증과 연결 리스 저장소를 구성한다.
	 *
	 * @param state     대상 상태 저장소
	 * @param admission 입장 상태 검증 서비스
	 * @param leases    연결 리스 저장소
	 */
	public PresenceLeaseTransaction(QueueStatePort state, PresenceAdmissionService admission, PresenceLeasePort leases)
	{
		this.state = state;
		this.admission = admission;
		this.leases = leases;
	}

	/**
	 * 현재 입장을 검증하고 연결 리스를 생성한다.
	 *
	 * @param route        대상 경로
	 * @param admissionId  입장 식별자
	 * @param epoch        입장 세대
	 * @param connectionId 연결 식별자
	 * @param leaseSeconds 리스 유효 시간(초)
	 */
	@Transactional(timeout = 5)
	public void open(GateRoute route, UUID admissionId, long epoch, UUID connectionId, int leaseSeconds)
	{
		lockAndVerify(route, admissionId, epoch);
		leases.open(route.tenantId(), route.targetId(), admissionId, epoch, connectionId, leaseSeconds);
		requireHealthy(route, epoch);
	}

	/**
	 * 현재 입장을 검증하고 기존 연결 리스를 갱신한다.
	 *
	 * @param route        대상 경로
	 * @param admissionId  입장 식별자
	 * @param epoch        입장 세대
	 * @param connectionId 연결 식별자
	 * @param leaseSeconds 리스 유효 시간(초)
	 * @throws IllegalStateException 갱신할 연결이 유효하지 않은 경우
	 */
	@Transactional(timeout = 5)
	public void renew(GateRoute route, UUID admissionId, long epoch, UUID connectionId, int leaseSeconds)
	{
		lockAndVerify(route, admissionId, epoch);
		if(!leases.renew(route.tenantId(), route.targetId(), admissionId, epoch, connectionId, leaseSeconds))
		{
			throw new IllegalStateException("presence connection is unavailable");
		}
		requireHealthy(route, epoch);
	}

	/**
	 * 현재 입장을 검증하고 연결의 종료를 기록한다.
	 *
	 * @param route        대상 경로
	 * @param admissionId  입장 식별자
	 * @param epoch        입장 세대
	 * @param connectionId 연결 식별자
	 */
	@Transactional(timeout = 5)
	public void close(GateRoute route, UUID admissionId, long epoch, UUID connectionId)
	{
		lockAndVerify(route, admissionId, epoch);
		leases.close(route.tenantId(), route.targetId(), admissionId, epoch, connectionId);
		requireHealthy(route, epoch);
	}

	/**
	 * 테넌트를 확인하고 대상을 잠근 뒤 입장을 검증한다.
	 *
	 * @param route       대상 경로
	 * @param admissionId 입장 식별자
	 * @param epoch       입장 세대
	 */
	private void lockAndVerify(GateRoute route, UUID admissionId, long epoch)
	{
		if(route == null || !TenantContext.requireTenantId().equals(route.tenantId()))
		{
			throw new IllegalArgumentException("tenant mismatch");
		}
		state.lock(route.tenantId(), route.targetId()).orElseThrow(
				() -> new IllegalStateException("target is unavailable"));
		admission.verify(route, admissionId, epoch);
	}

	/**
	 * 변경 직전에 대상의 건강 상태를 다시 확인한다.
	 *
	 * @param route 대상 경로
	 * @param epoch 확인할 세대
	 * @throws TargetHealthUnavailableException 대상이 건강하지 않은 경우
	 */
	private void requireHealthy(GateRoute route, long epoch)
	{
		if(!state.isHealthy(route.tenantId(), route.targetId(), epoch))
		{
			throw new TargetHealthUnavailableException();
		}
	}
}
