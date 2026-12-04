/*
 * @(#)PresenceAdmissionService.java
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
import per.surisuri.trafficgate.domain.queue.AdmissionStatePort;
import per.surisuri.trafficgate.domain.queue.EAdmissionEligibility;
import per.surisuri.trafficgate.domain.queue.ETargetGuardState;
import per.surisuri.trafficgate.domain.queue.GateRoute;
import per.surisuri.trafficgate.domain.queue.QueueGuard;
import per.surisuri.trafficgate.domain.queue.QueueProjectionPort;
import per.surisuri.trafficgate.domain.queue.QueueStatePort;

import java.util.UUID;

/**
 * WebSocket 자격의 입장이 현재 세대에서 여전히 유효한지 확인한다.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-04
 */
@Service
public class PresenceAdmissionService
{
	/**
	 * 대기열과 대상 상태 저장소 계약.
	 */
	private final QueueStatePort state;
	/**
	 * Redis 대기열 투영 계약.
	 */
	private final QueueProjectionPort projection;
	/**
	 * 입장 상태 저장소 계약.
	 */
	private final AdmissionStatePort admissions;
	/**
	 * 공개 경로 조회 및 검증 서비스.
	 */
	private final GateRouteService routes;

	/**
	 * 대상·대기열·입장·경로 상태로 연결 자격을 검증한다.
	 *
	 * @param state      대상 상태 저장소
	 * @param projection Redis 대기열 투영
	 * @param admissions 입장 상태 저장소
	 * @param routes     공개 경로 서비스
	 */
	public PresenceAdmissionService(QueueStatePort state, QueueProjectionPort projection, AdmissionStatePort admissions,
									GateRouteService routes)
	{
		this.state = state;
		this.projection = projection;
		this.admissions = admissions;
		this.routes = routes;
	}

	/**
	 * 대상 공유 잠금 아래 테넌트, 현재 세대, Redis와 절대 입장 기한을 확인한다.
	 *
	 * @param route       검증할 대상 경로
	 * @param admissionId 입장 식별자
	 * @param epoch       입장 세대
	 * @throws IllegalArgumentException 경로·입장 또는 테넌트가 유효하지 않은 경우
	 * @throws IllegalStateException    대상·경로·입장이 유효하지 않거나 동기화가 불완전한 경우
	 */
	@Transactional(timeout = 5)
	public void verify(GateRoute route, UUID admissionId, long epoch)
	{
		if(route == null || admissionId == null || !TenantContext.requireTenantId().equals(route.tenantId()))
		{
			throw new IllegalArgumentException("invalid presence binding");
		}
		QueueGuard guard = state.share(route.tenantId(), route.targetId()).orElseThrow(
				() -> new IllegalStateException("target is unavailable"));
		if(guard.state() != ETargetGuardState.RUNNING || guard.epoch() != epoch)
		{
			throw new IllegalStateException("presence admission is unavailable");
		}
		if(!guard.healthy())
		{
			throw new TargetHealthUnavailableException();
		}
		if(guard.nextOperationSequence() > guard.appliedSequence())
		{
			throw new QueueSynchronizationPendingException();
		}
		if(guard.nextOperationSequence() < guard.appliedSequence())
		{
			throw new IllegalStateException("queue synchronization is inconsistent");
		}
		projection.head(route.tenantId(), route.targetId(), epoch, guard.appliedSequence());
		if(!routes.active(route) || !admissions.eligible(route.tenantId(), route.targetId(), admissionId.toString(),
														 epoch, EAdmissionEligibility.ACTIVE))
		{
			throw new IllegalStateException("presence admission is unavailable");
		}
		if(!state.isHealthy(route.tenantId(), route.targetId(), epoch))
		{
			throw new TargetHealthUnavailableException();
		}
	}
}
