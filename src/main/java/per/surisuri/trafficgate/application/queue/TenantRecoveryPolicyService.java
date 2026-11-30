/*
 * @(#)TenantRecoveryPolicyService.java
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
import org.springframework.transaction.annotation.Transactional;
import per.surisuri.trafficgate.common.tenant.TenantContext;
import per.surisuri.trafficgate.domain.queue.ETenantRecoveryActivation;
import per.surisuri.trafficgate.domain.queue.TenantRecoveryPolicy;
import per.surisuri.trafficgate.domain.queue.TenantRecoveryPolicyPort;

import java.time.Instant;
import java.util.UUID;

/**
 * 현재 테넌트의 Redis 복구 보호 정책을 조회하고 활성화한다.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-08
 */
@Service
public class TenantRecoveryPolicyService
{
	/**
	 * 테넌트 보호 정책과 이 Gate의 설정 현황이다.
	 *
	 * @param active               테넌트 정책 활성 여부
	 * @param activatedAt          활성화 시각; 비활성이면 {@code null}
	 * @param localPreserveEnabled 현재 Gate의 보존 설정 여부
	 * @param audit                활성화 감사 정보; 없으면 {@code null}
	 * @author changyeob lee(surisuri)
	 * @version 1.0 2026-11-08
	 */
	public record View(boolean active,
	                   Instant activatedAt,
	                   boolean localPreserveEnabled,
					   TenantRecoveryPolicy.Audit audit)
	{
	}

	/**
	 * 테넌트 복구 정책 저장소 계약.
	 */
	private final TenantRecoveryPolicyPort policy;
	/**
	 * 이 Gate의 Redis 연결 장애 보존 설정 여부.
	 */
	private final boolean localPreserveEnabled;

	/**
	 * 복구 보호 정책 서비스를 구성한다.
	 *
	 * @param policy               테넌트 정책 저장소
	 * @param localPreserveEnabled 이 Gate의 Redis 장애 보존 설정 여부
	 */
	public TenantRecoveryPolicyService(TenantRecoveryPolicyPort policy, @Value("${trafficgate.worker.preserve-on-redis-unavailable:false}") boolean localPreserveEnabled)
	{
		this.policy = policy;
		this.localPreserveEnabled = localPreserveEnabled;
	}

	/**
	 * @return 현재 테넌트의 보호 정책과 현재 Gate의 보존 설정
	 */
	@Transactional(readOnly = true, timeout = 5)
	public View status()
	{
		var current = policy.find(TenantContext.requireTenantId());
		return new View(current.isPresent(), current.map(TenantRecoveryPolicy::activatedAt).orElse(null), localPreserveEnabled, current.map(TenantRecoveryPolicy::audit).orElse(null));
	}

	/**
	 * 현재 Gate의 보존 설정이 켜져 있고 복구가 진행 중이 아닐 때 테넌트 보호를 활성화한다.
	 *
	 * @return 활성화된 정책과 감사 정보
	 * @throws AdminRequestException 보존 설정이 꺼졌거나 대상 복구가 진행 중인 경우
	 */
	@Transactional(timeout = 5)
	public View activate()
	{
		if(!localPreserveEnabled)
		{
			throw new AdminRequestException(AdminRequestException.EReason.CONFLICT);
		}
		String tenant = TenantContext.requireTenantId();
		if(policy.activate(tenant, UUID.randomUUID()) == ETenantRecoveryActivation.RECOVERY_IN_PROGRESS)
		{
			throw new AdminRequestException(AdminRequestException.EReason.CONFLICT);
		}
		var current = policy.find(tenant).orElseThrow();
		return new View(true, current.activatedAt(), true, current.audit());
	}
}
