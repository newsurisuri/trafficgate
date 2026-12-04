/*
 * @(#)TenantRecoveryPolicyRepository.java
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

import org.springframework.stereotype.Repository;
import per.surisuri.trafficgate.common.tenant.TenantContext;
import per.surisuri.trafficgate.domain.queue.ETenantRecoveryActivation;
import per.surisuri.trafficgate.domain.queue.ETenantRecoveryAuditActor;
import per.surisuri.trafficgate.domain.queue.TenantRecoveryPolicy;
import per.surisuri.trafficgate.domain.queue.TenantRecoveryPolicyPort;

import java.util.Optional;
import java.util.UUID;

/**
 * 현재 테넌트의 Redis 복구 정책과 활성화 이력을 처리한다.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-08
 */
@Repository
public class TenantRecoveryPolicyRepository implements TenantRecoveryPolicyPort
{
	/**
	 * 해당 저장소의 DB SQL 매퍼.
	 */
	private final TenantRecoveryPolicyMapper mapper;

	/**
	 * 복구 정책 조회와 활성화에 사용할 매퍼를 지정한다.
	 *
	 * @param mapper 복구 정책 매퍼
	 */
	public TenantRecoveryPolicyRepository(TenantRecoveryPolicyMapper mapper)
	{
		this.mapper = mapper;
	}

	/**
	 * {@inheritDoc}
	 */
	@Override
	public Optional<TenantRecoveryPolicy> find(String tenant)
	{
		requireTenant(tenant);
		return Optional.ofNullable(mapper.find(tenant)).map(row -> new TenantRecoveryPolicy(row.activatedAt()
				                                                                                    .toInstant(),
																							row.eventId() == null ? null
																												  : new TenantRecoveryPolicy.Audit(UUID.fromString(row.eventId()), row.occurredAt()
				                                                                                                          .toInstant(), ETenantRecoveryAuditActor.valueOf(row.actor()))));
	}

	/**
	 * {@inheritDoc}
	 */
	@Override
	public ETenantRecoveryActivation activate(String tenant, UUID eventId)
	{
		requireTenant(tenant);
		return ETenantRecoveryActivation.valueOf(mapper.activate(tenant, eventId.toString()));
	}

	/**
	 * 전달된 테넌트가 현재 실행 문맥과 같은지 확인한다.
	 *
	 * @param tenant 검증할 테넌트 식별자
	 * @throws IllegalArgumentException 현재 문맥의 테넌트와 다른 경우
	 * @throws IllegalStateException    현재 테넌트 문맥이 없는 경우
	 */
	private static void requireTenant(String tenant)
	{
		if(!TenantContext.requireTenantId().equals(tenant))
		{
			throw new IllegalArgumentException("tenant mismatch");
		}
	}
}
