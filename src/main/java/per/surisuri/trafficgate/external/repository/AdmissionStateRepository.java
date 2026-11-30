/*
 * @(#)AdmissionStateRepository.java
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
import org.springframework.transaction.support.TransactionSynchronizationManager;
import per.surisuri.trafficgate.common.tenant.TenantContext;
import per.surisuri.trafficgate.domain.queue.AdmissionRecord;
import per.surisuri.trafficgate.domain.queue.AdmissionStatePort;
import per.surisuri.trafficgate.domain.queue.EAdmissionEligibility;

import java.util.Optional;

/**
 * tenant와 트랜잭션을 검증하는 입장 저장소.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-03
 */
@Repository
public class AdmissionStateRepository
		implements AdmissionStatePort
{
	/**
	 * 해당 저장소의 DB SQL 매퍼.
	 */
	private final AdmissionMapper mapper;

	/**
	 * 입장 상태를 처리할 MyBatis 매퍼를 연결한다.
	 *
	 * @param mapper 테넌트별 입장 상태 SQL 매퍼
	 */
	public AdmissionStateRepository(AdmissionMapper mapper)
	{
		this.mapper = mapper;
	}

	/**
	 * 활성 트랜잭션과 현재 테넌트의 일치 여부를 확인한다.
	 *
	 * @param tenant 요청한 테넌트 식별자
	 * @throws IllegalStateException    트랜잭션 또는 테넌트 문맥이 없는 경우
	 * @throws IllegalArgumentException 요청한 테넌트와 현재 문맥이 일치하지 않는 경우
	 */
	private void validate(String tenant)
	{
		if(!TransactionSynchronizationManager.isActualTransactionActive())
		{
			throw new IllegalStateException("transaction required");
		}
		if(!TenantContext.requireTenantId().equals(tenant))
		{
			throw new IllegalArgumentException("tenant mismatch");
		}
	}

	/**
	 * {@inheritDoc}
	 */
	@Override
	public Optional<AdmissionRecord> find(String tenant, String target, String id, long epoch, boolean lock)
	{
		validate(tenant);
		return Optional.ofNullable(lock ? mapper.findForUpdate(tenant, target, id, epoch)
		                                : mapper.find(tenant, target, id, epoch)).map(AdmissionAssembler::toDomain);
	}

	/**
	 * {@inheritDoc}
	 */
	@Override
	public Optional<AdmissionRecord> findByCode(String tenant, String target, String codeHash, long epoch)
	{
		validate(tenant);
		return Optional.ofNullable(mapper.findByCode(tenant, target, codeHash, epoch)).map(AdmissionAssembler::toDomain);
	}

	/**
	 * {@inheritDoc}
	 */
	@Override
	public Optional<String> serviceSecretHash(String tenant, String target, String serviceId, String keyId)
	{
		validate(tenant);
		return Optional.ofNullable(mapper.serviceSecretHash(tenant, target, serviceId, keyId));
	}

	/**
	 * {@inheritDoc}
	 */
	@Override
	public boolean claim(String tenant, String target, String id, String visitor, long epoch, String codeHash, String ciphertext, String claimKeyHash, int exchangeSeconds)
	{
		validate(tenant);
		return mapper.claim(tenant, target, id, visitor, epoch, codeHash, ciphertext, claimKeyHash, exchangeSeconds)
				== 1;
	}

	/**
	 * {@inheritDoc}
	 */
	@Override
	public boolean exchange(String tenant, String target, String id, long epoch, String serviceId, String exchangeKeyHash)
	{
		validate(tenant);
		return mapper.exchange(tenant, target, id, epoch, serviceId, exchangeKeyHash) == 1;
	}

	/**
	 * {@inheritDoc}
	 *
	 * @throws IllegalArgumentException 자격 종류가 null인 경우
	 */
	@Override
	public boolean eligible(String tenant, String target, String id, long epoch, EAdmissionEligibility eligibility)
	{
		validate(tenant);
		if(eligibility == null)
		{
			throw new IllegalArgumentException("eligibility is required");
		}
		return mapper.eligible(tenant, target, id, epoch, eligibility.name());
	}

	/**
	 * {@inheritDoc}
	 */
	@Override
	public boolean release(String tenant, String target, String id, long epoch)
	{
		validate(tenant);
		return mapper.release(tenant, target, id, epoch) == 1;
	}

	/**
	 * {@inheritDoc}
	 */
	@Override
	public int expireDue(String tenant, String target, long epoch)
	{
		validate(tenant);
		int expired = mapper.expireDue(tenant, target, epoch);
		mapper.cleanupPresence(tenant, target);
		return expired;
	}
}
