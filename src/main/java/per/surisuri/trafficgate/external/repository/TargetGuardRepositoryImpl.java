/*
 * @(#)TargetGuardRepositoryImpl.java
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

import jakarta.persistence.EntityManager;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.support.TransactionSynchronizationManager;
import per.surisuri.trafficgate.common.tenant.TenantContext;
import per.surisuri.trafficgate.domain.queue.TargetGuard;
import per.surisuri.trafficgate.domain.queue.TargetGuardRepository;
import per.surisuri.trafficgate.external.entity.TargetGuardEntity;

import java.util.Optional;

/**
 * JPA 생성과 MyBatis 조회를 결합한 대상 상태 어댑터.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-03
 */
@Repository
public class TargetGuardRepositoryImpl implements TargetGuardRepository
{
	/**
	 * JPA 영속성 컨텍스트 관리자.
	 */
	private final EntityManager entityManager;
	/**
	 * 해당 저장소의 DB SQL 매퍼.
	 */
	private final TargetGuardMapper mapper;

	/**
	 * @param entityManager JPA 엔티티 관리자
	 * @param mapper        MyBatis 조회기
	 */
	public TargetGuardRepositoryImpl(EntityManager entityManager, TargetGuardMapper mapper)
	{
		this.entityManager = entityManager;
		this.mapper = mapper;
	}

	/**
	 * {@inheritDoc}
	 */
	@Override
	public void create(TargetGuard guard)
	{
		requireTransaction();
		if(!TenantContext.requireTenantId().equals(guard.tenantId()))
		{
			throw new IllegalArgumentException("tenant does not match context");
		}
		entityManager.persist(new TargetGuardEntity(guard));
		entityManager.flush();
	}

	/**
	 * {@inheritDoc}
	 */
	@Override
	public Optional<TargetGuard> findForUpdate(String targetId)
	{
		requireTransaction();
		if(targetId == null || targetId.isBlank())
		{
			throw new IllegalArgumentException("targetId must not be blank");
		}
		return Optional.ofNullable(mapper.findForUpdate(TenantContext.requireTenantId(), targetId)).map(
				TargetGuardAssembler::toDomain);
	}

	/**
	 * 대상 잠금 작업에 필요한 트랜잭션이 활성 상태인지 확인한다.
	 */
	private static void requireTransaction()
	{
		if(!TransactionSynchronizationManager.isActualTransactionActive())
		{
			throw new IllegalStateException("an active transaction is required");
		}
	}
}
