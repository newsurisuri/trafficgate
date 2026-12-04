/*
 * @(#)PresenceLeaseRepository.java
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
import per.surisuri.trafficgate.domain.queue.PresenceLeasePort;

import java.util.UUID;

/**
 * 연결 리스를 테넌트와 트랜잭션 범위에 한정해 저장한다.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-04
 */
@Repository
public class PresenceLeaseRepository implements PresenceLeasePort
{
	/**
	 * 해당 저장소의 DB SQL 매퍼.
	 */
	private final PresenceLeaseMapper mapper;

	/**
	 * 입장 연결 리스 저장소를 만든다.
	 *
	 * @param mapper 입장 연결 리스 SQL 매퍼
	 */
	public PresenceLeaseRepository(PresenceLeaseMapper mapper)
	{
		this.mapper = mapper;
	}

	/**
	 * {@inheritDoc}
	 */
	@Override
	public void open(String tenant, String target, UUID admissionId, long epoch, UUID connectionId, int leaseSeconds)
	{
		validate(tenant);
		if(mapper.open(tenant, target, admissionId.toString(), epoch, connectionId.toString(), leaseSeconds) != 1)
		{
			throw new IllegalStateException("presence connection cannot be opened");
		}
	}

	/**
	 * {@inheritDoc}
	 */
	@Override
	public boolean renew(String tenant, String target, UUID admissionId, long epoch, UUID connectionId,
						 int leaseSeconds)
	{
		validate(tenant);
		return mapper.renew(tenant, target, admissionId.toString(), epoch, connectionId.toString(), leaseSeconds) == 1;
	}

	/**
	 * {@inheritDoc}
	 */
	@Override
	public boolean close(String tenant, String target, UUID admissionId, long epoch, UUID connectionId)
	{
		validate(tenant);
		boolean removed = mapper.close(tenant, target, admissionId.toString(), epoch, connectionId.toString()) == 1;
		if(removed)
		{
			mapper.touch(tenant, target, admissionId.toString(), epoch);
		}
		return removed;
	}

	/**
	 * 요청한 테넌트가 현재 문맥과 일치하는지 검사한다.
	 *
	 * @param tenant 검사할 테넌트 식별자
	 */
	private static void validate(String tenant)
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
}
