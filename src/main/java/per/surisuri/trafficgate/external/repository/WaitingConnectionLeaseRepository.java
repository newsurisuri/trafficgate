/*
 * @(#)WaitingConnectionLeaseRepository.java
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
import per.surisuri.trafficgate.domain.queue.WaitingConnectionLease;
import per.surisuri.trafficgate.domain.queue.WaitingConnectionLeasePort;

import java.util.List;
import java.util.UUID;

/**
 * 현재 테넌트와 트랜잭션에 한정된 대기 연결 리스 저장소.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-08
 */
@Repository
public class WaitingConnectionLeaseRepository implements WaitingConnectionLeasePort
{
	/**
	 * 해당 저장소의 DB SQL 매퍼.
	 */
	private final WaitingConnectionLeaseMapper mapper;

	/**
	 * 대기 연결 리스를 처리할 SQL 매퍼를 연결한다.
	 *
	 * @param mapper 테넌트별 대기 연결 리스 SQL 매퍼
	 */
	public WaitingConnectionLeaseRepository(WaitingConnectionLeaseMapper mapper)
	{
		this.mapper = mapper;
	}

	/**
	 * {@inheritDoc}
	 */
	@Override
	public void open(String tenant, String target, WaitingConnectionLease connection, int seconds)
	{
		validate(tenant);
		if(mapper.open(tenant, target, connection.entryId().toString(), connection.epoch(), connection.connectionId()
				.toString(), seconds) != 1)
		{
			throw new IllegalStateException("waiting connection cannot be opened");
		}
	}

	/**
	 * {@inheritDoc}
	 */
	@Override
	public List<UUID> renew(String tenant, String target, long epoch, List<WaitingConnectionLease> connections,
							int seconds)
	{
		validate(tenant);
		var parameters = connections.stream().map(connection -> new WaitingConnectionLeaseParameter(connection.entryId()
				                                                                                            .toString(), connection.connectionId()
				                                                                                            .toString()))
				.toList();
		return mapper.renew(tenant, target, epoch, parameters, seconds).stream().map(UUID::fromString).toList();
	}

	/**
	 * {@inheritDoc}
	 */
	@Override
	public boolean close(String tenant, String target, WaitingConnectionLease connection)
	{
		validate(tenant);
		return mapper.close(tenant, target, connection.entryId()
				.toString(), connection.epoch(), connection.connectionId().toString()) == 1;
	}

	/**
	 * {@inheritDoc}
	 */
	@Override
	public int pruneInactive(String tenant, String target, long epoch, int limit)
	{
		validate(tenant);
		return mapper.pruneInactive(tenant, target, epoch, limit);
	}

	/**
	 * {@inheritDoc}
	 */
	@Override
	public int compactWaiting(String tenant, String target, long epoch, int limit)
	{
		validate(tenant);
		return mapper.compactWaiting(tenant, target, epoch, limit);
	}

	/**
	 * {@inheritDoc}
	 */
	@Override
	public int pruneInactiveCheckpoints(String tenant, String target, long epoch, int limit)
	{
		validate(tenant);
		return mapper.pruneInactiveCheckpoints(tenant, target, epoch, limit);
	}

	/**
	 * 활성 트랜잭션과 현재 테넌트의 일치 여부를 확인한다.
	 *
	 * @param tenant 요청한 테넌트 식별자
	 * @throws IllegalStateException    트랜잭션 또는 테넌트 문맥이 없는 경우
	 * @throws IllegalArgumentException 요청한 테넌트와 현재 문맥이 일치하지 않는 경우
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
