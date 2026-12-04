/*
 * @(#)ClockSafetyRepository.java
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
import per.surisuri.trafficgate.domain.queue.ClockIncident;
import per.surisuri.trafficgate.domain.queue.ClockSafetyPort;
import per.surisuri.trafficgate.domain.queue.ETargetGuardState;

import java.sql.Timestamp;
import java.time.Instant;
import java.util.Optional;
import java.util.UUID;

/**
 * 테넌트와 트랜잭션 경계를 확인한다.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-05
 */
@Repository
public class ClockSafetyRepository implements ClockSafetyPort
{
	/**
	 * 해당 저장소의 DB SQL 매퍼.
	 */
	private final ClockSafetyMapper mapper;

	/**
	 * 시각 차단과 복구를 처리할 SQL 매퍼를 연결한다.
	 *
	 * @param mapper 시각 안전 SQL 매퍼
	 */
	public ClockSafetyRepository(ClockSafetyMapper mapper)
	{
		this.mapper = mapper;
	}

	/**
	 * 활성 트랜잭션과 테넌트 일치 여부를 확인한다.
	 *
	 * @param tenant 요청한 테넌트 식별자
	 * @throws IllegalStateException 활성 트랜잭션이나 테넌트 문맥이 없거나 테넌트가 일치하지 않는 경우
	 */
	private static void validate(String tenant)
	{
		if(!TransactionSynchronizationManager.isActualTransactionActive() || !TenantContext.requireTenantId().equals(
				tenant))
		{
			throw new IllegalStateException("clock transaction unavailable");
		}
	}

	/**
	 * {@inheritDoc}
	 */
	@Override
	public Optional<ClockIncident> lock(String tenant, String target)
	{
		validate(tenant);
		return Optional.ofNullable(mapper.lock(tenant, target)).map(
				row -> new ClockIncident(UUID.fromString(row.id()), ETargetGuardState.valueOf(row.previousState()),
										 row.epoch(), row.checkedAt().toInstant(), row.blockedAt().toInstant()));
	}

	/**
	 * {@inheritDoc}
	 */
	@Override
	public Instant databaseTime()
	{
		validate(TenantContext.requireTenantId());
		return mapper.databaseTime().toInstant();
	}

	/**
	 * {@inheritDoc}
	 */
	@Override
	public void shiftEntries(String tenant, String target, long epoch, Instant checked, long millis)
	{
		validate(tenant);
		mapper.shiftEntries(tenant, target, epoch, Timestamp.from(checked), millis);
	}

	/**
	 * {@inheritDoc}
	 */
	@Override
	public void shiftConnections(String tenant, String target, long epoch, Instant checked, long millis)
	{
		validate(tenant);
		mapper.shiftConnections(tenant, target, epoch, Timestamp.from(checked), millis);
	}

	/**
	 * {@inheritDoc}
	 */
	@Override
	public void shiftWaitingConnections(String tenant, String target, long epoch, long millis)
	{
		validate(tenant);
		mapper.shiftWaitingConnections(tenant, target, epoch, millis);
	}

	/**
	 * {@inheritDoc}
	 */
	@Override
	public void shiftWaitingCheckpoints(String tenant, String target, long epoch, long millis)
	{
		validate(tenant);
		mapper.shiftWaitingCheckpoints(tenant, target, epoch, millis);
	}

	/**
	 * {@inheritDoc}
	 */
	@Override
	public void shiftWaitingAnchors(String tenant, String target, long epoch, long millis)
	{
		validate(tenant);
		mapper.shiftWaitingAnchors(tenant, target, epoch, millis);
	}

	/**
	 * {@inheritDoc}
	 */
	@Override
	public void resume(String tenant, String target, ClockIncident incident, Instant resumed, long millis)
	{
		validate(tenant);
		if(mapper.audit(UUID.randomUUID().toString(), tenant, target, incident.id().toString(),
						Timestamp.from(incident.checkedAt()), Timestamp.from(incident.blockedAt()),
						Timestamp.from(resumed), incident.previousState().name(), millis) != 1 || mapper.resume(tenant,
																												target,
																												incident.id()
																														.toString(),
																												Timestamp.from(
																														resumed))
				!= 1)
		{
			throw new IllegalStateException("clock recovery unavailable");
		}
	}
}
