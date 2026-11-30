/*
 * @(#)GateRouteRepository.java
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
import per.surisuri.trafficgate.domain.queue.GateRoute;
import per.surisuri.trafficgate.domain.queue.GateRoutePort;

/**
 * 검증된 tenant에 한정하여 경로를 조회한다.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-03
 */
@Repository
public class GateRouteRepository
		implements GateRoutePort
{
	/**
	 * 해당 저장소의 DB SQL 매퍼.
	 */
	private final GateRouteMapper mapper;

	/**
	 * 공개 경로 조회 저장소를 만든다.
	 *
	 * @param mapper 공개 경로 SQL 매퍼
	 */
	public GateRouteRepository(GateRouteMapper mapper)
	{
		this.mapper = mapper;
	}

	/**
	 * {@inheritDoc}
	 */
	@Override
	public boolean isActive(GateRoute route)
	{
		validate(route);
		return mapper.active(route.tenantId(), route.targetId(), route.routeId().toString());
	}

	/**
	 * {@inheritDoc}
	 */
	@Override
	public String landingUrl(GateRoute route)
	{
		validate(route);
		return mapper.landingUrl(route.tenantId(), route.targetId(), route.routeId().toString());
	}

	/**
	 * 요청한 경로의 테넌트가 현재 문맥과 일치하는지 검사한다.
	 *
	 * @param route 검사할 공개 경로
	 */
	private static void validate(GateRoute route)
	{
		if(!TransactionSynchronizationManager.isActualTransactionActive())
		{
			throw new IllegalStateException("transaction required");
		}
		if(!TenantContext.requireTenantId().equals(route.tenantId()))
		{
			throw new IllegalStateException("tenant mismatch");
		}
	}
}
