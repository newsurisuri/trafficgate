/*
 * @(#)GateInventoryRepository.java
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
import org.springframework.transaction.annotation.Transactional;
import per.surisuri.trafficgate.common.tenant.TenantContext;
import per.surisuri.trafficgate.domain.queue.GateInventoryObservation;
import per.surisuri.trafficgate.domain.queue.GateInventoryPort;

import java.util.List;

/**
 * 현재 테넌트의 예상 Gate 목록과 보고를 비교한다.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-08
 */
@Repository
public class GateInventoryRepository
		implements GateInventoryPort
{
	/**
	 * 해당 저장소의 DB SQL 매퍼.
	 */
	private final GateInventoryMapper mapper;

	/**
	 * Gate 목록 비교에 사용할 매퍼를 지정한다.
	 *
	 * @param mapper Gate 목록 비교 매퍼
	 */
	public GateInventoryRepository(GateInventoryMapper mapper)
	{
		this.mapper = mapper;
	}

	/**
	 * {@inheritDoc}
	 */
	@Override
	@Transactional(readOnly = true, timeout = 3)
	public List<GateInventoryObservation> compare(String tenant, List<String> slots)
	{
		if(!TenantContext.requireTenantId().equals(tenant))
		{
			throw new IllegalArgumentException("tenant mismatch");
		}
		return mapper.compare(tenant, slots).stream().map(row -> new GateInventoryObservation(row.slot(), row.totalReports(), row.recentReports(), row.recentPreserveDisabled(), row.recentWorkerConfigured(),
		                                                                                      row.lastSeenAt() == null
		                                                                                      ? null
		                                                                                      : row.lastSeenAt().toInstant(), row.unexpectedRecentReports(), row.recentWaitingLeasesDisabled(), row.recentWaitingLeasesUnknown())).toList();
	}
}
