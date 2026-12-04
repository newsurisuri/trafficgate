/*
 * @(#)WaitingLivenessEvidenceRepository.java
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
import per.surisuri.trafficgate.domain.queue.WaitingLivenessEvidence;
import per.surisuri.trafficgate.domain.queue.WaitingLivenessEvidencePort;

import java.sql.Timestamp;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

/**
 * 트랜잭션과 현재 테넌트에 한정한 대기 연결 근거 조회.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-08
 */
@Repository
public class WaitingLivenessEvidenceRepository implements WaitingLivenessEvidencePort
{
	/**
	 * 해당 저장소의 DB SQL 매퍼.
	 */
	private final WaitingLivenessEvidenceMapper mapper;

	/**
	 * 대기 연결 관찰 근거 저장소를 만든다.
	 *
	 * @param mapper 대기 연결 근거 SQL 매퍼
	 */
	public WaitingLivenessEvidenceRepository(WaitingLivenessEvidenceMapper mapper)
	{
		this.mapper = mapper;
	}

	/**
	 * {@inheritDoc}
	 */
	@Override
	public List<WaitingLivenessEvidence> inspect(String tenant, String target, long epoch, List<UUID> entries)
	{
		if(!TransactionSynchronizationManager.isActualTransactionActive() || !TenantContext.requireTenantId().equals(
				tenant))
		{
			throw new IllegalStateException("waiting evidence transaction unavailable");
		}
		if(entries == null || entries.isEmpty() || entries.size() > 200)
		{
			throw new IllegalArgumentException("invalid entries");
		}
		return mapper.inspect(tenant, target, epoch, entries.stream().map(UUID::toString).toList()).stream().map(
						row -> new WaitingLivenessEvidence(UUID.fromString(row.entryId()), epoch, instant(row.observedAt()),
														   instant(row.initialAnchorAt()), row.liveConnections(),
														   instant(row.latestLiveUntil()), instant(row.lastEndedAt())))
				.toList();
	}

	/**
	 * DB 시각을 Instant로 변환한다.
	 *
	 * @param value 변환할 DB 시각
	 * @return 변환된 시각, 입력이 null이면 null
	 */
	private static Instant instant(Timestamp value)
	{
		return value == null ? null : value.toInstant();
	}
}
