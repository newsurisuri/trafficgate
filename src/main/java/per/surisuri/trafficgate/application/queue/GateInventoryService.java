/*
 * @(#)GateInventoryService.java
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

import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Isolation;
import org.springframework.transaction.annotation.Transactional;
import per.surisuri.trafficgate.common.tenant.TenantContext;
import per.surisuri.trafficgate.domain.queue.EGateInventoryConfigSource;
import per.surisuri.trafficgate.domain.queue.GateInventoryObservation;
import per.surisuri.trafficgate.domain.queue.GateInventoryPort;

import java.time.Instant;
import java.util.List;

/**
 * 테넌트 기준 목록과 자체 보고를 비교한다.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-08
 */
@Service
public class GateInventoryService
{
	/**
	 * Gate 보고 비교 저장소 계약.
	 */
	private final GateInventoryPort inventory;
	/**
	 * Gate 예상 구성 관리 서비스.
	 */
	private final GateInventoryConfigService configs;

	/**
	 * Gate 보고와 예상 구성을 비교할 서비스를 구성한다.
	 *
	 * @param inventory Gate 보고 집계 저장소
	 * @param configs   예상 구성 서비스
	 */
	public GateInventoryService(GateInventoryPort inventory, GateInventoryConfigService configs)
	{
		this.inventory = inventory;
		this.configs = configs;
	}

	/**
	 * 한 예상 슬롯의 보고 현황이다.
	 *
	 * @param slot                        예상 슬롯 식별자
	 * @param totalReports                보관 중인 전체 보고 수
	 * @param recentReports               최근 보고 수
	 * @param recentPreserveDisabled      최근 보고 중 보존 설정이 꺼진 수
	 * @param recentWorkerConfigured      최근 보고 중 작업자가 설정된 수
	 * @param lastSeenAt                  가장 최근 보고 시각; 보고가 없으면 {@code null}
	 * @param recentWaitingLeasesDisabled 최근 보고 중 대기 연결 추적이 꺼진 수
	 * @param recentWaitingLeasesUnknown  최근 보고 중 대기 연결 추적 설정을 알 수 없는 수
	 * @author changyeob lee(surisuri)
	 * @version 1.0 2026-11-08
	 */
	public record Slot(String slot,
	                   long totalReports,
	                   long recentReports,
	                   long recentPreserveDisabled,
					   long recentWorkerConfigured,
	                   Instant lastSeenAt,
	                   long recentWaitingLeasesDisabled,
					   long recentWaitingLeasesUnknown)
	{
	}

	/**
	 * 예상 목록과 자체 보고의 비교 결과다.
	 *
	 * @param configured              예상 슬롯 설정 여부
	 * @param slots                   슬롯별 보고 현황
	 * @param unexpectedRecentReports 예상 슬롯에 없는 최근 보고 수; 설정이 없으면 {@code null}
	 * @param source                  예상 목록 출처
	 * @param configVersion           공유 구성 버전
	 * @author changyeob lee(surisuri)
	 * @version 1.0 2026-11-08
	 */
	public record View(boolean configured,
	                   List<Slot> slots,
	                   Long unexpectedRecentReports,
					   EGateInventoryConfigSource source,
	                   long configVersion)
	{
	}

	/**
	 * 현재 테넌트의 예상 목록과 자체 보고를 같은 DB 스냅샷에서 비교한다.
	 *
	 * @return 슬롯별 현황과 예상하지 못한 보고 수
	 * @throws IllegalStateException 집계 결과가 불완전하거나 일관되지 않은 경우
	 */
	@Transactional(readOnly = true, isolation = Isolation.REPEATABLE_READ, timeout = 5)
	public View compare()
	{
		String tenant = TenantContext.requireTenantId();
		var config = configs.current();
		List<String> expected = config.slots();
		if(expected.isEmpty())
		{
			return new View(false, List.of(), null, config.source(), config.version());
		}
		List<GateInventoryObservation> observations = inventory.compare(tenant, expected);
		if(!observations.stream().map(GateInventoryObservation::slot).toList().equals(expected))
		{
			throw new IllegalStateException("incomplete gate inventory");
		}
		long unexpected = observations.get(0).unexpectedRecentReports();
		if(observations.stream().anyMatch(row -> row.unexpectedRecentReports() != unexpected))
		{
			throw new IllegalStateException("inconsistent gate inventory");
		}
		List<Slot> slots = observations.stream().map(row -> new Slot(row.slot(), row.totalReports(), row.recentReports(), row.recentPreserveDisabled(), row.recentWorkerConfigured(), row.lastSeenAt(), row.recentWaitingLeasesDisabled(), row.recentWaitingLeasesUnknown())).toList();
		return new View(true, slots, unexpected, config.source(), config.version());
	}
}
