/*
 * @(#)GateInventoryConfigService.java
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

import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import per.surisuri.trafficgate.common.tenant.TenantContext;
import per.surisuri.trafficgate.domain.queue.EGateInventoryConfigSource;
import per.surisuri.trafficgate.domain.queue.GateInventoryConfigAudit;
import per.surisuri.trafficgate.domain.queue.GateInventoryConfigPort;

import java.time.Instant;
import java.util.Arrays;
import java.util.List;
import java.util.UUID;

/**
 * 테넌트별 공통 기준을 우선하고 아직 설정하지 않았을 때만 환경 설정을 사용한다.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-08
 */
@Service
public class GateInventoryConfigService
{
	/**
	 * 정확한 JSON 정수로 표현할 수 있는 설정 버전의 최댓값.
	 */
	private static final long MAX_VERSION = 9_007_199_254_740_991L;
	/**
	 * Gate 예상 구성 저장소 계약.
	 */
	private final GateInventoryConfigPort configs;
	/**
	 * DB 설정이 없을 때 사용할 환경 기반 예상 슬롯.
	 */
	private final List<String> environmentSlots;

	/**
	 * 공유 구성이 없을 때 사용할 환경 기준을 준비한다.
	 *
	 * @param configs 공유 구성과 감사 저장소
	 * @param setting 쉼표로 구분한 예상 Gate 슬롯
	 * @throws IllegalArgumentException 환경 기준이 유효하지 않은 경우
	 */
	public GateInventoryConfigService(GateInventoryConfigPort configs, @Value("${trafficgate.instance-report.expected-slots:}") String setting)
	{
		this.configs = configs;
		if(setting.isBlank())
		{
			environmentSlots = List.of();
			return;
		}
		try
		{
			environmentSlots = normalize(Arrays.stream(setting.split(",", -1)).map(String::trim).toList());
		}
		catch(AdminRequestException exception)
		{
			throw new IllegalArgumentException("invalid expected gate slots");
		}
	}

	/**
	 * 현재 적용할 예상 Gate 구성이다.
	 *
	 * @param source    설정 출처
	 * @param version   공유 설정 버전; 공유 설정이 없으면 0
	 * @param slots     정렬된 예상 슬롯
	 * @param updatedAt 공유 설정 수정 시각; 환경 기준이면 {@code null}
	 * @author changyeob lee(surisuri)
	 * @version 1.0 2026-11-08
	 */
	public record View(EGateInventoryConfigSource source,
	                   long version,
	                   List<String> slots,
	                   Instant updatedAt)
	{
	}

	/**
	 * 예상 Gate 구성 변경 이력의 한 페이지다.
	 *
	 * @param events            내림차순으로 조회한 변경 이벤트
	 * @param truncated         다음 페이지 존재 여부
	 * @param nextBeforeVersion 다음 조회의 상한; 마지막 페이지면 {@code null}
	 * @author changyeob lee(surisuri)
	 * @version 1.0 2026-11-08
	 */
	public record AuditPage(List<GateInventoryConfigAudit> events,
	                        boolean truncated,
	                        Long nextBeforeVersion)
	{
	}

	/**
	 * @return 현재 테넌트의 공유 기준 또는 환경 기준
	 */
	@Transactional(readOnly = true, timeout = 3)
	public View current()
	{
		var stored = configs.find(TenantContext.requireTenantId());
		if(stored.isPresent())
		{
			var value = stored.orElseThrow();
			return new View(EGateInventoryConfigSource.DATABASE, value.version(), value.slots(), value.updatedAt());
		}
		return new View(environmentSlots.isEmpty() ? EGateInventoryConfigSource.NONE
		                                           : EGateInventoryConfigSource.ENVIRONMENT, 0, environmentSlots, null);
	}

	/**
	 * 현재 테넌트의 구성을 예상 버전과 비교해 저장하고 감사 이력을 남긴다.
	 *
	 * @param expectedVersion 저장할 때 기대하는 현재 버전
	 * @param slots           중복 없는 예상 슬롯 목록
	 * @return 저장된 구성
	 * @throws AdminRequestException 입력이 잘못됐거나 버전이 충돌한 경우
	 */
	@Transactional(timeout = 5)
	public View save(Long expectedVersion, List<String> slots)
	{
		if(expectedVersion == null || expectedVersion < 0 || expectedVersion > MAX_VERSION)
		{
			throw new AdminRequestException(AdminRequestException.EReason.INVALID);
		}
		List<String> normalized = normalize(slots);
		String tenant = TenantContext.requireTenantId();
		if(!configs.save(tenant, expectedVersion, normalized, UUID.randomUUID()))
		{
			throw new AdminRequestException(AdminRequestException.EReason.CONFLICT);
		}
		var result = configs.find(tenant).orElseThrow();
		return new View(EGateInventoryConfigSource.DATABASE, result.version(), result.slots(), result.updatedAt());
	}

	/**
	 * 현재 테넌트의 구성 변경 이력을 최대 20건 조회한다.
	 *
	 * @param beforeVersion 이 버전보다 이전 이력만 조회하며 {@code null}이면 최신부터 조회
	 * @return 이력 페이지와 다음 조회 기준
	 * @throws AdminRequestException 조회 기준 버전이 유효하지 않은 경우
	 */
	@Transactional(readOnly = true, timeout = 3)
	public AuditPage audit(Long beforeVersion)
	{
		if(beforeVersion != null && (beforeVersion < 1 || beforeVersion > MAX_VERSION))
		{
			throw new AdminRequestException(AdminRequestException.EReason.INVALID);
		}
		var rows = configs.audit(TenantContext.requireTenantId(), beforeVersion);
		var events = List.copyOf(rows.subList(0, Math.min(rows.size(), 20)));
		boolean hasMore = rows.size() > 20;
		return new AuditPage(events, hasMore, hasMore ? events.get(events.size() - 1).version() : null);
	}

	/**
	 * 슬롯의 형식·중복·개수를 검사하고 정렬한다.
	 *
	 * @param slots 검사할 슬롯 목록
	 * @return 정렬된 슬롯 목록
	 * @throws AdminRequestException 슬롯이 유효하지 않은 경우
	 */
	private static List<String> normalize(List<String> slots)
	{
		if(slots == null || slots.size() > 50 || slots.stream().anyMatch(slot -> slot == null
				|| !slot.matches("[A-Za-z0-9._~-]{1,64}")) || slots.stream().distinct().count() != slots.size())
		{
			throw new AdminRequestException(AdminRequestException.EReason.INVALID);
		}
		return slots.stream().sorted().toList();
	}
}
