/*
 * @(#)GateInventoryConfigRepository.java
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
import per.surisuri.trafficgate.domain.queue.EGateInventoryAuditActor;
import per.surisuri.trafficgate.domain.queue.GateInventoryConfigAudit;
import per.surisuri.trafficgate.domain.queue.GateInventoryConfigPort;
import per.surisuri.trafficgate.domain.queue.GateInventoryConfiguration;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

/**
 * 현재 테넌트의 예상 Gate 설정과 변경 이력을 저장한다.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-08
 */
@Repository
public class GateInventoryConfigRepository implements GateInventoryConfigPort
{
	/**
	 * 해당 저장소의 DB SQL 매퍼.
	 */
	private final GateInventoryConfigMapper mapper;
	/**
	 * JSON 직렬화 및 역직렬화기.
	 */
	private final ObjectMapper json;

	/**
	 * Gate 설정의 저장 및 직렬화 구성 요소를 지정한다.
	 *
	 * @param mapper 설정과 감사 이력 매퍼
	 * @param json   예상 Gate 목록 직렬화 도구
	 */
	public GateInventoryConfigRepository(GateInventoryConfigMapper mapper, ObjectMapper json)
	{
		this.mapper = mapper;
		this.json = json;
	}

	/**
	 * {@inheritDoc}
	 */
	@Override
	@Transactional(readOnly = true, timeout = 3)
	public Optional<GateInventoryConfiguration> find(String tenant)
	{
		requireTenant(tenant);
		return Optional.ofNullable(mapper.find(tenant)).map(
				row -> new GateInventoryConfiguration(row.version(), parse(row.slots()), row.updatedAt().toInstant()));
	}

	/**
	 * {@inheritDoc}
	 */
	@Override
	@Transactional(timeout = 3)
	public boolean save(String tenant, long expectedVersion, List<String> slots, UUID eventId)
	{
		requireTenant(tenant);
		try
		{
			return mapper.save(tenant, expectedVersion, json.writeValueAsString(slots), eventId.toString()) == 1;
		}
		catch(tools.jackson.core.JacksonException exception)
		{
			throw new IllegalStateException("cannot serialize inventory slots", exception);
		}
	}

	/**
	 * {@inheritDoc}
	 */
	@Override
	@Transactional(readOnly = true, timeout = 3)
	public List<GateInventoryConfigAudit> audit(String tenant, Long beforeVersion)
	{
		requireTenant(tenant);
		return mapper.audit(tenant, beforeVersion).stream().map(
				row -> new GateInventoryConfigAudit(UUID.fromString(row.eventId()), row.version(), parse(row.slots()),
													EGateInventoryAuditActor.valueOf(row.actor()),
													row.occurredAt().toInstant())).toList();
	}

	/**
	 * 전달된 테넌트가 현재 실행 문맥과 같은지 확인한다.
	 *
	 * @param tenant 검증할 테넌트 식별자
	 * @throws IllegalArgumentException 현재 문맥의 테넌트와 다른 경우
	 * @throws IllegalStateException    현재 테넌트 문맥이 없는 경우
	 */
	private static void requireTenant(String tenant)
	{
		if(!TenantContext.requireTenantId().equals(tenant))
		{
			throw new IllegalArgumentException("tenant mismatch");
		}
	}

	/**
	 * 저장된 예상 Gate 목록의 형식과 순서를 확인한다.
	 *
	 * @param value JSON으로 저장된 Gate 식별자 목록
	 * @return 검증된 불변 식별자 목록
	 * @throws IllegalStateException JSON 또는 목록이 유효하지 않은 경우
	 */
	private List<String> parse(String value)
	{
		try
		{
			JsonNode root = json.readTree(value);
			if(root == null || !root.isArray() || root.size() > 50)
			{
				throw new IllegalStateException("invalid inventory slots");
			}
			List<String> slots = new ArrayList<>();
			for(JsonNode item : root)
			{
				if(!item.isTextual() || !item.asText().matches("[A-Za-z0-9._~-]{1,64}"))
				{
					throw new IllegalStateException("invalid inventory slot");
				}
				slots.add(item.asText());
			}
			if(slots.stream().distinct().count() != slots.size() || !slots.stream().sorted().toList().equals(slots))
			{
				throw new IllegalStateException("invalid inventory ordering");
			}
			return List.copyOf(slots);
		}
		catch(tools.jackson.core.JacksonException exception)
		{
			throw new IllegalStateException("invalid inventory slots", exception);
		}
	}
}
