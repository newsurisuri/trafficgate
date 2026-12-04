/*
 * @(#)TenantBoundRepositoriesTest.java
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

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import per.surisuri.trafficgate.common.tenant.TenantContext;
import per.surisuri.trafficgate.domain.queue.GateInstanceReport;
import tools.jackson.databind.ObjectMapper;

import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verifyNoInteractions;

/**
 * Gate 관리 저장소가 다른 테넌트의 요청을 매퍼에 전달하지 않는지 확인한다.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-10
 */
class TenantBoundRepositoriesTest
{
	/**
	 * 시험 후 테넌트 문맥을 정리한다.
	 */
	@AfterEach
	void clearTenant()
	{
		TenantContext.clear();
	}

	/**
	 * 다른 테넌트와 누락된 문맥은 모든 관리 저장소에서 실패해야 한다.
	 */
	@Test
	void rejectsForeignOrMissingTenantBeforeExecutingAnyMapper()
	{
		var instanceMapper = mock(GateInstanceMapper.class);
		var inventoryMapper = mock(GateInventoryMapper.class);
		var configMapper = mock(GateInventoryConfigMapper.class);
		var policyMapper = mock(TenantRecoveryPolicyMapper.class);
		var instances = new GateInstanceRepository(instanceMapper);
		var inventory = new GateInventoryRepository(inventoryMapper);
		var config = new GateInventoryConfigRepository(configMapper, new ObjectMapper());
		var policy = new TenantRecoveryPolicyRepository(policyMapper);
		var report = mock(GateInstanceReport.class);
		TenantContext.set("tenant-a");
		assertThatThrownBy(() -> instances.publish("tenant-b", report)).isInstanceOf(IllegalArgumentException.class);
		assertThatThrownBy(() -> instances.cleanup("tenant-b")).isInstanceOf(IllegalArgumentException.class);
		assertThatThrownBy(() -> instances.list("tenant-b")).isInstanceOf(IllegalArgumentException.class);
		assertThatThrownBy(() -> inventory.compare("tenant-b", List.of("gate-a"))).isInstanceOf(
				IllegalArgumentException.class);
		assertThatThrownBy(() -> config.find("tenant-b")).isInstanceOf(IllegalArgumentException.class);
		assertThatThrownBy(() -> config.save("tenant-b", 0, List.of("gate-a"), UUID.randomUUID())).isInstanceOf(
				IllegalArgumentException.class);
		assertThatThrownBy(() -> config.audit("tenant-b", null)).isInstanceOf(IllegalArgumentException.class);
		assertThatThrownBy(() -> policy.find("tenant-b")).isInstanceOf(IllegalArgumentException.class);
		assertThatThrownBy(() -> policy.activate("tenant-b", UUID.randomUUID())).isInstanceOf(
				IllegalArgumentException.class);
		TenantContext.clear();
		assertThatThrownBy(() -> instances.list("tenant-a")).isInstanceOf(IllegalStateException.class);
		assertThatThrownBy(() -> inventory.compare("tenant-a", List.of())).isInstanceOf(IllegalStateException.class);
		assertThatThrownBy(() -> config.find("tenant-a")).isInstanceOf(IllegalStateException.class);
		assertThatThrownBy(() -> policy.find("tenant-a")).isInstanceOf(IllegalStateException.class);
		verifyNoInteractions(instanceMapper, inventoryMapper, configMapper, policyMapper);
	}
}
