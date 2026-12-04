/*
 * @(#)GateInventoryServiceTest.java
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

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import per.surisuri.trafficgate.common.tenant.TenantContext;
import per.surisuri.trafficgate.domain.queue.GateInventoryConfigPort;
import per.surisuri.trafficgate.domain.queue.GateInventoryObservation;
import per.surisuri.trafficgate.domain.queue.GateInventoryPort;

import java.util.stream.IntStream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

/**
 * Gate 예상 구성과 보고 비교 서비스를 검증한다.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-08
 */
class GateInventoryServiceTest
{
	/**
	 * 시험 후 테넌트 문맥을 정리한다.
	 */
	@AfterEach
	void cleanup()
	{
		TenantContext.clear();
	}

	/**
	 * 예상 슬롯 목록이 없으면 조회 없이 미설정으로 표시하는지 검증한다.
	 */
	@Test
	void missingExpectedListIsReportedAsUnconfiguredWithoutAQuery()
	{
		var port = mock(GateInventoryPort.class);
		TenantContext.set("tenant");
		var result = new GateInventoryService(port, new GateInventoryConfigService(mock(GateInventoryConfigPort.class),
																				   "")).compare();
		assertThat(result.configured()).isFalse();
		assertThat(result.slots()).isEmpty();
		assertThat(result.unexpectedRecentReports()).isNull();
		verifyNoInteractions(port);
	}

	/**
	 * 잘못되거나 중복되거나 한도를 넘는 슬롯을 거부하는지 검증한다.
	 */
	@Test
	void invalidDuplicateAndTooManySlotsAreRejected()
	{
		var port = mock(GateInventoryPort.class);
		for(String value : new String[]{"gate-a,gate-a", "gate-a,,gate-b", "gate a", "a".repeat(65), IntStream.range(0,
																													 51)
				.mapToObj(i -> "gate-" + i).collect(java.util.stream.Collectors.joining(","))})
		{
			assertThatThrownBy(
					() -> new GateInventoryConfigService(mock(GateInventoryConfigPort.class), value)).isInstanceOf(
					IllegalArgumentException.class);
		}
	}

	/**
	 * 일관되지 않은 DB 결과를 완전한 비교로 표시하지 않는지 검증한다.
	 */
	@Test
	void inconsistentDatabaseResultIsNotPresentedAsACompleteComparison()
	{
		var port = mock(GateInventoryPort.class);
		TenantContext.set("tenant");
		when(port.compare("tenant", java.util.List.of("a", "b"))).thenReturn(
				java.util.List.of(new GateInventoryObservation("a", 1, 1, 0, 1, null, 1, 0, 0),
								  new GateInventoryObservation("b", 1, 1, 0, 1, null, 2, 0, 0)));
		assertThatThrownBy(() -> new GateInventoryService(port, new GateInventoryConfigService(
				mock(GateInventoryConfigPort.class), "b,a")).compare()).isInstanceOf(IllegalStateException.class);
	}
}
