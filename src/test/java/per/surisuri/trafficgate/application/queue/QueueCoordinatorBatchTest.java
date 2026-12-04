/*
 * @(#)QueueCoordinatorBatchTest.java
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
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import per.surisuri.trafficgate.common.tenant.TenantContext;
import per.surisuri.trafficgate.domain.queue.EQueueStatus;
import per.surisuri.trafficgate.domain.queue.ETargetGuardState;
import per.surisuri.trafficgate.domain.queue.QueueEtaSnapshot;
import per.surisuri.trafficgate.domain.queue.QueueGuard;
import per.surisuri.trafficgate.domain.queue.QueueItem;
import per.surisuri.trafficgate.domain.queue.QueueProjectionInconsistentException;
import per.surisuri.trafficgate.domain.queue.QueueProjectionPort;
import per.surisuri.trafficgate.domain.queue.QueueStatePort;
import per.surisuri.trafficgate.domain.queue.QueueVisitorStatus;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * 대기열 조정자의 일괄 조회 동작을 검증한다.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-03
 */
@ExtendWith(MockitoExtension.class)
class QueueCoordinatorBatchTest
{
	/**
	 * 대기열과 대상 상태 저장소 계약.
	 */
	@Mock
	private QueueStatePort state;
	/**
	 * Redis 대기열 투영 계약.
	 */
	@Mock
	private QueueProjectionPort projection;
	/**
	 * Redis 불일치 차단 서비스.
	 */
	@Mock
	private QueueRecoveryService recovery;

	/**
	 * 시험 후 테넌트 문맥을 정리한다.
	 */
	@AfterEach
	void clear()
	{
		TenantContext.clear();
	}

	/**
	 * 방문자 100명을 개별 조회하지 않고 한 번에 조회하는지 검증한다.
	 */
	@Test
	void oneHundredVisitorsUseOneBatchedQueryWithoutPerVisitorQueries()
	{
		TenantContext.set("tenant");
		var service = new QueueCoordinator(state, projection);
		var guard = new QueueGuard(ETargetGuardState.RUNNING, 1, 10, 100, false, 100, 100, 100, true);
		List<String> visitors = new ArrayList<>();
		List<QueueVisitorStatus> rows = new ArrayList<>();
		for(int i = 1; i <= 100; i++)
		{
			String visitor = "visitor-" + i;
			visitors.add(visitor);
			rows.add(new QueueVisitorStatus(visitor, UUID.randomUUID().toString(), EQueueStatus.WAITING, (long) i));
		}
		when(state.share("tenant", "target")).thenReturn(Optional.of(guard));
		when(projection.head("tenant", "target", 1, 100)).thenReturn(Optional.empty());
		when(state.visitorStatuses("tenant", "target", 1, visitors)).thenReturn(rows);
		when(state.recentPromotionAges("tenant", "target", 1)).thenReturn(List.of(5000L, 15000L, 25000L));
		when(state.etaSnapshot("tenant", "target", 1, 10)).thenReturn(
				new QueueEtaSnapshot(10, 0, 0, List.of(), java.time.Instant.now()));
		when(state.isHealthy("tenant", "target", 1)).thenReturn(true);

		var result = service.statuses("target", visitors);
		assertThat(result).hasSize(100);
		assertThat(result.get("visitor-100").peopleAhead()).isEqualTo(99);
		assertThat(result.get("visitor-100").estimatedWaitSeconds()).isEqualTo(1000);
		verify(state).visitorStatuses("tenant", "target", 1, visitors);
		verify(state).recentPromotionAges("tenant", "target", 1);
		verify(state).etaSnapshot("tenant", "target", 1, 10);
		verify(state, never()).waitingAhead(anyString(), anyString(), anyLong(), anyLong());
	}

	/**
	 * 대상 건강 상태를 이용할 수 없거나 만료되면 지정된 일시적 오류를 반환하는지 검증한다.
	 */
	@Test
	void unavailableAndExpiredHealthHaveTheTypedTransientFailure()
	{
		TenantContext.set("tenant");
		var service = new QueueCoordinator(state, projection);
		var blocked = new QueueGuard(ETargetGuardState.REDIS_BLOCKED, 1, 10, 100, false, 0, 0, 0, false);
		when(state.share("tenant", "target")).thenReturn(Optional.of(blocked));
		assertThatThrownBy(() -> service.statuses("target", List.of("visitor"))).isInstanceOf(
				TargetHealthUnavailableException.class).hasMessage("target health is unavailable");
		var running = new QueueGuard(ETargetGuardState.RUNNING, 1, 10, 100, false, 0, 0, 0, true);
		when(state.share("tenant", "target")).thenReturn(Optional.of(running));
		when(projection.head("tenant", "target", 1, 0)).thenReturn(Optional.empty());
		when(state.visitorStatuses("tenant", "target", 1, List.of("visitor"))).thenReturn(List.of());
		when(state.isHealthy("tenant", "target", 1)).thenReturn(false);
		assertThatThrownBy(() -> service.statuses("target", List.of("visitor"))).isInstanceOf(
				TargetHealthUnavailableException.class).hasMessage("target health expired");
	}

	/**
	 * DB 선두 삭제를 Redis first member만으로 비교해 등록 전에 차단하는지 검증한다.
	 */
	@Test
	void registrationRejectsAndBlocksWhenRedisHeadDiffersFromDatabase()
	{
		TenantContext.set("tenant");
		var service = new QueueCoordinator(state, projection, recovery);
		var guard = new QueueGuard(ETargetGuardState.RUNNING, 1, 10, 100, false, 100, 100, 100, true);
		var databaseHead = new QueueItem(UUID.randomUUID().toString(), 1, EQueueStatus.WAITING);
		when(state.lock("tenant", "target")).thenReturn(Optional.of(guard));
		when(projection.head("tenant", "target", 1, 100)).thenReturn(Optional.empty());
		when(state.waitingHead("tenant", "target", 1)).thenReturn(Optional.of(databaseHead));

		assertThatThrownBy(() -> service.register("target", "later-visitor")).isInstanceOf(
				QueueProjectionInconsistentException.class);
		verify(recovery).blockRedis("target", 1);
		verify(state, never()).register(anyString(), anyString(), anyString(), any());
	}
}
