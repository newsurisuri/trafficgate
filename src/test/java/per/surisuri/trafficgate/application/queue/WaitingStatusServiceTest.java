/*
 * @(#)WaitingStatusServiceTest.java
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

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import per.surisuri.trafficgate.domain.queue.EQueueStatus;

import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.reset;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * 대기 상태 조회와 동기화 재시도를 검증한다.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-03
 */
@ExtendWith(MockitoExtension.class)
class WaitingStatusServiceTest
{
	/**
	 * 대기열 등록·조회·승격 조정자.
	 */
	@Mock
	QueueCoordinator queue;

	/**
	 * 조회 트랜잭션을 해제한 뒤 투영을 조정하고 상태를 다시 확인하는지 검증한다.
	 */
	@Test
	void releasesReadTransactionThenReconcilesAndRechecksStatus()
	{
		var people = List.of("visitor-a");
		var status = new QueueStatus(UUID.randomUUID(), EQueueStatus.WAITING, 1L, 0L, null);
		when(queue.statuses("target", people)).thenThrow(new QueueSynchronizationPendingException()).thenReturn(
				Map.of("visitor-a", status));
		when(queue.dispatchNext("target")).thenReturn(true);
		assertThat(new WaitingStatusService(queue).statuses("target", people)).containsEntry("visitor-a", status);
		var order = inOrder(queue);
		order.verify(queue).statuses("target", people);
		order.verify(queue).dispatchNext("target");
		order.verify(queue).statuses("target", people);
	}

	/**
	 * 재시도 한도와 Redis 오류 발생 시 오래된 상태를 반환하지 않는지 검증한다.
	 */
	@Test
	void boundedRetriesAndRedisErrorsNeverReturnAStaleStatus()
	{
		var people = List.of("visitor-a");
		when(queue.statuses("target", people)).thenThrow(new QueueSynchronizationPendingException());
		assertThatThrownBy(() -> new WaitingStatusService(queue).statuses("target", people)).isInstanceOf(
				QueueSynchronizationPendingException.class);
		verify(queue, times(3)).statuses("target", people);
		verify(queue, times(2)).dispatchNext("target");
		reset(queue);
		when(queue.statuses("target", people)).thenThrow(new QueueSynchronizationPendingException());
		when(queue.dispatchNext("target")).thenThrow(new IllegalStateException("Redis unavailable"));
		assertThatThrownBy(() -> new WaitingStatusService(queue).statuses("target", people)).hasMessage(
				"Redis unavailable");
		verify(queue, times(1)).statuses("target", people);
	}
}
