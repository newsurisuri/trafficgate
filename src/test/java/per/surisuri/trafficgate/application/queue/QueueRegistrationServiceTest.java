/*
 * @(#)QueueRegistrationServiceTest.java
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
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import per.surisuri.trafficgate.common.tenant.TenantContext;

import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.anyString;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.reset;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * 대기 등록 서비스의 재시도와 오류 처리를 검증한다.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-03
 */
@ExtendWith(MockitoExtension.class)
class QueueRegistrationServiceTest
{
	/**
	 * 대기열 등록·조회·승격 조정자.
	 */
	@Mock
	QueueCoordinator queue;

	/**
	 * 시험용 테넌트 문맥을 설정한다.
	 */
	@BeforeEach
	void setTenant()
	{
		TenantContext.set("tenant");
	}

	/**
	 * 시험 후 테넌트 문맥을 정리한다.
	 */
	@AfterEach
	void clearTenant()
	{
		TenantContext.clear();
	}

	/**
	 * 지정한 시도 횟수를 사용하는 등록 서비스를 만든다.
	 *
	 * @param attempts 최대 등록 시도 횟수
	 * @return 시험용 등록 서비스
	 */
	private QueueRegistrationService service(int attempts)
	{
		return new QueueRegistrationService(queue, new QueueRegistrationTurnstile(true, 1000), attempts);
	}

	/**
	 * 커밋된 미반영 작업을 조정한 뒤 등록을 재시도하는지 검증한다.
	 */
	@Test
	void reconcilesCommittedPendingWorkThenRetriesRegistration()
	{
		UUID entry = UUID.randomUUID();
		when(queue.register("target", "visitor")).thenThrow(new QueueSynchronizationPendingException()).thenReturn(
				entry);
		when(queue.dispatchNext("target")).thenReturn(true);
		assertThat(service(3).register("target", "visitor")).isEqualTo(entry);
		var order = inOrder(queue);
		order.verify(queue).register("target", "visitor");
		order.verify(queue).dispatchNext("target");
		order.verify(queue).register("target", "visitor");
	}

	/**
	 * 재시도 횟수가 제한되고 다른 실패는 투영 반영을 시작하지 않는지 검증한다.
	 */
	@Test
	void retriesAreBoundedAndOtherFailuresNeverTriggerDispatch()
	{
		when(queue.register("target", "visitor")).thenThrow(new QueueSynchronizationPendingException());
		assertThatThrownBy(() -> service(3).register("target", "visitor")).isInstanceOf(
				QueueSynchronizationPendingException.class);
		verify(queue, times(3)).register("target", "visitor");
		verify(queue, times(2)).dispatchNext("target");
		reset(queue);
		when(queue.register("target", "visitor")).thenThrow(new IllegalStateException("Redis unavailable"));
		assertThatThrownBy(() -> service(3).register("target", "visitor")).isInstanceOf(IllegalStateException.class)
				.hasMessage("Redis unavailable");
		verify(queue, never()).dispatchNext(anyString());
	}

	/**
	 * 투영 조정이 실패하면 등록을 다시 시도하지 않는지 검증한다.
	 */
	@Test
	void failedReconciliationDoesNotTryAnotherRegistration()
	{
		when(queue.register("target", "visitor")).thenThrow(new QueueSynchronizationPendingException());
		when(queue.dispatchNext("target")).thenThrow(new IllegalStateException("Redis unavailable"));
		assertThatThrownBy(() -> service(3).register("target", "visitor")).isInstanceOf(IllegalStateException.class)
				.hasMessage("Redis unavailable");
		verify(queue, times(1)).register("target", "visitor");
	}

	/**
	 * 경쟁으로 세 번 지연된 뒤 여섯 번의 시도 범위에서 등록이 진행되는지 검증한다.
	 */
	@Test
	void sixAttemptsAllowProgressAfterThreeCompetingRegistrations()
	{
		UUID entry = UUID.randomUUID();
		when(queue.register("target", "visitor")).thenThrow(new QueueSynchronizationPendingException(),
															new QueueSynchronizationPendingException(),
															new QueueSynchronizationPendingException()).thenReturn(
				entry);
		assertThat(service(6).register("target", "visitor")).isEqualTo(entry);
		verify(queue, times(3)).dispatchNext("target");
		verify(queue, times(4)).register("target", "visitor");
	}

	/**
	 * 설정된 등록 시도 횟수의 허용 범위를 검증한다.
	 */
	@Test
	void configuredAttemptCountIsBounded()
	{
		assertThatThrownBy(() -> service(0)).isInstanceOf(IllegalArgumentException.class);
		assertThatThrownBy(() -> service(11)).isInstanceOf(IllegalArgumentException.class);
		when(queue.register("target", "visitor")).thenThrow(new QueueSynchronizationPendingException());
		assertThatThrownBy(() -> service(5).register("target", "visitor")).isInstanceOf(
				QueueSynchronizationPendingException.class);
		verify(queue, times(5)).register("target", "visitor");
		verify(queue, times(4)).dispatchNext("target");
	}
}
