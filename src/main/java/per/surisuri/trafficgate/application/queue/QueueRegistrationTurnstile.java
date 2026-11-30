/*
 * @(#)QueueRegistrationTurnstile.java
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
import org.springframework.stereotype.Component;

import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Supplier;

/**
 * 같은 인스턴스의 대상별 등록 경쟁을 DB 트랜잭션 진입 전에 조정한다.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-06
 */
@Component
public class QueueRegistrationTurnstile
{
	/**
	 * 대상별 등록 순서 잠금과 참조 상태.
	 */
	private final ConcurrentHashMap<Target, Turn> turns = new ConcurrentHashMap<>();
	/**
	 * 대상별 등록 직렬화 사용 여부.
	 */
	private final boolean enabled;
	/**
	 * 등록 순서 잠금을 기다릴 최대 시간(밀리초).
	 */
	private final int waitMillis;

	/**
	 * @param enabled    인스턴스별 등록 진입 조정 여부
	 * @param waitMillis 진입을 기다리는 최대 시간 (1~30000ms)
	 * @throws IllegalArgumentException 대기 시간이 허용 범위를 벗어난 경우
	 */
	public QueueRegistrationTurnstile(@Value("${trafficgate.public.registration-serialization-enabled:true}") boolean enabled, @Value("${trafficgate.public.registration-serialization-wait-ms:4000}") int waitMillis)
	{
		if(waitMillis < 1 || waitMillis > 30000)
		{
			throw new IllegalArgumentException("invalid registration serialization wait");
		}
		this.enabled = enabled;
		this.waitMillis = waitMillis;
	}

	/**
	 * 같은 테넌트와 대상의 등록을 로컬에서 순서대로 실행한다.
	 * 대기 중인 요청을 포함해 참조가 없어진 대상의 잠금은 제거한다.
	 *
	 * @param tenant    검증된 테넌트 식별자
	 * @param target    대상 식별자
	 * @param operation 확보 후 실행할 등록 작업
	 * @param <T>       작업 결과 타입
	 * @return 등록 작업의 결과
	 * @throws QueueRegistrationBusyException 제한 시간 초과 또는 스레드 중단 시
	 */
	public <T> T executeWithTurn(String tenant, String target, Supplier<T> operation)
	{
		if(!enabled)
		{
			return operation.get();
		}
		Target key = new Target(tenant, target);
		Turn turn = turns.compute(key, (ignored, current) ->
		{
			Turn next = current == null ? new Turn() : current;
			next.references++;
			return next;
		});
		boolean acquired = false;
		try
		{
			acquired = turn.lock.tryLock(waitMillis, TimeUnit.MILLISECONDS);
			if(!acquired)
			{
				throw new QueueRegistrationBusyException();
			}
			return operation.get();
		}
		catch(InterruptedException exception)
		{
			Thread.currentThread().interrupt();
			throw new QueueRegistrationBusyException();
		}
		finally
		{
			if(acquired)
			{
				turn.lock.unlock();
			}
			turns.compute(key, (ignored, current) -> --current.references == 0 ? null : current);
		}
	}

	/**
	 * 등록 순서를 제어할 테넌트와 대상.
	 *
	 * @param tenant 테넌트 식별자
	 * @param target 대상 식별자
	 * @author changyeob lee(surisuri)
	 * @version 1.0 2026-11-06
	 */
	private record Target(String tenant,
	                      String target)
	{
	}

	/**
	 * 한 대상의 등록 순서 잠금과 참조 수.
	 *
	 * @author changyeob lee(surisuri)
	 * @version 1.0 2026-11-06
	 */
	private static final class Turn
	{
		/**
		 * 대상별 공정 등록 순서 잠금.
		 */
		private final ReentrantLock lock = new ReentrantLock(true);
		/**
		 * 해당 등록 순서를 참조하는 작업 수.
		 */
		private int references;
	}
}
