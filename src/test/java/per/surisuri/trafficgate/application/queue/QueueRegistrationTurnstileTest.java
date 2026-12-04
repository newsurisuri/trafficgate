/*
 * @(#)QueueRegistrationTurnstileTest.java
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

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * 대기 등록 동시 처리 제한을 검증한다.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-06
 */
class QueueRegistrationTurnstileTest
{
	/**
	 * 같은 대상의 등록이 기다리는 동안 다른 테넌트는 차단되지 않는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void sameTargetWaitsWithoutBlockingOtherTenants() throws Exception
	{
		var turnstile = new QueueRegistrationTurnstile(true, 1000);
		var entered = new CountDownLatch(1);
		var release = new CountDownLatch(1);
		var sameEntered = new CountDownLatch(1);
		var pool = Executors.newFixedThreadPool(3);
		try
		{
			var first = pool.submit(() -> turnstile.executeWithTurn("tenant-a", "target", () ->
			{
				entered.countDown();
				await(release);
				return 1;
			}));
			assertThat(entered.await(1, TimeUnit.SECONDS)).isTrue();
			var second = pool.submit(() -> turnstile.executeWithTurn("tenant-a", "target", () ->
			{
				sameEntered.countDown();
				return 2;
			}));
			var other = pool.submit(() -> turnstile.executeWithTurn("tenant-b", "target", () -> 3));
			assertThat(other.get(1, TimeUnit.SECONDS)).isEqualTo(3);
			var otherTarget = pool.submit(() -> turnstile.executeWithTurn("tenant-a", "other", () -> 4));
			assertThat(otherTarget.get(1, TimeUnit.SECONDS)).isEqualTo(4);
			assertThat(sameEntered.await(100, TimeUnit.MILLISECONDS)).isFalse();
			release.countDown();
			assertThat(first.get(1, TimeUnit.SECONDS)).isEqualTo(1);
			assertThat(second.get(1, TimeUnit.SECONDS)).isEqualTo(2);
		}
		finally
		{
			release.countDown();
			pool.shutdownNow();
		}
	}

	/**
	 * 중단 상태가 유지되고 이후 요청이 차단되지 않는지 검증한다.
	 */
	@Test
	void interruptionPreservesInterruptAndDoesNotBlockLaterRequests()
	{
		var turnstile = new QueueRegistrationTurnstile(true, 100);
		Thread.currentThread().interrupt();
		try
		{
			assertThatThrownBy(() -> turnstile.executeWithTurn("tenant", "target", () -> 1)).isInstanceOf(
					QueueRegistrationBusyException.class);
			assertThat(Thread.currentThread().isInterrupted()).isTrue();
		}
		finally
		{
			Thread.interrupted();
		}
		assertThat(turnstile.executeWithTurn("tenant", "target", () -> 2)).isEqualTo(2);
	}

	/**
	 * 시간 초과와 실패가 등록 순서 점유를 해제하는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void timeoutAndFailureReleaseTheirTurn() throws Exception
	{
		var turnstile = new QueueRegistrationTurnstile(true, 100);
		var entered = new CountDownLatch(1);
		var release = new CountDownLatch(1);
		var pool = Executors.newSingleThreadExecutor();
		try
		{
			var first = pool.submit(() -> turnstile.executeWithTurn("tenant", "target", () ->
			{
				entered.countDown();
				await(release);
				return 1;
			}));
			assertThat(entered.await(1, TimeUnit.SECONDS)).isTrue();
			assertThatThrownBy(() -> turnstile.executeWithTurn("tenant", "target", () -> 2)).isInstanceOf(
					QueueRegistrationBusyException.class);
			release.countDown();
			assertThat(first.get(1, TimeUnit.SECONDS)).isEqualTo(1);
			assertThatThrownBy(() -> turnstile.executeWithTurn("tenant", "target", () ->
			{
				throw new IllegalStateException("failure");
			})).isInstanceOf(IllegalStateException.class).hasMessage("failure");
			assertThat(turnstile.executeWithTurn("tenant", "target", () -> 3)).isEqualTo(3);
		}
		finally
		{
			release.countDown();
			pool.shutdownNow();
		}
	}

	/**
	 * 시험 동기화 신호를 기다린다.
	 *
	 * @param latch 기다릴 신호
	 */
	private static void await(CountDownLatch latch)
	{
		try
		{
			if(!latch.await(2, TimeUnit.SECONDS))
			{
				throw new IllegalStateException("timed out");
			}
		}
		catch(InterruptedException exception)
		{
			Thread.currentThread().interrupt();
			throw new IllegalStateException(exception);
		}
	}
}
