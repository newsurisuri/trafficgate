/*
 * @(#)QueueWorkerIntegrityCursorTest.java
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
import org.mockito.ArgumentCaptor;
import per.surisuri.trafficgate.common.tenant.TenantContext;
import per.surisuri.trafficgate.domain.queue.ETargetGuardState;
import per.surisuri.trafficgate.domain.queue.QueueWorkerSnapshot;
import per.surisuri.trafficgate.domain.queue.RecoverySnapshot;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * 무결성 검사 커서가 페이지 검증과 소유권 확인 커밋 후에만 이동하는지 검증한다.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-15
 */
class QueueWorkerIntegrityCursorTest
{
	/**
	 * 시험 대상 작업자.
	 */
	private QueueWorker worker;

	/**
	 * 테넌트 컨텍스트를 정리하고 로컬 작업자 풀을 중지한다.
	 */
	@AfterEach
	void cleanup()
	{
		TenantContext.clear();
		if(worker != null)
		{
			worker.stop();
		}
	}

	/**
	 * 이전 소유자의 느린 작업이 새 소유자의 커밋을 덮어쓰지 못하는지 검증한다.
	 *
	 * @throws Exception 강제한 동시 실행 순서 검증에 실패한 경우
	 */
	@Test
	void slowPageLosesLeaseToTakeoverAndStaleOwnerCannotCommitOrReleaseIt() throws Exception
	{
		var recovery = mock(QueueRecoveryService.class);
		var ownerB = UUID.randomUUID().toString();
		var entered = new CountDownLatch(1);
		var resume = new CountDownLatch(1);
		when(recovery.claimIntegrityScanCursor(anyString(), anyInt())).thenReturn(Optional.of(""), Optional.of(""));
		when(recovery.targetPage("", 16)).thenAnswer(call ->
													 {
														 entered.countDown();
														 if(!resume.await(5, TimeUnit.SECONDS))
														 {
															 throw new IllegalStateException("slow page timed out");
														 }
														 return List.of("slow-target");
													 });
		when(recovery.checkClockSnapshots(any(), eq(true))).thenReturn(List.of(new QueueWorkerSnapshot("slow-target",
																									   new RecoverySnapshot(
																											   ETargetGuardState.REDIS_BLOCKED,
																											   1, null,
																											   false),
																									   false)));
		when(recovery.completeIntegrityScanCursor(anyString(), anyString())).thenReturn(false);
		when(recovery.completeIntegrityScanCursor(eq(ownerB), eq("takeover-cursor"))).thenReturn(true);
		worker = new QueueWorker(recovery, mock(QueueCoordinator.class), mock(AdmissionService.class), "", false, 1,
								 true);
		TenantContext.set("cursor-tenant");

		var executor = java.util.concurrent.Executors.newSingleThreadExecutor();
		try
		{
			var firstOwner = executor.submit(() -> invokePage("old-owner"));
			org.assertj.core.api.Assertions.assertThat(entered.await(5, TimeUnit.SECONDS)).isTrue();
			// This models the replacement after the 30-second lease expires while the old page is slow.
			org.assertj.core.api.Assertions.assertThat(recovery.claimIntegrityScanCursor(ownerB, 30_000)).contains("");
			org.assertj.core.api.Assertions.assertThat(recovery.completeIntegrityScanCursor(ownerB, "takeover-cursor"))
					.isTrue();
			resume.countDown();
			assertThatThrownBy(firstOwner::get).hasCauseInstanceOf(IllegalStateException.class);
			ArgumentCaptor<String> staleOwner = ArgumentCaptor.forClass(String.class);
			verify(recovery).releaseIntegrityScanCursor(staleOwner.capture());
			verify(recovery, never()).releaseIntegrityScanCursor(ownerB);
			verify(recovery).completeIntegrityScanCursor(staleOwner.getValue(), "");
		}
		finally
		{
			resume.countDown();
			executor.shutdownNow();
		}
	}

	/**
	 * 대상 처리에서 예외가 발생하면 저장된 커서를 재시도할 수 있는지 검증한다.
	 *
	 * @throws Exception 리플렉션으로 검사 페이지를 호출하지 못한 경우
	 */
	@Test
	void processTargetExceptionLeavesCursorAndReleasesLeaseForRetry() throws Exception
	{
		var recovery = mock(QueueRecoveryService.class);
		when(recovery.claimIntegrityScanCursor(anyString(), anyInt())).thenReturn(Optional.of(""));
		when(recovery.targetPage("", 16)).thenReturn(List.of("broken-target", "healthy-target"));
		when(recovery.checkClockSnapshots(any(), eq(true))).thenReturn(List.of(new QueueWorkerSnapshot("broken-target",
																									   new RecoverySnapshot(
																											   ETargetGuardState.REDIS_BLOCKED,
																											   1, null,
																											   false),
																									   false),
																			   new QueueWorkerSnapshot("healthy-target",
																									   new RecoverySnapshot(
																											   ETargetGuardState.REDIS_BLOCKED,
																											   1, null,
																											   false),
																									   false)));
		when(recovery.reconcileRedisBlock("broken-target", 1)).thenThrow(new IllegalStateException("forced failure"));
		worker = new QueueWorker(recovery, mock(QueueCoordinator.class), mock(AdmissionService.class), "", false, 1,
								 true);
		TenantContext.set("cursor-tenant");

		Throwable failure = catchThrowable(() -> invokePage("exception-owner"));
		assertThat(failure).isInstanceOf(IllegalStateException.class);
		var targetsMethod = failure.getClass().getDeclaredMethod("targets");
		targetsMethod.setAccessible(true);
		assertThat(((java.util.Set<?>) targetsMethod.invoke(failure)).stream().map(Object::toString)
						   .toList()).containsExactly("broken-target");
		verify(recovery, never()).completeIntegrityScanCursor(anyString(), anyString());
		verify(recovery, never()).reconcileRedisBlock("healthy-target", 1);
		verify(recovery).releaseIntegrityScanCursor(anyString());
	}

	/**
	 * 병렬 페이지 실패 후 취소 전에 실제 시작한 대상만 같은 회차에서 제외한다.
	 *
	 * @throws Exception 작업자 동기화나 실패 대상 집합 확인에 실패한 경우
	 */
	@Test
	void parallelFailureSnapshotsStartedTargetsAfterCancelledTasksFinish() throws Exception
	{
		var recovery = mock(QueueRecoveryService.class);
		when(recovery.claimIntegrityScanCursor(anyString(), anyInt())).thenReturn(Optional.of(""));
		List<String> targetIds = new java.util.ArrayList<>(List.of("broken-target", "started-target"));
		for(int index = 0; index < 8; index++)
		{
			targetIds.add("queued-%02d".formatted(index));
		}
		when(recovery.targetPage("", 16)).thenReturn(targetIds);
		when(recovery.checkClockSnapshots(any(), eq(true))).thenReturn(targetIds.stream()
																			   .map(target -> new QueueWorkerSnapshot(
																					   target, new RecoverySnapshot(
																					   ETargetGuardState.REDIS_BLOCKED,
																					   1, null, false), false))
																			   .toList());
		var brokenStarted = new CountDownLatch(1);
		var started = new CountDownLatch(1);
		var releaseBroken = new CountDownLatch(1);
		var queuedStarted = new CountDownLatch(8);
		when(recovery.reconcileRedisBlock("broken-target", 1)).thenAnswer(call ->
																		  {
																			  brokenStarted.countDown();
																			  if(!releaseBroken.await(5,
																									  TimeUnit.SECONDS))
																			  {
																				  throw new IllegalStateException(
																						  "parallel task timed out");
																			  }
																			  throw new IllegalStateException(
																					  "forced parallel failure");
																		  });
		when(recovery.reconcileRedisBlock("started-target", 1)).thenAnswer(call ->
																		   {
																			   started.countDown();
																			   try
																			   {
																				   Thread.sleep(10_000);
																			   }
																			   catch(InterruptedException exception)
																			   {
																				   Thread.currentThread().interrupt();
																				   throw new IllegalStateException(
																						   "started target was cancelled",
																						   exception);
																			   }
																			   return false;
																		   });
		for(int index = 0; index < 8; index++)
		{
			String target = "queued-%02d".formatted(index);
			when(recovery.reconcileRedisBlock(target, 1)).thenAnswer(call ->
																	 {
																		 queuedStarted.countDown();
																		 return false;
																	 });
		}
		worker = new QueueWorker(recovery, mock(QueueCoordinator.class), mock(AdmissionService.class), "", false, 2,
								 true);
		TenantContext.set("cursor-tenant");
		var invocation = Executors.newSingleThreadExecutor();
		try
		{
			var result = invocation.submit(() -> catchThrowable(() -> invokePage("parallel-owner")));
			assertThat(brokenStarted.await(5, TimeUnit.SECONDS)).isTrue();
			assertThat(started.await(5, TimeUnit.SECONDS)).isTrue();
			Thread.sleep(100);
			assertThat(queuedStarted.getCount()).isEqualTo(8);
			releaseBroken.countDown();
			Throwable failure = result.get(5, TimeUnit.SECONDS);
			assertThat(failure).isInstanceOf(IllegalStateException.class);
			var targetsMethod = failure.getClass().getDeclaredMethod("targets");
			targetsMethod.setAccessible(true);
			assertThat(((java.util.Set<?>) targetsMethod.invoke(failure)).stream().map(Object::toString)
							   .toList()).containsExactlyInAnyOrder("broken-target", "started-target");
			assertThat(queuedStarted.getCount()).isEqualTo(8);
			verify(recovery, never()).completeIntegrityScanCursor(anyString(), anyString());
			verify(recovery).releaseIntegrityScanCursor(anyString());
		}
		finally
		{
			releaseBroken.countDown();
			invocation.shutdownNow();
		}
	}

	/**
	 * 조건부 커밋 실패를 완료된 페이지로 처리하지 않는지 검증한다.
	 *
	 * @throws Exception 리플렉션으로 검사 페이지를 호출하지 못한 경우
	 */
	@Test
	void falseCursorCommitIsFailureAndLeaseIsReleased() throws Exception
	{
		var recovery = mock(QueueRecoveryService.class);
		when(recovery.claimIntegrityScanCursor(anyString(), anyInt())).thenReturn(Optional.of(""));
		when(recovery.targetPage("", 16)).thenReturn(List.of("ok-target"));
		when(recovery.checkClockSnapshots(any(), eq(true))).thenReturn(List.of(new QueueWorkerSnapshot("ok-target",
																									   new RecoverySnapshot(
																											   ETargetGuardState.REDIS_BLOCKED,
																											   1, null,
																											   false),
																									   false)));
		when(recovery.completeIntegrityScanCursor(anyString(), eq(""))).thenReturn(false);
		worker = new QueueWorker(recovery, mock(QueueCoordinator.class), mock(AdmissionService.class), "", false, 1,
								 true);
		TenantContext.set("cursor-tenant");

		assertThatThrownBy(() -> invokePage("commit-owner")).isInstanceOf(IllegalStateException.class);
		verify(recovery).releaseIntegrityScanCursor(anyString());
	}

	/**
	 * 모의 포트에서 결정한 소유권으로 비공개 페이지 작업을 호출한다.
	 *
	 * @param owner 사용하지 않는 표식이며 실제 소유권은 작업자가 생성한다
	 * @return 검사한 대상 집합
	 */
	private Object invokePage(String owner)
	{
		try
		{
			Method method = QueueWorker.class.getDeclaredMethod("runIntegrityScanPage", String.class);
			method.setAccessible(true);
			return method.invoke(worker, "cursor-tenant");
		}
		catch(InvocationTargetException exception)
		{
			if(exception.getCause() instanceof RuntimeException runtime)
			{
				throw runtime;
			}
			throw new RuntimeException(exception.getCause());
		}
		catch(ReflectiveOperationException exception)
		{
			throw new RuntimeException(exception);
		}
	}
}
