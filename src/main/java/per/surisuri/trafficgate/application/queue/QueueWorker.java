/*
 * @(#)QueueWorker.java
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

import jakarta.annotation.PreDestroy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.dao.TransientDataAccessException;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.CannotCreateTransactionException;
import org.springframework.transaction.TransactionTimedOutException;
import per.surisuri.trafficgate.common.tenant.TenantContext;
import per.surisuri.trafficgate.domain.queue.ETargetGuardState;
import per.surisuri.trafficgate.domain.queue.QueueProjectionInconsistentException;
import per.surisuri.trafficgate.domain.queue.QueueProjectionUnavailableException;
import per.surisuri.trafficgate.domain.queue.RecoverySnapshot;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletionService;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorCompletionService;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

/**
 * 명시적으로 설정된 테넌트만 대상으로 outbox와 복구를 처리한다.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-03
 */
@Component
public class QueueWorker
{
	/**
	 * 한 번의 조회와 병렬 처리에서 다룰 최대 대상 수.
	 */
	private static final int TARGET_PAGE_SIZE = 256;
	/**
	 * Redis 무결성 감지를 위해 매 실행마다 순환 확인할 대상 수.
	 */
	private static final int INTEGRITY_SCAN_PAGE_SIZE = 16;
	/**
	 * 프로세스 장애 뒤 다음 worker가 넘겨받기 전까지 허용할 무결성 검사 소유권 시간.
	 */
	private static final int INTEGRITY_SCAN_LEASE_MILLIS = 30_000;
	/**
	 * 운영 이벤트와 실패 유형을 기록하는 로거.
	 */
	private static final Logger log = LoggerFactory.getLogger(QueueWorker.class);
	/**
	 * 대기열 건강 확인과 복구 서비스.
	 */
	private final QueueRecoveryService recovery;
	/**
	 * 대기열 등록·조회·승격 조정자.
	 */
	private final QueueCoordinator coordinator;
	/**
	 * 입장 발급·교환·검증 서비스.
	 */
	private final AdmissionService admissions;
	/**
	 * 작업자가 처리하도록 설정된 테넌트.
	 */
	private final String tenants;
	/**
	 * 대기 방문자 자동 승격 사용 여부.
	 */
	private final boolean autoPromote;
	/**
	 * 동시에 처리할 대상 수 제한.
	 */
	private final int parallelism;
	/**
	 * 건강 기한 전에 worker 후보를 조회하는 시간.
	 */
	private final int healthRefreshLeadMillis;
	/**
	 * 대상별 작업을 실행하는 작업자 풀.
	 */
	private final ExecutorService targetWorkers;
	/**
	 * 주기적 작업자의 최근 시작·종료 시각.
	 */
	private final AtomicReference<ScheduleSnapshot> scheduledState = new AtomicReference<>(
			new ScheduleSnapshot(null, null));
	/**
	 * 마지막 Redis 재조정 경고의 단조 시각.
	 */
	private final AtomicLong lastBlockedRedisWarning = new AtomicLong();
	/**
	 * 차단된 Redis 재조정의 경고 간 실패 횟수.
	 */
	private final AtomicLong blockedRedisRetryFailures = new AtomicLong();

	/**
	 * 대기열 유지보수 작업자를 구성한다.
	 *
	 * @param recovery                   복구 및 건강 상태 서비스
	 * @param coordinator                대기열 반영 및 승격 조정자
	 * @param admissions                 입장 처리 서비스
	 * @param tenants                    처리할 테넌트의 쉼표 구분 목록
	 * @param autoPromote                자동 승격 사용 여부
	 * @param parallelism                대상 처리 스레드 수
	 * @param healthRefreshLeadMillis    건강 기한 전에 후보를 조회할 시간(0~10,000밀리초)
	 * @param preserveOnRedisUnavailable 이전 설정과의 호환을 위해 유지하며 복구 안전성은 이 값에 의존하지 않는다
	 * @throws IllegalArgumentException 병렬도 또는 건강 확인 선행 시간이 허용 범위를 벗어난 경우
	 */
	@Autowired
	public QueueWorker(QueueRecoveryService recovery, QueueCoordinator coordinator, AdmissionService admissions,
					   @Value("${trafficgate.worker.tenants:}") String tenants,
					   @Value("${trafficgate.worker.auto-promote:true}") boolean autoPromote,
					   @Value("${trafficgate.worker.parallelism:2}") int parallelism,
					   @Value("${trafficgate.health-monitor.lead-ms:2000}") int healthRefreshLeadMillis,
					   @Value("${trafficgate.worker.preserve-on-redis-unavailable:false}") boolean preserveOnRedisUnavailable)
	{
		if(parallelism < 1 || parallelism > 8)
		{
			throw new IllegalArgumentException("invalid worker parallelism");
		}
		if(healthRefreshLeadMillis < 0 || healthRefreshLeadMillis > 10_000)
		{
			throw new IllegalArgumentException("invalid worker health lead");
		}
		this.recovery = recovery;
		this.coordinator = coordinator;
		this.admissions = admissions;
		this.tenants = tenants;
		this.autoPromote = autoPromote;
		this.parallelism = parallelism;
		this.healthRefreshLeadMillis = healthRefreshLeadMillis;
		AtomicInteger sequence = new AtomicInteger();
		this.targetWorkers = Executors.newFixedThreadPool(parallelism, task ->
		{
			Thread thread = new Thread(task, "trafficgate-target-worker-" + sequence.incrementAndGet());
			thread.setDaemon(true);
			return thread;
		});
	}

	/**
	 * 명시적으로 생성하는 worker 인스턴스에는 기존의 즉시 기한 기준 조회를 유지한다.
	 *
	 * @param recovery                   복구 및 건강 상태 서비스
	 * @param coordinator                대기열 반영 및 승격 조정자
	 * @param admissions                 입장 처리 서비스
	 * @param tenants                    처리할 테넌트의 쉼표 구분 목록
	 * @param autoPromote                자동 승격 사용 여부
	 * @param parallelism                대상 처리 스레드 수
	 * @param preserveOnRedisUnavailable 이전 설정과의 호환 값
	 * @throws IllegalArgumentException 병렬도가 1부터 8까지가 아닌 경우
	 */
	public QueueWorker(QueueRecoveryService recovery, QueueCoordinator coordinator, AdmissionService admissions,
					   String tenants, boolean autoPromote, int parallelism, boolean preserveOnRedisUnavailable)
	{
		this(recovery, coordinator, admissions, tenants, autoPromote, parallelism, 0, preserveOnRedisUnavailable);
	}

	/**
	 * 설정된 각 테넌트의 대기열 유지보수를 한 차례 실행한다.
	 */
	@Scheduled(initialDelayString = "${trafficgate.worker.initial-delay-ms:0}", fixedDelayString = "${trafficgate.worker.delay-ms:2000}")
	public void scheduled()
	{
		ScheduleSnapshot started = new ScheduleSnapshot(Instant.now(), null);
		scheduledState.set(started);
		try
		{
			Arrays.stream(tenants.split(",")).map(String::trim).filter(s -> !s.isEmpty()).distinct().forEach(tenant ->
																											 {
																												 try
																												 {
																													 runTenantOnce(
																															 tenant);
																												 }
																												 catch(RuntimeException exception)
																												 {
																													 log.warn(
																															 "Queue worker tenant processing failed");
																												 }
																											 });
		}
		finally
		{
			scheduledState.compareAndSet(started, new ScheduleSnapshot(started.startedAt(), Instant.now()));
		}
	}

	/**
	 * 프로세스 전체 스케줄의 관측 시점을 반환하며 작업 성공을 보장하지 않는다.
	 *
	 * @return 마지막으로 관측된 시작·종료 시점
	 */
	public ScheduleSnapshot scheduledState()
	{
		return scheduledState.get();
	}

	/**
	 * 테넌트가 이 작업자의 처리 목록에 포함되어 있는지 확인한다.
	 *
	 * @param tenant 확인할 테넌트
	 * @return 설정된 목록에 있으면 {@code true}
	 */
	public boolean configuredForTenant(String tenant)
	{
		return Arrays.stream(tenants.split(",")).map(String::trim).anyMatch(tenant::equals);
	}

	/**
	 * 작업 스케줄의 최근 실행 시점이다.
	 *
	 * @param startedAt  시작 시각; 실행 전에는 {@code null}
	 * @param finishedAt 종료 시각; 실행 중이거나 실행 전에는 {@code null}
	 * @author changyeob lee(surisuri)
	 * @version 1.0 2026-11-03
	 */
	public record ScheduleSnapshot(Instant startedAt, Instant finishedAt)
	{
	}

	/**
	 * 지정된 테넌트의 대상을 한 차례 처리하고 호출 전 문맥을 복원한다.
	 * 개별 대상 실패는 로그에 기록하고 다른 대상의 처리를 계속한다.
	 *
	 * @param tenant 처리할 테넌트 식별자
	 * @throws IllegalArgumentException 테넌트 식별자가 비었거나 너무 긴 경우
	 * @throws IllegalStateException    병렬 작업 대기 중 스레드가 중단된 경우
	 */
	public void runTenantOnce(String tenant)
	{
		if(tenant == null || tenant.isBlank() || tenant.length() > 128)
		{
			throw new IllegalArgumentException("invalid tenant");
		}
		var previousTenant = TenantContext.currentTenantId();
		TenantContext.set(tenant);
		try
		{
			// DB due-work 후보와 별개로 일부 대상을 순환 점검한다. Redis 상태는 SQL 후보 조건으로
			// 관측할 수 없으므로, 고정 크기 페이지로 검사해 건강한 대상의 유실도 결국 발견한다.
			Set<String> scanned;
			try
			{
				scanned = new HashSet<>(runIntegrityScanPage(tenant));
			}
			catch(IntegrityScanPageDeferredException exception)
			{
				if(Thread.currentThread().isInterrupted())
				{
					return;
				}
				log.warn("Queue integrity scan page deferred: eventId={}, failureType={}", UUID.randomUUID(),
						 exception.getCause().getClass().getSimpleName());
				scanned = new HashSet<>(exception.targets());
			}
			catch(RuntimeException exception)
			{
				if(Thread.currentThread().isInterrupted())
				{
					return;
				}
				// 순환 검사 실패는 커서를 전진시키지 않고 다음 작업자 회차에서 재시도한다.
				// 별도 DB due-work 경로는 Redis 스캔 장애 때문에 중단하지 않는다.
				log.warn("Queue integrity scan page deferred: eventId={}, failureType={}", UUID.randomUUID(),
						 exception.getClass().getSimpleName());
				scanned = new HashSet<>();
			}
			String afterTarget = "";
			while(true)
			{
				List<String> targets = recovery.workerCandidates(afterTarget, TARGET_PAGE_SIZE, healthRefreshLeadMillis,
																 autoPromote && admissions.canIssueCode());
				if(targets.isEmpty())
				{
					return;
				}
				List<String> remaining = targets.stream().filter(scanned::add).toList();
				if(!remaining.isEmpty())
				{
					processTargets(tenant, remaining);
				}
				if(targets.size() < TARGET_PAGE_SIZE)
				{
					return;
				}
				afterTarget = targets.get(targets.size() - 1);
			}
		}
		finally
		{
			TenantContext.clear();
			previousTenant.ifPresent(TenantContext::set);
		}
	}

	/**
	 * 한 번에 한 분산 worker만 소유하는 무결성 페이지를 검사하고 커서를 저장한다.
	 *
	 * @param tenant 검사할 테넌트
	 * @return 검사한 대상 식별자 집합; 임대가 없거나 대상이 없으면 빈 집합
	 * @throws IntegrityScanPageDeferredException 페이지 전체를 검증할 수 없거나 커서 커밋에 실패한 경우
	 */
	private Set<String> runIntegrityScanPage(String tenant)
	{
		String ownerId = UUID.randomUUID().toString();
		var claimed = recovery.claimIntegrityScanCursor(ownerId, INTEGRITY_SCAN_LEASE_MILLIS);
		if(claimed.isEmpty())
		{
			return Set.of();
		}
		boolean released = false;
		try
		{
			String afterTarget = claimed.orElseThrow();
			List<String> targets = recovery.targetPage(afterTarget, INTEGRITY_SCAN_PAGE_SIZE);
			if(targets.isEmpty() && !afterTarget.isEmpty())
			{
				afterTarget = "";
				targets = recovery.targetPage(afterTarget, INTEGRITY_SCAN_PAGE_SIZE);
			}
			Set<String> scanned = new HashSet<>(targets);
			try
			{
				if(!targets.isEmpty())
				{
					processTargets(tenant, targets, true);
				}
				String nextCursor = targets.size() < INTEGRITY_SCAN_PAGE_SIZE || targets.isEmpty() ? "" : targets.get(
						targets.size() - 1);
				if(!recovery.completeIntegrityScanCursor(ownerId, nextCursor))
				{
					throw new IllegalStateException("integrity scan lease was lost before cursor commit");
				}
			}
			catch(IntegrityScanPageDeferredException exception)
			{
				throw exception;
			}
			catch(RuntimeException exception)
			{
				// 같은 회차의 due-work에서 실패 페이지를 다시 처리하면 잠긴 outbox와 재경합할 수 있다.
				// 커서는 유지하고 다음 회차에 페이지 전체를 다시 검사한다.
				throw new IntegrityScanPageDeferredException(scanned, exception);
			}
			released = true;
			return scanned;
		}
		finally
		{
			if(!released)
			{
				recovery.releaseIntegrityScanCursor(ownerId);
			}
		}
	}

	/**
	 * 한 페이지의 대상을 설정된 병렬도 안에서 처리한다.
	 *
	 * @param tenant  처리할 테넌트 식별자
	 * @param targets 식별자 순서로 조회한 처리 후보
	 */
	private void processTargets(String tenant, List<String> targets)
	{
		processTargets(tenant, targets, false);
	}

	/**
	 * 검사 페이지는 모든 대상이 성공해야 cursor를 전진시킨다.
	 *
	 * @param tenant      처리할 테넌트 식별자
	 * @param targets     식별자 순서로 조회한 대상
	 * @param failOnError 대상 실패를 호출자에게 전달할지 여부
	 * @throws IllegalStateException failOnError가 true이고 대상 처리가 실패한 경우
	 */
	private void processTargets(String tenant, List<String> targets, boolean failOnError)
	{
		Map<String, per.surisuri.trafficgate.domain.queue.QueueWorkerSnapshot> snapshots;
		try
		{
			snapshots = new HashMap<>();
			for(var snapshot : recovery.checkClockSnapshots(targets, true))
			{
				snapshots.put(snapshot.targetId(), snapshot);
			}
		}
		catch(RuntimeException batchFailure)
		{
			if(failOnError)
			{
				throw new IntegrityScanPageDeferredException(Set.of(), batchFailure);
			}
			log.warn("Queue worker batch snapshot failed; falling back to target checks: eventId={}, failureType={}",
					 UUID.randomUUID(), batchFailure.getClass().getSimpleName());
			processTargetsIndividually(tenant, targets, failOnError);
			return;
		}
		if(failOnError && !snapshots.keySet().containsAll(targets))
		{
			throw new IntegrityScanPageDeferredException(Set.of(), new IllegalStateException(
					"integrity scan skipped one or more locked targets"));
		}
		// 모든 배치 행이 생략된 경우(예: 모든 대상 잠금이 경합 중)는 기존 개별 경로로 재시도해
		// 일시적인 잠금 경합 하나가 작업자 회차 전체를 굶기지 않도록 한다.
		if(snapshots.isEmpty())
		{
			if(failOnError)
			{
				throw new IntegrityScanPageDeferredException(Set.of(), new IllegalStateException(
						"integrity scan did not verify any target"));
			}
			processTargetsIndividually(tenant, targets, failOnError);
			return;
		}
		List<String> checkedTargets = targets.stream().filter(snapshots::containsKey).toList();
		Set<String> attemptedTargets = java.util.concurrent.ConcurrentHashMap.newKeySet();
		if(parallelism == 1 || checkedTargets.size() < 2)
		{
			for(String target : checkedTargets)
			{
				var snapshot = snapshots.get(target);
				if(failOnError)
				{
					attemptedTargets.add(target);
					try
					{
						process(target, snapshot);
					}
					catch(RuntimeException exception)
					{
						throw new IntegrityScanPageDeferredException(attemptedTargets, exception);
					}
				}
				else
				{
					processTarget(target, snapshot);
				}
			}
			return;
		}
		CompletionService<Void> completed = new ExecutorCompletionService<>(targetWorkers);
		List<Future<Void>> pending = new ArrayList<>();
		Map<Future<Void>, TargetTaskCompletion> taskCompletions = new HashMap<>();
		Object taskStartLock = new Object();
		AtomicBoolean pageFailed = new AtomicBoolean();
		RuntimeException taskFailure = null;
		try
		{
			for(String target : checkedTargets)
			{
				while(pending.size() >= parallelism * 4)
				{
					awaitOne(completed, pending, failOnError);
				}
				TargetTaskCompletion taskCompletion = new TargetTaskCompletion();
				Future<Void> future = completed.submit(() ->
													   {
														   if(!taskCompletion.begin())
														   {
															   return null;
														   }
														   try
														   {
															   if(TenantContext.currentTenantId().isPresent())
															   {
																   log.warn(
																		   "Queue worker rejected contaminated thread: eventId={}",
																		   UUID.randomUUID());
																   throw new IllegalStateException(
																		   "queue worker thread has tenant context");
															   }
															   TenantContext.set(tenant);
															   if(failOnError)
															   {
																   synchronized(taskStartLock)
																   {
																	   if(pageFailed.get())
																	   {
																		   return null;
																	   }
																	   attemptedTargets.add(target);
																   }
															   }
															   var snapshot = snapshots.get(target);
															   if(failOnError)
															   {
																   process(target, snapshot);
															   }
															   else
															   {
																   processTarget(target, snapshot);
															   }
														   }
														   catch(RuntimeException exception)
														   {
															   if(failOnError)
															   {
																   synchronized(taskStartLock)
																   {
																	   pageFailed.set(true);
																   }
															   }
															   throw exception;
														   }
														   finally
														   {
															   TenantContext.clear();
															   taskCompletion.finish();
														   }
														   return null;
													   });
				pending.add(future);
				taskCompletions.put(future, taskCompletion);
			}
			while(!pending.isEmpty())
			{
				awaitOne(completed, pending, failOnError);
			}
		}
		catch(RuntimeException exception)
		{
			if(failOnError)
			{
				synchronized(taskStartLock)
				{
					pageFailed.set(true);
				}
			}
			taskFailure = exception;
		}
		catch(InterruptedException exception)
		{
			if(failOnError)
			{
				synchronized(taskStartLock)
				{
					pageFailed.set(true);
				}
			}
			Thread.currentThread().interrupt();
			taskFailure = new IllegalStateException("queue worker interrupted", exception);
		}
		finally
		{
			cancelAndAwait(pending, taskCompletions);
		}
		if(taskFailure != null)
		{
			if(failOnError)
			{
				throw new IntegrityScanPageDeferredException(attemptedTargets, taskFailure);
			}
			throw taskFailure;
		}
	}

	/**
	 * 배치 SQL 장애 시 기존 대상별 격리 경로로 처리한다.
	 *
	 * @param tenant      검증된 테넌트 식별자
	 * @param targets     대상 식별자 목록
	 * @param failOnError 처리 실패를 호출자에게 전달할지 여부
	 */
	private void processTargetsIndividually(String tenant, List<String> targets, boolean failOnError)
	{
		if(parallelism == 1 || targets.size() < 2)
		{
			for(String target : targets)
			{
				if(failOnError)
				{
					process(target);
				}
				else
				{
					processTarget(target);
				}
			}
			return;
		}
		CompletionService<Void> completed = new ExecutorCompletionService<>(targetWorkers);
		List<Future<Void>> pending = new ArrayList<>();
		Map<Future<Void>, TargetTaskCompletion> taskCompletions = new HashMap<>();
		try
		{
			for(String target : targets)
			{
				while(pending.size() >= parallelism * 4)
				{
					awaitOne(completed, pending, failOnError);
				}
				TargetTaskCompletion taskCompletion = new TargetTaskCompletion();
				Future<Void> future = completed.submit(() ->
													   {
														   if(!taskCompletion.begin())
														   {
															   return null;
														   }
														   try
														   {
															   if(TenantContext.currentTenantId().isPresent())
															   {
																   throw new IllegalStateException(
																		   "queue worker thread has tenant context");
															   }
															   TenantContext.set(tenant);
															   if(failOnError)
															   {
																   process(target);
															   }
															   else
															   {
																   processTarget(target);
															   }
														   }
														   finally
														   {
															   TenantContext.clear();
															   taskCompletion.finish();
														   }
														   return null;
													   });
				pending.add(future);
				taskCompletions.put(future, taskCompletion);
			}
			while(!pending.isEmpty())
			{
				awaitOne(completed, pending, failOnError);
			}
		}
		catch(InterruptedException exception)
		{
			Thread.currentThread().interrupt();
			throw new IllegalStateException("queue worker interrupted", exception);
		}
		finally
		{
			cancelAndAwait(pending, taskCompletions);
		}
	}

	/**
	 * 대상 처리를 실행하고 실패 유형을 기록한다.
	 *
	 * @param target 처리할 대상 식별자
	 */
	private void processTarget(String target)
	{
		try
		{
			process(target);
		}
		catch(RuntimeException exception)
		{
			log.warn("Queue worker target processing failed: eventId={}, failureType={}", UUID.randomUUID(),
					 exception.getClass().getSimpleName());
		}
	}

	/**
	 * 배치 시계 스냅샷으로 대상을 처리하고 실패를 격리한다.
	 *
	 * @param target   처리할 대상 식별자
	 * @param snapshot 배치에서 읽은 복구 상태와 outbox 정보
	 */
	private void processTarget(String target, per.surisuri.trafficgate.domain.queue.QueueWorkerSnapshot snapshot)
	{
		try
		{
			process(target, snapshot);
		}
		catch(RuntimeException exception)
		{
			log.warn("Queue worker target processing failed: eventId={}, failureType={}", UUID.randomUUID(),
					 exception.getClass().getSimpleName());
		}
	}

	/**
	 * 완료된 대상 작업 하나를 대기 목록에서 제거한다.
	 *
	 * @param completed 작업 완료 큐
	 * @param pending   대기 중인 작업 목록
	 * @throws InterruptedException 완료를 기다리다 중단됐을 때
	 */
	private static void awaitOne(CompletionService<Void> completed, List<Future<Void>> pending)
			throws InterruptedException
	{
		awaitOne(completed, pending, false);
	}

	/**
	 * 완료된 대상 작업 하나를 대기 목록에서 제거한다.
	 *
	 * @param completed   작업 완료 큐
	 * @param pending     대기 중인 작업
	 * @param failOnError 작업 실패를 호출자에게 전달할지 여부
	 * @throws InterruptedException  대기 중 중단된 경우
	 * @throws IllegalStateException failOnError가 true이고 작업이 실패한 경우
	 */
	private static void awaitOne(CompletionService<Void> completed, List<Future<Void>> pending, boolean failOnError)
			throws InterruptedException
	{
		Future<Void> future = completed.take();
		pending.remove(future);
		try
		{
			future.get();
		}
		catch(ExecutionException exception)
		{
			log.warn("Queue worker task failed: eventId={}, failureType={}", UUID.randomUUID(),
					 exception.getCause().getClass().getSimpleName());
			if(failOnError)
			{
				throw new IllegalStateException("integrity scan target failed", exception.getCause());
			}
		}
	}

	/**
	 * 실패로 중단한 작업에 취소를 전달하고 테넌트 문맥 정리가 끝날 때까지 기다린다.
	 *
	 * @param pending     중단 전에 완료되지 않은 작업
	 * @param completions 작업 스레드별 정리 완료 상태
	 */
	private static void cancelAndAwait(List<Future<Void>> pending, Map<Future<Void>, TargetTaskCompletion> completions)
	{
		boolean interrupted = Thread.interrupted();
		for(Future<Void> future : pending)
		{
			TargetTaskCompletion completion = completions.get(future);
			if(completion != null)
			{
				completion.cancelBeforeStart();
			}
			future.cancel(true);
		}
		for(TargetTaskCompletion completion : completions.values())
		{
			boolean finished = false;
			while(!finished)
			{
				try
				{
					finished = completion.await(30, TimeUnit.SECONDS);
					if(!finished)
					{
						log.warn("Queue worker task cleanup is still pending: eventId={}", UUID.randomUUID());
						pending.forEach(future -> future.cancel(true));
					}
				}
				catch(InterruptedException exception)
				{
					interrupted = true;
					pending.forEach(future -> future.cancel(true));
				}
			}
		}
		if(interrupted)
		{
			Thread.currentThread().interrupt();
		}
	}

	/**
	 * 작업 스레드 취소와 테넌트 문맥 정리 완료를 연결한다.
	 *
	 * @author changyeob lee(surisuri)
	 * @version 1.0 2026-11-22
	 */
	private static final class TargetTaskCompletion
	{
		/**
		 * 작업 스레드의 문맥 정리 완료 신호.
		 */
		private final java.util.concurrent.CountDownLatch finished = new java.util.concurrent.CountDownLatch(1);
		/**
		 * 작업이 실행을 시작했는지 여부.
		 */
		private boolean started;
		/**
		 * 작업 시작 전에 취소되었는지 여부.
		 */
		private boolean cancelledBeforeStart;

		/**
		 * 취소 전에 작업이 시작될 수 있는지 원자적으로 결정한다.
		 *
		 * @return 작업 실행을 시작할 수 있으면 {@code true}
		 */
		private synchronized boolean begin()
		{
			if(cancelledBeforeStart)
			{
				return false;
			}
			started = true;
			return true;
		}

		/**
		 * 실행 전 취소된 작업이 완료 대기를 막지 않게 표시한다.
		 */
		private synchronized void cancelBeforeStart()
		{
			if(!started)
			{
				cancelledBeforeStart = true;
				finished.countDown();
			}
		}

		/**
		 * 테넌트 문맥 정리가 끝난 작업을 완료 처리한다.
		 */
		private void finish()
		{
			finished.countDown();
		}

		/**
		 * 작업의 문맥 정리 완료를 제한 시간 동안 기다린다.
		 *
		 * @param timeout 대기 제한값
		 * @param unit    제한값의 시간 단위
		 * @return 제한 시간 안에 정리되었으면 {@code true}
		 * @throws InterruptedException 대기 중 스레드가 중단된 경우
		 */
		private boolean await(long timeout, TimeUnit unit) throws InterruptedException
		{
			return finished.await(timeout, unit);
		}
	}

	/**
	 * 대상 처리 스레드의 종료를 기다리고 필요하면 중단한다.
	 */
	@PreDestroy
	public void stop()
	{
		targetWorkers.shutdown();
		try
		{
			if(!targetWorkers.awaitTermination(5, TimeUnit.SECONDS))
			{
				targetWorkers.shutdownNow();
			}
		}
		catch(InterruptedException exception)
		{
			targetWorkers.shutdownNow();
			Thread.currentThread().interrupt();
		}
	}

	/**
	 * 대상의 시각, Redis 투영과 입장 작업을 순서대로 처리한다.
	 *
	 * @param target 처리할 대상 식별자
	 */
	private void process(String target)
	{
		var checked = recovery.checkClockSnapshot(target, true);
		if(checked.isEmpty())
		{
			return;
		}
		process(target,
				new per.surisuri.trafficgate.domain.queue.QueueWorkerSnapshot(target, checked.orElseThrow(), true));
	}

	/**
	 * 사전 점검 스냅샷에 따라 대상 상태를 안전하게 갱신한다.
	 *
	 * @param target         처리할 대상 식별자
	 * @param workerSnapshot 사전 점검 결과
	 */
	private void process(String target, per.surisuri.trafficgate.domain.queue.QueueWorkerSnapshot workerSnapshot)
	{
		// 이 값은 분기에만 쓴다. 후속 반영과 상태 전환은 각 서비스가 새 트랜잭션에서 다시 잠그고 검증한다.
		RecoverySnapshot snapshot = workerSnapshot.recovery();
		if(snapshot.state() == ETargetGuardState.REDIS_BLOCKED)
		{
			// 기존 설정은 새 불확실 장애의 처리 방식을 정한다. REDIS_BLOCKED 대상은 언제나
			// 동일한 비파괴 정합성 증명으로만 재개한다.
			try
			{
				for(int i = 0; i < 100; i++)
				{
					if(recovery.reconcileRedisBlock(target, snapshot.epoch()))
					{
						return;
					}
				}
			}
			catch(QueueProjectionUnavailableException exception)
			{
				warnBlockedRedisRetry();
			}
			return;
		}
		if(snapshot.state() == ETargetGuardState.RUNNING)
		{
			try
			{
				boolean caughtUp = false;
				if(!workerSnapshot.outboxPending())
				{
					caughtUp = true;
				}
				else
				{
					for(int i = 0; i < 100; i++)
					{
						if(!coordinator.dispatchNext(target))
						{
							caughtUp = true;
							break;
						}
					}
				}
				if(!caughtUp)
				{
					return;
				}
				if(recovery.refreshHealth(target, autoPromote && admissions.canIssueCode())
						== EQueueHealthRefresh.NO_DUE_WORK)
				{
					return;
				}
			}
			catch(QueueProjectionUnavailableException exception)
			{
				// 전송 실패만으로 Redis 투영의 정합성을 판단할 수 없다.
				// 복구가 증명될 때까지 이 세대를 차단하고 outbox를 보존한다.
				blockForUncertainFailure(target, snapshot, exception);
				return;
			}
			catch(TransientDataAccessException |
				  CannotCreateTransactionException |
				  TransactionTimedOutException |
				  QueueSynchronizationPendingException exception)
			{
				// 잠금·트랜잭션 경합만으로는 Redis 유실을 단정하지 않는다.
				throw exception;
			}
			catch(RuntimeException exception)
			{
				if(exception instanceof QueueProjectionInconsistentException)
				{
					// 이 투영 검사보다 앞선 시계 확인이 DB 차단을 설정했다.
					// REDIS_BLOCKED에서 확인된 불일치를 다시 검사하고, 차단 상태의 증거가
					// 빈 대기열 초기화를 허용하지 않는 한 기존 세대와 대기열을 보존한다.
					if(!recovery.blockRedis(target, snapshot.epoch()))
					{
						return;
					}
					for(int i = 0; i < 100; i++)
					{
						if(recovery.reconcileRedisBlock(target, snapshot.epoch()))
						{
							break;
						}
					}
					snapshot = recovery.snapshot(target);
				}
				else
				{
					// 분류되지 않은 실패는 Redis가 작업을 적용한 뒤 응답만 잃은 경우일 수 있다.
					// 차단된 세대를 보존하고 이후 정합성 증거로 조정한다.
					blockForUncertainFailure(target, snapshot, exception);
					return;
				}
			}
		}
		for(int i = 0; i < 4; i++)
		{
			snapshot = recovery.snapshot(target);
			if(snapshot.state() != ETargetGuardState.RECOVERING)
			{
				if(snapshot.state() == ETargetGuardState.RUNNING)
				{
					admissions.expireDue(target);
					if(autoPromote && admissions.canIssueCode())
					{
						promoteWaiting(target);
					}
				}
				return;
			}
			RecoverySnapshot initialization = recovery.advanceRecovery(target);
			if(initialization != null)
			{
				recovery.initialize(target, initialization);
			}
		}
	}

	/**
	 * 연결 불가 상태에서의 재시도는 유지하면서 Gate당 경고를 제한한다.
	 */
	private void warnBlockedRedisRetry()
	{
		blockedRedisRetryFailures.incrementAndGet();
		long now = System.nanoTime(), previous = lastBlockedRedisWarning.get();
		if((previous == 0 || now - previous >= TimeUnit.SECONDS.toNanos(30)) && lastBlockedRedisWarning.compareAndSet(
				previous, now))
		{
			long failures = blockedRedisRetryFailures.getAndSet(0);
			log.warn("Queue blocked reconciliation unavailable: eventId={}, observedFailures={}", UUID.randomUUID(),
					 failures);
		}
	}

	/**
	 * 불확실한 장애에서 같은 세대의 대상 차단을 시도한다.
	 *
	 * @param target    처리할 대상 식별자
	 * @param snapshot  관찰한 복구 상태
	 * @param exception 관찰한 장애
	 */
	private void blockForUncertainFailure(String target, RecoverySnapshot snapshot, RuntimeException exception)
	{
		if(recovery.blockRedis(target, snapshot.epoch()))
		{
			log.warn("Queue target blocked after uncertain failure: eventId={}, failureType={}", UUID.randomUUID(),
					 exception.getClass().getSimpleName());
		}
	}

	/**
	 * 정해진 횟수까지 대기 방문자를 승격하고 투영한다.
	 *
	 * @param target 처리할 대상 식별자
	 */
	private void promoteWaiting(String target)
	{
		for(int i = 0; i < 100; i++)
		{
			if(coordinator.promoteNext(target).isEmpty())
			{
				return;
			}
			coordinator.dispatchNext(target);
		}
	}

	/**
	 * 무결성 페이지 실패와 같은 회차에서 재시도하지 않을 대상들을 전달한다.
	 *
	 * @author changyeob lee(surisuri)
	 * @version 1.0 2026-11-15
	 */
	private static final class IntegrityScanPageDeferredException extends IllegalStateException
	{
		/**
		 * 실패한 페이지의 대상 식별자.
		 */
		private final Set<String> targets;

		/**
		 * 스캔 커서는 유지하고 이미 시도한 대상의 같은 회차 중복 처리를 막는다.
		 *
		 * @param targets 실패 이전에 실제 처리 작업을 시작한 대상
		 * @param cause   페이지 처리를 중단한 원인
		 */
		IntegrityScanPageDeferredException(Set<String> targets, RuntimeException cause)
		{
			super("queue integrity scan page deferred", cause);
			this.targets = Set.copyOf(targets);
		}

		/**
		 * @return 다음 worker 회차에서 재시도할 대상 집합
		 */
		Set<String> targets()
		{
			return targets;
		}
	}
}
