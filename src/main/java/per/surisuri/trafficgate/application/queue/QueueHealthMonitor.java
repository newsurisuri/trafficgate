/*
 * @(#)QueueHealthMonitor.java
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
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.stereotype.Component;
import per.surisuri.trafficgate.common.tenant.TenantContext;
import per.surisuri.trafficgate.domain.queue.QueueProjectionInconsistentException;
import per.surisuri.trafficgate.domain.queue.QueueProjectionUnavailableException;

import java.time.Instant;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

/**
 * 기한이 가까운 대상을 제한된 별도 작업으로 확인한다.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-05
 */
@Component
public class QueueHealthMonitor
{
	/**
	 * 운영 이벤트와 실패 유형을 기록하는 로거.
	 */
	private static final Logger LOG = LoggerFactory.getLogger(QueueHealthMonitor.class);
	/**
	 * 한 차례 실행에서 확인할 테넌트 수 상한.
	 */
	private static final int MAX_TENANTS_PER_TICK = 32;
	/**
	 * 대기열 건강 확인과 복구 서비스.
	 */
	private final QueueRecoveryService recovery;
	/**
	 * 건강 확인 대상 테넌트 목록.
	 */
	private final List<String> tenants;
	/**
	 * 독립 건강 모니터 사용 여부.
	 */
	private final boolean enabled;
	/**
	 * 한 번에 조회할 대상 수 제한.
	 */
	private final int batchSize;
	/**
	 * 건강 기한 전에 갱신할 시간(밀리초).
	 */
	private final int leadMillis;
	/**
	 * 독립 건강 모니터 실행 간격(밀리초).
	 */
	private final long delayMillis;
	/**
	 * 주기적 건강 확인 발송 실행기.
	 */
	private final ScheduledExecutorService scheduler;
	/**
	 * 건강 확인을 실행하는 제한된 작업자 풀.
	 */
	private final ThreadPoolExecutor workers;
	/**
	 * 건강 확인 작업의 지표 집계기.
	 */
	private final QueueHealthMetrics metrics;
	/**
	 * 현재 대기 또는 실행 중인 테넌트별 대상.
	 */
	private final Set<Target> inFlight = ConcurrentHashMap.newKeySet();
	/**
	 * 테넌트별 다음 후보 조회 위치.
	 */
	private final Map<String, String> cursors = new ConcurrentHashMap<>();
	/**
	 * 마지막 건강 확인 실패 경고의 단조 시각.
	 */
	private final AtomicLong lastWarning = new AtomicLong();
	/**
	 * 마지막 작업 포화 경고의 단조 시각.
	 */
	private final AtomicLong lastSaturationWarning = new AtomicLong();
	/**
	 * 마지막 지표 기록의 단조 시각.
	 */
	private final AtomicLong lastMetricsReport = new AtomicLong(System.nanoTime());
	/**
	 * 이 프로세스의 모니터 인스턴스 식별자.
	 */
	private final UUID instanceId = UUID.randomUUID();
	/**
	 * 지표 집계를 시작한 시각.
	 */
	private final Instant metricsSince = Instant.now();
	/**
	 * 마지막 건강 확인 발송 시각.
	 */
	private final AtomicReference<Instant> lastDispatchAt = new AtomicReference<>();
	/**
	 * 다음에 확인할 테넌트 목록의 위치.
	 */
	private int nextTenant;
	/**
	 * 모니터 종료 여부.
	 */
	private volatile boolean stopped;
	/**
	 * 모니터 시작 여부.
	 */
	private volatile boolean started;

	/**
	 * 제한된 건강 확인 작업자를 구성한다.
	 *
	 * @param recovery                   대상 시각과 건강 상태를 확인하는 서비스
	 * @param tenantSetting              확인할 테넌트 목록(쉼표 구분)
	 * @param enabled                    애플리케이션 준비 후 자동 실행 여부
	 * @param parallelism                동시 실행 작업 수
	 * @param maxPending                 실행 및 대기 작업 합계 상한
	 * @param batchSize                  테넌트별 후보 조회 상한
	 * @param leadMillis                 건강 기한보다 미리 확인할 시간
	 * @param delayMillis                조회 완료 후 다음 조회까지 대기 시간
	 * @param preserveOnRedisUnavailable 이전 설정과의 호환을 위해 유지하며 복구 안전성은 이 값에 의존하지 않는다
	 * @throws IllegalArgumentException 설정이 허용 범위를 벗어난 경우
	 */
	@Autowired
	public QueueHealthMonitor(QueueRecoveryService recovery, @Value("${trafficgate.worker.tenants:}") String tenantSetting, @Value("${trafficgate.health-monitor.enabled:true}") boolean enabled, @Value("${trafficgate.health-monitor.parallelism:4}") int parallelism, @Value("${trafficgate.health-monitor.max-pending:128}") int maxPending, @Value("${trafficgate.health-monitor.batch-size:64}") int batchSize, @Value("${trafficgate.health-monitor.lead-ms:2000}") int leadMillis, @Value("${trafficgate.health-monitor.delay-ms:200}") long delayMillis, @Value("${trafficgate.worker.preserve-on-redis-unavailable:false}") boolean preserveOnRedisUnavailable)
	{
		if(parallelism < 1 || parallelism > 8 || maxPending < parallelism || maxPending > 1024 || batchSize < 1
				|| batchSize > 256 || leadMillis < 0 || leadMillis > 10000 || delayMillis < 50 || delayMillis > 5000)
		{
			throw new IllegalArgumentException("invalid health monitor configuration");
		}
		this.recovery = recovery;
		this.enabled = enabled;
		this.batchSize = batchSize;
		this.leadMillis = leadMillis;
		this.delayMillis = delayMillis;
		this.tenants = Arrays.stream(tenantSetting.split(",")).map(String::trim).filter(value -> !value.isEmpty()).distinct().toList();
		if(tenants.stream().anyMatch(value -> value.length() > 128))
		{
			throw new IllegalArgumentException("invalid tenant");
		}
		AtomicInteger threadNumber = new AtomicInteger();
		this.scheduler = Executors.newSingleThreadScheduledExecutor(task ->
																	{
																		Thread thread = new Thread(task, "trafficgate-health-dispatcher");
																		thread.setDaemon(true);
																		return thread;
																	});
		this.workers = new ThreadPoolExecutor(parallelism, parallelism, 0, TimeUnit.MILLISECONDS, new ArrayBlockingQueue<>(maxPending), task ->
		{
			Thread thread = new Thread(task, "trafficgate-health-worker-" + threadNumber.incrementAndGet());
			thread.setDaemon(true);
			return thread;
		});
		this.metrics = new QueueHealthMetrics(maxPending);
	}

	/**
	 * 직접 생성하는 시험과 도구에서 기본 복구 정책으로 건강 모니터를 구성한다.
	 *
	 * @param recovery      대상 건강을 확인하고 갱신할 복구 서비스
	 * @param tenantSetting 감시할 쉼표 구분 테넌트 목록
	 * @param enabled       애플리케이션 준비 후 주기 실행 여부
	 * @param parallelism   동시에 검사할 테넌트 수
	 * @param maxPending    대기 작업의 최대 개수
	 * @param batchSize     페이지당 후보 대상 수
	 * @param leadMillis    건강 기한 전에 후보로 조회할 시간(밀리초)
	 * @param delayMillis   주기 실행 사이의 지연 시간(밀리초)
	 */
	public QueueHealthMonitor(QueueRecoveryService recovery, String tenantSetting, boolean enabled, int parallelism, int maxPending, int batchSize, int leadMillis, long delayMillis)
	{
		this(recovery, tenantSetting, enabled, parallelism, maxPending, batchSize, leadMillis, delayMillis, false);
	}

	/**
	 * 애플리케이션이 준비된 뒤 자동 검사를 한 번만 시작한다.
	 */
	@EventListener(ApplicationReadyEvent.class)
	public synchronized void start()
	{
		if(enabled && !tenants.isEmpty() && !stopped && !started)
		{
			started = true;
			scheduler.scheduleWithFixedDelay(this::runOnceSafely, 0, delayMillis, TimeUnit.MILLISECONDS);
		}
	}

	/**
	 * 한 번에 제한된 대상만 조회하고 테넌트 시작 순서를 바꾸며 호출 전 문맥을 복원한다.
	 */
	public synchronized void runOnce()
	{
		if(stopped || tenants.isEmpty())
		{
			return;
		}
		if(metrics.available() == 0)
		{
			warnSaturation();
			return;
		}
		int tenantLimit = Math.min(tenants.size(), MAX_TENANTS_PER_TICK);
		for(int offset = 0; offset < tenantLimit && metrics.available() > 0; offset++)
		{
			String tenant = tenants.get(nextTenant);
			nextTenant = (nextTenant + 1) % tenants.size();
			var previousTenant = TenantContext.currentTenantId();
			try
			{
				TenantContext.set(tenant);
				int limit = Math.min(batchSize, metrics.available());
				String cursor = cursors.getOrDefault(tenant, "");
				List<String> candidates = recovery.healthCandidates(cursor, limit, leadMillis);
				if(candidates.isEmpty() && !cursor.isEmpty())
				{
					cursor = "";
					candidates = recovery.healthCandidates(cursor, limit, leadMillis);
				}
				for(String target : candidates)
				{
					cursor = target;
					submit(new Target(tenant, target));
				}
				cursors.put(tenant, cursor);
			}
			catch(RuntimeException exception)
			{
				metrics.dispatchFailed();
				warn(exception);
			}
			finally
			{
				TenantContext.clear();
				previousTenant.ifPresent(TenantContext::set);
			}
		}
		if(metrics.available() == 0)
		{
			warnSaturation();
		}
	}

	/**
	 * 한 차례 검사를 실행하고 실패를 기록한 뒤 주기적 지표를 보고한다.
	 */
	private void runOnceSafely()
	{
		lastDispatchAt.set(Instant.now());
		try
		{
			if(TenantContext.currentTenantId().isPresent())
			{
				metrics.dispatchFailed();
				LOG.warn("Health monitor rejected contaminated dispatcher: eventId={}", UUID.randomUUID());
				return;
			}
			runOnce();
		}
		catch(RuntimeException exception)
		{
			metrics.dispatchFailed();
			warn(exception);
		}
		finally
		{
			TenantContext.clear();
			reportPeriodically();
		}
	}

	/**
	 * 중복과 용량을 확인한 후 대상의 건강 확인 작업을 제출한다.
	 *
	 * @param target 확인할 테넌트와 대상
	 */
	private void submit(Target target)
	{
		if(!inFlight.add(target))
		{
			metrics.duplicate();
			return;
		}
		if(!metrics.reserve())
		{
			inFlight.remove(target);
			return;
		}
		try
		{
			workers.execute(new HealthTask(target));
		}
		catch(RejectedExecutionException exception)
		{
			inFlight.remove(target);
			metrics.rejected();
			if(!stopped)
			{
				warn(exception);
			}
		}
	}

	/**
	 * 현재 인증된 단일 테넌트 관리자에게만 이 Gate의 합산 지표를 제공한다.
	 *
	 * @return 조회 가능 여부와 허용된 경우의 지표
	 */
	public AdminView forCurrentAdmin()
	{
		String tenant = TenantContext.requireTenantId();
		if(tenants.size() != 1 || !tenants.get(0).equals(tenant))
		{
			return new AdminView(false, null);
		}
		return new AdminView(true, snapshot());
	}

	/**
	 * @return 현재 인스턴스의 건강 확인 작업 지표
	 */
	private MonitorSnapshot snapshot()
	{
		var value = metrics.snapshot();
		return new MonitorSnapshot(instanceId, metricsSince, enabled, started
				&& !stopped, lastDispatchAt.get(), value.capacity(), value.pending(), value.running(), value.peakPending(), value.submitted(), value.completed(), value.refreshed(), value.notRefreshed(), value.clockSkipped(), value.failed(), value.dispatchFailures(), value.rejected(), value.cancelled(), value.duplicates(), value.saturationEvents(), TimeUnit.NANOSECONDS.toMillis(value.saturationNanos()), TimeUnit.NANOSECONDS.toMillis(value.currentSaturationNanos()), value.saturated());
	}

	/**
	 * 지정된 간격이 지나면 누적 지표를 기록한다.
	 */
	private void reportPeriodically()
	{
		long now = System.nanoTime(), previous = lastMetricsReport.get();
		if(now - previous >= TimeUnit.SECONDS.toNanos(30) && lastMetricsReport.compareAndSet(previous, now))
		{
			logMetrics("periodic");
		}
	}

	/**
	 * 현재 누적 지표를 운영 로그에 기록한다.
	 *
	 * @param phase 지표를 기록하는 실행 단계
	 */
	private void logMetrics(String phase)
	{
		MonitorSnapshot value = snapshot();
		LOG.info("Health monitor metrics: phase={}, instanceId={}, since={}, capacity={}, pending={}, running={}, peakPending={}, submitted={}, completed={}, refreshed={}, notRefreshed={}, clockSkipped={}, failed={}, dispatchFailures={}, rejected={}, cancelled={}, duplicates={}, saturationEvents={}, saturationMillis={}, currentSaturationMillis={}, saturated={}", phase, value.instanceId(), value.since(), value.capacity(), value.pending(), value.runningTasks(), value.peakPending(), value.submitted(), value.completed(), value.refreshed(), value.notRefreshed(), value.clockSkipped(), value.failed(), value.dispatchFailures(), value.rejected(), value.cancelled(), value.duplicates(), value.saturationEvents(), value.saturationMillis(), value.currentSaturationMillis(), value.saturated());
	}

	/**
	 * 건강 확인 실패 유형을 제한된 빈도로 기록한다.
	 *
	 * @param exception 발생한 실행 오류
	 */
	private void warn(RuntimeException exception)
	{
		long now = System.nanoTime(), previous = lastWarning.get();
		if(now - previous >= TimeUnit.SECONDS.toNanos(5) && lastWarning.compareAndSet(previous, now))
		{
			LOG.warn("Health monitor check failed: eventId={}, failureType={}", UUID.randomUUID(), exception.getClass().getSimpleName());
		}
	}

	/**
	 * 작업 용량 포화를 제한된 빈도로 기록한다.
	 */
	private void warnSaturation()
	{
		long now = System.nanoTime(), previous = lastSaturationWarning.get();
		if(now - previous >= TimeUnit.SECONDS.toNanos(5) && lastSaturationWarning.compareAndSet(previous, now))
		{
			LOG.warn("Health monitor work capacity is full: eventId={}", UUID.randomUUID());
		}
	}

	/**
	 * 새 검사를 중지하고 실행 중인 작업이 끝날 시간을 제한해 기다린다.
	 */
	@PreDestroy
	public synchronized void stop()
	{
		if(stopped)
		{
			return;
		}
		stopped = true;
		scheduler.shutdownNow();
		workers.shutdown();
		try
		{
			if(!workers.awaitTermination(5, TimeUnit.SECONDS))
			{
				cancelQueued(workers.shutdownNow());
			}
		}
		catch(InterruptedException exception)
		{
			cancelQueued(workers.shutdownNow());
			Thread.currentThread().interrupt();
		}
		if(started)
		{
			logMetrics("stopped");
		}
	}

	/**
	 * 종료 시 실행되지 않은 건강 확인 작업을 취소한다.
	 *
	 * @param queued 실행기에서 반환한 대기 작업 목록
	 */
	private void cancelQueued(List<Runnable> queued)
	{
		for(Runnable item : queued)
		{
			if(item instanceof HealthTask task)
			{
				task.cancel();
			}
		}
	}

	/**
	 * 한 대상의 시각과 건강 상태를 확인하는 작업.
	 *
	 * @author changyeob lee(surisuri)
	 * @version 1.0 2026-11-05
	 */
	private final class HealthTask
			implements Runnable
	{
		/**
		 * 해당 건강 확인 작업의 테넌트별 대상.
		 */
		private final Target target;

		/**
		 * 대상별 건강 확인 작업을 만든다.
		 *
		 * @param target 확인할 테넌트와 대상
		 */
		private HealthTask(Target target)
		{
			this.target = target;
		}

		/**
		 * {@inheritDoc}
		 */
		@Override
		public void run()
		{
			metrics.started();
			QueueHealthMetrics.EOutcome outcome = QueueHealthMetrics.EOutcome.FAILED;
			try
			{
				if(TenantContext.currentTenantId().isPresent())
				{
					LOG.warn("Health monitor rejected contaminated thread: eventId={}", UUID.randomUUID());
					return;
				}
				TenantContext.set(target.tenant());
				var checked = recovery.checkClockSnapshot(target.target(), true);
				if(checked.isEmpty())
				{
					outcome = QueueHealthMetrics.EOutcome.CLOCK_SKIPPED;
				}
				else
				{
					try
					{
						EQueueHealthRefresh result = recovery.refreshHealth(target.target(), false);
						outcome =
								result == EQueueHealthRefresh.NOT_REFRESHED ? QueueHealthMetrics.EOutcome.NOT_REFRESHED
																			: QueueHealthMetrics.EOutcome.REFRESHED;
					}
					catch(QueueProjectionUnavailableException |
						  QueueProjectionInconsistentException exception)
					{
						recovery.blockRedis(target.target(), checked.orElseThrow().epoch());
						throw exception;
					}
				}
			}
			catch(RuntimeException exception)
			{
				warn(exception);
			}
			finally
			{
				TenantContext.clear();
				metrics.completed(outcome);
				inFlight.remove(target);
			}
		}

		/**
		 * 실행 전 취소된 작업의 점유와 예약을 해제한다.
		 */
		private void cancel()
		{
			inFlight.remove(target);
			metrics.cancelled();
		}
	}

	/**
	 * 관리자에게 제공할 수 있는 경우에만 지표가 포함된다.
	 *
	 * @author changyeob lee(surisuri)
	 * @version 1.0 2026-11-05
	 */
	public record AdminView(boolean available,
	                        MonitorSnapshot metrics)
	{
	}

	/**
	 * 이 Gate 프로세스가 생성된 이후의 누적 건강 확인 작업 지표.
	 *
	 * @author changyeob lee(surisuri)
	 * @version 1.0 2026-11-05
	 */
	public record MonitorSnapshot(UUID instanceId,
	                              Instant since,
	                              boolean enabled,
	                              boolean scheduled,
								  Instant lastDispatchAt,
	                              int capacity,
	                              int pending,
	                              int runningTasks,
	                              int peakPending,
								  long submitted,
	                              long completed,
	                              long refreshed,
	                              long notRefreshed,
	                              long clockSkipped,
								  long failed,
	                              long dispatchFailures,
	                              long rejected,
	                              long cancelled,
	                              long duplicates,
								  long saturationEvents,
	                              long saturationMillis,
	                              long currentSaturationMillis,
								  boolean saturated)
	{
	}

	/**
	 * 건강 확인 대상의 테넌트와 식별자.
	 *
	 * @param tenant 테넌트 식별자
	 * @param target 대상 식별자
	 * @author changyeob lee(surisuri)
	 * @version 1.0 2026-11-05
	 */
	private record Target(String tenant,
	                      String target)
	{
	}
}
