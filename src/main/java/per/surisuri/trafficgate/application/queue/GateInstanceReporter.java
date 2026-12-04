/*
 * @(#)GateInstanceReporter.java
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
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.stereotype.Component;
import per.surisuri.trafficgate.common.tenant.TenantContext;
import per.surisuri.trafficgate.domain.queue.GateInstanceReport;
import per.surisuri.trafficgate.domain.queue.GateInstanceReportPort;

import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * 명시적으로 설정한 한 테넌트에 이 프로세스의 관측값을 주기적으로 보고한다.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-08
 */
@Component
public class GateInstanceReporter
{
	/**
	 * 운영 이벤트와 실패 유형을 기록하는 로거.
	 */
	private static final Logger LOG = LoggerFactory.getLogger(GateInstanceReporter.class);
	/**
	 * 보고할 Redis 복구 프로토콜 식별자.
	 */
	private static final String PROTOCOL = "blocked-recheck-v1";
	/**
	 * Gate 인스턴스 보고 저장소 계약.
	 */
	private final GateInstanceReportPort reports;
	/**
	 * 대기열 대상 처리 작업자.
	 */
	private final QueueWorker worker;
	/**
	 * Gate 보고 사용 여부.
	 */
	private final boolean enabled;
	/**
	 * Redis 연결 장애 보존 설정 여부.
	 */
	private final boolean preserveEnabled;
	/**
	 * 대기 연결 리스 추적 설정 여부.
	 */
	private final boolean waitingLeasesEnabled;
	/**
	 * 보고할 테넌트 식별자.
	 */
	private final String tenant;
	/**
	 * 보고할 애플리케이션 버전.
	 */
	private final String version;
	/**
	 * 보고할 배포 슬롯.
	 */
	private final String deploymentSlot;
	/**
	 * 이 프로세스의 보고 식별자.
	 */
	private final UUID instanceId = UUID.randomUUID();
	/**
	 * 주기적 인스턴스 보고 실행기.
	 */
	private final ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor(task ->
																								  {
																									  Thread thread = new Thread(
																											  task,
																											  "trafficgate-instance-reporter");
																									  thread.setDaemon(
																											  true);
																									  return thread;
																								  });
	/**
	 * 주기적 보고 시작 여부.
	 */
	private boolean started;
	/**
	 * 마지막 보고 정리의 단조 시각.
	 */
	private long lastCleanupNanos = System.nanoTime();
	/**
	 * 마지막 보고 실패 경고의 단조 시각.
	 */
	private long lastWarningNanos;

	/**
	 * Gate 인스턴스의 주기적 보고를 구성한다.
	 *
	 * @param reports              인스턴스 보고 저장소
	 * @param worker               작업자 상태 제공자
	 * @param enabled              보고 사용 여부
	 * @param tenant               보고할 테넌트 식별자
	 * @param preserveEnabled      Redis 연결 장애 보존 설정 여부
	 * @param deploymentSlot       배포 슬롯, 빈 값이면 미설정
	 * @param waitingLeasesEnabled 대기 연결 리스 사용 여부
	 */
	public GateInstanceReporter(GateInstanceReportPort reports, QueueWorker worker,
								@Value("${trafficgate.instance-report.enabled:false}") boolean enabled,
								@Value("${trafficgate.instance-report.tenant:}") String tenant,
								@Value("${trafficgate.worker.preserve-on-redis-unavailable:false}") boolean preserveEnabled,
								@Value("${trafficgate.instance-report.slot:}") String deploymentSlot,
								@Value("${trafficgate.websocket.waiting-leases-enabled:false}") boolean waitingLeasesEnabled)
	{
		if(enabled && !tenant.matches("[A-Za-z0-9._~-]{1,128}"))
		{
			throw new IllegalArgumentException("invalid instance report tenant");
		}
		if(enabled && !deploymentSlot.isEmpty() && !deploymentSlot.matches("[A-Za-z0-9._~-]{1,64}"))
		{
			throw new IllegalArgumentException("invalid instance report slot");
		}
		this.reports = reports;
		this.worker = worker;
		this.enabled = enabled;
		this.tenant = tenant;
		this.preserveEnabled = preserveEnabled;
		this.waitingLeasesEnabled = waitingLeasesEnabled;
		this.deploymentSlot = deploymentSlot.isEmpty() ? null : deploymentSlot;
		String found = QueueWorker.class.getPackage().getImplementationVersion();
		this.version = found != null && found.matches("[A-Za-z0-9._+~-]{1,128}") ? found : "unknown";
	}

	/**
	 * 설정된 경우 애플리케이션 준비 후 주기적 보고를 시작한다.
	 */
	@EventListener(ApplicationReadyEvent.class)
	public synchronized void start()
	{
		if(enabled && !started)
		{
			started = true;
			scheduler.scheduleWithFixedDelay(this::reportSafely, 0, 10, TimeUnit.SECONDS);
		}
	}

	/**
	 * 현재 테넌트의 인스턴스 보고와 주기적 정리를 수행한다.
	 */
	void reportOnce()
	{
		if(!enabled)
		{
			return;
		}
		var previousTenant = TenantContext.currentTenantId();
		TenantContext.set(tenant);
		try
		{
			QueueWorker.ScheduleSnapshot tick = worker.scheduledState();
			reports.publish(tenant, new GateInstanceReport(instanceId, version, PROTOCOL, preserveEnabled,
														   worker.configuredForTenant(tenant), tick.startedAt(),
														   tick.finishedAt(), deploymentSlot, waitingLeasesEnabled));
			long now = System.nanoTime();
			if(now - lastCleanupNanos >= TimeUnit.MINUTES.toNanos(1))
			{
				reports.cleanup(tenant);
				lastCleanupNanos = now;
			}
		}
		finally
		{
			TenantContext.clear();
			previousTenant.ifPresent(TenantContext::set);
		}
	}

	/**
	 * 보고를 수행하고 실행 오류의 경고 빈도를 제한한다.
	 */
	private void reportSafely()
	{
		try
		{
			reportOnce();
		}
		catch(RuntimeException exception)
		{
			long now = System.nanoTime();
			if(now - lastWarningNanos >= TimeUnit.SECONDS.toNanos(30))
			{
				lastWarningNanos = now;
				LOG.warn("Gate instance report failed: eventId={}, failureType={}", UUID.randomUUID(),
						 exception.getClass().getSimpleName());
			}
		}
	}

	/**
	 * 주기적 보고 실행기를 종료한다.
	 */
	@PreDestroy
	public synchronized void stop()
	{
		scheduler.shutdownNow();
	}
}
