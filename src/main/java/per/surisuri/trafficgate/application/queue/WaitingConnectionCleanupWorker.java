/*
 * @(#)WaitingConnectionCleanupWorker.java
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

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import per.surisuri.trafficgate.common.tenant.TenantContext;

import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

/**
 * 명시된 테넌트의 대기 리스를 제한된 양씩 정리한다.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-08
 */
@Component
public class WaitingConnectionCleanupWorker
{
	/**
	 * 운영 이벤트와 실패 유형을 기록하는 로거.
	 */
	private static final Logger LOG = LoggerFactory.getLogger(WaitingConnectionCleanupWorker.class);
	/**
	 * 대기열 건강 확인과 복구 서비스.
	 */
	private final QueueRecoveryService recovery;
	/**
	 * 대기 WebSocket 연결 리스 서비스.
	 */
	private final WaitingConnectionLeaseService leases;
	/**
	 * 정리 작업을 수행할 테넌트 설정.
	 */
	private final String tenants;
	/**
	 * 대기 연결 정리 작업 사용 여부.
	 */
	private final boolean enabled;
	/**
	 * 한 번에 조회할 대상 수 제한.
	 */
	private final int pageSize;
	/**
	 * 한 대상에서 정리할 기록 수 제한.
	 */
	private final int batchSize;
	/**
	 * 테넌트별 다음 정리 대상 조회 위치.
	 */
	private final Map<String, String> cursors = new HashMap<>();

	/**
	 * 대기 연결 기록의 주기적 정리 작업을 구성한다.
	 *
	 * @param recovery    대상 복구 서비스
	 * @param leases      대기 연결 리스 서비스
	 * @param tenants     처리할 테넌트 설정
	 * @param enabled     정리 작업 사용 여부
	 * @param pageSize    한 번에 확인할 대상 수
	 * @param batchSize   대상별 정리 기록 수 제한
	 * @param delayMillis 정리 실행 간격(밀리초)
	 */
	public WaitingConnectionCleanupWorker(QueueRecoveryService recovery, WaitingConnectionLeaseService leases, @Value("${trafficgate.worker.tenants:}") String tenants, @Value("${trafficgate.waiting-cleanup.enabled:false}") boolean enabled, @Value("${trafficgate.waiting-cleanup.targets-per-pass:16}") int pageSize, @Value("${trafficgate.waiting-cleanup.records-per-target:100}") int batchSize, @Value("${trafficgate.waiting-cleanup.delay-ms:60000}") long delayMillis)
	{
		if(pageSize < 1 || pageSize > 256 || batchSize < 2 || batchSize > 200 || delayMillis < 1000
				|| delayMillis > 3600000)
		{
			throw new IllegalArgumentException("invalid waiting cleanup limits");
		}
		this.recovery = recovery;
		this.leases = leases;
		this.tenants = tenants;
		this.enabled = enabled;
		this.pageSize = pageSize;
		this.batchSize = batchSize;
	}

	/**
	 * 정리 작업은 기본 비활성이며 명시적으로 지정된 테넌트만 실행한다.
	 */
	@Scheduled(fixedDelayString = "${trafficgate.waiting-cleanup.delay-ms:60000}")
	public void scheduled()
	{
		if(!enabled)
		{
			return;
		}
		Arrays.stream(tenants.split(",")).map(String::trim).filter(tenant -> !tenant.isEmpty()).distinct().forEach(tenant ->
																												   {
																													   try
																													   {
																														   runTenantOnce(tenant);
																													   }
			                                                                                                           catch(RuntimeException exception)
																													   {
																														   logFailure(exception);
																													   }
																												   });
	}

	/**
	 * 한 테넌트의 한 페이지를 정리하고 호출 전 문맥을 복원한다.
	 * 나머지 페이지는 다음 실행에서 이어간다.
	 *
	 * @param tenant 정리할 테넌트 식별자
	 * @throws IllegalArgumentException 테넌트 식별자가 비었거나 너무 긴 경우
	 */
	public synchronized void runTenantOnce(String tenant)
	{
		if(tenant == null || tenant.isBlank() || tenant.length() > 128)
		{
			throw new IllegalArgumentException("invalid tenant");
		}
		var previousTenant = TenantContext.currentTenantId();
		TenantContext.set(tenant);
		try
		{
			List<String> targets = recovery.targetPage(cursors.getOrDefault(tenant, ""), pageSize);
			int failedTargets = 0;
			String failureType = null;
			for(String target : targets)
			{
				try
				{
					leases.maintainTarget(target, batchSize);
				}
				catch(RuntimeException exception)
				{
					failedTargets++;
					if(failureType == null)
					{
						failureType = exception.getClass().getSimpleName();
					}
				}
			}
			if(failedTargets > 0)
			{
				LOG.warn("Waiting connection cleanup failed: eventId={}, failedTargets={}, firstFailureType={}", UUID.randomUUID(), failedTargets, failureType);
			}
			if(targets.size() < pageSize)
			{
				cursors.remove(tenant);
			}
			else
			{
				cursors.put(tenant, targets.get(targets.size() - 1));
			}
		}
		finally
		{
			TenantContext.clear();
			previousTenant.ifPresent(TenantContext::set);
		}
	}

	/**
	 * 대기 연결 정리 실패 유형을 기록한다.
	 *
	 * @param exception 발생한 실행 오류
	 */
	private static void logFailure(RuntimeException exception)
	{
		LOG.warn("Waiting connection cleanup failed: eventId={}, failureType={}", UUID.randomUUID(), exception.getClass().getSimpleName());
	}
}
