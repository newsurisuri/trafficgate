/*
 * @(#)GateInstanceReport.java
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
package per.surisuri.trafficgate.domain.queue;

import java.time.Instant;
import java.util.UUID;

/**
 * Gate가 스스로 보고한 프로세스 설정과 작업자 실행 시점.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-08
 */
public record GateInstanceReport(UUID instanceId,
                                 String applicationVersion,
                                 String recoveryProtocol,
								 boolean preserveEnabled,
                                 boolean workerConfigured,
                                 Instant workerStartedAt,
								 Instant workerFinishedAt,
                                 String deploymentSlot,
                                 Boolean waitingLeasesEnabled)
{
	/**
	 * 배포 슬롯과 대기 리스 설정이 없는 인스턴스 보고를 만든다.
	 *
	 * @param instanceId         Gate 인스턴스 식별자
	 * @param applicationVersion 애플리케이션 버전
	 * @param recoveryProtocol   복구 프로토콜
	 * @param preserveEnabled    연결 장애 보존 설정 여부
	 * @param workerConfigured   작업자 설정 여부
	 * @param workerStartedAt    마지막 작업자 실행 시작 시각
	 * @param workerFinishedAt   마지막 작업자 실행 종료 시각
	 */
	public GateInstanceReport(UUID instanceId, String applicationVersion, String recoveryProtocol, boolean preserveEnabled, boolean workerConfigured, Instant workerStartedAt, Instant workerFinishedAt)
	{
		this(instanceId, applicationVersion, recoveryProtocol, preserveEnabled, workerConfigured, workerStartedAt, workerFinishedAt, null, null);
	}
}
