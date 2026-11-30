/*
 * @(#)WaitingIngressObservation.java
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
package per.surisuri.trafficgate.interfaces.security;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;
import per.surisuri.trafficgate.common.tenant.TenantContext;

import java.time.Instant;
import java.util.UUID;
import java.util.concurrent.atomic.LongAdder;

/**
 * 유효한 경로 중 로컬 관리자 테넌트의 통과 건수만 현재 Gate에서 관측한다.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-09
 */
@Component
public class WaitingIngressObservation
{
	/**
	 * 대기 진입 자격 검증기.
	 */
	private final WaitingIngressGuard guard;
	/**
	 * 로컬 관리자 기능 사용 여부.
	 */
	private final boolean adminEnabled;
	/**
	 * 관찰값을 조회할 수 있는 로컬 관리자 테넌트.
	 */
	private final String tenant;
	/**
	 * 이 프로세스의 진입 관찰 식별자.
	 */
	private final UUID observationId = UUID.randomUUID();
	/**
	 * 진입 관찰 집계를 시작한 시각.
	 */
	private final Instant since = Instant.now();
	/**
	 * 기본 진입 자격이 허용된 요청 수.
	 */
	private final LongAdder primary = new LongAdder();
	/**
	 * 대체 진입 자격이 허용된 요청 수.
	 */
	private final LongAdder alternate = new LongAdder();

	/**
	 * 현재 Gate의 진입 검증 관측 범위를 지정한다.
	 *
	 * @param guard        진입 자격 검사 설정
	 * @param adminEnabled 로컬 관리자 활성 여부
	 * @param tenant       로컬 관리자의 테넌트 식별자
	 */
	public WaitingIngressObservation(WaitingIngressGuard guard, @Value("${trafficgate.admin.enabled:false}") boolean adminEnabled, @Value("${trafficgate.admin.tenant:}") String tenant)
	{
		this.guard = guard;
		this.adminEnabled = adminEnabled;
		this.tenant = tenant;
	}

	/**
	 * 로컬 관리자 테넌트의 주·보조 자격 통과 건수만 누적한다.
	 *
	 * @param routeTenant 확인된 경로의 테넌트 식별자
	 * @param match       진입 자격 검사 결과
	 */
	public void record(String routeTenant, WaitingIngressGuard.EMatch match)
	{
		if(!adminEnabled || routeTenant == null || !routeTenant.equals(tenant))
		{
			return;
		}
		if(match == WaitingIngressGuard.EMatch.PRIMARY)
		{
			primary.increment();
		}
		else
		{
			if(match == WaitingIngressGuard.EMatch.ALTERNATE)
			{
				alternate.increment();
			}
		}
	}

	/**
	 * 현재 관리자 테넌트에서 관측할 수 있는 경우에만 이 Gate의 누적값을 반환한다.
	 *
	 * @return 관측 가능 여부와 로컬 누적값
	 * @throws IllegalStateException 관리자가 활성화됐지만 테넌트 문맥이 없는 경우
	 */
	public AdminView forCurrentAdmin()
	{
		if(!adminEnabled || !TenantContext.requireTenantId().equals(tenant))
		{
			return new AdminView(false, null);
		}
		return new AdminView(true, new Metrics(observationId, since, guard.enabled(), guard.alternateConfigured(), primary.sum(), alternate.sum()));
	}

	/**
	 * 관리자에게 제공할 진입 관측값이다.
	 *
	 * @param available 관측값 제공 가능 여부
	 * @param metrics   관측값; 제공할 수 없으면 {@code null}
	 * @author changyeob lee(surisuri)
	 * @version 1.0 2026-11-09
	 */
	public record AdminView(boolean available,
	                        Metrics metrics)
	{
	}

	/**
	 * 이 Gate에서만 관측한 진입 자격 통과 횟수다.
	 *
	 * @param observationId       현재 관측 인스턴스 식별자
	 * @param since               관측을 시작한 시각
	 * @param enabled             진입 자격 검사 활성 여부
	 * @param alternateConfigured 보조 자격 설정 여부
	 * @param primaryAccepted     주 자격으로 통과한 횟수
	 * @param alternateAccepted   보조 자격으로 통과한 횟수
	 * @author changyeob lee(surisuri)
	 * @version 1.0 2026-11-09
	 */
	public record Metrics(UUID observationId,
	                      Instant since,
	                      boolean enabled,
	                      boolean alternateConfigured,
						  long primaryAccepted,
	                      long alternateAccepted)
	{
	}
}
