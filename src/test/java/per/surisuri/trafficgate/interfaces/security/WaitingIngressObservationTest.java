/*
 * @(#)WaitingIngressObservationTest.java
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

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import per.surisuri.trafficgate.common.tenant.TenantContext;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 대기 진입 관측의 집계를 검증한다.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-09
 */
class WaitingIngressObservationTest
{
	/**
	 * 시험 후 테넌트 문맥을 정리한다.
	 */
	@AfterEach
	void clearTenant()
	{
		TenantContext.clear();
	}

	/**
	 * 인증된 로컬 관리자의 테넌트와 허용된 키만 집계하는지 검증한다.
	 */
	@Test
	void countsOnlyTheAuthenticatedLocalAdminTenantAndAcceptedKeys()
	{
		var guard = new WaitingIngressGuard(true, "a".repeat(64), true, "b".repeat(64));
		var metrics = new WaitingIngressObservation(guard, true, "tenant-a");
		metrics.record("tenant-a", WaitingIngressGuard.EMatch.PRIMARY);
		metrics.record("tenant-a", WaitingIngressGuard.EMatch.ALTERNATE);
		metrics.record("tenant-b", WaitingIngressGuard.EMatch.PRIMARY);
		metrics.record("tenant-a", WaitingIngressGuard.EMatch.REJECTED);
		TenantContext.set("tenant-a");
		var view = metrics.forCurrentAdmin();
		assertThat(view.available()).isTrue();
		assertThat(view.metrics().enabled()).isTrue();
		assertThat(view.metrics().alternateConfigured()).isTrue();
		assertThat(view.metrics().primaryAccepted()).isEqualTo(1);
		assertThat(view.metrics().alternateAccepted()).isEqualTo(1);
		assertThat(view.metrics().observationId()).isNotNull();
		TenantContext.set("tenant-b");
		assertThat(metrics.forCurrentAdmin().available()).isFalse();
		assertThat(metrics.forCurrentAdmin().metrics()).isNull();
	}

	/**
	 * 관리자 또는 진입 검증이 비활성인 경우 트래픽을 집계하지 않는지 검증한다.
	 */
	@Test
	void disabledAdminOrIngressNeverCountsTraffic()
	{
		var guard = new WaitingIngressGuard(false, "", false, "");
		var disabledAdmin = new WaitingIngressObservation(guard, false, "tenant-a");
		TenantContext.set("tenant-a");
		disabledAdmin.record("tenant-a", WaitingIngressGuard.EMatch.PRIMARY);
		assertThat(disabledAdmin.forCurrentAdmin().available()).isFalse();
		var observation = new WaitingIngressObservation(guard, true, "tenant-a");
		observation.record("tenant-a", WaitingIngressGuard.EMatch.DISABLED);
		assertThat(observation.forCurrentAdmin().metrics().enabled()).isFalse();
		assertThat(observation.forCurrentAdmin().metrics().primaryAccepted()).isZero();
	}
}
