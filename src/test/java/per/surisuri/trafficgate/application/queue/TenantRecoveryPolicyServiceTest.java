/*
 * @(#)TenantRecoveryPolicyServiceTest.java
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
import per.surisuri.trafficgate.common.tenant.TenantContext;
import per.surisuri.trafficgate.domain.queue.TenantRecoveryPolicyPort;

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verifyNoInteractions;

/**
 * 테넌트 복구 정책 서비스의 처리를 검증한다.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-08
 */
class TenantRecoveryPolicyServiceTest
{
	/**
	 * 시험 후 테넌트 문맥을 정리한다.
	 */
	@AfterEach
	void cleanup()
	{
		TenantContext.clear();
	}

	/**
	 * 이 Gate에서 장애 보존이 비활성이면 정책을 활성화하지 않는지 검증한다.
	 */
	@Test
	void doesNotActivateWhenThisGateHasPreservationDisabled()
	{
		var port = mock(TenantRecoveryPolicyPort.class);
		TenantContext.set("tenant");
		assertThatThrownBy(() -> new TenantRecoveryPolicyService(port, false).activate()).isInstanceOf(
				AdminRequestException.class);
		verifyNoInteractions(port);
	}
}
