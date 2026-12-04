/*
 * @(#)AdminPresenceConfigurationTest.java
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
import per.surisuri.trafficgate.domain.queue.AdminTargetPort;
import per.surisuri.trafficgate.domain.queue.AdmissionSecretPort;
import per.surisuri.trafficgate.domain.queue.GateRouteIssuer;
import per.surisuri.trafficgate.domain.queue.PresenceCredentialPort;
import per.surisuri.trafficgate.domain.queue.TargetGuardRepository;

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verifyNoInteractions;

/**
 * 관리자의 입장 연결 감지 설정을 검증한다.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-04
 */
class AdminPresenceConfigurationTest
{
	/**
	 * 입장 연결 서명 키가 없으면 자동 연결 종료를 켤 수 없는지 검증한다.
	 */
	@Test
	void cannotEnableAutomaticDisconnectWithoutPresenceSigningKey()
	{
		var targets = mock(AdminTargetPort.class);
		var guards = mock(TargetGuardRepository.class);
		var service = new AdminTargetService(targets, guards, mock(AdmissionSecretPort.class),
											 mock(GateRouteIssuer.class), mock(PresenceCredentialPort.class),
											 "https://gate.example", false);
		var settings = new AdminTargetService.Settings(10, null, false, 1800, "https://shop.example/landing", true, 30);
		assertThatThrownBy(() -> service.create("shop", "service", settings)).isInstanceOf(IllegalStateException.class);
		verifyNoInteractions(targets, guards);
	}
}
