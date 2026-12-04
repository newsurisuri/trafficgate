/*
 * @(#)BrowserIsolationGuardTest.java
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
package per.surisuri.trafficgate.integration;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * 브라우저 통합 시험이 명시적인 격리 실행 조건을 요구하는지 검증한다.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-14
 */
class BrowserIsolationGuardTest
{
	/**
	 * 호스트 운영체제, 누락된 동의와 상대 경로를 거절한다.
	 */
	@Test
	void rejectsHostOrImplicitBrowserExecution()
	{
		assertThatThrownBy(() -> WaitingBrowserIntegrationTest.validateBrowserEnvironment("Mac OS X", "true",
																						  "/tmp/chrome")).isInstanceOf(
				IllegalStateException.class);
		assertThatThrownBy(() -> WaitingBrowserIntegrationTest.validateBrowserEnvironment("Linux", null,
																						  "/tmp/chrome")).isInstanceOf(
				IllegalStateException.class);
		assertThatThrownBy(
				() -> WaitingBrowserIntegrationTest.validateBrowserEnvironment("Linux", "true", "chrome")).isInstanceOf(
				IllegalStateException.class);
		assertThatThrownBy(
				() -> WaitingBrowserIntegrationTest.validateBrowserEnvironment("Linux", "true", null)).isInstanceOf(
				IllegalStateException.class);
		assertThatCode(() -> WaitingBrowserIntegrationTest.validateBrowserEnvironment("Linux", "true",
																					  "/tmp/chrome")).doesNotThrowAnyException();
	}
}
