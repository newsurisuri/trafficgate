/*
 * @(#)GateDestinationTest.java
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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * 대상 입장 주소의 검증 규칙을 검증한다.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-03
 */
class GateDestinationTest
{
	/**
	 * 허용된 안전한 절대 대상 주소만 등록할 수 있는지 검증한다.
	 */
	@Test
	void acceptsOnlyRegisteredSecureAbsoluteDestinations()
	{
		assertThat(GateDestination.validate("https://freetour.example/trafficgate/landing", false)).isEqualTo(
				"https://freetour.example/trafficgate/landing");
		for(String value : new String[]{"javascript:alert(1)", "//example.com/path", "https://x.test/path?next=y",
										"https://x.test/path#fragment", "https://user@x.test/path",
										"http://example.com/path", "https://x.test", "https://x.test/pa%74h",
										"https://x.test/path\\evil"})
		{
			assertThatThrownBy(() -> GateDestination.validate(value, true)).isInstanceOf(IllegalStateException.class);
		}
		assertThatThrownBy(
				() -> GateDestination.validate("http://127.0.0.1:8787/trafficgate/landing", false)).isInstanceOf(
				IllegalStateException.class);
		assertThat(GateDestination.validate("http://127.0.0.1:8787/trafficgate/landing", true)).isEqualTo(
				"http://127.0.0.1:8787/trafficgate/landing");
	}
}
