/*
 * @(#)PublicOriginPolicyTest.java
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
 * ARISING IN ANY WAY OUT OF THE USE OF THIS SOFTWARE, EVEN IF ADVISED OF THE
 * POSSIBILITY OF SUCH DAMAGE.
 */
package per.surisuri.trafficgate.interfaces.security;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 공개 요청 origin 허용 범위를 검증한다.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-24
 */
class PublicOriginPolicyTest
{
	/**
	 * 로컬 HTTP 시험이 꺼져 있으면 설정된 origin만 허용한다.
	 */
	@Test
	void keepsConfiguredOriginOnlyWhenLocalHttpIsDisabled()
	{
		assertThat(PublicOriginPolicy.allowedOrigins("http://127.0.0.1:8080", false)).containsExactly(
				"http://127.0.0.1:8080");
		assertThat(PublicOriginPolicy.allows("http://127.0.0.1:8080", "http://localhost:8080", false)).isFalse();
	}

	/**
	 * 로컬 HTTP 시험에서 localhost와 IPv4 루프백을 같은 포트로 허용한다.
	 */
	@Test
	void allowsLocalHostAliasesForLoopbackHttpOrigin()
	{
		assertThat(PublicOriginPolicy.allowedOrigins("http://127.0.0.1:8080", true)).containsExactly(
				"http://127.0.0.1:8080", "http://localhost:8080");
		assertThat(PublicOriginPolicy.allows("http://127.0.0.1:8080", "http://localhost:8080", true)).isTrue();
		assertThat(PublicOriginPolicy.allows("http://127.0.0.1:8080", "http://127.0.0.1:8080", true)).isTrue();
		assertThat(PublicOriginPolicy.allowedOrigins("http://localhost:8080", true)).containsExactly(
				"http://localhost:8080", "http://127.0.0.1:8080");
	}

	/**
	 * 로컬 HTTP 허용이 비루프백 또는 HTTPS origin으로 확장되지 않는지 확인한다.
	 */
	@Test
	void doesNotExpandRemoteOrHttpsOrigins()
	{
		assertThat(PublicOriginPolicy.allowedOrigins("https://gate.example.com", true)).containsExactly(
				"https://gate.example.com");
		assertThat(PublicOriginPolicy.allowedOrigins("http://gate.example.com", true)).containsExactly(
				"http://gate.example.com");
	}

	/**
	 * 경로가 포함된 설정값을 로컬 origin 별칭으로 넓히지 않는다.
	 */
	@Test
	void doesNotExpandOriginWithPath()
	{
		assertThat(PublicOriginPolicy.allowedOrigins("http://127.0.0.1:8080/gate", true)).containsExactly(
				"http://127.0.0.1:8080/gate");
	}
}
