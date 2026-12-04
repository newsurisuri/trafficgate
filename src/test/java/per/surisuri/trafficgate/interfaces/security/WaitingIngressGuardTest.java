/*
 * @(#)WaitingIngressGuardTest.java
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

import org.junit.jupiter.api.Test;
import org.springframework.mock.web.MockHttpServletRequest;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.HexFormat;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * 대기 진입 자격의 검증을 검증한다.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-09
 */
class WaitingIngressGuardTest
{
	/**
	 * 시험에 사용하는 가상의 토큰.
	 */
	private static final String TOKEN = "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
	/**
	 * 교체할 시험용 진입 토큰.
	 */
	private static final String NEXT_TOKEN = "AQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQE";

	/**
	 * 시험용 토큰의 SHA-256 해시를 계산한다.
	 *
	 * @param token 해시할 시험용 토큰
	 * @return 16진수 해시
	 * @throws Exception 해시 계산에 실패했을 때
	 */
	private static String hash(String token) throws Exception
	{
		return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256")
				                                .digest(token.getBytes(StandardCharsets.US_ASCII)));
	}

	/**
	 * 진입 검증이 꺼져 있으면 자격 헤더가 필요하지 않은지 검증한다.
	 */
	@Test
	void disabledGuardDoesNotRequireHeader()
	{
		assertThat(new WaitingIngressGuard(false, "", false, "").allows(new MockHttpServletRequest())).isTrue();
	}

	/**
	 * 진입 검증이 켜져 있을 때 유효한 단일 토큰을 허용하는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void enabledGuardAcceptsExactlyOneCanonicalToken() throws Exception
	{
		var guard = new WaitingIngressGuard(true, hash(TOKEN), true, "");
		var request = new MockHttpServletRequest();
		assertThat(guard.allows(request)).isFalse();
		request.addHeader(WaitingIngressGuard.HEADER, TOKEN);
		assertThat(guard.allows(request)).isTrue();
		request.addHeader(WaitingIngressGuard.HEADER, TOKEN);
		assertThat(guard.allows(request)).isFalse();
	}

	/**
	 * 잘못된 토큰과 쉼표로 결합된 값을 보정해 허용하지 않는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void rejectsBadTokensWithoutNormalizingOrAcceptingCommaJoinedValues() throws Exception
	{
		var guard = new WaitingIngressGuard(true, hash(TOKEN), true, "");
		for(String token : new String[]{"",
				TOKEN + " ", TOKEN + "," + TOKEN, "B".repeat(43), "A".repeat(42), "A".repeat(44), "é".repeat(43)})
		{
			var request = new MockHttpServletRequest();
			request.addHeader(WaitingIngressGuard.HEADER, token);
			assertThat(guard.allows(request)).as("invalid token").isFalse();
		}
	}

	/**
	 * 진입 검증 활성화에 대기 연결 추적과 올바른 해시가 필요한지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void enabledGuardRequiresTrackingAndAWellFormedDigest() throws Exception
	{
		assertThatThrownBy(() -> new WaitingIngressGuard(true, hash(TOKEN), false, "")).isInstanceOf(IllegalArgumentException.class);
		for(String invalid : new String[]{"", "G".repeat(64), "a".repeat(63), "a".repeat(65), "A".repeat(64)})
		{
			assertThatThrownBy(() -> new WaitingIngressGuard(true, invalid, true, "")).isInstanceOf(IllegalArgumentException.class);
		}
	}

	/**
	 * 교체 중에는 두 자격을 허용하고 이전 키 제거 후에는 거부하는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void acceptsEitherConfiguredKeyAndRejectsOldKeyAfterRemoval() throws Exception
	{
		var transition = new WaitingIngressGuard(true, hash(TOKEN), true, hash(NEXT_TOKEN));
		var old = new MockHttpServletRequest();
		old.addHeader(WaitingIngressGuard.HEADER, TOKEN);
		var next = new MockHttpServletRequest();
		next.addHeader(WaitingIngressGuard.HEADER, NEXT_TOKEN);
		assertThat(transition.allows(old)).isTrue();
		assertThat(transition.allows(next)).isTrue();
		assertThat(transition.classify(old)).isEqualTo(WaitingIngressGuard.EMatch.PRIMARY);
		assertThat(transition.classify(next)).isEqualTo(WaitingIngressGuard.EMatch.ALTERNATE);
		var finished = new WaitingIngressGuard(true, hash(NEXT_TOKEN), true, "");
		assertThat(finished.allows(old)).isFalse();
		assertThat(finished.allows(next)).isTrue();
	}

	/**
	 * 교체용 해시가 잘못됐거나 중복되면 설정을 거부하는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void rejectsMalformedOrDuplicateAlternateDigestWhenEnabled() throws Exception
	{
		for(String invalid : new String[]{"G".repeat(64), "a".repeat(63), "a".repeat(65), "A".repeat(64), hash(TOKEN)})
		{
			assertThatThrownBy(() -> new WaitingIngressGuard(true, hash(TOKEN), true, invalid)).isInstanceOf(IllegalArgumentException.class);
		}
	}
}
