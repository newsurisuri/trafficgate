/*
 * @(#)GateRouteSignerTest.java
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
package per.surisuri.trafficgate.external.security;

import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * 공개 경로 토큰의 서명과 검증을 검증한다.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-03
 */
class GateRouteSignerTest
{
	/**
	 * 키 교체 시험의 첫 번째 서명 키.
	 */
	private static final String KEY_A = "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=";
	/**
	 * 키 교체 시험의 두 번째 서명 키.
	 */
	private static final String KEY_B = "AQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQE=";

	/**
	 * 키 교체 설정 기간에만 이전 서명 키가 허용되는지 검증한다.
	 */
	@Test
	void oldKeyIsAcceptedOnlyDuringTheConfiguredRotationPeriod()
	{
		var oldSigner = new GateRouteSigner("old", KEY_A, "", "");
		UUID route = UUID.randomUUID();
		String oldToken = oldSigner.issue("tenant", "target", route, Instant.now().plusSeconds(60));
		var rotating = new GateRouteSigner("new", KEY_B, "old", KEY_A);
		assertThat(rotating.verify(oldToken).routeId()).isEqualTo(route);
		var rotated = new GateRouteSigner("new", KEY_B, "", "");
		assertThatThrownBy(() -> rotated.verify(oldToken)).isInstanceOf(IllegalArgumentException.class);
	}

	/**
	 * 만료·변조·키 미설정 경로 토큰이 거부되는지 검증한다.
	 */
	@Test
	void expiredTamperedAndUnconfiguredTokensFailClosed()
	{
		var signer = new GateRouteSigner("key", KEY_A, "", "");
		String expired = signer.issue("tenant", "target", UUID.randomUUID(), Instant.now().minusSeconds(1));
		assertThatThrownBy(() -> signer.verify(expired)).isInstanceOf(IllegalArgumentException.class);
		String token = signer.issue("tenant", "target", UUID.randomUUID(), Instant.now().plusSeconds(60));
		assertThatThrownBy(() -> signer.verify(token + "x")).isInstanceOf(IllegalArgumentException.class);
		assertThatThrownBy(() -> new GateRouteSigner("", "", "", "").verify(token)).isInstanceOf(
				IllegalStateException.class);
	}
}
