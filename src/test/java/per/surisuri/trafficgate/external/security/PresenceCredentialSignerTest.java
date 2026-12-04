/*
 * @(#)PresenceCredentialSignerTest.java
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
import per.surisuri.trafficgate.domain.queue.GateRoute;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * 입장 연결 자격의 서명과 검증을 검증한다.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-04
 */
class PresenceCredentialSignerTest
{
	/**
	 * 시험용 서명 키.
	 */
	private static final String KEY = "AQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQE=";
	/**
	 * 시험에 사용할 기준 시각.
	 */
	private static final Instant NOW = Instant.parse("2026-01-01T00:00:00Z");
	/**
	 * 시험에 사용하는 공개 경로 정보.
	 */
	private final GateRoute route = new GateRoute("tenant", "target", UUID.randomUUID());
	/**
	 * 시험용 입장 항목 식별자.
	 */
	private final UUID admission = UUID.randomUUID();
	/**
	 * 시험에 사용할 입장 연결 자격 서명기.
	 */
	private final PresenceCredentialSigner signer = signerAt(NOW);

	/**
	 * 서로 다른 서명기 인스턴스가 일치하는 경로와 origin의 자격만 검증하는지 확인한다.
	 */
	@Test
	void separateInstancesVerifyOnlyMatchingRouteAndOrigin()
	{
		var issued = signer.issue(route, admission, 7, "https://shop.example", NOW.plusSeconds(30));
		assertThat(issued.expiresAt()).isEqualTo(NOW.plusSeconds(30));
		assertThat(issued.toString()).doesNotContain(issued.credential());
		var claims = signerAt(NOW.plusSeconds(1)).verify(issued.credential(), route, "https://shop.example");
		assertThat(claims.admissionId()).isEqualTo(admission);
		assertThat(claims.epoch()).isEqualTo(7);
		assertThatThrownBy(() -> signer.verify(issued.credential(), route, "https://other.example")).isInstanceOf(
				IllegalArgumentException.class);
		assertThatThrownBy(
				() -> signer.verify(issued.credential(), new GateRoute("other", route.targetId(), route.routeId()),
									"https://shop.example")).isInstanceOf(IllegalArgumentException.class);
		assertThatThrownBy(() -> signer.verify(issued.credential(),
											   new GateRoute(route.tenantId(), "other-target", route.routeId()),
											   "https://shop.example")).isInstanceOf(IllegalArgumentException.class);
		assertThatThrownBy(() -> signer.verify(issued.credential(),
											   new GateRoute(route.tenantId(), route.targetId(), UUID.randomUUID()),
											   "https://shop.example")).isInstanceOf(IllegalArgumentException.class);
	}

	/**
	 * 입장 자격 변조·만료 및 키 미설정이 거부되는지 검증한다.
	 */
	@Test
	void rejectsTamperingExpiredTokensAndMissingKey()
	{
		var issued = signer.issue(route, admission, 1, "https://shop.example", NOW.plusSeconds(120));
		assertThat(issued.expiresAt()).isEqualTo(NOW.plusSeconds(60));
		String token = issued.credential();
		int last = token.length() - 1;
		String tampered = token.substring(0, last) + (token.charAt(last) == 'A' ? 'B' : 'A');
		assertThatThrownBy(() -> signer.verify(tampered, route, "https://shop.example")).isInstanceOf(
				IllegalArgumentException.class);
		assertThatThrownBy(
				() -> signerAt(NOW.plusSeconds(60)).verify(token, route, "https://shop.example")).isInstanceOf(
				IllegalArgumentException.class);
		assertThatThrownBy(() -> signer.issue(route, admission, 1, "https://shop.example", NOW)).isInstanceOf(
				IllegalStateException.class);
		assertThatThrownBy(
				() -> new PresenceCredentialSigner("", Clock.fixed(NOW, ZoneOffset.UTC)).issue(route, admission, 1,
																							   "https://shop.example",
																							   NOW.plusSeconds(
																									   30))).isInstanceOf(
				IllegalStateException.class);
	}

	/**
	 * 지정된 시각을 사용하는 시험용 서명기를 만든다.
	 *
	 * @param instant 서명기가 사용할 고정 시각
	 * @return 시험용 자격 서명기
	 */
	private static PresenceCredentialSigner signerAt(Instant instant)
	{
		return new PresenceCredentialSigner(KEY, Clock.fixed(instant, ZoneOffset.UTC));
	}
}
