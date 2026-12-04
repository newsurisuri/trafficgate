/*
 * @(#)WaitingIngressGuard.java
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

import jakarta.servlet.http.HttpServletRequest;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Base64;
import java.util.HexFormat;

/**
 * 프록시가 주입한 자격을 확인한다. 이 검사는 네트워크 경로의 완전성을 증명하지 않는다.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-09
 */
@Component
public class WaitingIngressGuard
{
	/**
	 * 대기 진입 자격 검사 결과다.
	 *
	 * @author changyeob lee(surisuri)
	 * @version 1.0 2026-11-09
	 */
	public enum EMatch
	{
		/**
		 * 진입 자격 검사가 비활성이다.
		 */
		DISABLED,
		/**
		 * 주 자격과 일치한다.
		 */
		PRIMARY,
		/**
		 * 교체 중인 보조 자격과 일치한다.
		 */
		ALTERNATE,
		/**
		 * 자격이 없거나 유효하지 않다.
		 */
		REJECTED
	}

	/**
	 * 프록시가 전달하는 대기 진입 자격 헤더 이름.
	 */
	static final String HEADER = "X-TrafficGate-Ingress-Token";
	/**
	 * 대기 진입 자격 검증 사용 여부.
	 */
	private final boolean enabled;
	/**
	 * 기본 진입 자격 해시.
	 */
	private final byte[] expected;
	/**
	 * 교체 기간에 허용할 대체 진입 자격 해시.
	 */
	private final byte[] alternate;

	/**
	 * 대기 진입 자격 검사와 주·보조 해시를 설정한다.
	 *
	 * @param enabled              진입 자격 검사 활성 여부
	 * @param tokenHash            주 자격의 SHA-256 소문자 16진수 해시
	 * @param waitingLeasesEnabled 대기 WebSocket 리스 추적 활성 여부
	 * @param alternateHash        교체 중 허용할 보조 자격 해시; 미사용 시 빈 문자열
	 * @throws IllegalArgumentException 활성 설정에서 추적 또는 자격 해시가 유효하지 않은 경우
	 */
	public WaitingIngressGuard(@Value("${trafficgate.waiting-ingress.enabled:false}") boolean enabled,
							   @Value("${trafficgate.waiting-ingress.token-hash:}") String tokenHash,
							   @Value("${trafficgate.websocket.waiting-leases-enabled:false}") boolean waitingLeasesEnabled,
							   @Value("${trafficgate.waiting-ingress.alternate-token-hash:}") String alternateHash)
	{
		if(enabled && (!waitingLeasesEnabled || tokenHash == null || !tokenHash.matches("[0-9a-f]{64}")))
		{
			throw new IllegalArgumentException("waiting ingress requires lease tracking and a valid token hash");
		}
		if(enabled && (alternateHash == null || (!alternateHash.isEmpty() && (!alternateHash.matches("[0-9a-f]{64}")
				|| alternateHash.equals(tokenHash)))))
		{
			throw new IllegalArgumentException("invalid alternate waiting ingress token hash");
		}
		this.enabled = enabled;
		this.expected = enabled ? HexFormat.of().parseHex(tokenHash) : null;
		this.alternate = enabled && !alternateHash.isEmpty() ? HexFormat.of().parseHex(alternateHash) : null;
	}

	/**
	 * 요청의 자격이 허용되는지 확인한다. 검사가 비활성이어도 허용한다.
	 *
	 * @param request 진입 자격 헤더가 포함된 요청
	 * @return 검사가 비활성이거나 주·보조 자격과 일치하면 {@code true}
	 */
	public boolean allows(HttpServletRequest request)
	{
		return classify(request) != EMatch.REJECTED;
	}

	/**
	 * 헤더가 하나인지와 자격 형식을 확인한 뒤 주·보조 해시와 비교한다.
	 *
	 * @param request 진입 자격 헤더가 포함된 요청
	 * @return 검사 비활성, 주·보조 자격 일치 또는 거부 결과
	 * @throws IllegalStateException SHA-256을 사용할 수 없는 경우
	 */
	public EMatch classify(HttpServletRequest request)
	{
		if(!enabled)
		{
			return EMatch.DISABLED;
		}
		var headers = request.getHeaders(HEADER);
		if(headers == null || !headers.hasMoreElements())
		{
			return EMatch.REJECTED;
		}
		String token = headers.nextElement();
		if(headers.hasMoreElements() || token == null || !token.matches("[A-Za-z0-9_-]{43}"))
		{
			return EMatch.REJECTED;
		}
		try
		{
			byte[] decoded = Base64.getUrlDecoder().decode(token);
			if(decoded.length != 32 || !Base64.getUrlEncoder().withoutPadding().encodeToString(decoded).equals(token))
			{
				return EMatch.REJECTED;
			}
			byte[] actual = MessageDigest.getInstance("SHA-256").digest(token.getBytes(StandardCharsets.US_ASCII));
			boolean primaryMatch = MessageDigest.isEqual(expected, actual);
			boolean alternateMatch = alternate != null && MessageDigest.isEqual(alternate, actual);
			return primaryMatch ? EMatch.PRIMARY : alternateMatch ? EMatch.ALTERNATE : EMatch.REJECTED;
		}
		catch(IllegalArgumentException exception)
		{
			return EMatch.REJECTED;
		}
		catch(NoSuchAlgorithmException exception)
		{
			throw new IllegalStateException("SHA-256 unavailable", exception);
		}
	}

	/**
	 * 진입 검증 사용 여부를 반환한다.
	 *
	 * @return 진입 검증이 켜져 있으면 true
	 */
	boolean enabled()
	{
		return enabled;
	}

	/**
	 * 교체용 진입 자격 설정 여부를 반환한다.
	 *
	 * @return 교체용 자격이 설정됐으면 true
	 */
	boolean alternateConfigured()
	{
		return alternate != null;
	}
}
