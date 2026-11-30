/*
 * @(#)VisitorIdentity.java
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

import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.SecureRandom;
import java.util.Base64;
import java.util.HexFormat;

/**
 * 브라우저 쿠키를 비밀 방문자 식별자로 변환한다.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-03
 */
@Component
public class VisitorIdentity
{
	/**
	 * 방문자 쿠키 이름이다.
	 */
	public static final String COOKIE = "__Host-trafficgate-visitor";
	/**
	 * 방문자 쿠키 생성에 사용할 보안 난수 생성기.
	 */
	private final SecureRandom random = new SecureRandom();
	/**
	 * 방문자 식별에 사용할 HMAC 키.
	 */
	private final byte[] key;

	/**
	 * 방문자 식별용 HMAC 키를 설정한다.
	 *
	 * @param configured Base64로 인코딩된 32바이트 키; 빈 값이면 식별 기능 비활성
	 * @throws IllegalArgumentException Base64 또는 키 길이가 유효하지 않은 경우
	 */
	public VisitorIdentity(@Value("${trafficgate.public.visitor-hmac-key:}") String configured)
	{
		key = configured.isBlank() ? null : Base64.getDecoder().decode(configured);
		if(key != null && key.length != 32)
		{
			throw new IllegalArgumentException("visitor key must be 32 bytes");
		}
	}

	/**
	 * 임의의 32바이트 방문자 쿠키 값을 생성한다.
	 *
	 * @return 패딩 없는 URL 안전 Base64 토큰
	 */
	public String create()
	{
		byte[] bytes = new byte[32];
		random.nextBytes(bytes);
		return Base64.getUrlEncoder().withoutPadding().encodeToString(bytes);
	}

	/**
	 * 방문자 쿠키의 길이와 정규 Base64 인코딩을 검증한다.
	 *
	 * @param token 방문자 쿠키 값
	 * @return 정상적인 32바이트 토큰이면 {@code true}
	 */
	public boolean valid(String token)
	{
		if(token == null || !token.matches("[A-Za-z0-9_-]{43}"))
		{
			return false;
		}
		try
		{
			byte[] raw = Base64.getUrlDecoder().decode(token);
			return raw.length == 32 && Base64.getUrlEncoder().withoutPadding().encodeToString(raw).equals(token);
		}
		catch(IllegalArgumentException exception)
		{
			return false;
		}
	}

	/**
	 * 쿠키 원문을 저장하지 않도록 테넌트와 대상에 묶인 HMAC 식별자로 변환한다.
	 *
	 * @param token  유효한 방문자 쿠키 값
	 * @param tenant 테넌트 식별자
	 * @param target 대상 식별자
	 * @return 소문자 16진수 HMAC 식별자
	 * @throws IllegalArgumentException 토큰이 유효하지 않거나 테넌트·대상이 없는 경우
	 * @throws IllegalStateException    HMAC 키 또는 암호화 기능을 사용할 수 없는 경우
	 */
	public String identify(String token, String tenant, String target)
	{
		if(key == null)
		{
			throw new IllegalStateException("visitor key unavailable");
		}
		if(!valid(token) || tenant == null || target == null)
		{
			throw new IllegalArgumentException("invalid visitor credential");
		}
		try
		{
			Mac mac = Mac.getInstance("HmacSHA256");
			mac.init(new SecretKeySpec(key, "HmacSHA256"));
			for(String value : new String[]{tenant, target, token})
			{
				byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
				mac.update(ByteBuffer.allocate(4).putInt(bytes.length).array());
				mac.update(bytes);
			}
			return HexFormat.of().formatHex(mac.doFinal());
		}
		catch(GeneralSecurityException exception)
		{
			throw new IllegalStateException("visitor identity unavailable", exception);
		}
	}
}
