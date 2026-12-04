/*
 * @(#)GateRouteSigner.java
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
import per.surisuri.trafficgate.domain.queue.GateRoute;

import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.MessageDigest;
import java.time.Instant;
import java.util.Base64;
import java.util.UUID;

/**
 * 발급자와 용도, 기한을 포함한 공개 경로에 HMAC을 적용한다.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-03
 */
@Component
public class GateRouteSigner implements per.surisuri.trafficgate.domain.queue.GateRouteIssuer,
										per.surisuri.trafficgate.domain.queue.GateRouteVerifier
{
	/**
	 * 현재 경로 서명 키 식별자.
	 */
	private final String keyId;
	/**
	 * 현재 경로 토큰 서명 키.
	 */
	private final byte[] key;
	/**
	 * 이전 경로 서명 키 식별자.
	 */
	private final String previousKeyId;
	/**
	 * 검증에 허용된 이전 경로 서명 키.
	 */
	private final byte[] previousKey;

	/**
	 * 현재 키와 이전 키를 이용할 경로 서명기를 만든다.
	 *
	 * @param keyId         현재 키 식별자
	 * @param key           현재 Base64 서명 키
	 * @param previousKeyId 이전 키 식별자
	 * @param previousKey   이전 Base64 서명 키
	 */
	public GateRouteSigner(@Value("${trafficgate.public.route-key-id:}") String keyId,
						   @Value("${trafficgate.public.route-signing-key:}") String key,
						   @Value("${trafficgate.public.previous-route-key-id:}") String previousKeyId,
						   @Value("${trafficgate.public.previous-route-signing-key:}") String previousKey)
	{
		this.keyId = keyId;
		this.key = decodeKey(key);
		this.previousKeyId = previousKeyId;
		this.previousKey = decodeKey(previousKey);
		if((this.key == null) != keyId.isBlank() || (!keyId.isBlank() && !keyId.matches("[A-Za-z0-9_-]{1,32}")))
		{
			throw new IllegalArgumentException("invalid route key configuration");
		}
		if((this.previousKey == null) != previousKeyId.isBlank() || (!previousKeyId.isBlank() && (
				!previousKeyId.matches("[A-Za-z0-9_-]{1,32}") || previousKeyId.equals(keyId))))
		{
			throw new IllegalArgumentException("invalid previous route key configuration");
		}
	}

	/**
	 * 내부 관리 흐름에서 사용할 경로를 서명한다.
	 *
	 * @param tenant  테넌트 식별자
	 * @param target  대상 식별자
	 * @param routeId 경로 식별자
	 * @param expires 경로 토큰 만료 시각
	 * @return 서명된 경로 토큰
	 */
	public String issue(String tenant, String target, UUID routeId, Instant expires)
	{
		if(key == null)
		{
			throw new IllegalStateException("route signing key unavailable");
		}
		identifier(tenant);
		identifier(target);
		if(routeId == null || expires == null)
		{
			throw new IllegalArgumentException("invalid route");
		}
		try
		{
			ByteArrayOutputStream bytes = new ByteArrayOutputStream();
			DataOutputStream out = new DataOutputStream(bytes);
			out.writeUTF("trafficgate");
			out.writeUTF("public-route");
			out.writeUTF(tenant);
			out.writeUTF(target);
			out.writeUTF(routeId.toString());
			out.writeLong(expires.getEpochSecond());
			String body = "v1." + keyId + "." + Base64.getUrlEncoder().withoutPadding().encodeToString(
					bytes.toByteArray());
			return body + "." + Base64.getUrlEncoder().withoutPadding().encodeToString(mac(key, body));
		}
		catch(IOException exception)
		{
			throw new IllegalStateException("route serialization failed", exception);
		}
	}

	/**
	 * 서명과 키 상태, 용도, 발급자, 기한을 검증한다.
	 *
	 * @param token 검증할 경로 토큰
	 * @return 검증된 경로 정보
	 */
	public GateRoute verify(String token)
	{
		if(key == null && previousKey == null)
		{
			throw new IllegalStateException("route signing key unavailable");
		}
		if(token == null || token.length() > 1024)
		{
			throw invalid();
		}
		String[] parts = token.split("\\.", -1);
		if(parts.length != 4 || !parts[0].equals("v1"))
		{
			throw invalid();
		}
		byte[] selected = parts[1].equals(keyId) ? key : (parts[1].equals(previousKeyId) ? previousKey : null);
		if(selected == null)
		{
			throw invalid();
		}
		try
		{
			String body = parts[0] + "." + parts[1] + "." + parts[2];
			if(!MessageDigest.isEqual(mac(selected, body), Base64.getUrlDecoder().decode(parts[3])))
			{
				throw invalid();
			}
			byte[] raw = Base64.getUrlDecoder().decode(parts[2]);
			DataInputStream in = new DataInputStream(new ByteArrayInputStream(raw));
			if(!in.readUTF().equals("trafficgate") || !in.readUTF().equals("public-route"))
			{
				throw invalid();
			}
			String tenant = in.readUTF();
			String target = in.readUTF();
			UUID routeId = UUID.fromString(in.readUTF());
			long expiry = in.readLong();
			identifier(tenant);
			identifier(target);
			if(in.available() != 0 || Instant.now().getEpochSecond() >= expiry)
			{
				throw invalid();
			}
			return new GateRoute(tenant, target, routeId);
		}
		catch(IOException |
			  IllegalArgumentException exception)
		{
			throw invalid();
		}
	}

	/**
	 * Base64 서명 키를 복원하고 길이를 검사한다.
	 *
	 * @param value 설정된 Base64 키
	 * @return 복원된 키, 빈 값이면 null
	 */
	private static byte[] decodeKey(String value)
	{
		if(value.isBlank())
		{
			return null;
		}
		byte[] decoded = Base64.getDecoder().decode(value);
		if(decoded.length != 32)
		{
			throw new IllegalArgumentException("route signing key must be 32 bytes");
		}
		return decoded;
	}

	/**
	 * 경로 토큰 본문의 HMAC을 계산한다.
	 *
	 * @param key  서명 키
	 * @param body 서명할 토큰 본문
	 * @return 계산된 서명
	 */
	private static byte[] mac(byte[] key, String body)
	{
		try
		{
			Mac mac = Mac.getInstance("HmacSHA256");
			mac.init(new SecretKeySpec(key, "HmacSHA256"));
			return mac.doFinal(body.getBytes(StandardCharsets.US_ASCII));
		}
		catch(GeneralSecurityException exception)
		{
			throw new IllegalStateException("route signature unavailable", exception);
		}
	}

	/**
	 * 경로 식별자의 빈 값과 길이를 검사한다.
	 *
	 * @param value 검사할 식별자
	 */
	private static void identifier(String value)
	{
		if(value == null || value.isBlank() || value.length() > 128)
		{
			throw invalid();
		}
	}

	/**
	 * 유효하지 않은 경로 토큰 예외를 만든다.
	 *
	 * @return 경로 검증 예외
	 */
	private static IllegalArgumentException invalid()
	{
		return new IllegalArgumentException("invalid route");
	}
}
