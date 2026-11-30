/*
 * @(#)PresenceCredentialSigner.java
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

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;
import per.surisuri.trafficgate.domain.queue.GateRoute;
import per.surisuri.trafficgate.domain.queue.PresenceCredentialPort;

import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.security.GeneralSecurityException;
import java.security.MessageDigest;
import java.security.SecureRandom;
import java.time.Clock;
import java.time.Instant;
import java.util.Base64;
import java.util.UUID;

/**
 * 대상 입장 WebSocket용 단기 자격을 서명하고 경로와 origin을 검증한다.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-04
 */
@Component
public class PresenceCredentialSigner
		implements PresenceCredentialPort
{
	/**
	 * 입장 연결 자격의 최대 유효 시간(초).
	 */
	private static final long MAX_SECONDS = 60;
	/**
	 * 입장 연결 자격 서명 키.
	 */
	private final byte[] key;
	/**
	 * 자격의 발급 및 만료 확인에 사용할 시각 공급자.
	 */
	private final Clock clock;
	/**
	 * 자격 nonce 생성에 사용할 보안 난수 생성기.
	 */
	private final SecureRandom random = new SecureRandom();

	/**
	 * 대상 연결 자격의 서명 키를 설정한다.
	 *
	 * @param configuredKey Base64로 인코딩된 32바이트 키, 빈 값이면 비활성
	 */
	@Autowired
	public PresenceCredentialSigner(@Value("${trafficgate.security.presence-signing-key:}") String configuredKey)
	{
		this(configuredKey, Clock.systemUTC());
	}

	/**
	 * 지정한 시각 공급자와 키로 입장 연결 자격 서명기를 만든다.
	 *
	 * @param configuredKey Base64 서명 키, 빈 값이면 비활성
	 * @param clock         자격 발급과 만료 확인에 사용할 시각
	 */
	PresenceCredentialSigner(String configuredKey, Clock clock)
	{
		try
		{
			key = configuredKey.isBlank() ? null : Base64.getDecoder().decode(configuredKey);
		}
		catch(IllegalArgumentException exception)
		{
			throw new IllegalArgumentException("invalid presence signing key", exception);
		}
		if(key != null && key.length != 32)
		{
			throw new IllegalArgumentException("presence signing key must be 32 bytes");
		}
		this.clock = clock;
	}

	/**
	 * {@inheritDoc}
	 */
	@Override
	public boolean isAvailable()
	{
		return key != null;
	}

	/**
	 * 입장 종료 시각을 넘지 않는 자격을 생성한다.
	 *
	 * @param route       대상 경로
	 * @param admissionId 입장 항목 식별자
	 * @param epoch       대기열 세대
	 * @param origin      대상 페이지 origin
	 * @param activeUntil 입장 종료 시각
	 * @return 발급된 자격과 만료 시각
	 */
	public Issued issue(GateRoute route, UUID admissionId, long epoch, String origin, Instant activeUntil)
	{
		requireKey();
		if(route == null || admissionId == null || epoch < 1 || origin == null || origin.isBlank()
				|| origin.length() > 2048 || activeUntil == null)
		{
			throw new IllegalArgumentException("invalid presence binding");
		}
		long issued = clock.instant().getEpochSecond();
		long expires = Math.min(issued + MAX_SECONDS, activeUntil.getEpochSecond());
		if(expires <= issued)
		{
			throw new IllegalStateException("admission expires too soon");
		}
		try
		{
			byte[] nonce = new byte[16];
			random.nextBytes(nonce);
			var bytes = new ByteArrayOutputStream();
			try(var data = new DataOutputStream(bytes))
			{
				data.writeUTF("trafficgate-presence-v1");
				data.writeUTF(route.tenantId());
				data.writeUTF(route.targetId());
				data.writeUTF(route.routeId().toString());
				data.writeUTF(admissionId.toString());
				data.writeLong(epoch);
				data.writeUTF(origin);
				data.writeLong(issued);
				data.writeLong(expires);
				data.write(nonce);
			}
			String payload = encode(bytes.toByteArray());
			String token = payload + "." + encode(mac(payload));
			if(token.length() > 4096)
			{
				throw new IllegalArgumentException("presence binding too long");
			}
			return new Issued(token, Instant.ofEpochSecond(expires));
		}
		catch(IOException exception)
		{
			throw new IllegalStateException("presence credential cannot be created", exception);
		}
	}

	/**
	 * 서명·기한·경로·origin을 검증하며 활성 입장 여부는 호출자가 별도로 확인해야 한다.
	 *
	 * @param token          검증할 입장 연결 자격
	 * @param expectedRoute  예상 대상 경로
	 * @param expectedOrigin 예상 대상 페이지 origin
	 * @return 검증된 자격의 내용
	 */
	public Claims verify(String token, GateRoute expectedRoute, String expectedOrigin)
	{
		requireKey();
		if(token == null || token.length() > 4096 || expectedRoute == null || expectedOrigin == null)
		{
			throw invalid();
		}
		String[] parts = token.split("\\.", -1);
		if(parts.length != 2)
		{
			throw invalid();
		}
		try
		{
			byte[] signature = decode(parts[1]);
			if(signature.length != 32 || !MessageDigest.isEqual(signature, mac(parts[0])))
			{
				throw invalid();
			}
			try(var data = new DataInputStream(new ByteArrayInputStream(decode(parts[0]))))
			{
				if(!"trafficgate-presence-v1".equals(data.readUTF()))
				{
					throw invalid();
				}
				String tenant = data.readUTF(), target = data.readUTF();
				UUID routeId = UUID.fromString(data.readUTF()), admission = UUID.fromString(data.readUTF());
				long epoch = data.readLong();
				String origin = data.readUTF();
				long issued = data.readLong(), expires = data.readLong(), now = clock.instant().getEpochSecond();
				byte[] nonce = data.readNBytes(16);
				if(nonce.length != 16 || data.available() != 0 || epoch < 1 || issued > now || expires <= now
						|| expires <= issued || expires - issued > MAX_SECONDS || !origin.equals(expectedOrigin)
						|| !tenant.equals(expectedRoute.tenantId()) || !target.equals(expectedRoute.targetId())
						|| !routeId.equals(expectedRoute.routeId()))
				{
					throw invalid();
				}
				return new Claims(admission, epoch, Instant.ofEpochSecond(expires));
			}
		}
		catch(IOException |
		      IllegalArgumentException exception)
		{
			throw invalid();
		}
	}

	/**
	 * 서명 키가 설정됐는지 확인한다.
	 */
	private void requireKey()
	{
		if(key == null)
		{
			throw new IllegalStateException("presence signing key is unavailable");
		}
	}

	/**
	 * 입장 연결 자격의 HMAC을 계산한다.
	 *
	 * @param payload 서명할 자격 본문
	 * @return 계산된 서명
	 */
	private byte[] mac(String payload)
	{
		try
		{
			Mac mac = Mac.getInstance("HmacSHA256");
			mac.init(new SecretKeySpec(key, "HmacSHA256"));
			return mac.doFinal(payload.getBytes(java.nio.charset.StandardCharsets.US_ASCII));
		}
		catch(GeneralSecurityException exception)
		{
			throw new IllegalStateException("presence signing is unavailable", exception);
		}
	}

	/**
	 * 바이트를 패딩 없는 URL 안전 Base64로 인코딩한다.
	 *
	 * @param value 인코딩할 바이트
	 * @return 인코딩된 문자열
	 */
	private static String encode(byte[] value)
	{
		return Base64.getUrlEncoder().withoutPadding().encodeToString(value);
	}

	/**
	 * URL 안전 Base64를 복원하고 정규 인코딩인지 확인한다.
	 *
	 * @param value 복원할 문자열
	 * @return 복원된 바이트
	 */
	private static byte[] decode(String value)
	{
		byte[] decoded = Base64.getUrlDecoder().decode(value);
		if(!encode(decoded).equals(value))
		{
			throw invalid();
		}
		return decoded;
	}

	/**
	 * 유효하지 않은 입장 연결 자격 예외를 만든다.
	 *
	 * @return 자격 검증 예외
	 */
	private static IllegalArgumentException invalid()
	{
		return new IllegalArgumentException("invalid presence credential");
	}

}
