/*
 * @(#)AdmissionSecrets.java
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
import per.surisuri.trafficgate.domain.queue.AdmissionSecretPort;

import javax.crypto.Cipher;
import javax.crypto.spec.GCMParameterSpec;
import javax.crypto.spec.SecretKeySpec;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.MessageDigest;
import java.security.SecureRandom;
import java.util.Base64;
import java.util.HexFormat;

/**
 * AES-GCM과 운영 환경에서 제공한 키를 사용해 입장 코드의 재전달을 보호한다.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-03
 */
@Component
public class AdmissionSecrets implements AdmissionSecretPort
{
	/**
	 * 입장 코드와 nonce 생성에 사용할 보안 난수 생성기.
	 */
	private final SecureRandom random = new SecureRandom();
	/**
	 * 입장 코드 암호화 키.
	 */
	private final byte[] key;

	/**
	 * 입장 코드 암호화 키를 설정한다.
	 *
	 * @param configuredKey Base64로 인코딩된 32바이트 키, 빈 값이면 비활성
	 */
	public AdmissionSecrets(@Value("${trafficgate.security.code-encryption-key:}") String configuredKey)
	{
		try
		{
			key = configuredKey.isBlank() ? null : Base64.getDecoder().decode(configuredKey);
		}
		catch(IllegalArgumentException exception)
		{
			throw new IllegalArgumentException("invalid code encryption key", exception);
		}
		if(key != null && key.length != 32)
		{
			throw new IllegalArgumentException("code encryption key must be 32 bytes");
		}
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
	 * {@inheritDoc}
	 */
	@Override
	public String newCode()
	{
		byte[] bytes = new byte[32];
		random.nextBytes(bytes);
		return Base64.getUrlEncoder().withoutPadding().encodeToString(bytes);
	}

	/**
	 * {@inheritDoc}
	 */
	@Override
	public String digest(String value)
	{
		try
		{
			return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256")
					                                .digest(value.getBytes(StandardCharsets.UTF_8)));
		}
		catch(GeneralSecurityException exception)
		{
			throw new IllegalStateException("digest unavailable", exception);
		}
	}

	/**
	 * {@inheritDoc}
	 */
	@Override
	public boolean matches(String expectedDigest, String value)
	{
		if(expectedDigest == null || value == null)
		{
			return false;
		}
		return MessageDigest.isEqual(expectedDigest.getBytes(StandardCharsets.US_ASCII), digest(value).getBytes(StandardCharsets.US_ASCII));
	}

	/**
	 * {@inheritDoc}
	 */
	@Override
	public String seal(String value, String tenant, String target, long epoch, String entryId)
	{
		byte[] nonce = new byte[12];
		random.nextBytes(nonce);
		try
		{
			Cipher cipher = cipher(Cipher.ENCRYPT_MODE, nonce, tenant, target, epoch, entryId);
			byte[] encrypted = cipher.doFinal(value.getBytes(StandardCharsets.UTF_8));
			return Base64.getEncoder().encodeToString(ByteBuffer.allocate(nonce.length + encrypted.length).put(nonce)
					                                          .put(encrypted).array());
		}
		catch(GeneralSecurityException exception)
		{
			throw new IllegalStateException("code encryption failed", exception);
		}
	}

	/**
	 * {@inheritDoc}
	 */
	@Override
	public String open(String sealed, String tenant, String target, long epoch, String entryId)
	{
		try
		{
			byte[] bytes = Base64.getDecoder().decode(sealed);
			if(bytes.length < 29)
			{
				throw new IllegalStateException("invalid encrypted code");
			}
			byte[] nonce = java.util.Arrays.copyOfRange(bytes, 0, 12);
			byte[] encrypted = java.util.Arrays.copyOfRange(bytes, 12, bytes.length);
			return new String(cipher(Cipher.DECRYPT_MODE, nonce, tenant, target, epoch, entryId).doFinal(encrypted), StandardCharsets.UTF_8);
		}
		catch(GeneralSecurityException |
			  IllegalArgumentException exception)
		{
			throw new IllegalStateException("code decryption failed", exception);
		}
	}

	/**
	 * 테넌트·대상·세대·항목에 결합된 AES-GCM 암호기를 구성한다.
	 *
	 * @param mode    암호화 또는 복호화 모드
	 * @param nonce   GCM nonce
	 * @param tenant  테넌트 식별자
	 * @param target  대상 식별자
	 * @param epoch   대기열 세대
	 * @param entryId 대기 항목 식별자
	 * @return 초기화된 암호기
	 * @throws GeneralSecurityException 암호기 초기화에 실패했을 때
	 */
	private Cipher cipher(int mode, byte[] nonce, String tenant, String target, long epoch, String entryId)
			throws GeneralSecurityException
	{
		if(key == null)
		{
			throw new IllegalStateException("code encryption key is unavailable");
		}
		Cipher cipher = Cipher.getInstance("AES/GCM/NoPadding");
		cipher.init(mode, new SecretKeySpec(key, "AES"), new GCMParameterSpec(128, nonce));
		for(String part : new String[]{tenant, target, Long.toString(epoch), entryId})
		{
			byte[] bytes = part.getBytes(StandardCharsets.UTF_8);
			cipher.updateAAD(ByteBuffer.allocate(4).putInt(bytes.length).array());
			cipher.updateAAD(bytes);
		}
		return cipher;
	}
}
