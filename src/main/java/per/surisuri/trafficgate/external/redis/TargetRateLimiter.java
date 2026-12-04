/*
 * @(#)TargetRateLimiter.java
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
package per.surisuri.trafficgate.external.redis;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.List;

/**
 * 대상 서버 요청은 방문자 트래픽과 별도의 한도를 적용한다.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-03
 */
@Component
public class TargetRateLimiter
{
	/**
	 * 대상 요청 제한을 원자적으로 적용하는 Redis 스크립트.
	 */
	private static final DefaultRedisScript<Long> LIMIT = new DefaultRedisScript<>("""
																						   local tenant = redis.call('INCR', KEYS[1])
																						   if tenant == 1 then redis.call('PEXPIRE', KEYS[1], 60000) end
																						   local client = redis.call('INCR', KEYS[2])
																						   if client == 1 then redis.call('PEXPIRE', KEYS[2], 60000) end
																						   if tenant > tonumber(ARGV[1]) or client > tonumber(ARGV[2]) then return 0 end
																						   return 1
																						   """, Long.class);
	/**
	 * Redis 문자열 자료 접근 템플릿.
	 */
	private final StringRedisTemplate redis;
	/**
	 * 테넌트별 대상 요청 한도.
	 */
	private final int tenantLimit;
	/**
	 * 클라이언트 주소별 대상 요청 한도.
	 */
	private final int clientLimit;

	/**
	 * 대상 서버 요청에 적용할 테넌트와 클라이언트별 제한을 설정한다.
	 *
	 * @param redis       요청 횟수와 만료 시간을 저장할 Redis 템플릿
	 * @param tenantLimit 테넌트별 60초 허용 횟수
	 * @param clientLimit 테넌트 내 클라이언트별 60초 허용 횟수
	 * @throws IllegalArgumentException 한도 중 하나라도 1보다 작은 경우
	 */
	public TargetRateLimiter(StringRedisTemplate redis,
							 @Value("${trafficgate.target.rate-limit-per-tenant:60000}") int tenantLimit,
							 @Value("${trafficgate.target.rate-limit-per-client:6000}") int clientLimit)
	{
		if(tenantLimit < 1 || clientLimit < 1)
		{
			throw new IllegalArgumentException("invalid target rate limit");
		}
		this.redis = redis;
		this.tenantLimit = tenantLimit;
		this.clientLimit = clientLimit;
	}

	/**
	 * 테넌트와 클라이언트 카운터를 증가시키고 두 한도를 함께 확인한다.
	 *
	 * @param tenant        요청 테넌트 식별자
	 * @param remoteAddress 직접 접속한 클라이언트 주소
	 * @return 두 제한 이내이면 {@code true}, 하나라도 초과하면 {@code false}
	 * @throws IllegalStateException Redis 제한 결과 또는 해시를 사용할 수 없는 경우
	 */
	public boolean allow(String tenant, String remoteAddress)
	{
		String prefix = "trafficgate:target-rate:{" + digest(tenant) + "}:";
		Long allowed = redis.execute(LIMIT, List.of(
				prefix + "tenant", prefix + "client:"
						+ digest(remoteAddress)), Integer.toString(tenantLimit), Integer.toString(clientLimit));
		if(allowed == null)
		{
			throw new IllegalStateException("target rate limit unavailable");
		}
		return allowed == 1L;
	}

	/**
	 * 식별자를 Redis 키에 직접 노출하지 않도록 SHA-256으로 변환한다.
	 *
	 * @param value 해시할 식별자
	 * @return 소문자 16진수 해시
	 * @throws IllegalStateException SHA-256을 사용할 수 없는 경우
	 */
	private static String digest(String value)
	{
		try
		{
			return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256")
					                                .digest(value.getBytes(StandardCharsets.UTF_8)));
		}
		catch(NoSuchAlgorithmException exception)
		{
			throw new IllegalStateException("digest unavailable", exception);
		}
	}
}
