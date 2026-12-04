/*
 * @(#)PublicRateLimiter.java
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
 * 테넌트 및 직접 접속 IP별 고정 시간대 요청 제한.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-03
 */
@Component
public class PublicRateLimiter
{
	/**
	 * 공개 요청 제한을 원자적으로 적용하는 Redis 스크립트.
	 */
	private static final DefaultRedisScript<Long> LIMIT = new DefaultRedisScript<>("""
																						   local av = redis.call('GET', KEYS[1])
																						   local bv = redis.call('GET', KEYS[2])
																						   local a = av and tonumber(av) or 0
																						   local b = bv and tonumber(bv) or 0
																						   if (av and not tonumber(av)) or (bv and not tonumber(bv)) or a < 0 or b < 0 then return -1 end
																						   local ta = av and redis.call('PTTL', KEYS[1]) or 0
																						   local tb = bv and redis.call('PTTL', KEYS[2]) or 0
																						   if (av and ta < 0) or (bv and tb < 0) then return -1 end
																						   local retry = 0
																						   if a >= tonumber(ARGV[1]) then retry = math.max(retry, ta, 1) end
																						   if b >= tonumber(ARGV[2]) then retry = math.max(retry, tb, 1) end
																						   if retry > 0 then return retry end
																						   a = redis.call('INCR', KEYS[1])
																						   if a == 1 then redis.call('PEXPIRE', KEYS[1], 60000) end
																						   b = redis.call('INCR', KEYS[2])
																						   if b == 1 then redis.call('PEXPIRE', KEYS[2], 60000) end
																						   return retry
																						   """, Long.class);
	/**
	 * Redis 문자열 자료 접근 템플릿.
	 */
	private final StringRedisTemplate redis;
	/**
	 * 테넌트별 공개 요청 한도.
	 */
	private final int tenantLimit;
	/**
	 * 클라이언트별 공개 요청 한도.
	 */
	private final int clientLimit;

	/**
	 * 방문자 요청에 적용할 테넌트와 클라이언트별 제한을 설정한다.
	 *
	 * @param redis       요청 횟수와 만료 시간을 저장할 Redis 템플릿
	 * @param tenantLimit 테넌트별 60초 허용 횟수
	 * @param clientLimit 테넌트 내 클라이언트별 60초 허용 횟수
	 * @throws IllegalArgumentException 한도 중 하나라도 1보다 작은 경우
	 */
	public PublicRateLimiter(StringRedisTemplate redis,
							 @Value("${trafficgate.public.rate-limit-per-tenant:1000}") int tenantLimit,
							 @Value("${trafficgate.public.rate-limit-per-client:100}") int clientLimit)
	{
		if(tenantLimit < 1 || clientLimit < 1)
		{
			throw new IllegalArgumentException("invalid rate limit");
		}
		this.redis = redis;
		this.tenantLimit = tenantLimit;
		this.clientLimit = clientLimit;
	}

	/**
	 * 방문자 요청의 허용 여부와 재시도 대기 시간이다.
	 *
	 * @param allowed           요청 허용 여부
	 * @param retryAfterSeconds 제한 시 남은 시간을 올림한 초; 허용 시 0
	 * @author changyeob lee(surisuri)
	 * @version 1.0 2026-11-03
	 */
	public record Decision(boolean allowed,
						   long retryAfterSeconds)
	{
	}

	/**
	 * 두 제한을 원자적으로 확인하고 허용된 경우에만 카운터를 증가시킨다.
	 *
	 * @param tenant        요청 테넌트 식별자
	 * @param remoteAddress 직접 접속한 클라이언트 주소
	 * @return 허용 여부와 재시도 대기 시간
	 * @throws IllegalStateException Redis 제한 상태 또는 해시를 사용할 수 없는 경우
	 */
	public Decision check(String tenant, String remoteAddress)
	{
		String tag = digest(tenant);
		String prefix = "trafficgate:rate:{" + tag + "}:";
		Long retryMillis = redis.execute(LIMIT, List.of(
				prefix + "tenant", prefix + "client:"
						+ digest(remoteAddress)), Integer.toString(tenantLimit), Integer.toString(clientLimit));
		if(retryMillis == null || retryMillis < 0)
		{
			throw new IllegalStateException("rate limit unavailable");
		}
		return new Decision(retryMillis == 0, (retryMillis + 999) / 1000);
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
