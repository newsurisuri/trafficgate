/*
 * @(#)AdminRateLimiter.java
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

import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.HexFormat;
import java.util.List;

/**
 * 관리자 인증 시도 제한. Redis 장애 시 접근을 허용하지 않는다.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-03
 */
@Component
public class AdminRateLimiter
{
	/**
	 * 관리자 요청 제한을 원자적으로 적용하는 Redis 스크립트.
	 */
	private static final DefaultRedisScript<Long> SCRIPT = new DefaultRedisScript<>("""
																							local count = redis.call('INCR', KEYS[1])
																							if count == 1 then redis.call('PEXPIRE', KEYS[1], 60000) end
																							if count > 120 then return 0 end
																							return 1
																							""", Long.class);
	/**
	 * Redis 문자열 자료 접근 템플릿.
	 */
	private final StringRedisTemplate redis;

	/**
	 * 관리자 요청 제한에 사용할 Redis 연결을 지정한다.
	 *
	 * @param redis 요청 횟수와 만료 시간을 저장할 Redis 템플릿
	 */
	public AdminRateLimiter(StringRedisTemplate redis)
	{
		this.redis = redis;
	}

	/**
	 * 테넌트와 접속 주소에 대해 최초 요청부터 60초간 최대 120건을 허용한다.
	 *
	 * @param tenant  요청 테넌트 식별자
	 * @param address 직접 접속한 클라이언트 주소
	 * @return 제한 이내이면 {@code true}, 초과하면 {@code false}
	 * @throws IllegalStateException 제한 결과를 얻거나 해시를 생성할 수 없는 경우
	 */
	public boolean allow(String tenant, String address)
	{
		try
		{
			MessageDigest sha = MessageDigest.getInstance("SHA-256");
			String tenantHash = HexFormat.of().formatHex(sha.digest(tenant.getBytes(StandardCharsets.UTF_8)));
			String ipHash = HexFormat.of().formatHex(sha.digest(address.getBytes(StandardCharsets.UTF_8)));
			Long result = redis.execute(SCRIPT,
										List.of("trafficgate:admin-rate:{" + tenantHash + "}:client:" + ipHash));
			if(result == null)
			{
				throw new IllegalStateException("admin rate limit unavailable");
			}
			return result == 1;
		}
		catch(java.security.NoSuchAlgorithmException exception)
		{
			throw new IllegalStateException(exception);
		}
	}
}
