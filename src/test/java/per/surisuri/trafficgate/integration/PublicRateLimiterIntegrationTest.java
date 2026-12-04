/*
 * @(#)PublicRateLimiterIntegrationTest.java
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
package per.surisuri.trafficgate.integration;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.data.redis.core.StringRedisTemplate;
import per.surisuri.trafficgate.external.redis.PublicRateLimiter;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Duration;
import java.util.HexFormat;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * 공개 요청 제한의 Redis 연동을 검증한다.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-03
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.NONE)
@EnabledIfEnvironmentVariable(named = "TRAFFICGATE_INTEGRATION_TESTS", matches = "true")
class PublicRateLimiterIntegrationTest
{
	/**
	 * 시험에 사용할 Redis 접근 템플릿.
	 */
	@Autowired
	StringRedisTemplate redis;

	/**
	 * 차단 시간을 보고하고 만료 정보가 없으면 요청을 안전하게 거부하는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void reportsTheBlockingWindowAndFailsClosedOnMissingExpiry() throws Exception
	{
		String tenant = UUID.randomUUID().toString(), ipA = "192.0.2.41", ipB = "192.0.2.42", ipC = "192.0.2.43";
		String prefix = "trafficgate:rate:{" + digest(tenant) + "}:";
		String tenantKey = prefix + "tenant", aKey = prefix + "client:" + digest(ipA), bKey =
				prefix + "client:" + digest(ipB), cKey = prefix + "client:" + digest(ipC);
		var limiter = new PublicRateLimiter(redis, 2, 1);
		try
		{
			assertThat(limiter.check(tenant, ipA).allowed()).isTrue();
			redis.expire(tenantKey, Duration.ofSeconds(4));
			redis.expire(aKey, Duration.ofSeconds(9));
			var clientLimited = limiter.check(tenant, ipA);
			assertThat(clientLimited.allowed()).isFalse();
			assertThat(clientLimited.retryAfterSeconds()).isBetween(5L, 9L);
			assertThat(redis.opsForValue().get(tenantKey)).isEqualTo("1");
			assertThat(limiter.check(tenant, ipB).allowed()).isTrue();
			var tenantLimited = limiter.check(tenant, ipC);
			assertThat(tenantLimited.allowed()).isFalse();
			assertThat(tenantLimited.retryAfterSeconds()).isBetween(1L, 4L);
			redis.persist(tenantKey);
			assertThatThrownBy(() -> limiter.check(tenant, ipC)).isInstanceOf(IllegalStateException.class);
		}
		finally
		{
			redis.delete(List.of(tenantKey, aKey, bKey, cKey));
		}
	}

	/**
	 * 동시에 거부된 요청이 다른 클라이언트의 테넌트 한도를 소모하지 않는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void simultaneousRejectedRequestsDoNotConsumeOtherClientsTenantQuota() throws Exception
	{
		String tenant = UUID.randomUUID().toString(), ipA = "192.0.2.51", ipB = "192.0.2.52";
		String prefix = "trafficgate:rate:{" + digest(tenant) + "}:";
		String tenantKey = prefix + "tenant", aKey = prefix + "client:" + digest(ipA), bKey =
				prefix + "client:" + digest(ipB);
		var firstGate = new PublicRateLimiter(redis, 2, 1);
		var secondGate = new PublicRateLimiter(redis, 2, 1);
		var executor = java.util.concurrent.Executors.newFixedThreadPool(20);
		var start = new java.util.concurrent.CountDownLatch(1);
		try
		{
			var futures = new java.util.ArrayList<java.util.concurrent.Future<Boolean>>();
			for(int i = 0; i < 20; i++)
			{
				String ip = i % 2 == 0 ? ipA : ipB;
				PublicRateLimiter gate = i % 4 < 2 ? firstGate : secondGate;
				futures.add(executor.submit(() ->
											{
												start.await();
												return gate.check(tenant, ip).allowed();
											}));
			}
			start.countDown();
			int accepted = 0;
			for(var future : futures)
			{
				if(future.get(10, java.util.concurrent.TimeUnit.SECONDS))
				{
					accepted++;
				}
			}
			assertThat(accepted).isEqualTo(2);
			assertThat(redis.opsForValue().get(tenantKey)).isEqualTo("2");
			assertThat(redis.opsForValue().get(aKey)).isEqualTo("1");
			assertThat(redis.opsForValue().get(bKey)).isEqualTo("1");
		}
		finally
		{
			executor.shutdownNow();
			executor.awaitTermination(5, java.util.concurrent.TimeUnit.SECONDS);
			redis.delete(List.of(tenantKey, aKey, bKey));
		}
	}

	/**
	 * 시험용 문자열의 SHA-256 해시를 계산한다.
	 *
	 * @param value 해시할 문자열
	 * @return 16진수 해시
	 * @throws Exception 해시 계산에 실패했을 때
	 */
	private static String digest(String value) throws Exception
	{
		return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256")
				                                .digest(value.getBytes(StandardCharsets.UTF_8)));
	}
}
