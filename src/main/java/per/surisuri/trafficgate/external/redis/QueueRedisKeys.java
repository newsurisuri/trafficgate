/*
 * @(#)QueueRedisKeys.java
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

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;

/**
 * 테넌트·대상·세대별 Redis 키를 만든다.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-03
 */
public record QueueRedisKeys(String metadata,
							 String waiting)
{
	/**
	 * 대상과 epoch에 대해 같은 Redis Cluster 슬롯의 키를 생성한다.
	 *
	 * @param tenantId 비어 있지 않은 테넌트 식별자
	 * @param targetId 비어 있지 않은 대상 식별자
	 * @param epoch    1 이상의 대기열 세대
	 * @return 메타데이터와 대기열 키
	 * @throws IllegalArgumentException 식별자가 비었거나 epoch가 1보다 작은 경우
	 * @throws IllegalStateException    SHA-256을 사용할 수 없는 경우
	 */
	public static QueueRedisKeys of(String tenantId, String targetId, long epoch)
	{
		if(tenantId == null || tenantId.isBlank() || targetId == null || targetId.isBlank() || epoch < 1)
		{
			throw new IllegalArgumentException("valid tenant, target and epoch are required");
		}
		try
		{
			String input = tenantId.length() + ":" + tenantId + targetId;
			String slot = HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256")
					                                       .digest(input.getBytes(StandardCharsets.UTF_8)));
			String prefix = "trafficgate:{" + slot + "}:epoch:" + epoch + ":";
			return new QueueRedisKeys(prefix + "metadata", prefix + "waiting");
		}
		catch(NoSuchAlgorithmException exception)
		{
			throw new IllegalStateException("SHA-256 is unavailable", exception);
		}
	}
}
