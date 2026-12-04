/*
 * @(#)RedisRecoveryProjection.java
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
import per.surisuri.trafficgate.domain.queue.QueueRecoveryProjectionPort;

import java.util.List;

/**
 * 초기화 표식을 원자적으로 생성하며 기존 대기열을 삭제하지 않는다.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-03
 */
@Component
public class RedisRecoveryProjection implements QueueRecoveryProjectionPort
{
	/**
	 * 복구 세대의 Redis 투영을 원자적으로 초기화하는 스크립트.
	 */
	private static final DefaultRedisScript<String> INITIALIZE = new DefaultRedisScript<>("""
																								  local metadataType = redis.call('TYPE', KEYS[1]).ok
																								  if metadataType ~= 'none' and metadataType ~= 'hash' then return 'INVALID' end
																								  if redis.call('EXISTS', KEYS[1]) == 0 and redis.call('EXISTS', KEYS[2]) == 0 then
																								    redis.call('HSET', KEYS[1], 'initialized', '1', 'epoch', ARGV[1], 'applied_sequence', '0', 'recovery_id', ARGV[2])
																								    return 'OK'
																								  end
																								  if redis.call('HGET', KEYS[1], 'initialized') == '1' and redis.call('HGET', KEYS[1], 'epoch') == ARGV[1]
																								     and redis.call('HGET', KEYS[1], 'recovery_id') == ARGV[2] then return 'OK' end
																								  return 'INVALID'
																								  """, String.class);
	/**
	 * 복구 투영의 초기 상태를 확인하는 Redis 스크립트.
	 */
	private static final DefaultRedisScript<String> PROBE = new DefaultRedisScript<>("""
																							 local metadataType = redis.call('TYPE', KEYS[1]).ok
																							 if metadataType ~= 'none' and metadataType ~= 'hash' then return 'INVALID' end
																							 if redis.call('HGET', KEYS[1], 'initialized') == '1' and redis.call('HGET', KEYS[1], 'epoch') == ARGV[1]
																							    and redis.call('HGET', KEYS[1], 'recovery_id') == ARGV[2] and redis.call('HGET', KEYS[1], 'applied_sequence') == '0'
																							    and redis.call('EXISTS', KEYS[2]) == 0 then return 'OK' end
																							 return 'INVALID'
																							 """, String.class);
	/**
	 * Redis 문자열 자료 접근 템플릿.
	 */
	private final StringRedisTemplate redis;

	/**
	 * Redis 복구 투영을 만든다.
	 *
	 * @param redis Redis 접근 템플릿
	 */
	public RedisRecoveryProjection(StringRedisTemplate redis)
	{
		this.redis = redis;
	}

	/**
	 * 지정된 복구 스크립트를 해당 대상과 세대의 Redis 키에 실행한다.
	 *
	 * @param script     실행할 Redis 스크립트
	 * @param tenant     테넌트 식별자
	 * @param target     대상 식별자
	 * @param epoch      대기열 세대
	 * @param recoveryId 복구 식별자
	 * @return 스크립트 실행 결과
	 */
	private String execute(DefaultRedisScript<String> script, String tenant, String target, long epoch,
						   String recoveryId)
	{
		QueueRedisKeys keys = QueueRedisKeys.of(tenant, target, epoch);
		return redis.execute(script, List.of(keys.metadata(), keys.waiting()), Long.toString(epoch), recoveryId);
	}

	/**
	 * {@inheritDoc}
	 */
	@Override
	public void initialize(String tenant, String target, long epoch, String recoveryId)
	{
		if(!"OK".equals(execute(INITIALIZE, tenant, target, epoch, recoveryId)))
		{
			throw new IllegalStateException("recovery projection is inconsistent");
		}
	}

	/**
	 * {@inheritDoc}
	 */
	@Override
	public boolean isInitializedEmpty(String tenant, String target, long epoch, String recoveryId)
	{
		return "OK".equals(execute(PROBE, tenant, target, epoch, recoveryId));
	}
}
