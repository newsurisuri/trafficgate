/*
 * @(#)RedisQueueProjection.java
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

import org.springframework.dao.DataAccessException;
import org.springframework.data.redis.connection.RedisConnection;
import org.springframework.data.redis.connection.ReturnType;
import org.springframework.data.redis.core.RedisCallback;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Component;
import per.surisuri.trafficgate.domain.queue.EQueueStatus;
import per.surisuri.trafficgate.domain.queue.QueueItem;
import per.surisuri.trafficgate.domain.queue.QueueOperation;
import per.surisuri.trafficgate.domain.queue.QueueProjectionInconsistentException;
import per.surisuri.trafficgate.domain.queue.QueueProjectionPort;
import per.surisuri.trafficgate.domain.queue.QueueProjectionUnavailableException;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

/**
 * Redis Lua 스크립트로 대기 선두와 순서가 있는 outbox를 처리한다.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-03
 */
@Component
public class RedisQueueProjection implements QueueProjectionPort
{
	/**
	 * 한 Redis 실행에서 확인할 최대 항목 수.
	 */
	private static final int PROOF_PAGE_SIZE = 512;
	/**
	 * 감시 시작 후 메타데이터를 확인하고 원래 Redis 항목 수를 반환한다.
	 */
	private static final byte[] PROOF_COUNT = ("""
			local mt = redis.call('TYPE', KEYS[1]).ok
			local wt = redis.call('TYPE', KEYS[2]).ok
			if mt ~= 'hash' or (wt ~= 'none' and wt ~= 'zset') then return -1 end
			if redis.call('HGET', KEYS[1], 'initialized') ~= '1'
			    or redis.call('HGET', KEYS[1], 'epoch') ~= ARGV[1]
			    or redis.call('HGET', KEYS[1], 'applied_sequence') ~= ARGV[2] then return -1 end
			return redis.call('ZCARD', KEYS[2])
			""").getBytes(StandardCharsets.UTF_8);
	/**
	 * 제한된 페이지의 모든 항목과 점수를 비교한다.
	 */
	private static final byte[] PROOF_PAGE = ("""
			if redis.call('TYPE', KEYS[1]).ok ~= 'hash'
			    or (redis.call('TYPE', KEYS[2]).ok ~= 'zset' and redis.call('TYPE', KEYS[2]).ok ~= 'none')
			    or redis.call('HGET', KEYS[1], 'initialized') ~= '1'
			    or redis.call('HGET', KEYS[1], 'epoch') ~= ARGV[1]
			    or redis.call('HGET', KEYS[1], 'applied_sequence') ~= ARGV[2] then return -1 end
			for i = 3, #ARGV, 2 do
			  local score = redis.call('ZSCORE', KEYS[2], ARGV[i])
			  if not score or tonumber(score) ~= tonumber(ARGV[i + 1]) then return 0 end
			end
			return 1
			""").getBytes(StandardCharsets.UTF_8);

	/**
	 * {@inheritDoc}
	 */
	@Override
	public boolean matchesPaged(String tenantId, String targetId, long epoch, long appliedSequence,
								java.util.function.LongFunction<List<QueueItem>> page)
	{
		// Cluster는 여러 키의 동일 슬롯과 WATCH 연결 고정이 보장되지 않아 허용하지 않는다.
		// Sentinel 전환 중 WATCH/EXEC 결과가 불확실하면 아래 예외 처리에서 차단하고,
		// 다음 호출은 Sentinel이 새로 선출한 마스터에서 전체 페이지 증명을 다시 수행한다.
		if(!(redis.getConnectionFactory() instanceof org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory factory)
				|| factory.isClusterAware())
		{
			throw new QueueProjectionUnavailableException();
		}
		QueueRedisKeys keys = QueueRedisKeys.of(tenantId, targetId, epoch);
		var databaseFailure = new java.util.concurrent.atomic.AtomicReference<DataAccessException>();
		java.util.function.LongFunction<List<QueueItem>> databasePage = after ->
		{
			try
			{
				return page.apply(after);
			}
			catch(DataAccessException exception)
			{
				databaseFailure.set(exception);
				throw exception;
			}
		};
		try
		{
			Boolean result = redis.execute(
					(RedisCallback<Boolean>) connection -> verifyPages(connection, keys, epoch, appliedSequence,
																	   databasePage));
			if(result == null)
			{
				throw new QueueProjectionUnavailableException();
			}
			return result;
		}
		catch(DataAccessException exception)
		{
			if(databaseFailure.get() != null)
			{
				throw databaseFailure.get();
			}
			throw new QueueProjectionUnavailableException(exception);
		}
	}

	/**
	 * 같은 전용 연결의 WATCH와 임의 연결 표식으로 모든 페이지의 단일 검증 세대를 보장한다.
	 *
	 * @param connection 검사에 사용할 Redis 연결
	 * @param keys       대상 Redis 키
	 * @param epoch      대상 세대
	 * @param sequence   적용 순번
	 * @param page       DB 대기 페이지 조회 함수
	 * @return 완전 일치와 감시 확인이 성공한 경우 true
	 */
	private boolean verifyPages(RedisConnection connection, QueueRedisKeys keys, long epoch, long sequence,
								java.util.function.LongFunction<List<QueueItem>> page)
	{
		byte[] metadata = bytes(keys.metadata()), waiting = bytes(keys.waiting());
		String token = "trafficgate-proof-" + UUID.randomUUID();
		String original = clientName(connection);
		try
		{
			setClientName(connection, token);
			connection.watch(metadata, waiting);
			long expected = proofScript(connection, PROOF_COUNT, metadata, waiting,
										List.of(Long.toString(epoch), Long.toString(sequence)));
			if(expected < 0)
			{
				throw new QueueProjectionInconsistentException();
			}
			long cursor = 0, seen = 0;
			while(true)
			{
				List<QueueItem> items = page.apply(cursor);
				if(items == null || items.size() > PROOF_PAGE_SIZE)
				{
					throw new IllegalArgumentException("invalid proof page");
				}
				if(items.isEmpty())
				{
					break;
				}
				var arguments = new ArrayList<String>(2 + 2 * items.size());
				arguments.add(Long.toString(epoch));
				arguments.add(Long.toString(sequence));
				for(QueueItem item : items)
				{
					if(item.status() != EQueueStatus.WAITING || item.sequence() <= cursor
							|| item.sequence() > 9007199254740992L)
					{
						throw new IllegalArgumentException("invalid waiting item");
					}
					cursor = item.sequence();
					arguments.add(UUID.fromString(item.id()).toString());
					arguments.add(Long.toString(cursor));
				}
				long matched = proofScript(connection, PROOF_PAGE, metadata, waiting, arguments);
				if(matched < 0)
				{
					throw new QueueProjectionInconsistentException();
				}
				if(matched != 1)
				{
					return false;
				}
				seen = Math.addExact(seen, items.size());
				if(seen > expected)
				{
					return false;
				}
				if(items.size() < PROOF_PAGE_SIZE)
				{
					break;
				}
			}
			if(seen != expected)
			{
				return false;
			}
			connection.multi();
			connection.serverCommands().getClientName();
			List<Object> committed = connection.exec();
			return committed != null && committed.size() == 1 && token.equals(committed.get(0));
		}
		finally
		{
			if(connection.isQueueing())
			{
				connection.discard();
			}
			connection.unwatch();
			setClientName(connection, original == null ? "" : original);
		}
	}

	/**
	 * @param connection 검사에 사용할 Redis 연결
	 * @return 현재 전용 연결의 이름; 설정되지 않았으면 null
	 */
	private String clientName(RedisConnection connection)
	{
		connection.multi();
		connection.serverCommands().getClientName();
		List<Object> result = connection.exec();
		if(result == null || result.size() != 1 || (result.get(0) != null && !(result.get(0) instanceof String)))
		{
			throw new QueueProjectionUnavailableException();
		}
		return (String) result.get(0);
	}

	/**
	 * 전용 연결의 이름을 바꾼다.
	 *
	 * @param connection 검사에 사용할 Redis 연결
	 * @param name       설정할 이름
	 */
	private void setClientName(RedisConnection connection, String name)
	{
		connection.multi();
		connection.serverCommands().setClientName(bytes(name));
		List<Object> result = connection.exec();
		if(result == null || result.size() != 1 || !"OK".equals(result.get(0)))
		{
			throw new QueueProjectionUnavailableException();
		}
	}

	/**
	 * 제한된 Lua 명령을 WATCH와 같은 전용 연결에서 실행한다.
	 *
	 * @param connection 검사에 사용할 Redis 연결
	 * @param script     실행할 스크립트
	 * @param metadata   메타데이터 키
	 * @param waiting    대기열 키
	 * @param arguments  스크립트 인자
	 * @return Redis의 정수 응답
	 */
	private long proofScript(RedisConnection connection, byte[] script, byte[] metadata, byte[] waiting,
							 List<String> arguments)
	{
		byte[][] values = new byte[2 + arguments.size()][];
		values[0] = metadata;
		values[1] = waiting;
		for(int i = 0; i < arguments.size(); i++)
		{
			values[i + 2] = bytes(arguments.get(i));
		}
		connection.openPipeline();
		List<Object> result;
		try
		{
			connection.scriptingCommands().eval(script, ReturnType.INTEGER, 2, values);
		}
		finally
		{
			result = connection.closePipeline();
		}
		if(result.size() != 1 || !(result.get(0) instanceof Number))
		{
			throw new QueueProjectionUnavailableException();
		}
		return ((Number) result.get(0)).longValue();
	}

	/**
	 * Redis 문자열 인자를 UTF-8로 변환한다.
	 *
	 * @param value 변환할 문자열
	 * @return 인코딩된 바이트
	 */
	private static byte[] bytes(String value)
	{
		return value.getBytes(StandardCharsets.UTF_8);
	}

	/**
	 * Redis 대기열 선두와 메타데이터를 확인하는 스크립트.
	 */
	private static final DefaultRedisScript<String> HEAD = new DefaultRedisScript<>("""
																							local metadataType = redis.call('TYPE', KEYS[1]).ok
																							local waitingType = redis.call('TYPE', KEYS[2]).ok
																							if metadataType ~= 'hash' or (waitingType ~= 'none' and waitingType ~= 'zset') then return 'INVALID' end
																							if redis.call('HGET', KEYS[1], 'initialized') ~= '1'
																							    or redis.call('HGET', KEYS[1], 'epoch') ~= ARGV[1]
																							    or redis.call('HGET', KEYS[1], 'applied_sequence') ~= ARGV[2] then
																							  return 'INVALID'
																							end
																							local first = redis.call('ZRANGE', KEYS[2], 0, 0)
																							if #first == 0 then return 'EMPTY' end
																							return first[1]
																							""", String.class);
	/**
	 * 메타데이터와 대기 인원 차이를 원자적으로 확인한다.
	 */
	private static final DefaultRedisScript<Long> COUNT_MATCH = new DefaultRedisScript<>("""
																								 local mt = redis.call('TYPE', KEYS[1]).ok
																								 local wt = redis.call('TYPE', KEYS[2]).ok
																								 if mt ~= 'hash' or (wt ~= 'none' and wt ~= 'zset') then return -1 end
																								 if redis.call('HGET', KEYS[1], 'initialized') ~= '1'
																								     or redis.call('HGET', KEYS[1], 'epoch') ~= ARGV[1]
																								     or redis.call('HGET', KEYS[1], 'applied_sequence') ~= ARGV[2] then return -1 end
																								 if redis.call('ZCARD', KEYS[2]) ~= tonumber(ARGV[3]) then return 0 end
																								 return 1
																								 """, Long.class);
	/**
	 * 대기열 투영 작업을 원자적으로 반영하는 Redis 스크립트.
	 */
	private static final DefaultRedisScript<String> APPLY = new DefaultRedisScript<>("""
																							 local metadataType = redis.call('TYPE', KEYS[1]).ok
																							 local waitingType = redis.call('TYPE', KEYS[2]).ok
																							 if metadataType ~= 'hash' or (waitingType ~= 'none' and waitingType ~= 'zset') then return 'INVALID' end
																							 if redis.call('HGET', KEYS[1], 'initialized') ~= '1'
																							     or redis.call('HGET', KEYS[1], 'epoch') ~= ARGV[1] then return 'INVALID' end
																							 local applied = tonumber(redis.call('HGET', KEYS[1], 'applied_sequence'))
																							 local wanted = tonumber(ARGV[2])
																							 if not applied or not wanted then return 'INVALID' end
																							 if applied == wanted then
																							   if redis.call('HGET', KEYS[1], 'last_operation_id') == ARGV[3]
																							       and redis.call('HGET', KEYS[1], 'last_digest') == ARGV[4] then return 'OK' end
																							   return 'CONFLICT'
																							 end
																							 if applied ~= wanted - 1 then return 'OUT_OF_ORDER' end
																							 if ARGV[5] == 'ENQUEUE' then
																							   if redis.call('ZSCORE', KEYS[2], ARGV[6]) then return 'CONFLICT' end
																							   redis.call('ZADD', KEYS[2], 'NX', ARGV[7], ARGV[6])
																							 elseif ARGV[5] == 'DEQUEUE' then
																							   local first = redis.call('ZRANGE', KEYS[2], 0, 0)
																							   if #first ~= 1 or first[1] ~= ARGV[6] then return 'HEAD_MISMATCH' end
																							   redis.call('ZREM', KEYS[2], ARGV[6])
																							 elseif ARGV[5] == 'EXPIRE' then
																							   local score = redis.call('ZSCORE', KEYS[2], ARGV[6])
																							   if not score or not tonumber(ARGV[7]) or tonumber(score) ~= tonumber(ARGV[7]) then return 'ENTRY_MISMATCH' end
																							   if redis.call('ZREM', KEYS[2], ARGV[6]) ~= 1 then return 'ENTRY_MISMATCH' end
																							 else return 'INVALID' end
																							 redis.call('HSET', KEYS[1], 'applied_sequence', ARGV[2],
																							     'last_operation_id', ARGV[3], 'last_digest', ARGV[4])
																							 return 'OK'
																							 """, String.class);
	/**
	 * Redis 문자열 자료 접근 템플릿.
	 */
	private final StringRedisTemplate redis;

	/**
	 * Redis 대기열 투영을 만든다.
	 *
	 * @param redis Redis 접근 템플릿
	 */
	public RedisQueueProjection(StringRedisTemplate redis)
	{
		this.redis = redis;
	}

	/**
	 * {@inheritDoc}
	 */
	@Override
	public Optional<UUID> head(String tenantId, String targetId, long epoch, long appliedSequence)
	{
		QueueRedisKeys keys = QueueRedisKeys.of(tenantId, targetId, epoch);
		String result;
		try
		{
			result = redis.execute(HEAD, List.of(keys.metadata(), keys.waiting()), Long.toString(epoch),
								   Long.toString(appliedSequence));
		}
		catch(DataAccessException exception)
		{
			throw new QueueProjectionUnavailableException(exception);
		}
		if(result == null)
		{
			throw new QueueProjectionUnavailableException();
		}
		if("INVALID".equals(result))
		{
			throw new QueueProjectionInconsistentException();
		}
		if("EMPTY".equals(result))
		{
			return Optional.empty();
		}
		try
		{
			return Optional.of(UUID.fromString(result));
		}
		catch(IllegalArgumentException exception)
		{
			throw new QueueProjectionInconsistentException();
		}
	}

	/**
	 * {@inheritDoc}
	 */
	@Override
	public boolean countMatches(String tenantId, String targetId, long epoch, long appliedSequence, long expectedCount)
	{
		if(expectedCount < 0)
		{
			throw new IllegalArgumentException("invalid waiting count");
		}
		QueueRedisKeys keys = QueueRedisKeys.of(tenantId, targetId, epoch);
		Long result;
		try
		{
			result = redis.execute(COUNT_MATCH, List.of(keys.metadata(), keys.waiting()), Long.toString(epoch),
								   Long.toString(appliedSequence), Long.toString(expectedCount));
		}
		catch(DataAccessException exception)
		{
			throw new QueueProjectionUnavailableException(exception);
		}
		if(result == null)
		{
			throw new QueueProjectionUnavailableException();
		}
		if(result == -1)
		{
			throw new QueueProjectionInconsistentException();
		}
		return result == 1;
	}

	/**
	 * {@inheritDoc}
	 */
	@Override
	public void apply(String tenantId, String targetId, QueueOperation operation)
	{
		QueueRedisKeys keys = QueueRedisKeys.of(tenantId, targetId, operation.epoch());
		String result;
		try
		{
			result = redis.execute(APPLY, List.of(keys.metadata(), keys.waiting()), Long.toString(operation.epoch()),
								   Long.toString(operation.operationSequence()), operation.id(), operation.digest(),
								   operation.operation().name(), operation.entryId(),
								   Long.toString(operation.queueSequence()));
		}
		catch(DataAccessException exception)
		{
			throw new QueueProjectionUnavailableException(exception);
		}
		if(result == null)
		{
			throw new QueueProjectionUnavailableException();
		}
		if(!"OK".equals(result))
		{
			throw new QueueProjectionInconsistentException();
		}
	}
}
