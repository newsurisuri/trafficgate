/*
 * @(#)QueueStateRepository.java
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
package per.surisuri.trafficgate.external.repository;

import org.springframework.stereotype.Repository;
import org.springframework.transaction.support.TransactionSynchronizationManager;
import per.surisuri.trafficgate.common.tenant.TenantContext;
import per.surisuri.trafficgate.domain.queue.EQueueOperationType;
import per.surisuri.trafficgate.domain.queue.EQueueStatus;
import per.surisuri.trafficgate.domain.queue.ETargetGuardState;
import per.surisuri.trafficgate.domain.queue.QueueEtaSnapshot;
import per.surisuri.trafficgate.domain.queue.QueueGuard;
import per.surisuri.trafficgate.domain.queue.QueueHealthSnapshot;
import per.surisuri.trafficgate.domain.queue.QueueItem;
import per.surisuri.trafficgate.domain.queue.QueueOperation;
import per.surisuri.trafficgate.domain.queue.QueueStatePort;
import per.surisuri.trafficgate.domain.queue.QueueVisitorStatus;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

/**
 * MyBatis를 사용해 잠긴 대상의 복합 대기열 변경을 기록한다.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-03
 */
@Repository
public class QueueStateRepository
		implements QueueStatePort
{
	/**
	 * 해당 저장소의 DB SQL 매퍼.
	 */
	private final QueueMapper mapper;

	/**
	 * 대기열 상태와 outbox를 처리할 SQL 매퍼를 연결한다.
	 *
	 * @param mapper 테넌트별 대기열 SQL 매퍼
	 */
	public QueueStateRepository(QueueMapper mapper)
	{
		this.mapper = mapper;
	}

	/**
	 * {@inheritDoc}
	 */
	@Override
	public Optional<QueueGuard> lock(String tenantId, String targetId)
	{
		validate(tenantId);
		return Optional.ofNullable(mapper.lock(tenantId, targetId)).map(QueueAssembler::guard);
	}

	/**
	 * {@inheritDoc}
	 */
	@Override
	public Optional<QueueGuard> share(String tenantId, String targetId)
	{
		validate(tenantId);
		return Optional.ofNullable(mapper.share(tenantId, targetId)).map(QueueAssembler::guard);
	}

	/**
	 * {@inheritDoc}
	 */
	@Override
	public boolean isHealthy(String tenantId, String targetId, long epoch)
	{
		validate(tenantId);
		return mapper.healthy(tenantId, targetId, epoch);
	}

	/**
	 * {@inheritDoc}
	 */
	@Override
	public Optional<QueueItem> findLive(String tenantId, String targetId, String visitorId, long epoch)
	{
		validate(tenantId);
		return Optional.ofNullable(mapper.live(tenantId, targetId, visitorId, epoch)).map(QueueAssembler::item);
	}

	/**
	 * {@inheritDoc}
	 */
	@Override
	public Optional<QueueItem> waitingHead(String tenantId, String targetId, long epoch)
	{
		validate(tenantId);
		return Optional.ofNullable(mapper.head(tenantId, targetId, epoch)).map(QueueAssembler::item);
	}

	/**
	 * {@inheritDoc}
	 */
	@Override
	public List<QueueItem> waitingPage(String tenantId, String targetId, long epoch, long afterSequence, int limit)
	{
		validate(tenantId);
		if(afterSequence < 0 || limit < 1 || limit > 512)
		{
			throw new IllegalArgumentException("invalid waiting page");
		}
		return mapper.waitingPage(tenantId, targetId, epoch, afterSequence, limit).stream().map(QueueAssembler::item).toList();
	}

	/**
	 * {@inheritDoc}
	 */
	@Override
	public QueueHealthSnapshot healthSnapshot(String tenantId, String targetId, long epoch, int capacity)
	{
		validate(tenantId);
		if(capacity < 1)
		{
			throw new IllegalArgumentException("invalid target capacity");
		}
		var row = mapper.healthSnapshot(tenantId, targetId, epoch, capacity);
		return new QueueHealthSnapshot(row.waitingHead() == null ? null
		                                                         : UUID.fromString(row.waitingHead()), row.hasDueWork(), row.hasCapacity(), row.observedAt().toInstant());
	}

	/**
	 * {@inheritDoc}
	 */
	@Override
	public long waitingAhead(String tenantId, String targetId, long epoch, long sequence)
	{
		validate(tenantId);
		return mapper.waitingAhead(tenantId, targetId, epoch, sequence);
	}

	/**
	 * {@inheritDoc}
	 */
	@Override
	public long waitingCount(String tenantId, String targetId, long epoch)
	{
		validate(tenantId);
		return mapper.waitingCount(tenantId, targetId, epoch);
	}

	/**
	 * {@inheritDoc}
	 */
	@Override
	public List<QueueVisitorStatus> visitorStatuses(String tenantId, String targetId, long epoch, List<String> visitors)
	{
		validate(tenantId);
		if(visitors.isEmpty() || visitors.size() > 200)
		{
			throw new IllegalArgumentException("invalid visitor batch");
		}
		return mapper.visitorStatuses(tenantId, targetId, epoch, visitors).stream().map(QueueAssembler::visitorStatus).toList();
	}

	/**
	 * {@inheritDoc}
	 */
	@Override
	public List<Long> recentPromotionAges(String tenantId, String targetId, long epoch)
	{
		validate(tenantId);
		return mapper.recentPromotionAges(tenantId, targetId, epoch);
	}

	/**
	 * {@inheritDoc}
	 */
	@Override
	public QueueEtaSnapshot etaSnapshot(String tenantId, String targetId, long epoch, int capacity)
	{
		validate(tenantId);
		if(capacity < 1 || capacity > 100_000)
		{
			throw new IllegalArgumentException("invalid target capacity");
		}
		var rows = mapper.etaSnapshot(tenantId, targetId, epoch);
		if(rows.isEmpty())
		{
			throw new IllegalStateException("ETA snapshot target unavailable");
		}
		var first = rows.get(0);
		return new QueueEtaSnapshot(first.capacity(), first.reservedCount(), first.activeCount(), rows.stream().map(QueueEtaSnapshotRow::activeUntil).filter(java.util.Objects::nonNull).map(java.sql.Timestamp::toInstant).toList(), first.observedAt().toInstant());
	}

	/**
	 * {@inheritDoc}
	 */
	@Override
	public long occupied(String tenantId, String targetId, long epoch)
	{
		validate(tenantId);
		return mapper.occupied(tenantId, targetId, epoch);
	}

	/**
	 * {@inheritDoc}
	 */
	@Override
	public UUID register(String tenantId, String targetId, String visitorId, QueueGuard guard)
	{
		validate(tenantId);
		requireOperationCapacity(guard);
		if(guard.nextQueueSequence() >= 9007199254740992L)
		{
			throw new IllegalStateException("queue sequence limit reached");
		}
		UUID entryId = UUID.randomUUID();
		requireOne(mapper.advance(tenantId, targetId, guard.epoch(), 1));
		requireOne(mapper.insertEntry(tenantId, targetId, visitorId, entryId.toString(), guard.epoch(),
		                              guard.nextQueueSequence() + 1));
		insertOperation(tenantId, targetId, guard, entryId.toString(),
		                guard.nextQueueSequence() + 1, EQueueOperationType.ENQUEUE);
		return entryId;
	}

	/**
	 * {@inheritDoc}
	 */
	@Override
	public void reserve(String tenantId, String targetId, QueueItem item, QueueGuard guard)
	{
		validate(tenantId);
		requireOperationCapacity(guard);
		requireOne(mapper.advance(tenantId, targetId, guard.epoch(), 0));
		requireOne(mapper.reserve(tenantId, targetId, item.id(), guard.epoch()));
		insertOperation(tenantId, targetId, guard, item.id(), item.sequence(), EQueueOperationType.DEQUEUE);
	}

	/**
	 * {@inheritDoc}
	 */
	@Override
	public void expireWaiting(String tenantId, String targetId, QueueItem item, QueueGuard guard)
	{
		validate(tenantId);
		if(item == null || guard == null || item.status() != EQueueStatus.WAITING || item.sequence() < 1
				|| guard.state() != ETargetGuardState.RUNNING || !guard.healthy()
				|| guard.nextOperationSequence() != guard.appliedSequence())
		{
			throw new IllegalStateException("waiting expiration is unavailable");
		}
		requireOperationCapacity(guard);
		UUID operationId = UUID.randomUUID();
		long operationSequence = guard.nextOperationSequence() + 1;
		String digest = operationDigest(operationId.toString(), item.id(), guard.epoch(), operationSequence, item.sequence(), EQueueOperationType.EXPIRE);
		requireOne(mapper.expireWaiting(tenantId, targetId, item.id(), guard.epoch(), item.sequence(), guard.nextOperationSequence(), operationId.toString(), digest));
	}

	/**
	 * {@inheritDoc}
	 */
	@Override
	public Optional<QueueOperation> pending(String tenantId, String targetId, long epoch)
	{
		validate(tenantId);
		return Optional.ofNullable(mapper.pending(tenantId, targetId, epoch)).map(QueueAssembler::operation).map(operation ->
																												 {
																													 String expected = operationDigest(operation.id(), operation.entryId(), operation.epoch(), operation.operationSequence(), operation.queueSequence(), operation.operation());
																													 if(!MessageDigest.isEqual(expected.getBytes(StandardCharsets.US_ASCII), operation.digest().getBytes(StandardCharsets.US_ASCII)))
																													 {
																														 throw new IllegalStateException("outbox payload is inconsistent");
																													 }
																													 return operation;
																												 });
	}

	/**
	 * {@inheritDoc}
	 */
	@Override
	public void complete(String tenantId, String targetId, QueueOperation operation)
	{
		validate(tenantId);
		requireOne(mapper.complete(tenantId, targetId, operation.id(), operation.epoch(), operation.operationSequence()));
		requireOne(mapper.updateWatermark(tenantId, targetId, operation.epoch(), operation.operationSequence()));
	}

	/**
	 * 대상의 다음 작업 순번으로 무결성 값이 포함된 outbox 작업을 저장한다.
	 *
	 * @param tenantId      현재 테넌트 식별자
	 * @param targetId      잠긴 대상 식별자
	 * @param guard         변경 전 대상 상태
	 * @param entryId       대기 항목의 UUID 문자열
	 * @param queueSequence 대기 항목의 순번
	 * @param operation     저장할 작업 종류
	 */
	private void insertOperation(String tenantId, String targetId, QueueGuard guard, String entryId, long queueSequence, EQueueOperationType operation)
	{
		UUID operationId = UUID.randomUUID();
		long sequence = guard.nextOperationSequence() + 1;
		String digest = operationDigest(operationId.toString(), entryId, guard.epoch(), sequence, queueSequence, operation);
		requireOne(mapper.insertOperation(tenantId, targetId, operationId.toString(), entryId, guard.epoch(), sequence, operation.name(), digest));
	}

	/**
	 * 작업 내용의 SHA-256 무결성 값을 계산한다.
	 *
	 * @param value 해시할 작업 내용
	 * @return 16진수로 표현한 해시
	 * @throws IllegalStateException SHA-256을 사용할 수 없는 경우
	 */
	private static String digest(String value)
	{
		try
		{
			return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(value.getBytes(StandardCharsets.UTF_8)));
		}
		catch(NoSuchAlgorithmException exception)
		{
			throw new IllegalStateException("SHA-256 is unavailable", exception);
		}
	}

	/**
	 * outbox 작업을 구성하는 식별자와 순번에서 무결성 값을 계산한다.
	 *
	 * @param id                작업 식별자
	 * @param entryId           대기 항목 식별자
	 * @param epoch             대기열 세대
	 * @param operationSequence 작업 순번
	 * @param queueSequence     대기 순번
	 * @param operation         작업 종류
	 * @return 작업 내용의 SHA-256 해시
	 */
	private static String operationDigest(String id, String entryId, long epoch, long operationSequence, long queueSequence, EQueueOperationType operation)
	{
		return digest(id + ":" + entryId + ":" + epoch + ":" + operationSequence + ":" + queueSequence + ":"
				              + operation.name());
	}

	/**
	 * 활성 트랜잭션과 현재 테넌트의 일치 여부를 확인한다.
	 *
	 * @param tenantId 요청한 테넌트 식별자
	 * @throws IllegalStateException    트랜잭션 또는 테넌트 문맥이 없는 경우
	 * @throws IllegalArgumentException 요청한 테넌트와 현재 문맥이 일치하지 않는 경우
	 */
	private static void validate(String tenantId)
	{
		if(!TransactionSynchronizationManager.isActualTransactionActive())
		{
			throw new IllegalStateException("an active transaction is required");
		}
		if(!TenantContext.requireTenantId().equals(tenantId))
		{
			throw new IllegalArgumentException("tenant does not match context");
		}
	}

	/**
	 * 대기열 상태 변경이 정확히 한 행에 적용됐는지 확인한다.
	 *
	 * @param updated 변경된 행 수
	 * @throws IllegalStateException 변경된 행 수가 1이 아닌 경우
	 */
	private static void requireOne(int updated)
	{
		if(updated != 1)
		{
			throw new IllegalStateException("queue state changed unexpectedly");
		}
	}

	/**
	 * 다음 outbox 작업 순번을 안전하게 할당할 수 있는지 확인한다.
	 *
	 * @param guard 현재 대상 상태
	 * @throws IllegalStateException 작업 순번 상한에 도달한 경우
	 */
	private static void requireOperationCapacity(QueueGuard guard)
	{
		if(guard.nextOperationSequence() >= 9007199254740992L)
		{
			throw new IllegalStateException("operation sequence limit reached");
		}
	}
}
