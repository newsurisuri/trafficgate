/*
 * @(#)QueueCoordinator.java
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
package per.surisuri.trafficgate.application.queue;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import per.surisuri.trafficgate.common.tenant.TenantContext;
import per.surisuri.trafficgate.domain.queue.EQueueStatus;
import per.surisuri.trafficgate.domain.queue.ETargetGuardState;
import per.surisuri.trafficgate.domain.queue.QueueGuard;
import per.surisuri.trafficgate.domain.queue.QueueItem;
import per.surisuri.trafficgate.domain.queue.QueueOperation;
import per.surisuri.trafficgate.domain.queue.QueueProjectionInconsistentException;
import per.surisuri.trafficgate.domain.queue.QueueProjectionPort;
import per.surisuri.trafficgate.domain.queue.QueueStatePort;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.stream.Collectors;

/**
 * 테넌트별 대기 등록, 선두 승격과 outbox 반영을 조정한다.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-03
 */
@Service
public class QueueCoordinator
{
	/**
	 * 대기열과 대상 상태 저장소 계약.
	 */
	private final QueueStatePort state;
	/**
	 * Redis 대기열 투영 계약.
	 */
	private final QueueProjectionPort projection;
	/**
	 * 불일치 시 대상 세대를 차단하는 복구 서비스.
	 */
	private final QueueRecoveryService recovery;

	/**
	 * 대기 상태와 Redis 투영 계약을 연결한다.
	 *
	 * @param state      대기 상태 및 outbox 저장 계약
	 * @param projection Redis 대기열 확인 및 반영 계약
	 * @param recovery   Redis 불일치 차단 서비스
	 */
	@Autowired
	public QueueCoordinator(QueueStatePort state, QueueProjectionPort projection, QueueRecoveryService recovery)
	{
		this.state = state;
		this.projection = projection;
		this.recovery = recovery;
	}

	/**
	 * 복구 서비스가 없는 단위 테스트용 생성자.
	 *
	 * @param state      대기 상태 저장 계약
	 * @param projection Redis 대기열 투영 계약
	 */
	public QueueCoordinator(QueueStatePort state, QueueProjectionPort projection)
	{
		this(state, projection, null);
	}

	/**
	 * 현재 테넌트의 기존 유효 항목을 반환하거나 대기 항목과 Redis 반영 작업을 생성한다.
	 *
	 * @param targetId  대기 대상 식별자
	 * @param visitorId 인증된 방문자 식별자
	 * @return 기존 유효 항목 또는 새 대기 항목 식별자
	 * @throws IllegalArgumentException 식별자가 비었거나 128자를 넘는 경우
	 */
	@Transactional(timeout = 5, noRollbackFor = QueueProjectionInconsistentException.class)
	public UUID register(String targetId, String visitorId)
	{
		String tenant = TenantContext.requireTenantId();
		requireIdentifier(targetId);
		requireIdentifier(visitorId);
		QueueGuard guard = locked(tenant, targetId);
		requireHealthy(guard);
		requireSynchronized(guard);
		verifyHead(tenant, targetId, guard);
		Optional<QueueItem> existing = state.findLive(tenant, targetId, visitorId, guard.epoch());
		UUID id;
		if(existing.isPresent())
		{
			id = UUID.fromString(existing.orElseThrow().id());
		}
		else
		{
			// 등록·승격·상한 변경은 같은 대상 행 잠금을 사용한다.
			if(guard.waitingLimitEnabled() && state.waitingCount(tenant, targetId, guard.epoch()) >= guard.maxWaiting())
			{
				throw new QueueFullException();
			}
			id = state.register(tenant, targetId, visitorId, guard);
		}
		requireStillHealthy(tenant, targetId, guard.epoch());
		return id;
	}

	/**
	 * DB 선두와 Redis first member만 비교해 불일치를 같은 대상 세대에서 차단한다.
	 *
	 * @param tenant 테넌트 식별자
	 * @param target 대상 식별자
	 * @param guard  잠긴 대상 상태
	 */
	private void verifyHead(String tenant, String target, QueueGuard guard)
	{
		Optional<UUID> redisHead;
		Optional<QueueItem> databaseHead;
		try
		{
			redisHead = projection.head(tenant, target, guard.epoch(), guard.appliedSequence());
			databaseHead = state.waitingHead(tenant, target, guard.epoch());
		}
		catch(QueueProjectionInconsistentException exception)
		{
			if(recovery != null)
			{
				recovery.blockRedis(target, guard.epoch());
			}
			throw exception;
		}
		if(!databaseHead.map(item -> UUID.fromString(item.id())).equals(redisHead))
		{
			if(recovery != null)
			{
				recovery.blockRedis(target, guard.epoch());
			}
			throw new QueueProjectionInconsistentException();
		}
	}

	/**
	 * 호출자가 식별한 방문자의 현재 상태와 FIFO 대기 인원을 조회한다.
	 *
	 * @param targetId  대기 대상 식별자
	 * @param visitorId 인증된 방문자 식별자
	 * @return 현재 세대의 대기·예약·입장 상태; 해당 항목이 없으면 빈 값
	 * @throws IllegalArgumentException 식별자가 비었거나 128자를 넘는 경우
	 */
	@Transactional(timeout = 5)
	public Optional<QueueStatus> status(String targetId, String visitorId)
	{
		String tenant = TenantContext.requireTenantId();
		requireIdentifier(targetId);
		requireIdentifier(visitorId);
		QueueGuard guard = state.share(tenant, targetId).orElseThrow(() -> new IllegalStateException("target is unavailable"));
		requireHealthy(guard);
		requireSynchronized(guard);
		projection.head(tenant, targetId, guard.epoch(), guard.appliedSequence());
		Optional<QueueItem> entry = state.findLive(tenant, targetId, visitorId, guard.epoch());
		List<Long> samples = entry.filter(item -> item.status()
				== EQueueStatus.WAITING).map(item -> state.recentPromotionAges(tenant, targetId, guard.epoch())).orElseGet(List::of);
		var etaSnapshot = entry.filter(item -> item.status()
				== EQueueStatus.WAITING).map(item -> state.etaSnapshot(tenant, targetId, guard.epoch(), guard.capacity())).orElse(null);
		Optional<QueueStatus> result = entry.map(item ->
												 {
													 Long ahead = item.status() == EQueueStatus.WAITING
			                                                      ? state.waitingAhead(tenant, targetId, guard.epoch(), item.sequence())
			                                                      : null;
													 return new QueueStatus(UUID.fromString(item.id()), item.status(),
			                                                                ahead == null ? null : ahead + 1, ahead,
			                                                                ahead == null ? null : WaitEstimate.seconds(
					                                                                ahead + 1, samples, etaSnapshot));
												 });
		requireStillHealthy(tenant, targetId, guard.epoch());
		return result;
	}

	/**
	 * 한 대상에 연결된 방문자들의 상태를 배치로 조회한다.
	 *
	 * @param targetId 대기 대상 식별자
	 * @param visitors 방문자 식별자 목록, 1~200개
	 * @return 현재 상태가 있는 방문자 식별자와 상태의 맵
	 * @throws IllegalArgumentException 대상 또는 방문자 목록이 유효하지 않은 경우
	 */
	@Transactional(timeout = 5)
	public Map<String, QueueStatus> statuses(String targetId, List<String> visitors)
	{
		String tenant = TenantContext.requireTenantId();
		requireIdentifier(targetId);
		if(visitors == null || visitors.isEmpty() || visitors.size() > 200)
		{
			throw new IllegalArgumentException("invalid visitor batch");
		}
		visitors.forEach(QueueCoordinator::requireIdentifier);
		QueueGuard guard = state.share(tenant, targetId).orElseThrow(() -> new IllegalStateException("target is unavailable"));
		requireHealthy(guard);
		requireSynchronized(guard);
		projection.head(tenant, targetId, guard.epoch(), guard.appliedSequence());
		var rows = state.visitorStatuses(tenant, targetId, guard.epoch(), visitors);
		List<Long> samples = rows.stream().anyMatch(item -> item.position() != null)
		                     ? state.recentPromotionAges(tenant, targetId, guard.epoch()) : List.of();
		var etaSnapshot = rows.stream().anyMatch(item -> item.position() != null)
		                  ? state.etaSnapshot(tenant, targetId, guard.epoch(), guard.capacity()) : null;
		Map<String, QueueStatus> result = rows.stream().collect(Collectors.toUnmodifiableMap(item -> item.visitorId(), item -> new QueueStatus(UUID.fromString(item.entryId()), item.status(), item.position(),
		                                                                                                                                       item.position()
				                                                                                                                                       == null
		                                                                                                                                       ? null
		                                                                                                                                       :
		                                                                                                                                       item.position()
				                                                                                                                                       - 1,
		                                                                                                                                       item.position()
				                                                                                                                                       == null
		                                                                                                                                       ? null
		                                                                                                                                       : WaitEstimate.seconds(item.position(), samples, etaSnapshot))));
		requireStillHealthy(tenant, targetId, guard.epoch());
		return result;
	}

	/**
	 * DB와 Redis의 선두가 일치할 때 정원 안에서 첫 대기자를 예약한다.
	 *
	 * @param targetId 대기 대상 식별자
	 * @return 예약한 항목 식별자; 대기자가 없거나 정원이 찼으면 빈 값
	 * @throws IllegalArgumentException 대상 식별자가 유효하지 않은 경우
	 * @throws IllegalStateException    DB와 Redis의 선두가 일치하지 않는 경우
	 */
	@Transactional(timeout = 5, noRollbackFor = QueueProjectionInconsistentException.class)
	public Optional<UUID> promoteNext(String targetId)
	{
		String tenant = TenantContext.requireTenantId();
		requireIdentifier(targetId);
		QueueGuard guard = locked(tenant, targetId);
		requireHealthy(guard);
		requireSynchronized(guard);
		Optional<UUID> redisHead;
		try
		{
			redisHead = projection.head(tenant, targetId, guard.epoch(), guard.appliedSequence());
		}
		catch(QueueProjectionInconsistentException exception)
		{
			if(recovery != null)
			{
				recovery.blockRedis(targetId, guard.epoch());
			}
			throw exception;
		}
		Optional<QueueItem> databaseHead = state.waitingHead(tenant, targetId, guard.epoch());
		if(!databaseHead.map(item -> UUID.fromString(item.id())).equals(redisHead))
		{
			if(recovery != null)
			{
				recovery.blockRedis(targetId, guard.epoch());
			}
			throw new QueueProjectionInconsistentException();
		}
		if(databaseHead.isEmpty() || state.occupied(tenant, targetId, guard.epoch()) >= guard.capacity())
		{
			requireStillHealthy(tenant, targetId, guard.epoch());
			return Optional.empty();
		}
		QueueItem item = databaseHead.orElseThrow();
		state.reserve(tenant, targetId, item, guard);
		requireStillHealthy(tenant, targetId, guard.epoch());
		return Optional.of(UUID.fromString(item.id()));
	}

	/**
	 * 가장 앞선 outbox 작업을 Redis에 반영하고 완료 순번을 기록한다.
	 *
	 * @param targetId 대기 대상 식별자
	 * @return 작업을 반영했으면 {@code true}, 대기 중인 작업이 없으면 {@code false}
	 * @throws IllegalArgumentException 대상 식별자가 유효하지 않은 경우
	 * @throws IllegalStateException    대상이나 outbox 순번이 반영 가능한 상태가 아닌 경우
	 */
	@Transactional(timeout = 5)
	public boolean dispatchNext(String targetId)
	{
		String tenant = TenantContext.requireTenantId();
		requireIdentifier(targetId);
		QueueGuard guard = locked(tenant, targetId);
		if(guard.state() != ETargetGuardState.RUNNING)
		{
			throw new IllegalStateException("target is not running");
		}
		Optional<QueueOperation> pending = state.pending(tenant, targetId, guard.epoch());
		if(pending.isEmpty())
		{
			if(guard.nextOperationSequence() != guard.appliedSequence())
			{
				throw new IllegalStateException("outbox sequence is inconsistent");
			}
			return false;
		}
		QueueOperation operation = pending.orElseThrow();
		if(operation.operationSequence() != guard.appliedSequence() + 1
				|| operation.operationSequence() > guard.nextOperationSequence())
		{
			throw new IllegalStateException("outbox operation is out of order");
		}
		projection.apply(tenant, targetId, operation);
		state.complete(tenant, targetId, operation);
		return true;
	}

	/**
	 * 대상 행을 잠그고 현재 상태를 조회한다.
	 *
	 * @param tenantId 테넌트 식별자
	 * @param targetId 대상 식별자
	 * @return 잠긴 대상 상태
	 */
	private QueueGuard locked(String tenantId, String targetId)
	{
		return state.lock(tenantId, targetId).orElseThrow(() -> new IllegalStateException("target is unavailable"));
	}

	/**
	 * 대상이 실행 중이며 건강 확인이 유효한지 검사한다.
	 *
	 * @param guard 잠긴 대상 상태
	 */
	private static void requireHealthy(QueueGuard guard)
	{
		if(guard.state() != ETargetGuardState.RUNNING || !guard.healthy())
		{
			throw new TargetHealthUnavailableException();
		}
	}

	/**
	 * 대기열 투영 작업이 모두 반영됐는지 검사한다.
	 *
	 * @param guard 잠긴 대상 상태
	 */
	private static void requireSynchronized(QueueGuard guard)
	{
		if(guard.nextOperationSequence() > guard.appliedSequence())
		{
			throw new QueueSynchronizationPendingException();
		}
		if(guard.nextOperationSequence() < guard.appliedSequence())
		{
			throw new IllegalStateException("queue synchronization is inconsistent");
		}
	}

	/**
	 * 대상의 같은 세대에서 건강 확인이 여전히 유효한지 검사한다.
	 *
	 * @param tenantId 테넌트 식별자
	 * @param targetId 대상 식별자
	 * @param epoch    확인할 대기열 세대
	 */
	private void requireStillHealthy(String tenantId, String targetId, long epoch)
	{
		if(!state.isHealthy(tenantId, targetId, epoch))
		{
			throw new TargetHealthUnavailableException("target health expired");
		}
	}

	/**
	 * 식별자의 길이와 빈 값을 검사한다.
	 *
	 * @param value 검사할 식별자
	 */
	private static void requireIdentifier(String value)
	{
		if(value == null || value.isBlank() || value.length() > 128)
		{
			throw new IllegalArgumentException("identifier must be between 1 and 128 characters");
		}
	}
}
