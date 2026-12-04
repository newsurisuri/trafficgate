/*
 * @(#)QueueMaintenanceRepository.java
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

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.support.TransactionSynchronizationManager;
import per.surisuri.trafficgate.common.tenant.TenantContext;
import per.surisuri.trafficgate.domain.queue.ETargetGuardState;
import per.surisuri.trafficgate.domain.queue.QueueMaintenancePort;
import per.surisuri.trafficgate.domain.queue.QueueWorkerSnapshot;
import per.surisuri.trafficgate.domain.queue.RecoverySnapshot;

import java.sql.Timestamp;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;

/**
 * 복구 SQL과 테넌트 경계를 관리한다.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-03
 */
@Repository
public class QueueMaintenanceRepository implements QueueMaintenancePort
{
	/**
	 * 운영 이벤트와 실패 유형을 기록하는 로거.
	 */
	private static final Logger LOG = LoggerFactory.getLogger(QueueMaintenanceRepository.class);
	/**
	 * 해당 저장소의 DB SQL 매퍼.
	 */
	private final QueueMaintenanceMapper mapper;

	/**
	 * 대상 유지보수와 복구를 처리할 SQL 매퍼를 연결한다.
	 *
	 * @param mapper 테넌트별 대상 유지보수 SQL 매퍼
	 */
	public QueueMaintenanceRepository(QueueMaintenanceMapper mapper)
	{
		this.mapper = mapper;
	}

	/**
	 * 활성 트랜잭션과 현재 테넌트의 일치 여부를 확인한다.
	 *
	 * @param tenant 요청한 테넌트 식별자
	 * @throws IllegalStateException    트랜잭션 또는 테넌트 문맥이 없는 경우
	 * @throws IllegalArgumentException 요청한 테넌트와 현재 문맥이 일치하지 않는 경우
	 */
	private void validate(String tenant)
	{
		if(!TransactionSynchronizationManager.isActualTransactionActive())
		{
			throw new IllegalStateException("transaction required");
		}
		if(!TenantContext.requireTenantId().equals(tenant))
		{
			throw new IllegalArgumentException("tenant mismatch");
		}
	}

	/**
	 * 복구 상태 변경이 정확히 한 행에 적용됐는지 확인한다.
	 *
	 * @param count 변경된 행 수
	 * @throws IllegalStateException 변경된 행 수가 1이 아닌 경우
	 */
	private void one(int count)
	{
		if(count != 1)
		{
			throw new IllegalStateException("recovery state changed");
		}
	}

	/**
	 * {@inheritDoc}
	 */
	@Override
	public List<String> targets(String tenant)
	{
		validate(tenant);
		return mapper.targets(tenant);
	}

	/**
	 * {@inheritDoc}
	 */
	@Override
	public List<String> targetPage(String tenant, String afterTarget, int limit)
	{
		validate(tenant);
		return mapper.targetPage(tenant, afterTarget, limit);
	}

	/**
	 * {@inheritDoc}
	 */
	@Override
	public Optional<String> claimIntegrityScanCursor(String tenant, String ownerId, int leaseMillis)
	{
		validate(tenant);
		mapper.insertIntegrityScanCursor(tenant);
		return Optional.ofNullable(mapper.claimIntegrityScanCursor(tenant, ownerId, leaseMillis));
	}

	/**
	 * {@inheritDoc}
	 */
	@Override
	public boolean completeIntegrityScanCursor(String tenant, String ownerId, String afterTarget)
	{
		validate(tenant);
		return mapper.completeIntegrityScanCursor(tenant, ownerId, afterTarget) == 1;
	}

	/**
	 * {@inheritDoc}
	 */
	@Override
	public void releaseIntegrityScanCursor(String tenant, String ownerId)
	{
		validate(tenant);
		mapper.releaseIntegrityScanCursor(tenant, ownerId);
	}

	/**
	 * {@inheritDoc}
	 */
	@Override
	public List<String> healthCandidates(String tenant, String afterTarget, int limit, int leadMillis)
	{
		validate(tenant);
		return mapper.healthCandidates(tenant, afterTarget, limit, leadMillis);
	}

	/**
	 * {@inheritDoc}
	 */
	@Override
	public List<String> workerCandidates(String tenant, String afterTarget, int limit, int leadMillis,
										 boolean autoPromote)
	{
		validate(tenant);
		return mapper.workerCandidates(tenant, afterTarget, limit, leadMillis, autoPromote);
	}

	/**
	 * {@inheritDoc}
	 */
	@Override
	public Optional<RecoverySnapshot> lock(String tenant, String target)
	{
		validate(tenant);
		return Optional.ofNullable(mapper.lock(tenant, target)).map(
				r -> new RecoverySnapshot(ETargetGuardState.valueOf(r.state()), r.epoch(), r.recoveryId(),
										  r.initializationStarted()));
	}

	/**
	 * {@inheritDoc}
	 */
	@Override
	public boolean checkClock(String tenant, String target, String incidentId, boolean protectRecovery)
	{
		return checkClockSnapshot(tenant, target, incidentId, protectRecovery).isPresent();
	}

	/**
	 * {@inheritDoc}
	 */
	@Override
	public Optional<RecoverySnapshot> checkClockSnapshot(String tenant, String target, String incidentId,
														 boolean protectRecovery)
	{
		validate(tenant);
		RecoveryRow row = mapper.checkClock(tenant, target, incidentId, protectRecovery);
		if(row == null)
		{
			return Optional.empty();
		}
		if("TIME_BLOCKED".equals(row.state()))
		{
			LOG.warn("Target clock safety blocked: eventId={}", incidentId);
			return Optional.empty();
		}
		if(!"RUNNING".equals(row.state()) && !"RECOVERING".equals(row.state()) && !"REDIS_BLOCKED".equals(row.state()))
		{
			return Optional.empty();
		}
		return Optional.of(new RecoverySnapshot(ETargetGuardState.valueOf(row.state()), row.epoch(), row.recoveryId(),
												row.initializationStarted()));
	}

	/**
	 * {@inheritDoc}
	 */
	@Override
	public List<QueueWorkerSnapshot> checkClockSnapshots(String tenant, List<String> targets, boolean protectRecovery)
	{
		validate(tenant);
		if(targets == null || targets.isEmpty() || targets.size() > 256 || targets.stream().anyMatch(
				t -> t == null || t.isBlank() || t.length() > 128) || new HashSet<>(targets).size() != targets.size())
		{
			throw new IllegalArgumentException("invalid worker snapshot page");
		}
		List<ClockCheckTargetRow> request = new ArrayList<>(targets.size());
		targets.forEach(target -> request.add(new ClockCheckTargetRow(target, java.util.UUID.randomUUID().toString())));
		List<QueueWorkerSnapshot> result = new ArrayList<>();
		for(QueueWorkerSnapshotRow row : mapper.checkClockSnapshots(tenant, request, protectRecovery))
		{
			if("TIME_BLOCKED".equals(row.state()))
			{
				LOG.warn("Target clock safety blocked: eventId={}", request.stream().filter(
						item -> item.targetId().equals(row.targetId())).findFirst().orElseThrow().incidentId());
				continue;
			}
			result.add(new QueueWorkerSnapshot(row.targetId(),
											   new RecoverySnapshot(ETargetGuardState.valueOf(row.state()), row.epoch(),
																	row.recoveryId(), row.initializationStarted()),
											   row.outboxPending()));
		}
		return List.copyOf(result);
	}

	/**
	 * {@inheritDoc}
	 */
	@Override
	public boolean blockRedis(String tenant, String target, long epoch)
	{
		validate(tenant);
		return mapper.blockRedis(tenant, target, epoch) == 1;
	}

	/**
	 * {@inheritDoc}
	 */
	@Override
	public void resumeRedis(String tenant, String target, long epoch, long sequence, Timestamp started,
							long validitySeconds)
	{
		validate(tenant);
		one(mapper.resumeRedis(tenant, target, epoch, sequence, started, validitySeconds));
	}

	/**
	 * {@inheritDoc}
	 */
	@Override
	public void start(String tenant, String target, long epoch, String recoveryId, String eventId)
	{
		validate(tenant);
		one(mapper.start(tenant, target, epoch, recoveryId));
		one(mapper.event(tenant, target, epoch, eventId));
		mapper.expire(tenant, target);
		mapper.discard(tenant, target);
	}

	/**
	 * {@inheritDoc}
	 */
	@Override
	public void prepare(String tenant, String target, long epoch, String recoveryId)
	{
		validate(tenant);
		one(mapper.prepare(tenant, target, epoch, recoveryId));
	}

	/**
	 * {@inheritDoc}
	 */
	@Override
	public void nextEpoch(String tenant, String target, long epoch, String recoveryId)
	{
		validate(tenant);
		one(mapper.nextEpoch(tenant, target, epoch, recoveryId));
	}

	/**
	 * {@inheritDoc}
	 */
	@Override
	public void finish(String tenant, String target, long epoch, String recoveryId, Timestamp started,
					   long validitySeconds)
	{
		validate(tenant);
		one(mapper.finish(tenant, target, epoch, recoveryId, started, validitySeconds));
	}

	/**
	 * {@inheritDoc}
	 */
	@Override
	public Timestamp databaseTime()
	{
		validate(TenantContext.requireTenantId());
		return mapper.databaseTime();
	}

	/**
	 * {@inheritDoc}
	 */
	@Override
	public void refresh(String tenant, String target, long epoch, long sequence, Timestamp started,
						long validitySeconds)
	{
		validate(tenant);
		one(mapper.refresh(tenant, target, epoch, sequence, started, validitySeconds));
	}
}
