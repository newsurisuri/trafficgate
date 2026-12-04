/*
 * @(#)QueueRecoveryService.java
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

import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import per.surisuri.trafficgate.common.tenant.TenantContext;
import per.surisuri.trafficgate.domain.queue.ClockSafetyPort;
import per.surisuri.trafficgate.domain.queue.ETargetGuardState;
import per.surisuri.trafficgate.domain.queue.QueueGuard;
import per.surisuri.trafficgate.domain.queue.QueueMaintenancePort;
import per.surisuri.trafficgate.domain.queue.QueueProjectionInconsistentException;
import per.surisuri.trafficgate.domain.queue.QueueProjectionPort;
import per.surisuri.trafficgate.domain.queue.QueueRecoveryProjectionPort;
import per.surisuri.trafficgate.domain.queue.QueueStatePort;
import per.surisuri.trafficgate.domain.queue.QueueWorkerSnapshot;
import per.surisuri.trafficgate.domain.queue.RecoverySnapshot;

import java.sql.Timestamp;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

/**
 * 대상 행 잠금으로 복구 전환과 건강 확인을 직렬화한다.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-03
 */
@Service
public class QueueRecoveryService
{
	/**
	 * 대기열 건강·복구 유지보수 저장소 계약.
	 */
	private final QueueMaintenancePort maintenance;
	/**
	 * 대기열과 대상 상태 저장소 계약.
	 */
	private final QueueStatePort state;
	/**
	 * Redis 대기열 투영 계약.
	 */
	private final QueueProjectionPort projection;
	/**
	 * 시각 사고 식별자 확인 계약.
	 */
	private final ClockSafetyPort clockSafety;
	/**
	 * Redis 대기열 복구 투영 계약.
	 */
	private final QueueRecoveryProjectionPort recoveryProjection;
	/**
	 * 건강 확인 결과의 유효 시간(초).
	 */
	private final long healthValiditySeconds;

	/**
	 * 대상 상태, Redis 투영과 복구 처리를 연결한다.
	 *
	 * @param maintenance           대상 유지보수와 복구 상태 저장소
	 * @param state                 대상 및 대기열 상태 저장소
	 * @param projection            Redis 대기열 투영 확인 포트
	 * @param recoveryProjection    Redis 복구 투영 초기화 포트
	 * @param clockSafety           시각 사고 식별자 확인 계약
	 * @param healthValiditySeconds 건강 확인의 유효 시간(1~3,600초)
	 * @throws IllegalArgumentException 건강 유효 시간이 허용 범위를 벗어난 경우
	 */
	public QueueRecoveryService(QueueMaintenancePort maintenance, QueueStatePort state, QueueProjectionPort projection,
								QueueRecoveryProjectionPort recoveryProjection, ClockSafetyPort clockSafety,
								@Value("${trafficgate.worker.health-validity-seconds:5}") long healthValiditySeconds)
	{
		if(healthValiditySeconds < 1 || healthValiditySeconds > 3600)
		{
			throw new IllegalArgumentException("invalid health validity");
		}
		this.maintenance = maintenance;
		this.state = state;
		this.projection = projection;
		this.recoveryProjection = recoveryProjection;
		this.clockSafety = clockSafety;
		this.healthValiditySeconds = healthValiditySeconds;
	}

	/**
	 * 시각 재개 과정에서 outbox 투영을 확인한 결과다.
	 *
	 * @author changyeob lee(surisuri)
	 * @version 1.0 2026-11-03
	 */
	public enum EClockReconcileOutcome
	{
		/**
		 * 예상한 사고, epoch 또는 차단 상태가 이미 바뀌었다.
		 */
		STALE,
		/**
		 * 다음 연속 작업 하나를 투영하고 DB 완료를 커밋했다.
		 */
		PROGRESSED,
		/**
		 * 모든 작업이 반영됐고 전체 투영 증명이 통과했다.
		 */
		READY,
		/**
		 * sequence 또는 전체 Redis 투영이 일치하지 않는다.
		 */
		PROOF_MISMATCH
	}

	/**
	 * 독립 트랜잭션에서 대상 잠금과 사고 식별자를 재확인하고 다음 연속 작업 하나만 재생한다.
	 * 작업별 DB 커밋 뒤 다음 호출을 진행하며 마지막에는 전체 대기열 투영을 증명한다.
	 *
	 * @param target             현재 테넌트의 대상 식별자
	 * @param expectedEpoch      예상 대기열 세대
	 * @param expectedIncidentId 현재 시각 사고 식별자
	 * @return 단계 진행, 최종 준비, stale 또는 증명 불일치 결과
	 */
	@Transactional(propagation = org.springframework.transaction.annotation.Propagation.REQUIRES_NEW, timeout = 5)
	public EClockReconcileOutcome reconcileTimeBlockedOutbox(String target, long expectedEpoch, UUID expectedIncidentId)
	{
		String tenant = TenantContext.requireTenantId();
		var incident = clockSafety.lock(tenant, target).orElse(null);
		if(incident == null || !incident.id().equals(expectedIncidentId) || incident.epoch() != expectedEpoch
				|| incident.previousState() != ETargetGuardState.RUNNING)
		{
			return EClockReconcileOutcome.STALE;
		}
		QueueGuard guard = state.lock(tenant, target).orElse(null);
		if(guard == null || guard.state() != ETargetGuardState.TIME_BLOCKED || guard.epoch() != expectedEpoch)
		{
			return EClockReconcileOutcome.STALE;
		}
		long applied = guard.appliedSequence();
		if(guard.nextOperationSequence() < applied)
		{
			return EClockReconcileOutcome.PROOF_MISMATCH;
		}
		var pending = state.pending(tenant, target, expectedEpoch);
		if(applied < guard.nextOperationSequence())
		{
			var operation = pending.orElse(null);
			if(operation == null || operation.epoch() != expectedEpoch || operation.operationSequence() != applied + 1)
			{
				return EClockReconcileOutcome.PROOF_MISMATCH;
			}
			projection.apply(tenant, target, operation);
			state.complete(tenant, target, operation);
			return EClockReconcileOutcome.PROGRESSED;
		}
		if(pending.isPresent() || !projection.matchesPaged(tenant, target, expectedEpoch, applied,
														   after -> state.waitingPage(tenant, target, expectedEpoch,
																					  after, 512)))
		{
			return EClockReconcileOutcome.PROOF_MISMATCH;
		}
		return EClockReconcileOutcome.READY;
	}

	/**
	 * 현재 테넌트의 대상 식별자를 조회한다.
	 *
	 * @return 대상 식별자 목록; 없으면 빈 목록
	 * @throws IllegalStateException 현재 테넌트 문맥이 없는 경우
	 */
	@Transactional(readOnly = true, timeout = 5)
	public List<String> targets()
	{
		return maintenance.targets(TenantContext.requireTenantId());
	}

	/**
	 * 현재 테넌트의 대상 정리를 위해 식별자 페이지를 조회한다.
	 *
	 * @param afterTarget 이전 페이지의 마지막 식별자; 첫 페이지는 빈 문자열
	 * @param limit       최대 조회 개수(1~256)
	 * @return 기준 뒤의 대상 식별자 목록; 없으면 빈 목록
	 * @throws IllegalArgumentException 페이지 기준이나 크기가 허용 범위를 벗어난 경우
	 * @throws IllegalStateException    현재 테넌트 문맥이 없는 경우
	 */
	@Transactional(readOnly = true, timeout = 5)
	public List<String> targetPage(String afterTarget, int limit)
	{
		if(afterTarget == null || afterTarget.length() > 128 || limit < 1 || limit > 256)
		{
			throw new IllegalArgumentException("invalid target page");
		}
		return maintenance.targetPage(TenantContext.requireTenantId(), afterTarget, limit);
	}

	/**
	 * 분산 worker 중 하나가 테넌트 무결성 검사 페이지를 소유하도록 잠금을 획득한다.
	 *
	 * @param ownerId     스캔 시도별 UUID
	 * @param leaseMillis 잠금 유효 시간(1~120,000밀리초)
	 * @return 획득한 잠금의 마지막 커서; 다른 worker가 소유하면 빈 값
	 */
	@Transactional(timeout = 5)
	public Optional<String> claimIntegrityScanCursor(String ownerId, int leaseMillis)
	{
		if(ownerId == null || leaseMillis < 1 || leaseMillis > 120_000)
		{
			throw new IllegalArgumentException("invalid integrity scan lease");
		}
		UUID.fromString(ownerId);
		return maintenance.claimIntegrityScanCursor(TenantContext.requireTenantId(), ownerId, leaseMillis);
	}

	/**
	 * 소유한 무결성 검사 페이지를 완료하고 다음 커서를 저장한다.
	 *
	 * @param ownerId     스캔 시도별 UUID
	 * @param afterTarget 완료한 페이지의 마지막 대상 식별자 또는 빈 문자열
	 * @return 잠금이 만료되기 전에 커서를 저장한 경우 true
	 */
	@Transactional(timeout = 5)
	public boolean completeIntegrityScanCursor(String ownerId, String afterTarget)
	{
		if(ownerId == null || afterTarget == null || afterTarget.length() > 128)
		{
			throw new IllegalArgumentException("invalid integrity scan cursor");
		}
		UUID.fromString(ownerId);
		return maintenance.completeIntegrityScanCursor(TenantContext.requireTenantId(), ownerId, afterTarget);
	}

	/**
	 * 실패한 스캔 소유권을 해제해 저장된 커서 페이지를 재시도 가능하게 한다.
	 *
	 * @param ownerId 스캔 시도별 UUID
	 */
	@Transactional(timeout = 5)
	public void releaseIntegrityScanCursor(String ownerId)
	{
		if(ownerId == null)
		{
			throw new IllegalArgumentException("invalid integrity scan owner");
		}
		UUID.fromString(ownerId);
		maintenance.releaseIntegrityScanCursor(TenantContext.requireTenantId(), ownerId);
	}

	/**
	 * 건강 확인이 필요한 대상만 현재 테넌트의 식별자 순서로 조회한다.
	 *
	 * @param afterTarget 마지막으로 조회한 식별자; 처음이면 빈 문자열
	 * @param limit       최대 조회 개수
	 * @param leadMillis  건강 기한 전에 미리 조회할 시간(0~10,000밀리초)
	 * @return 확인이 필요한 대상 식별자 목록
	 * @throws IllegalArgumentException 페이지 조건이 허용 범위를 벗어난 경우
	 */
	@Transactional(readOnly = true, timeout = 5)
	public List<String> healthCandidates(String afterTarget, int limit, int leadMillis)
	{
		if(afterTarget == null || afterTarget.length() > 128 || limit < 1 || limit > 256 || leadMillis < 0
				|| leadMillis > 10000)
		{
			throw new IllegalArgumentException("invalid health candidate page");
		}
		return maintenance.healthCandidates(TenantContext.requireTenantId(), afterTarget, limit, leadMillis);
	}

	/**
	 * 작업자에게 건강 확인 또는 due-work 처리가 필요한 대상을 반환한다.
	 *
	 * @param afterTarget 이전 페이지의 마지막 대상 식별자; 처음이면 빈 문자열
	 * @param limit       최대 조회 개수
	 * @param leadMillis  건강 기한 전에 미리 조회할 시간(밀리초)
	 * @param autoPromote 자동 승격이 활성화되었는지 여부
	 * @return 다음 처리 대상의 식별자 목록
	 */
	@Transactional(readOnly = true, timeout = 5)
	public List<String> workerCandidates(String afterTarget, int limit, int leadMillis, boolean autoPromote)
	{
		if(afterTarget == null || afterTarget.length() > 128 || limit < 1 || limit > 256 || leadMillis < 0
				|| leadMillis > 10000)
		{
			throw new IllegalArgumentException("invalid worker candidate page");
		}
		return maintenance.workerCandidates(TenantContext.requireTenantId(), afterTarget, limit, leadMillis,
											autoPromote);
	}

	/**
	 * 현재 테넌트의 대상을 잠그고 복구 상태를 조회한다.
	 *
	 * @param target 대상 식별자
	 * @return 잠긴 대상의 복구 상태
	 * @throws java.util.NoSuchElementException 대상이 존재하지 않는 경우
	 * @throws IllegalStateException            현재 테넌트 문맥이 없는 경우
	 */
	@Transactional(timeout = 5)
	public RecoverySnapshot snapshot(String target)
	{
		return maintenance.lock(TenantContext.requireTenantId(), target).orElseThrow();
	}

	/**
	 * 대상 잠금으로 여러 Gate의 시각 감시와 차단을 직렬화한다.
	 *
	 * @param target 현재 테넌트의 대상 식별자
	 * @return 점검 후 대상이 처리 가능한 상태이면 true; 잠금을 얻지 못하거나 처리 불가 상태이면 false
	 * @throws IllegalStateException 현재 테넌트 문맥이 없는 경우
	 */
	@Transactional(timeout = 5)
	public boolean checkClock(String target)
	{
		return maintenance.checkClock(TenantContext.requireTenantId(), target, UUID.randomUUID().toString(), false);
	}

	/**
	 * 시각 확인과 함께 해당 대상의 직접 복구 전환을 DB에서 차단한다.
	 * 대상 행을 잠글 수 없으면 보호 표시는 변경되지 않는다.
	 *
	 * @param target 현재 테넌트의 대상 식별자
	 * @return 점검을 수행하고 대상이 처리 가능한 상태인 경우 true
	 */
	@Transactional(timeout = 5)
	public boolean checkClockAndProtectRecovery(String target)
	{
		return maintenance.checkClock(TenantContext.requireTenantId(), target, UUID.randomUUID().toString(), true);
	}

	/**
	 * 시각 점검과 같은 DB 변경에서 관측한 복구 상태를 반환한다.
	 * 반환 이후에는 잠금이 해제되므로 후속 작업은 상태와 세대를 다시 확인해야 한다.
	 *
	 * @param target          현재 테넌트의 대상 식별자
	 * @param protectRecovery 직접 복구 전환 보호 표시 설정 여부
	 * @return 처리 가능한 상태의 스냅샷; 잠금 경합 또는 차단이면 빈 값
	 */
	@Transactional(timeout = 5)
	public Optional<RecoverySnapshot> checkClockSnapshot(String target, boolean protectRecovery)
	{
		return maintenance.checkClockSnapshot(TenantContext.requireTenantId(), target, UUID.randomUUID().toString(),
											  protectRecovery);
	}

	/**
	 * 대상 페이지를 한 번의 set-based SQL로 시계 점검하고 worker가 outbox 확인을 생략할 수 있는
	 * 현재 backlog 힌트를 반환한다. 응답은 advisory snapshot이며 mutation 전에는 target lock/epoch를
	 * 다시 확인한다. 잠금 경합 대상은 응답에 포함되지 않아 다음 후보 조회에서 재시도된다.
	 *
	 * @param targets         현재 테넌트 내 고유 대상 ID (1~256개)
	 * @param protectRecovery 복구 재확인 보호 표시를 설정할지 여부
	 * @return 잠금 점검에 성공한 target_id 순 worker snapshot
	 */
	@Transactional(timeout = 5)
	public List<QueueWorkerSnapshot> checkClockSnapshots(List<String> targets, boolean protectRecovery)
	{
		if(targets == null || targets.isEmpty() || targets.size() > 256)
		{
			throw new IllegalArgumentException("invalid worker snapshot page");
		}
		return maintenance.checkClockSnapshots(TenantContext.requireTenantId(), List.copyOf(targets), protectRecovery);
	}

	/**
	 * 실행 중인 대상의 관측 세대가 유지될 때 새 세대의 유실 복구를 시작한다.
	 * 기존 대기·예약·입장과 미처리 outbox는 복구 시작 과정에서 무효화된다.
	 *
	 * @param target        현재 테넌트의 대상 식별자
	 * @param observedEpoch 장애를 관측한 세대
	 * @param eventId       복구 사건 식별자
	 * @return 같은 세대의 RUNNING 상태에서 복구를 시작했으면 true; 상태나 세대가 다르면 false
	 * @throws java.util.NoSuchElementException 대상이 존재하지 않는 경우
	 * @throws IllegalStateException            현재 테넌트 문맥이 없거나 복구 상태 기록이 실패한 경우
	 */
	@Transactional(timeout = 5)
	public boolean beginRecovery(String target, long observedEpoch, UUID eventId)
	{
		String tenant = TenantContext.requireTenantId();
		RecoverySnapshot snapshot = maintenance.lock(tenant, target).orElseThrow();
		if(snapshot.state() != ETargetGuardState.RUNNING || snapshot.epoch() != observedEpoch)
		{
			return false;
		}
		maintenance.start(tenant, target, observedEpoch, UUID.randomUUID().toString(), eventId.toString());
		return true;
	}

	/**
	 * Redis 응답을 확인하지 못한 경우 기존 세대를 보존하며 해당 대상의 보호 작업을 차단한다.
	 *
	 * @param target        현재 테넌트의 대상 식별자
	 * @param observedEpoch 장애를 관측한 세대
	 * @return 현재 세대의 RUNNING 상태를 차단한 경우 true
	 */
	@Transactional(timeout = 5)
	public boolean blockRedis(String target, long observedEpoch)
	{
		String tenant = TenantContext.requireTenantId();
		RecoverySnapshot snapshot = maintenance.lock(tenant, target).orElseThrow();
		return snapshot.state() == ETargetGuardState.RUNNING && snapshot.epoch() == observedEpoch
				&& maintenance.blockRedis(tenant, target, observedEpoch);
	}

	/**
	 * 차단된 세대에서 outbox 한 건을 조정하거나 전체 대기 투영을 확인해 재개한다.
	 * 불일치 또는 확인 실패 시 기존 대기열과 차단 상태를 유지한다.
	 *
	 * @param target        현재 테넌트의 대상 식별자
	 * @param expectedEpoch 확인할 차단 세대
	 * @return 이 실행에서 조정을 더 진행하지 않아도 되면 true; 차단이 해제됐다는 뜻은 아니다
	 */
	@Transactional(timeout = 60)
	public boolean reconcileRedisBlock(String target, long expectedEpoch)
	{
		String tenant = TenantContext.requireTenantId();
		QueueGuard guard = state.lock(tenant, target).orElseThrow();
		if(guard.state() != ETargetGuardState.REDIS_BLOCKED || guard.epoch() != expectedEpoch)
		{
			return true;
		}
		try
		{
			var pending = state.pending(tenant, target, guard.epoch());
			if(pending.isPresent())
			{
				var operation = pending.orElseThrow();
				if(operation.operationSequence() != guard.appliedSequence() + 1
						|| operation.operationSequence() > guard.nextOperationSequence())
				{
					throw new QueueProjectionInconsistentException();
				}
				projection.apply(tenant, target, operation);
				state.complete(tenant, target, operation);
				return false;
			}
			if(guard.nextOperationSequence() != guard.appliedSequence())
			{
				throw new QueueProjectionInconsistentException();
			}
			Timestamp started = maintenance.databaseTime();
			if(!projection.matchesPaged(tenant, target, guard.epoch(), guard.appliedSequence(),
										after -> state.waitingPage(tenant, target, guard.epoch(), after, 512)))
			{
				return true;
			}
			maintenance.resumeRedis(tenant, target, guard.epoch(), guard.appliedSequence(), started,
									healthValiditySeconds);
			return true;
		}
		catch(QueueProjectionInconsistentException exception)
		{
			// 첫 빈 세대는 보존해야 할 대기·입장이나 작업 이력이 없다.
			if(guard.epoch() == 1 && guard.nextQueueSequence() == 0 && guard.nextOperationSequence() == 0
					&& guard.appliedSequence() == 0 && state.waitingHead(tenant, target, guard.epoch()).isEmpty()
					&& state.occupied(tenant, target, guard.epoch()) == 0)
			{
				maintenance.start(tenant, target, guard.epoch(), UUID.randomUUID().toString(),
								  UUID.randomUUID().toString());
			}
			// 유실된 자료의 복원 근거가 없으면 새 세대로 무효화하지 않는다.
			return true;
		}
	}

	/**
	 * 복구 초기화 시작을 DB에 기록하거나, 이미 시작된 초기화의 표식을 확인해 복구를 진전시킨다.
	 *
	 * @param target 현재 테넌트의 대상 식별자
	 * @return Redis 초기화를 새로 수행해야 하면 기록 전 복구 상태; 그 밖의 경우 null
	 * @throws java.util.NoSuchElementException 대상이 존재하지 않는 경우
	 * @throws IllegalStateException            현재 테넌트 문맥이 없거나 복구 상태 기록이 실패한 경우
	 */
	@Transactional(timeout = 5)
	public RecoverySnapshot advanceRecovery(String target)
	{
		String tenant = TenantContext.requireTenantId();
		RecoverySnapshot snapshot = maintenance.lock(tenant, target).orElseThrow();
		if(snapshot.state() != ETargetGuardState.RECOVERING)
		{
			return null;
		}
		if(!snapshot.initializationStarted())
		{
			maintenance.prepare(tenant, target, snapshot.epoch(), snapshot.recoveryId());
			return snapshot;
		}
		Timestamp started = maintenance.databaseTime();
		if(recoveryProjection.isInitializedEmpty(tenant, target, snapshot.epoch(), snapshot.recoveryId()))
		{
			maintenance.finish(tenant, target, snapshot.epoch(), snapshot.recoveryId(), started, healthValiditySeconds);
		}
		else
		{
			maintenance.nextEpoch(tenant, target, snapshot.epoch(), UUID.randomUUID().toString());
		}
		return null;
	}

	/**
	 * DB에 초기화 시작이 기록된 세대의 Redis 투영을 초기화한다.
	 *
	 * @param target   현재 테넌트의 대상 식별자
	 * @param snapshot 초기화할 복구 세대와 식별자
	 * @throws IllegalStateException 현재 테넌트 문맥이 없는 경우
	 */
	public void initialize(String target, RecoverySnapshot snapshot)
	{
		recoveryProjection.initialize(TenantContext.requireTenantId(), target, snapshot.epoch(), snapshot.recoveryId());
	}

	/**
	 * 대상의 DB·Redis 대기 선두를 비교하고 일치하면 건강 기한을 갱신한다.
	 *
	 * @param target      현재 테넌트의 대상 식별자
	 * @param autoPromote 자동 승격 작업을 기한 도래 작업으로 고려할지 여부
	 * @return 건강 갱신 여부와 추가 작업 필요 상태
	 * @throws java.util.NoSuchElementException     대상이 존재하지 않는 경우
	 * @throws QueueProjectionInconsistentException Redis 메타데이터나 대기 투영을 비교할 수 없는 경우
	 * @throws IllegalStateException                현재 테넌트 문맥이 없거나 건강 상태 기록이 실패한 경우
	 */
	@Transactional(timeout = 5)
	public EQueueHealthRefresh refreshHealth(String target, boolean autoPromote)
	{
		String tenant = TenantContext.requireTenantId();
		QueueGuard guard = state.lock(tenant, target).orElseThrow();
		if(guard.state() != ETargetGuardState.RUNNING || guard.nextOperationSequence() != guard.appliedSequence())
		{
			return EQueueHealthRefresh.NOT_REFRESHED;
		}
		var snapshot = state.healthSnapshot(tenant, target, guard.epoch(), guard.capacity());
		// 항목 수가 같은 대체 ID나 점수 변조도 전체 페이지 증명으로 탐지한다.
		// 불일치 자료를 자동 덮어쓰지 않고 기존 epoch와 DB 순번을 보존한 채 차단한다.
		if(!projection.matchesPaged(tenant, target, guard.epoch(), guard.appliedSequence(),
									snapshot.waitingHead() == null ? after -> List.of()
																   : after -> state.waitingPage(tenant, target,
																								guard.epoch(), after,
																								512)))
		{
			maintenance.blockRedis(tenant, target, guard.epoch());
			return EQueueHealthRefresh.NOT_REFRESHED;
		}
		maintenance.refresh(tenant, target, guard.epoch(), guard.appliedSequence(),
							Timestamp.from(snapshot.observedAt()), healthValiditySeconds);
		return snapshot.noDueWork(autoPromote) ? EQueueHealthRefresh.NO_DUE_WORK : EQueueHealthRefresh.WORK_REMAINS;
	}
}
