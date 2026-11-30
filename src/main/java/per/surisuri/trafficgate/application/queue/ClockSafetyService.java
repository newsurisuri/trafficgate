/*
 * @(#)ClockSafetyService.java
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

import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;
import per.surisuri.trafficgate.common.tenant.TenantContext;
import per.surisuri.trafficgate.domain.queue.ClockSafetyPort;
import per.surisuri.trafficgate.domain.queue.ETargetGuardState;
import per.surisuri.trafficgate.domain.queue.QueueProjectionPort;
import per.surisuri.trafficgate.domain.queue.QueueStatePort;

import java.time.Duration;
import java.time.Instant;
import java.util.UUID;

/**
 * 관리자가 시각을 확인한 뒤 대기·예약과 연결 기한을 보정한다.
 * 입장의 절대 이용 기한은 변경하지 않는다.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-05
 */
@Service
public class ClockSafetyService
{
	/**
	 * 시각 사고 및 기한 보정 저장소 계약.
	 */
	private final ClockSafetyPort safety;
	/**
	 * 대기열과 대상 상태 저장소 계약.
	 */
	private final QueueStatePort state;
	/**
	 * 잠긴 대상의 Redis·outbox 재조정 서비스.
	 */
	private final QueueRecoveryService recovery;
	/**
	 * 단계별 잠금 조회와 최종 복구 변경을 위한 독립 트랜잭션 실행기.
	 */
	private final TransactionTemplate transactions;
	/**
	 * Redis 대기열 투영 계약.
	 */
	private final QueueProjectionPort projection;
	/**
	 * 한 번의 관리자 재개 요청에서 허용할 최대 미반영 작업 수.
	 */
	private static final long MAX_PENDING_OPERATIONS = 64;

	/**
	 * 시각 안전과 대기열 저장소를 연결한다.
	 *
	 * @param safety             시각 사고 및 기한 보정 저장소
	 * @param state              대상과 대기 상태 저장소
	 * @param recovery           잠긴 대상의 Redis·outbox 재조정 서비스
	 * @param projection         Redis 대기열 투영 저장소
	 * @param transactionManager 트랜잭션 관리자
	 */
	public ClockSafetyService(ClockSafetyPort safety, QueueStatePort state, QueueRecoveryService recovery, QueueProjectionPort projection, PlatformTransactionManager transactionManager)
	{
		this.safety = safety;
		this.state = state;
		this.recovery = recovery;
		this.projection = projection;
		this.transactions = new TransactionTemplate(transactionManager);
		this.transactions.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRES_NEW);
		this.transactions.setTimeout(15);
	}

	/**
	 * 현재 테넌트의 시각 사고와 대기열 상태를 검증하고 이용 기한을 유지한 채 재개한다.
	 *
	 * @param target     대상 식별자
	 * @param incidentId 관리자가 확인한 시각 사고 식별자
	 * @throws AdminRequestException 요청이 잘못됐거나 현재 상태가 재개 조건에 맞지 않을 때
	 */
	public void resume(String target, UUID incidentId)
	{
        if(target == null || !target.matches("[A-Za-z0-9._~-]{1,128}") || incidentId == null)
        {
            throw new AdminRequestException(AdminRequestException.EReason.INVALID);
        }
		String tenant = TenantContext.requireTenantId();
		ResumePlan plan = transactions.execute(status -> prepare(tenant, target, incidentId));
        if(plan == null)
        {
            throw new AdminRequestException(AdminRequestException.EReason.CONFLICT);
        }
		if(plan.incident().previousState() == ETargetGuardState.RUNNING && !plan.freshAndEmpty())
		{
			long remaining = plan.guard().nextOperationSequence() - plan.guard().appliedSequence();
            if(remaining > MAX_PENDING_OPERATIONS)
            {
                throw new AdminRequestException(AdminRequestException.EReason.CONFLICT);
            }
			boolean ready = false;
			for(long i = 0; i < remaining; i++)
			{
				var outcome = recovery.reconcileTimeBlockedOutbox(target, plan.guard().epoch(), incidentId);
				if(outcome == QueueRecoveryService.EClockReconcileOutcome.READY)
				{
					ready = true;
					break;
				}
                if(outcome != QueueRecoveryService.EClockReconcileOutcome.PROGRESSED)
                {
                    throw new AdminRequestException(AdminRequestException.EReason.CONFLICT);
                }
			}
            if(!ready && recovery.reconcileTimeBlockedOutbox(target, plan.guard().epoch(), incidentId) != QueueRecoveryService.EClockReconcileOutcome.READY)
            {
                throw new AdminRequestException(AdminRequestException.EReason.CONFLICT);
            }
		}
		transactions.executeWithoutResult(status -> finish(tenant, target, incidentId, plan.freshAndEmpty()));
	}

	/**
	 * 최초 잠금에서 복구 조건과 제한된 sequence 수를 확정한다.
	 *
	 * @param tenant     검증된 테넌트 식별자
	 * @param target     대상 식별자
	 * @param incidentId 확인할 사고 식별자
	 * @return 잠긴 시각 사고와 대상 상태
	 */
	private ResumePlan prepare(String tenant, String target, UUID incidentId)
	{
		var incident = safety.lock(tenant, target).orElseThrow(() -> new AdminRequestException(AdminRequestException.EReason.CONFLICT));
        if(!incident.id().equals(incidentId))
        {
            throw new AdminRequestException(AdminRequestException.EReason.CONFLICT);
        }
		validateClock(incident);
		var guard = state.lock(tenant, target).orElseThrow(() -> new AdminRequestException(AdminRequestException.EReason.CONFLICT));
        if(guard.state() != ETargetGuardState.TIME_BLOCKED || guard.epoch() != incident.epoch()
                || guard.nextOperationSequence() < guard.appliedSequence())
        {
            throw new AdminRequestException(AdminRequestException.EReason.CONFLICT);
        }
		boolean freshAndEmpty = incident.previousState() == ETargetGuardState.RUNNING && guard.epoch() == 1
				&& guard.nextQueueSequence() == 0 && guard.nextOperationSequence() == 0 && guard.appliedSequence() == 0
				&& state.waitingHead(tenant, target, guard.epoch()).isEmpty()
				&& state.occupied(tenant, target, guard.epoch()) == 0;
		if(incident.previousState() == ETargetGuardState.RUNNING && !freshAndEmpty)
		{
			var pending = state.pending(tenant, target, guard.epoch());
            if((guard.nextOperationSequence() == guard.appliedSequence()) != pending.isEmpty())
            {
                throw new AdminRequestException(AdminRequestException.EReason.CONFLICT);
            }
            if(guard.nextOperationSequence() - guard.appliedSequence() > MAX_PENDING_OPERATIONS)
            {
                throw new AdminRequestException(AdminRequestException.EReason.CONFLICT);
            }
		}
		return new ResumePlan(incident, guard, freshAndEmpty);
	}

	/**
	 * 최종 트랜잭션에서 사고·시각·sequence·전체 Redis 투영을 다시 검증하고 기한을 복구한다.
	 *
	 * @param tenant        검증된 테넌트 식별자
	 * @param target        대상 식별자
	 * @param incidentId    확인할 사고 식별자
	 * @param freshAndEmpty 최초 빈 세대 여부
	 */
	private void finish(String tenant, String target, UUID incidentId, boolean freshAndEmpty)
	{
		var incident = safety.lock(tenant, target).orElseThrow(() -> new AdminRequestException(AdminRequestException.EReason.CONFLICT));
        if(!incident.id().equals(incidentId))
        {
            throw new AdminRequestException(AdminRequestException.EReason.CONFLICT);
        }
		Instant now = validateClock(incident);
		var guard = state.lock(tenant, target).orElseThrow(() -> new AdminRequestException(AdminRequestException.EReason.CONFLICT));
        if(guard.state() != ETargetGuardState.TIME_BLOCKED || guard.epoch() != incident.epoch()
                || guard.nextOperationSequence() < guard.appliedSequence() || (incident.previousState() != ETargetGuardState.REDIS_BLOCKED
                && guard.nextOperationSequence() != guard.appliedSequence()))
        {
            throw new AdminRequestException(AdminRequestException.EReason.CONFLICT);
        }
		if(incident.previousState() == ETargetGuardState.RUNNING && !freshAndEmpty)
		{
            if(state.pending(tenant, target, guard.epoch()).isPresent() || !projection.matchesPaged(tenant, target, guard.epoch(), guard.appliedSequence(), after -> state.waitingPage(tenant, target, guard.epoch(), after, 512)))
            {
                throw new AdminRequestException(AdminRequestException.EReason.CONFLICT);
            }
		}
		Duration elapsed = Duration.between(incident.checkedAt(), now);
		long shift = Math.addExact(elapsed.toMillis(), elapsed.getNano() % 1_000_000 == 0 ? 0 : 1);
		safety.shiftEntries(tenant, target, incident.epoch(), incident.checkedAt(), shift);
		safety.shiftConnections(tenant, target, incident.epoch(), incident.checkedAt(), shift);
		safety.shiftWaitingConnections(tenant, target, incident.epoch(), shift);
		safety.shiftWaitingCheckpoints(tenant, target, incident.epoch(), shift);
		safety.shiftWaitingAnchors(tenant, target, incident.epoch(), shift);
		safety.resume(tenant, target, incident, now, shift);
	}

	/**
	 * 사고 이후 독립 시계 일치와 미래 checkpoint 거부 조건을 검사한다.
	 *
	 * @param incident 잠긴 시각 사고
	 * @return 복구 기준 DB 시각
	 */
	private Instant validateClock(per.surisuri.trafficgate.domain.queue.ClockIncident incident)
	{
		Instant now = safety.databaseTime();
        if(now.isBefore(incident.checkedAt()) || now.isBefore(incident.blockedAt())
                || Duration.between(now, Instant.now()).abs().compareTo(Duration.ofSeconds(5)) > 0)
        {
            throw new AdminRequestException(AdminRequestException.EReason.CONFLICT);
        }
		return now;
	}

	/**
	 * 최초 검사에서 고정한 시각 사고와 대상 순번 상태다.
	 *
	 * @author changyeob lee(surisuri)
	 * @version 1.0 2026-11-05
	 */
	private record ResumePlan(per.surisuri.trafficgate.domain.queue.ClockIncident incident,
							  per.surisuri.trafficgate.domain.queue.QueueGuard guard,
	                          boolean freshAndEmpty)
	{
	}
}
