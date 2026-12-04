/*
 * @(#)WaitingLivenessEvidenceService.java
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
import org.springframework.transaction.annotation.Transactional;
import per.surisuri.trafficgate.common.tenant.TenantContext;
import per.surisuri.trafficgate.domain.queue.ETargetGuardState;
import per.surisuri.trafficgate.domain.queue.GateRoute;
import per.surisuri.trafficgate.domain.queue.GateRoutePort;
import per.surisuri.trafficgate.domain.queue.QueueProjectionPort;
import per.surisuri.trafficgate.domain.queue.QueueStatePort;
import per.surisuri.trafficgate.domain.queue.WaitingLivenessEvidence;
import per.surisuri.trafficgate.domain.queue.WaitingLivenessEvidencePort;
import per.surisuri.trafficgate.domain.queue.WaitingLivenessObservation;

import java.time.Duration;
import java.util.HashSet;
import java.util.List;
import java.util.UUID;
import java.util.stream.Collectors;

/**
 * 대상 잠금 아래 대기 연결 근거를 조회한다. 외부 API가 아니며 만료를 승인하거나 실행하지 않는다.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-08
 */
@Service
public class WaitingLivenessEvidenceService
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
	 * 공개 경로 저장소 계약.
	 */
	private final GateRoutePort routes;
	/**
	 * 대기 연결 관찰 근거 저장소 계약.
	 */
	private final WaitingLivenessEvidencePort evidence;

	/**
	 * 대기 연결 관찰에 사용할 상태와 경로 저장소를 지정한다.
	 *
	 * @param state      대상 상태와 잠금 저장소
	 * @param projection Redis 대기열 확인 계약
	 * @param routes     대상 경로의 활성 여부 확인 계약
	 * @param evidence   대기 연결 근거의 일괄 조회 계약
	 */
	public WaitingLivenessEvidenceService(QueueStatePort state, QueueProjectionPort projection, GateRoutePort routes,
										  WaitingLivenessEvidencePort evidence)
	{
		this.state = state;
		this.projection = projection;
		this.routes = routes;
		this.evidence = evidence;
	}

	/**
	 * 호출자는 서명된 경로의 진위와 항목 접근 권한을 미리 검증해야 한다.
	 * 반환값은 시점별 관찰이며 모든 Gate의 연결 추적이 보장되기 전에는 연결 부재의 증거가 아니다.
	 * 향후 만료 판단은 같은 잠금과 트랜잭션에서 검증된 정책과 함께 수행해야 한다.
	 *
	 * @param route   접근 권한을 검증한 대상 경로
	 * @param entries 중복 없는 대기 항목 식별자 목록, 1~200개
	 * @return 요청한 항목들의 연결 근거
	 * @throws IllegalArgumentException 테넌트가 다르거나 항목 목록이 유효하지 않은 경우
	 * @throws IllegalStateException    대상·경로·동기화 상태 또는 조회 결과를 신뢰할 수 없는 경우
	 */
	@Transactional(timeout = 5)
	public List<WaitingLivenessEvidence> inspect(GateRoute route, List<UUID> entries)
	{
		if(route == null || route.tenantId() == null || !TenantContext.requireTenantId().equals(route.tenantId()))
		{
			throw new IllegalArgumentException("tenant mismatch");
		}
		if(entries == null || entries.isEmpty() || entries.size() > 200 || entries.stream()
				.anyMatch(java.util.Objects::isNull))
		{
			throw new IllegalArgumentException("invalid entries");
		}
		var requested = List.copyOf(entries);
		var requestedIds = new HashSet<>(requested);
		if(requestedIds.size() != requested.size())
		{
			throw new IllegalArgumentException("invalid entries");
		}
		var guard = state.lock(route.tenantId(), route.targetId())
				.orElseThrow(() -> new IllegalStateException("target is unavailable"));
		if(guard.state() != ETargetGuardState.RUNNING || !guard.healthy()
				|| guard.nextOperationSequence() != guard.appliedSequence() || !routes.isActive(route))
		{
			throw new IllegalStateException("waiting evidence unavailable");
		}
		var redisHead = projection.head(route.tenantId(), route.targetId(), guard.epoch(), guard.appliedSequence());
		var databaseHead = state.waitingHead(route.tenantId(), route.targetId(), guard.epoch())
				.map(item -> UUID.fromString(item.id()));
		if(!redisHead.equals(databaseHead))
		{
			throw new IllegalStateException("queue heads do not match");
		}
		var results = evidence.inspect(route.tenantId(), route.targetId(), guard.epoch(), requested);
		if(results.size() != requested.size() || !results.stream().map(WaitingLivenessEvidence::entryId)
				.collect(Collectors.toSet()).equals(requestedIds))
		{
			throw new IllegalStateException("waiting evidence unavailable");
		}
		if(!state.isHealthy(route.tenantId(), route.targetId(), guard.epoch()))
		{
			throw new IllegalStateException("target health expired");
		}
		return results;
	}

	/**
	 * 저장된 연결 기록을 유예 시간에 따라 분류한다. 만료 승인이나 연결 추적의 완전성을 보장하지 않는다.
	 *
	 * @param route   접근 권한을 검증한 대상 경로
	 * @param entries 중복 없는 대기 항목 식별자 목록, 1~200개
	 * @param grace   관찰 분류에 사용할 유예 시간
	 * @return 요청한 대기 항목별 관찰 결과
	 * @throws IllegalArgumentException 유예 시간 또는 경로·항목 목록이 유효하지 않은 경우
	 * @throws IllegalStateException    대상 상태 또는 조회 결과를 신뢰할 수 없는 경우
	 */
	@Transactional(timeout = 5)
	public List<WaitingLivenessObservation> observe(GateRoute route, List<UUID> entries, Duration grace)
	{
		WaitingLivenessObservation.validateGrace(grace);
		return inspect(route, entries).stream().map(item -> WaitingLivenessObservation.from(item, grace)).toList();
	}
}
