/*
 * @(#)WaitingConnectionLeaseService.java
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
import per.surisuri.trafficgate.domain.queue.EQueueStatus;
import per.surisuri.trafficgate.domain.queue.ETargetGuardState;
import per.surisuri.trafficgate.domain.queue.GateRoute;
import per.surisuri.trafficgate.domain.queue.GateRoutePort;
import per.surisuri.trafficgate.domain.queue.QueueGuard;
import per.surisuri.trafficgate.domain.queue.QueueProjectionPort;
import per.surisuri.trafficgate.domain.queue.QueueStatePort;
import per.surisuri.trafficgate.domain.queue.WaitingConnectionLease;
import per.surisuri.trafficgate.domain.queue.WaitingConnectionLeasePort;

import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

/**
 * 인증된 대기 연결의 공유 리스를 대상 잠금 아래 변경한다. 외부 API가 아니다.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-08
 */
@Service
public class WaitingConnectionLeaseService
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
	 * 대기 연결 리스 저장소 계약.
	 */
	private final WaitingConnectionLeasePort leases;

	/**
	 * 연결 리스를 대기열 상태와 경로 검증에 연결한다.
	 *
	 * @param state      대상 잠금 및 대기 항목을 조회하는 포트
	 * @param projection Redis에 반영된 대기열 상태를 확인하는 포트
	 * @param routes     경로의 활성 상태를 확인하는 포트
	 * @param leases     연결 리스를 저장하는 포트
	 */
	public WaitingConnectionLeaseService(QueueStatePort state, QueueProjectionPort projection, GateRoutePort routes,
										 WaitingConnectionLeasePort leases)
	{
		this.state = state;
		this.projection = projection;
		this.routes = routes;
		this.leases = leases;
	}

	/**
	 * 대기 방문자의 연결 리스를 생성한다. 호출자는 경로 서명과 방문자 쿠키를 미리 검증하고 연결마다 한 번만 호출해야 한다.
	 *
	 * @param route   검증된 공개 경로
	 * @param visitor 검증된 방문자 식별자
	 * @param seconds 리스 유효 시간(10~180초)
	 * @return 생성된 연결 리스 식별자
	 * @throws IllegalArgumentException 방문자, 리스 시간 또는 테넌트 경로가 유효하지 않은 경우
	 * @throws IllegalStateException    대기 항목이나 대상의 상태가 연결을 허용하지 않는 경우
	 */
	@Transactional(timeout = 5)
	public WaitingConnectionLease open(GateRoute route, String visitor, int seconds)
	{
		return openConnection(route, visitor, seconds, false).orElseThrow();
	}

	/**
	 * 방문자가 대기 중이면 연결 리스를 생성한다. 이미 예약 상태이면 리스를 생성하지 않는다.
	 * 호출자는 경로 서명과 방문자 쿠키를 미리 검증해야 한다.
	 *
	 * @param route   검증된 공개 경로
	 * @param visitor 검증된 방문자 식별자
	 * @param seconds 리스 유효 시간(10~180초)
	 * @return 대기 중이면 생성된 리스; 이미 예약 상태이면 빈 값
	 * @throws IllegalArgumentException 방문자, 리스 시간 또는 테넌트 경로가 유효하지 않은 경우
	 * @throws IllegalStateException    대기·예약 상태가 아니거나 대상 상태가 유효하지 않은 경우
	 */
	@Transactional(timeout = 5)
	public Optional<WaitingConnectionLease> openIfWaiting(GateRoute route, String visitor, int seconds)
	{
		return openConnection(route, visitor, seconds, true);
	}

	/**
	 * 방문자 상태를 확인하고 허용되는 대기 연결 리스를 연다.
	 *
	 * @param route         대상 경로
	 * @param visitor       방문자 식별자
	 * @param seconds       리스 유효 시간(초)
	 * @param allowReserved 예약 상태 허용 여부
	 * @return 열린 리스 또는 빈 결과
	 */
	private Optional<WaitingConnectionLease> openConnection(GateRoute route, String visitor, int seconds,
															boolean allowReserved)
	{
		validateSeconds(seconds);
		if(visitor == null || visitor.isBlank() || visitor.length() > 128)
		{
			throw new IllegalArgumentException("invalid connection");
		}
		QueueGuard guard = lock(route, null);
		var item = state.findLive(route.tenantId(), route.targetId(), visitor, guard.epoch())
				.orElseThrow(() -> new IllegalStateException("waiting entry is unavailable"));
		if(item.status() == EQueueStatus.RESERVED && allowReserved)
		{
			requireHealthy(route, guard.epoch());
			return Optional.empty();
		}
		if(item.status() != EQueueStatus.WAITING)
		{
			throw new IllegalStateException("waiting entry is unavailable");
		}
		var lease = new WaitingConnectionLease(UUID.fromString(item.id()), UUID.randomUUID(), guard.epoch());
		leases.open(route.tenantId(), route.targetId(), lease, seconds);
		requireHealthy(route, guard.epoch());
		return Optional.of(lease);
	}

	/**
	 * 동일 세대의 연결을 최대 200개까지 한 쿼리로 갱신한다. 닫혔거나 만료된 리스는 되살리지 않는다.
	 *
	 * @param route       검증된 공개 경로
	 * @param epoch       모든 연결에 공통으로 적용할 대기열 세대
	 * @param connections 갱신할 연결 목록; 연결 식별자는 중복될 수 없다
	 * @param seconds     갱신 시 적용할 리스 유효 시간(10~180초)
	 * @return 실제 갱신된 연결 식별자 목록; 없으면 빈 목록
	 * @throws IllegalArgumentException 리스 시간, 연결 목록 또는 테넌트 경로가 유효하지 않은 경우
	 * @throws IllegalStateException    대상이나 경로 상태가 유효하지 않거나 세대가 일치하지 않는 경우
	 */
	@Transactional(timeout = 5)
	public List<UUID> renew(GateRoute route, long epoch, List<WaitingConnectionLease> connections, int seconds)
	{
		validateSeconds(seconds);
		if(epoch < 1 || connections == null || connections.isEmpty() || connections.size() > 200)
		{
			throw new IllegalArgumentException("invalid connection batch");
		}
		var ids = new HashSet<UUID>();
		for(var connection : connections)
		{
			if(connection == null || connection.epoch() != epoch || !ids.add(connection.connectionId()))
			{
				throw new IllegalArgumentException("invalid connection batch");
			}
		}
		lock(route, epoch);
		List<UUID> renewed = leases.renew(route.tenantId(), route.targetId(), epoch, List.copyOf(connections), seconds);
		requireHealthy(route, epoch);
		return renewed;
	}

	/**
	 * 지정된 리스가 아직 닫히지 않았다면 종료 시각을 기록한다.
	 *
	 * @param route      검증된 공개 경로
	 * @param connection 종료할 연결 리스
	 * @return 종료 처리한 리스가 있으면 true; 없거나 이미 종료됐으면 false
	 * @throws IllegalArgumentException 연결 또는 테넌트 경로가 유효하지 않은 경우
	 * @throws IllegalStateException    대상이나 경로 상태가 유효하지 않거나 세대가 일치하지 않는 경우
	 */
	@Transactional(timeout = 5)
	public boolean close(GateRoute route, WaitingConnectionLease connection)
	{
		if(connection == null)
		{
			throw new IllegalArgumentException("invalid connection");
		}
		lock(route, connection.epoch());
		boolean closed = leases.close(route.tenantId(), route.targetId(), connection);
		requireHealthy(route, connection.epoch());
		return closed;
	}

	/**
	 * 대기가 종료됐거나 세대가 다른 기한 지난 리스와 더 이상 필요하지 않은 압축 기준을 정리한다.
	 * 현재 대기 항목의 연결 근거는 보존한다.
	 *
	 * @param route 검증된 공개 경로
	 * @param limit 리스와 압축 기준을 합친 최대 삭제 수(1~200)
	 * @return 삭제한 리스와 압축 기준의 합계
	 * @throws IllegalArgumentException 제한값 또는 테넌트 경로가 유효하지 않은 경우
	 * @throws IllegalStateException    대상이나 경로 상태가 유효하지 않은 경우
	 */
	@Transactional(timeout = 5)
	public int pruneInactive(GateRoute route, int limit)
	{
		if(limit < 1 || limit > 200)
		{
			throw new IllegalArgumentException("invalid cleanup limit");
		}
		QueueGuard guard = lock(route, null);
		int removed = leases.pruneInactive(route.tenantId(), route.targetId(), guard.epoch(), limit);
		if(removed < limit)
		{
			removed += leases.pruneInactiveCheckpoints(route.tenantId(), route.targetId(), guard.epoch(),
													   limit - removed);
		}
		requireHealthy(route, guard.epoch());
		return removed;
	}

	/**
	 * 현재 대기 항목의 기한이 지난 연결을 마지막 종료 기준으로 압축한다.
	 *
	 * @param route 검증된 공개 경로
	 * @param limit 압축할 리스의 최대 수(1~200)
	 * @return 압축하여 삭제한 리스 수
	 * @throws IllegalArgumentException 제한값 또는 테넌트 경로가 유효하지 않은 경우
	 * @throws IllegalStateException    대상이나 경로 상태가 유효하지 않은 경우
	 */
	@Transactional(timeout = 5)
	public int compactWaiting(GateRoute route, int limit)
	{
		if(limit < 1 || limit > 200)
		{
			throw new IllegalArgumentException("invalid compaction limit");
		}
		QueueGuard guard = lock(route, null);
		int compacted = leases.compactWaiting(route.tenantId(), route.targetId(), guard.epoch(), limit);
		requireHealthy(route, guard.epoch());
		return compacted;
	}

	/**
	 * 공개 경로의 활성 여부와 관계없이 현재 대기의 연결 근거를 보존하면서 대상별 리스와 압축 기준을 정리한다.
	 *
	 * @param target 현재 테넌트에서 정리할 대상 식별자
	 * @param limit  삭제와 압축을 합친 최대 처리 수(2~200)
	 * @return 삭제한 비활성 리스·압축 기준과 압축한 리스의 합계
	 * @throws IllegalArgumentException 대상 또는 제한값이 유효하지 않은 경우
	 * @throws IllegalStateException    테넌트 문맥 또는 대상의 건강 상태가 유효하지 않은 경우
	 */
	@Transactional(timeout = 5)
	public int maintainTarget(String target, int limit)
	{
		if(target == null || target.isBlank() || target.length() > 128 || limit < 2 || limit > 200)
		{
			throw new IllegalArgumentException("invalid cleanup target or limit");
		}
		String tenant = TenantContext.requireTenantId();
		QueueGuard guard = lockTarget(tenant, target, null);
		int pruneLimit = limit / 2;
		int removed = leases.pruneInactive(tenant, target, guard.epoch(), pruneLimit);
		if(removed < pruneLimit)
		{
			removed += leases.pruneInactiveCheckpoints(tenant, target, guard.epoch(), pruneLimit - removed);
		}
		int compacted = leases.compactWaiting(tenant, target, guard.epoch(), limit - removed);
		requireHealthyTarget(tenant, target, guard.epoch());
		return removed + compacted;
	}

	/**
	 * 테넌트와 활성 경로를 확인하고 대상 상태를 잠근다.
	 *
	 * @param route         대상 경로
	 * @param expectedEpoch 필요한 세대, 검사하지 않으면 null
	 * @return 잠긴 대상 상태
	 */
	private QueueGuard lock(GateRoute route, Long expectedEpoch)
	{
		if(route == null || route.tenantId() == null || !TenantContext.requireTenantId().equals(route.tenantId()))
		{
			throw new IllegalArgumentException("tenant mismatch");
		}
		QueueGuard guard = lockTarget(route.tenantId(), route.targetId(), expectedEpoch);
		if(!routes.isActive(route))
		{
			throw new IllegalStateException("route is unavailable");
		}
		return guard;
	}

	/**
	 * 대상 상태를 잠그고 건강과 투영 상태를 확인한다.
	 *
	 * @param tenant        테넌트 식별자
	 * @param target        대상 식별자
	 * @param expectedEpoch 필요한 세대, 검사하지 않으면 null
	 * @return 잠긴 대상 상태
	 */
	private QueueGuard lockTarget(String tenant, String target, Long expectedEpoch)
	{
		QueueGuard guard = state.lock(tenant, target)
				.orElseThrow(() -> new IllegalStateException("target is unavailable"));
		if(guard.state() != ETargetGuardState.RUNNING || !guard.healthy()
				|| guard.nextOperationSequence() != guard.appliedSequence() || (expectedEpoch != null
				&& guard.epoch() != expectedEpoch))
		{
			throw new IllegalStateException("waiting connection is unavailable");
		}
		projection.head(tenant, target, guard.epoch(), guard.appliedSequence());
		return guard;
	}

	/**
	 * 경로에 해당하는 대상의 건강 상태를 재확인한다.
	 *
	 * @param route 대상 경로
	 * @param epoch 확인할 대기열 세대
	 */
	private void requireHealthy(GateRoute route, long epoch)
	{
		requireHealthyTarget(route.tenantId(), route.targetId(), epoch);
	}

	/**
	 * 같은 세대의 대상 건강 상태를 재확인한다.
	 *
	 * @param tenant 테넌트 식별자
	 * @param target 대상 식별자
	 * @param epoch  확인할 대기열 세대
	 */
	private void requireHealthyTarget(String tenant, String target, long epoch)
	{
		if(!state.isHealthy(tenant, target, epoch))
		{
			throw new IllegalStateException("target health expired");
		}
	}

	/**
	 * 리스 유효 시간이 허용 범위인지 검사한다.
	 *
	 * @param seconds 리스 유효 시간(초)
	 */
	private static void validateSeconds(int seconds)
	{
		if(seconds < 10 || seconds > 180)
		{
			throw new IllegalArgumentException("invalid lease duration");
		}
	}
}
