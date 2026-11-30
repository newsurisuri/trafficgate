/*
 * @(#)AdminTargetRepository.java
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

import jakarta.persistence.EntityManager;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.support.TransactionSynchronizationManager;
import per.surisuri.trafficgate.common.tenant.TenantContext;
import per.surisuri.trafficgate.domain.queue.AdminClockStatus;
import per.surisuri.trafficgate.domain.queue.AdminQueueStatus;
import per.surisuri.trafficgate.domain.queue.AdminServiceKey;
import per.surisuri.trafficgate.domain.queue.AdminServiceKeyAuditEvent;
import per.surisuri.trafficgate.domain.queue.AdminSessionDeadlineStatus;
import per.surisuri.trafficgate.domain.queue.AdminTarget;
import per.surisuri.trafficgate.domain.queue.AdminTargetPort;
import per.surisuri.trafficgate.domain.queue.EAdminAuditAction;
import per.surisuri.trafficgate.domain.queue.ETargetGuardState;
import per.surisuri.trafficgate.external.entity.AdminConfigAuditEntity;

import java.sql.Timestamp;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

/**
 * 현재 테넌트의 관리자 대상 설정과 감사 기록을 저장한다.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-03
 */
@Repository
public class AdminTargetRepository
		implements AdminTargetPort
{
	/**
	 * 해당 저장소의 DB SQL 매퍼.
	 */
	private final AdminTargetMapper mapper;
	/**
	 * JPA 영속성 컨텍스트 관리자.
	 */
	private final EntityManager entityManager;

	/**
	 * 대상 설정 SQL과 감사 엔티티 저장 기능을 연결한다.
	 *
	 * @param mapper        대상 설정 조회·변경 SQL 매퍼
	 * @param entityManager 감사 엔티티를 저장할 영속성 관리자
	 */
	public AdminTargetRepository(AdminTargetMapper mapper, EntityManager entityManager)
	{
		this.mapper = mapper;
		this.entityManager = entityManager;
	}

	/**
	 * {@inheritDoc}
	 */
	@Override
	public List<AdminTarget> list()
	{
		return mapper.list(tenant(), 1000).stream().map(AdminTargetRepository::map).toList();
	}

	/**
	 * {@inheritDoc}
	 */
	@Override
	public List<AdminTarget> listForDisplay()
	{
		return mapper.list(tenant(), 1001).stream().map(AdminTargetRepository::map).toList();
	}

	/**
	 * {@inheritDoc}
	 */
	@Override
	public List<AdminTarget> listPage(String afterTarget, UUID afterRoute, String targetPrefix)
	{
		String prefixPattern = targetPrefix == null ? null :
		                       targetPrefix.replace("!", "!!").replace("%", "!%").replace("_", "!_") + "%";
		return mapper.listPage(tenant(), afterTarget, afterRoute == null ? null
		                                                                 : afterRoute.toString(), prefixPattern).stream().map(AdminTargetRepository::map).toList();
	}

	/**
	 * {@inheritDoc}
	 */
	@Override
	public List<AdminClockStatus> listClockStatuses()
	{
		return mapper.listClockStatuses(tenant()).stream().map(AdminTargetRepository::mapClockStatus).toList();
	}

	/**
	 * {@inheritDoc}
	 */
	@Override
	public List<AdminClockStatus> listClockStatusesFor(List<String> targetIds)
	{
		return mapper.listClockStatusesFor(tenant(), targetIds).stream().map(AdminTargetRepository::mapClockStatus).toList();
	}

	/**
	 * 시각 상태 조회 행을 도메인 값으로 변환한다.
	 *
	 * @param row 시각 상태 조회 결과
	 * @return 대상 상태와 시각 확인 정보를 담은 값
	 */
	private static AdminClockStatus mapClockStatus(AdminClockStatusRow row)
	{
		return new AdminClockStatus(row.targetId(), ETargetGuardState.valueOf(row.state()), row.healthy(), row.clockCheckAgeMillis(),
		                            row.clockIncidentId() == null ? null : UUID.fromString(row.clockIncidentId()));
	}

	/**
	 * {@inheritDoc}
	 */
	@Override
	public List<AdminQueueStatus> listQueueStatusesFor(List<String> targetIds)
	{
		return mapper.listQueueStatusesFor(tenant(), targetIds);
	}

	/**
	 * {@inheritDoc}
	 */
	@Override
	public AdminSessionDeadlineStatus getSessionDeadlines(String targetId, UUID routeId, Long baselineSequence)
	{
		var row = mapper.getSessionDeadlines(tenant(), targetId,
		                                     routeId == null ? null : routeId.toString(), baselineSequence);
		return row == null ? null
		                   : new AdminSessionDeadlineStatus(row.targetId(), row.observedAt().toInstant(), row.currentEpoch(), row.currentSequence(), row.baselineReady(), row.activeCount(), row.missingDeadlineCount(),
		                                                    row.latestActiveUntil() == null ? null
		                                                                                    : row.latestActiveUntil().toInstant());
	}

	/**
	 * {@inheritDoc}
	 */
	@Override
	public AdminTarget findLocked(String targetId, UUID routeId)
	{
		var row = mapper.findLocked(tenant(), targetId, routeId.toString());
		return row == null ? null : map(row);
	}

	/**
	 * {@inheritDoc}
	 */
	@Override
	public void setInitialLimits(String targetId, int seconds, int maxWaiting, boolean enabled, boolean presenceEnabled, int presenceGrace)
	{
		one(mapper.setInitialLimits(tenant(), targetId, seconds, maxWaiting, enabled, presenceEnabled, presenceGrace));
	}

	/**
	 * {@inheritDoc}
	 */
	@Override
	public void createRouteAndKey(String targetId, UUID routeId, Instant expiresAt, String landingUrl, String serviceId, String keyId, String hash)
	{
		String tenant = tenant();
		one(mapper.route(tenant, targetId, routeId.toString(), Timestamp.from(expiresAt), landingUrl));
		one(mapper.serviceKey(tenant, targetId, serviceId, keyId, hash));
	}

	/**
	 * {@inheritDoc}
	 */
	@Override
	public void createServiceKey(String targetId, String serviceId, String keyId, String hash)
	{
		one(mapper.serviceKey(tenant(), targetId, serviceId, keyId, hash));
	}

	/**
	 * {@inheritDoc}
	 */
	@Override
	public List<AdminServiceKey> listActiveServiceKeys(String targetId, String afterKeyId, int limit)
	{
		return mapper.listActiveServiceKeys(tenant(), targetId, afterKeyId, limit);
	}

	/**
	 * {@inheritDoc}
	 */
	@Override
	public List<AdminServiceKeyAuditEvent> listServiceKeyAudit(String targetId, UUID before, int limit)
	{
		return mapper.listServiceKeyAudit(tenant(), targetId, before == null ? null
		                                                                     : before.toString(), limit).stream().map(row -> new AdminServiceKeyAuditEvent(UUID.fromString(row.id()), row.createdAt().toInstant(), EAdminAuditAction.valueOf(row.action()), row.serviceId(), row.keyId())).toList();
	}

	/**
	 * {@inheritDoc}
	 */
	@Override
	public boolean revokeServiceKey(String targetId, String serviceId, String keyId)
	{
		return mapper.revokeServiceKey(tenant(), targetId, serviceId, keyId) == 1;
	}

	/**
	 * {@inheritDoc}
	 */
	@Override
	public void auditKeyRevocation(String targetId, AdminTarget target, String serviceId, String keyId)
	{
		one(mapper.auditKeyRevocation(UUID.randomUUID().toString(), tenant(), targetId, target.routeId().toString(), serviceId, keyId));
	}

	/**
	 * {@inheritDoc}
	 */
	@Override
	public void extendRouteExpiry(String targetId, UUID routeId, Instant expiresAt)
	{
		one(mapper.extendRouteExpiry(tenant(), targetId, routeId.toString(), Timestamp.from(expiresAt)));
	}

	/**
	 * {@inheritDoc}
	 */
	@Override
	public void auditRouteRenewal(String targetId, AdminTarget target, Instant expiresAt)
	{
		entityManager.persist(new AdminConfigAuditEntity(UUID.randomUUID(), tenant(), targetId, EAdminAuditAction.ROUTE_RENEW, target.configVersion(), target.capacity(), target.maxWaiting(), target.waitingLimitEnabled(), target.useSeconds(), target.landingUrl(), target.presenceDisconnectEnabled(), target.presenceGraceSeconds(), null, null, target.routeId(), target.expiresAt(), expiresAt));
		entityManager.flush();
	}

	/**
	 * {@inheritDoc}
	 */
	@Override
	public boolean update(String targetId, UUID routeId, long version, int capacity, int maxWaiting, boolean enabled, int seconds, String landingUrl, boolean presenceEnabled, int presenceGrace)
	{
		String tenant = tenant();
		if(mapper.updateGuard(tenant, targetId, version, capacity, maxWaiting, enabled, seconds, presenceEnabled, presenceGrace)
				== 0)
		{
			return false;
		}
		one(mapper.updateRoute(tenant, targetId, routeId.toString(), landingUrl));
		return true;
	}

	/**
	 * {@inheritDoc}
	 */
	@Override
	public void audit(String targetId, EAdminAuditAction action, long version, int capacity, int maxWaiting, boolean enabled, int seconds, String landingUrl, boolean presenceEnabled, int presenceGrace, String serviceId, String keyId)
	{
		entityManager.persist(new AdminConfigAuditEntity(UUID.randomUUID(), tenant(), targetId, action, version, capacity, maxWaiting, enabled, seconds, landingUrl, presenceEnabled, presenceGrace, serviceId, keyId));
		entityManager.flush();
	}

	/**
	 * 대상 설정 조회 행을 도메인 값으로 변환한다.
	 *
	 * @param row 대상 설정 조회 결과
	 * @return 경로와 대상 상태를 담은 값
	 */
	private static AdminTarget map(AdminTargetRow row)
	{
		return new AdminTarget(row.targetId(), row.capacity(), row.maxWaiting(), row.waitingLimitEnabled(), row.useSeconds(), row.configVersion(), ETargetGuardState.valueOf(row.state()), row.healthy(), row.landingUrl(), UUID.fromString(row.routeId()),
		                       row.expiresAt() == null ? null
		                                               : row.expiresAt().toInstant(), row.presenceDisconnectEnabled(), row.presenceGraceSeconds(), row.connectedAdmissions(), row.connectedConnections(),
		                       row.clockIncidentId() == null ? null : UUID.fromString(row.clockIncidentId()),
		                       row.clockCheckedAt() == null ? null : row.clockCheckedAt().toInstant(),
		                       row.clockBlockedAt() == null ? null
		                                                    : row.clockBlockedAt().toInstant(), row.clockCheckAgeMillis(), row.recoveryRecheckRequired());
	}

	/**
	 * 활성 트랜잭션에서 현재 테넌트 식별자를 가져온다.
	 *
	 * @return 현재 테넌트 식별자
	 * @throws IllegalStateException 활성 트랜잭션 또는 테넌트 문맥이 없는 경우
	 */
	private static String tenant()
	{
		if(!TransactionSynchronizationManager.isActualTransactionActive())
		{
			throw new IllegalStateException("transaction required");
		}
		return TenantContext.requireTenantId();
	}

	/**
	 * 대상 설정 변경이 정확히 한 행에 적용됐는지 확인한다.
	 *
	 * @param count 변경된 행 수
	 * @throws IllegalStateException 변경된 행 수가 1이 아닌 경우
	 */
	private static void one(int count)
	{
		if(count != 1)
		{
			throw new IllegalStateException("configuration changed unexpectedly");
		}
	}
}
