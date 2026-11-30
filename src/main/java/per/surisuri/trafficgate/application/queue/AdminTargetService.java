/*
 * @(#)AdminTargetService.java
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
import per.surisuri.trafficgate.domain.queue.AdminClockStatus;
import per.surisuri.trafficgate.domain.queue.AdminQueueStatus;
import per.surisuri.trafficgate.domain.queue.AdminServiceKey;
import per.surisuri.trafficgate.domain.queue.AdminServiceKeyAuditEvent;
import per.surisuri.trafficgate.domain.queue.AdminSessionDeadlineStatus;
import per.surisuri.trafficgate.domain.queue.AdminTarget;
import per.surisuri.trafficgate.domain.queue.AdminTargetPort;
import per.surisuri.trafficgate.domain.queue.AdmissionSecretPort;
import per.surisuri.trafficgate.domain.queue.EAdminAuditAction;
import per.surisuri.trafficgate.domain.queue.ETargetGuardState;
import per.surisuri.trafficgate.domain.queue.GateRouteIssuer;
import per.surisuri.trafficgate.domain.queue.PresenceCredentialPort;
import per.surisuri.trafficgate.domain.queue.TargetGuard;
import per.surisuri.trafficgate.domain.queue.TargetGuardRepository;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

/**
 * 단일 테넌트의 로컬 관리 설정. 정원 변경은 승격과 같은 대상 행 잠금으로 직렬화한다.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-03
 */
@Service
public class AdminTargetService
{
	/**
	 * 관리 대상 저장소 계약.
	 */
	private final AdminTargetPort targets;
	/**
	 * 대상 상태 저장소 계약.
	 */
	private final TargetGuardRepository guards;
	/**
	 * 입장 코드 생성·암호화 계약.
	 */
	private final AdmissionSecretPort secrets;
	/**
	 * 공개 경로 토큰 발급 계약.
	 */
	private final GateRouteIssuer signer;
	/**
	 * 입장 연결 자격 발급·검증 계약.
	 */
	private final PresenceCredentialPort presenceCredentials;
	/**
	 * 대기 주소를 생성할 공개 origin.
	 */
	private final String publicOrigin;
	/**
	 * 로컬 HTTP 대상 주소 허용 여부.
	 */
	private final boolean allowLocalDestination;

	/**
	 * 관리자 대상 설정에 필요한 저장소와 보안 구성 요소를 연결한다.
	 *
	 * @param targets               대상 설정과 감사 기록 저장소
	 * @param guards                대상 상태 생성 저장소
	 * @param secrets               서비스 키 생성과 해시를 제공하는 포트
	 * @param signer                공개 대기 경로 서명 포트
	 * @param presenceCredentials   대상 페이지 연결 자격 발급 포트
	 * @param publicOrigin          대기 화면 주소를 만들 때 사용할 Gate 출처
	 * @param allowLocalDestination 로컬 시험용 대상 주소의 허용 여부
	 */
	public AdminTargetService(AdminTargetPort targets, TargetGuardRepository guards, AdmissionSecretPort secrets, GateRouteIssuer signer, PresenceCredentialPort presenceCredentials, @Value("${trafficgate.public.origin:}") String publicOrigin, @Value("${trafficgate.public.allow-local-destination:false}") boolean allowLocalDestination)
	{
		this.targets = targets;
		this.guards = guards;
		this.secrets = secrets;
		this.signer = signer;
		this.presenceCredentials = presenceCredentials;
		this.publicOrigin = publicOrigin;
		this.allowLocalDestination = allowLocalDestination;
	}

	/**
	 * 대상 등록과 변경에 사용할 설정이다. 선택 항목이 null이면 등록 시 기본값을, 변경 시 기존 값을 사용한다.
	 *
	 * @param capacity                  입장 정원(1~100,000명)
	 * @param maxWaiting                대기 상한 설정값(1~100,000명); 선택 항목
	 * @param waitingLimitEnabled       대기 상한 사용 여부; 선택 항목
	 * @param useSeconds                이용 시간(1~86,400초)
	 * @param landingUrl                대상 페이지 주소
	 * @param presenceDisconnectEnabled 연결 중단 후 입장 종료 기능 사용 여부; 선택 항목
	 * @param presenceGraceSeconds      연결 중단 유예 시간(5~3,600초); 선택 항목
	 * @author changyeob lee(surisuri)
	 * @version 1.0 2026-11-03
	 */
	public record Settings(int capacity,
	                       Integer maxWaiting,
	                       Boolean waitingLimitEnabled,
	                       int useSeconds,
						   String landingUrl,
	                       Boolean presenceDisconnectEnabled,
	                       Integer presenceGraceSeconds)
	{
	}

	/**
	 * 현재 테넌트의 대상 설정과 관측 상태이다. 문자열 표현에는 대기 주소를 포함하지 않는다.
	 *
	 * @param targetId                  대상 식별자
	 * @param capacity                  입장 정원
	 * @param maxWaiting                대기 상한 설정값
	 * @param waitingLimitEnabled       대기 상한 사용 여부
	 * @param useSeconds                입장 이용 시간(초)
	 * @param configVersion             설정 버전
	 * @param state                     대상 상태 이름
	 * @param healthy                   건강 확인 유효 여부
	 * @param landingUrl                대상 페이지 주소; 설정되지 않았으면 null
	 * @param routeId                   공개 경로 식별자
	 * @param expiresAt                 경로 만료 시각; 설정되지 않았으면 null
	 * @param waitingUrl                서명된 대기 주소; 유효한 만료 시각이 없으면 null
	 * @param presenceDisconnectEnabled 연결 중단 후 입장 종료 기능 사용 여부
	 * @param presenceGraceSeconds      연결 중단 유예 시간(초)
	 * @param connectedAdmissions       연결이 유지되는 입장 항목 수
	 * @param connectedConnections      연결이 유지되는 WebSocket 연결 수
	 * @param clockIncidentId           시각 이상 사건 식별자; 없으면 null
	 * @param clockCheckedAt            마지막 시각 확인 시각; 없으면 null
	 * @param clockBlockedAt            시각 이상 차단 시각; 없으면 null
	 * @param clockCheckAgeMillis       DB 시각을 기준으로 한 마지막 확인 경과 시간(밀리초)
	 * @param recoveryRecheckRequired   복구 전환 재확인 보호 표시 여부
	 * @author changyeob lee(surisuri)
	 * @version 1.0 2026-11-03
	 */
	public record TargetView(String targetId,
	                         int capacity,
	                         int maxWaiting,
	                         boolean waitingLimitEnabled,
	                         int useSeconds,
							 long configVersion,
	                         String state,
	                         boolean healthy,
	                         String landingUrl,
	                         UUID routeId,
							 Instant expiresAt,
	                         String waitingUrl,
	                         boolean presenceDisconnectEnabled,
							 int presenceGraceSeconds,
	                         long connectedAdmissions,
	                         long connectedConnections,
							 UUID clockIncidentId,
	                         Instant clockCheckedAt,
	                         Instant clockBlockedAt,
							 long clockCheckAgeMillis,
	                         boolean recoveryRecheckRequired)
	{
		/**
		 * 민감한 자격을 가린 문자열을 반환한다.
		 *
		 * @return 민감정보가 가려진 문자열
		 */
		@Override
		public String toString()
		{
			return "TargetView[waitingUrl=<redacted>]";
		}
	}

	/**
	 * 새 대상과 최초 서비스 키의 발급 결과이다. 문자열 표현에는 서비스 비밀을 포함하지 않는다.
	 *
	 * @param target        생성한 대상 정보
	 * @param serviceId     생성한 대상 서버 서비스 식별자
	 * @param keyId         발급한 서비스 키 식별자
	 * @param serviceSecret 최초 발급된 서비스 비밀
	 * @author changyeob lee(surisuri)
	 * @version 1.0 2026-11-03
	 */
	public record Created(TargetView target,
	                      String serviceId,
	                      String keyId,
	                      String serviceSecret)
	{
		/**
		 * 민감한 자격을 가린 문자열을 반환한다.
		 *
		 * @return 민감정보가 가려진 문자열
		 */
		@Override
		public String toString()
		{
			return "Created[target=<redacted>, serviceSecret=<redacted>]";
		}
	}

	/**
	 * 관리자 목록에 표시할 대상과 목록 절단 여부이다.
	 *
	 * @param targets   조회된 대상 목록
	 * @param truncated 표시 개수를 초과하는 대상이 있는지 여부
	 * @author changyeob lee(surisuri)
	 * @version 1.0 2026-11-03
	 */
	public record TargetList(List<TargetView> targets,
	                         boolean truncated)
	{
	}

	/**
	 * 다음 대상 페이지를 위한 조회 기준이다.
	 *
	 * @param targetId 기준 대상 식별자
	 * @param routeId  기준 경로 식별자
	 * @author changyeob lee(surisuri)
	 * @version 1.0 2026-11-03
	 */
	public record TargetCursor(String targetId,
	                           UUID routeId)
	{
	}

	/**
	 * 대상 목록과 다음 페이지 기준이다.
	 *
	 * @param targets    현재 페이지의 대상 목록
	 * @param nextCursor 다음 페이지가 있으면 마지막 대상 기준; 없으면 null
	 * @author changyeob lee(surisuri)
	 * @version 1.0 2026-11-03
	 */
	public record TargetPage(List<TargetView> targets,
	                         TargetCursor nextCursor)
	{
	}

	/**
	 * 경로 재발급 결과이다.
	 *
	 * @param target   현재 서명 키로 대기 주소를 생성한 대상 정보
	 * @param extended 경로 만료 시각을 실제로 연장했는지 여부
	 * @author changyeob lee(surisuri)
	 * @version 1.0 2026-11-03
	 */
	public record RouteRenewal(TargetView target,
	                           boolean extended)
	{
	}

	/**
	 * 새 서비스 키의 발급 결과이다. 문자열 표현에는 서비스 비밀을 포함하지 않는다.
	 *
	 * @param serviceId     키가 속한 서비스 식별자
	 * @param keyId         발급한 키 식별자
	 * @param serviceSecret 새로 발급된 서비스 비밀
	 * @author changyeob lee(surisuri)
	 * @version 1.0 2026-11-03
	 */
	public record IssuedKey(String serviceId,
	                        String keyId,
	                        String serviceSecret)
	{
		/**
		 * 민감한 자격을 가린 문자열을 반환한다.
		 *
		 * @return 민감정보가 가려진 문자열
		 */
		@Override
		public String toString()
		{
			return "IssuedKey[serviceSecret=<redacted>]";
		}
	}

	/**
	 * 활성 키 식별 정보의 한 페이지이다.
	 *
	 * @param keys      현재 페이지의 키 식별 정보
	 * @param nextAfter 다음 페이지가 있으면 기준 키 식별자; 없으면 null
	 * @author changyeob lee(surisuri)
	 * @version 1.0 2026-11-03
	 */
	public record ServiceKeyPage(List<AdminServiceKey> keys,
	                             String nextAfter)
	{
	}

	/**
	 * 서비스 키 변경 감사 이력의 한 페이지이다.
	 *
	 * @param events     현재 페이지의 키 감사 이력
	 * @param nextBefore 다음 페이지가 있으면 기준 감사 이력 식별자; 없으면 null
	 * @author changyeob lee(surisuri)
	 * @version 1.0 2026-11-03
	 */
	public record ServiceKeyAuditPage(List<AdminServiceKeyAuditEvent> events,
	                                  UUID nextBefore)
	{
	}

	/**
	 * 현재 테넌트의 활성 경로 설정을 조회한다.
	 *
	 * @return 대상 및 경로 식별자 순으로 최대 1,000개의 대상 정보; 없으면 빈 목록
	 */
	@Transactional(readOnly = true, timeout = 5)
	public List<TargetView> list()
	{
		return targets.list().stream().map(this::view).toList();
	}

	/**
	 * 활성 경로를 최대 1,000개 표시하고 나머지 존재 여부를 함께 전달한다.
	 *
	 * @return 대상 정보와 표시 한도 초과 여부
	 */
	@Transactional(readOnly = true, timeout = 5)
	public TargetList listForDisplay()
	{
		List<AdminTarget> rows = targets.listForDisplay();
		return new TargetList(rows.stream().limit(1000).map(this::view).toList(), rows.size() > 1000);
	}

	/**
	 * 현재 테넌트의 활성 경로를 대상 ID와 경로 ID 순서로 최대 20개 조회한다.
	 *
	 * @param afterTarget  이전 페이지의 마지막 대상 식별자; 첫 페이지는 null
	 * @param afterRoute   이전 페이지의 마지막 경로 UUID 문자열; 첫 페이지는 null이며 afterTarget과 함께 지정
	 * @param targetPrefix 검색할 대상 식별자 접두어; null 또는 빈 문자열이면 필터 없음
	 * @return 대상 정보와 다음 페이지 기준; 다음 페이지가 없으면 기준은 null
	 * @throws AdminRequestException 페이지 기준이나 접두어가 유효하지 않은 경우
	 */
	@Transactional(readOnly = true, timeout = 5)
	public TargetPage listPage(String afterTarget, String afterRoute, String targetPrefix)
	{
        if((afterTarget == null) != (afterRoute == null))
        {
            throw badRequest();
        }
        if(targetPrefix != null && targetPrefix.isEmpty())
        {
            targetPrefix = null;
        }
        if(targetPrefix != null)
        {
            identifier(targetPrefix);
        }
		UUID route = null;
		if(afterTarget != null)
		{
			identifier(afterTarget);
            if(targetPrefix != null && !afterTarget.startsWith(targetPrefix))
            {
                throw badRequest();
            }
			try
			{
                if(afterRoute.length() != 36)
                {
                    throw badRequest();
                }
				route = UUID.fromString(afterRoute);
                if(!route.toString().equalsIgnoreCase(afterRoute))
                {
                    throw badRequest();
                }
			}
			catch(IllegalArgumentException exception)
			{
				throw badRequest();
			}
		}
		List<AdminTarget> rows = targets.listPage(afterTarget, route, targetPrefix);
		List<AdminTarget> page = rows.subList(0, Math.min(20, rows.size()));
		TargetCursor next = rows.size() > 20 ? new TargetCursor(page.get(19).targetId(), page.get(19).routeId()) : null;
		return new TargetPage(page.stream().map(this::view).toList(), next);
	}

	/**
	 * 현재 테넌트에서 활성 경로가 있는 대상의 시각 상태를 조회한다.
	 *
	 * @return 최대 1,000개 대상의 시각 상태; 없으면 빈 목록
	 */
	@Transactional(readOnly = true, timeout = 5)
	public List<AdminClockStatus> listClockStatuses()
	{
		return targets.listClockStatuses();
	}

	/**
	 * 요청한 대상 중 활성 경로가 있는 대상의 시각 상태를 조회한다.
	 *
	 * @param targetIds 조회할 대상 식별자 목록(1~20개); 중복은 제거된다
	 * @return 현재 테넌트에서 조회된 대상별 시각 상태; 없으면 빈 목록
	 * @throws AdminRequestException 목록의 크기나 대상 식별자가 유효하지 않은 경우
	 */
	@Transactional(readOnly = true, timeout = 5)
	public List<AdminClockStatus> listClockStatusesFor(List<String> targetIds)
	{
        if(targetIds == null || targetIds.isEmpty() || targetIds.size() > 20)
        {
            throw badRequest();
        }
		targetIds.forEach(AdminTargetService::identifier);
		return targets.listClockStatusesFor(List.copyOf(new java.util.LinkedHashSet<>(targetIds)));
	}

	/**
	 * 요청한 대상 중 활성 경로가 있는 대상의 현재 세대 대기열 상태를 조회한다.
	 *
	 * @param targetIds 조회할 대상 식별자 목록(1~20개); 중복은 제거된다
	 * @return 현재 테넌트에서 조회된 대상별 대기·예약·입장 집계; 없으면 빈 목록
	 * @throws AdminRequestException 목록의 크기나 대상 식별자가 유효하지 않은 경우
	 */
	@Transactional(readOnly = true, timeout = 5)
	public List<AdminQueueStatus> listQueueStatusesFor(List<String> targetIds)
	{
        if(targetIds == null || targetIds.isEmpty() || targetIds.size() > 20)
        {
            throw badRequest();
        }
		targetIds.forEach(AdminTargetService::identifier);
		return targets.listQueueStatusesFor(List.copyOf(new java.util.LinkedHashSet<>(targetIds)));
	}

	/**
	 * 활성 경로가 있는 대상의 현재 세대 입장 기한을 조회한다.
	 * 비교 기준을 사용할 때는 경로, 세대와 대기 순번을 모두 지정해야 한다.
	 *
	 * @param targetId         조회할 대상 식별자
	 * @param routeId          비교 기준의 활성 경로 식별자; 비교하지 않으면 null
	 * @param baselineEpoch    비교 기준의 대기열 세대; 비교하지 않으면 null
	 * @param baselineSequence 비교 기준의 대기 순번; 비교하지 않으면 null
	 * @return 현재 입장 기한 및 기준에 따른 집계
	 * @throws AdminRequestException 입력이 유효하지 않거나 대상이 없거나 비교 기준과 현재 상태가 충돌하는 경우
	 */
	@Transactional(readOnly = true, timeout = 5)
	public AdminSessionDeadlineStatus getSessionDeadlines(String targetId, UUID routeId, Long baselineEpoch, Long baselineSequence)
	{
		identifier(targetId);
		boolean baseline = routeId != null || baselineEpoch != null || baselineSequence != null;
        if(baseline && (routeId == null || baselineEpoch == null || baselineSequence == null || baselineEpoch < 1
                || baselineSequence < 0 || baselineSequence > 9_007_199_254_740_991L))
        {
            throw badRequest();
        }
		AdminSessionDeadlineStatus result = targets.getSessionDeadlines(targetId, routeId, baselineSequence);
        if(result == null)
        {
            throw new AdminRequestException(AdminRequestException.EReason.NOT_FOUND);
        }
        if(baseline && (!result.baselineReady() || baselineEpoch != result.currentEpoch() || baselineSequence > result.currentSequence()))
        {
            throw new AdminRequestException(AdminRequestException.EReason.CONFLICT);
        }
		return result;
	}

	/**
	 * 현재 테넌트에 대상과 공개 경로, 최초 서비스 키를 생성하고 감사 기록을 남긴다.
	 *
	 * @param targetId  생성할 대상 식별자
	 * @param serviceId 최초 키가 속할 대상 서버 서비스 식별자
	 * @param input     정원, 이용 시간, 대상 주소 및 선택 설정
	 * @return 생성된 대상과 최초 서비스 키; 비밀은 안전하게 전달해야 한다
	 * @throws AdminRequestException 식별자나 설정이 유효하지 않은 경우
	 * @throws IllegalStateException 필요한 연결 자격 서명 키가 없거나 생성한 대상을 확인하지 못한 경우
	 */
	@Transactional(timeout = 5)
	public Created create(String targetId, String serviceId, Settings input)
	{
		identifier(targetId);
		identifier(serviceId);
		String landing = validate(input);
		int maxWaiting = input.maxWaiting() == null ? 100 : input.maxWaiting();
		boolean enabled = Boolean.TRUE.equals(input.waitingLimitEnabled());
		boolean presenceEnabled = Boolean.TRUE.equals(input.presenceDisconnectEnabled());
		int presenceGrace = input.presenceGraceSeconds() == null ? 30 : input.presenceGraceSeconds();
		requirePresenceKey(presenceEnabled);
		String tenant = TenantContext.requireTenantId();
		UUID route = UUID.randomUUID();
		Instant expires = Instant.now().plus(Duration.ofDays(365)).truncatedTo(java.time.temporal.ChronoUnit.SECONDS);
		String keyId = "key-" + UUID.randomUUID();
		String secret = secrets.newCode();
		guards.create(new TargetGuard(tenant, targetId, ETargetGuardState.RUNNING, 1, input.capacity()));
		targets.setInitialLimits(targetId, input.useSeconds(), maxWaiting, enabled, presenceEnabled, presenceGrace);
		targets.createRouteAndKey(targetId, route, expires, landing, serviceId, keyId, secrets.digest(secret));
		targets.audit(targetId, EAdminAuditAction.CREATE, 1, input.capacity(), maxWaiting, enabled, input.useSeconds(), landing, presenceEnabled, presenceGrace, serviceId, keyId);
		AdminTarget target = targets.findLocked(targetId, route);
        if(target == null)
        {
            throw new IllegalStateException("target creation unavailable");
        }
		return new Created(view(target), serviceId, keyId, secret);
	}

	/**
	 * 현재 테넌트의 대상 설정을 예상 버전으로 변경한다. 최초 설정된 대상 주소는 바꿀 수 없다.
	 *
	 * @param targetId        변경할 대상 식별자
	 * @param routeId         대상의 활성 경로 식별자
	 * @param expectedVersion 변경 전 예상 설정 버전
	 * @param input           변경할 설정; 선택 항목이 null이면 기존 값을 유지한다
	 * @return 변경된 대상 정보
	 * @throws AdminRequestException 입력이 유효하지 않거나 대상이 없거나 설정 버전·주소가 충돌하는 경우
	 * @throws IllegalStateException 필요한 연결 자격 서명 키가 없거나 변경한 대상을 확인하지 못한 경우
	 */
	@Transactional(timeout = 5)
	public TargetView update(String targetId, UUID routeId, long expectedVersion, Settings input)
	{
		identifier(targetId);
        if(routeId == null || expectedVersion < 1)
        {
            throw badRequest();
        }
		String landing = validate(input);
		AdminTarget current = targets.findLocked(targetId, routeId);
        if(current == null)
        {
            throw new AdminRequestException(AdminRequestException.EReason.NOT_FOUND);
        }
		// 기존 방문자에게 이미 전달된 입장 대상이 바뀌지 않도록 최초 설정 이후 고정한다.
        if(current.landingUrl() != null && !current.landingUrl().equals(landing))
        {
            throw new AdminRequestException(AdminRequestException.EReason.CONFLICT);
        }
		int maxWaiting = input.maxWaiting() == null ? current.maxWaiting() : input.maxWaiting();
		boolean enabled =
				input.waitingLimitEnabled() == null ? current.waitingLimitEnabled() : input.waitingLimitEnabled();
		boolean presenceEnabled = input.presenceDisconnectEnabled() == null ? current.presenceDisconnectEnabled()
		                                                                    : input.presenceDisconnectEnabled();
		int presenceGrace =
				input.presenceGraceSeconds() == null ? current.presenceGraceSeconds() : input.presenceGraceSeconds();
		requirePresenceKey(presenceEnabled);
		if(current.configVersion() != expectedVersion
				|| !targets.update(targetId, routeId, expectedVersion, input.capacity(), maxWaiting, enabled, input.useSeconds(), landing, presenceEnabled, presenceGrace))
		{
			throw new AdminRequestException(AdminRequestException.EReason.CONFLICT);
		}
		targets.audit(targetId, EAdminAuditAction.UPDATE, expectedVersion
				+ 1, input.capacity(), maxWaiting, enabled, input.useSeconds(), landing, presenceEnabled, presenceGrace, null, null);
		AdminTarget updated = targets.findLocked(targetId, routeId);
        if(updated == null)
        {
            throw new IllegalStateException("target update unavailable");
        }
		return view(updated);
	}

	/**
	 * 활성 경로의 대상에 새 서비스 키를 발급하고 감사 기록을 남긴다.
	 *
	 * @param targetId  키가 속할 대상 식별자
	 * @param routeId   대상의 활성 경로 식별자
	 * @param serviceId 키가 속할 대상 서버 서비스 식별자
	 * @return 발급된 키 식별자와 서비스 비밀; 비밀은 안전하게 전달해야 한다
	 * @throws AdminRequestException 식별자가 유효하지 않거나 활성 경로의 대상이 없는 경우
	 */
	@Transactional(timeout = 5)
	public IssuedKey issueKey(String targetId, UUID routeId, String serviceId)
	{
		identifier(targetId);
		identifier(serviceId);
        if(routeId == null)
        {
            throw badRequest();
        }
		AdminTarget current = targets.findLocked(targetId, routeId);
        if(current == null)
        {
            throw new AdminRequestException(AdminRequestException.EReason.NOT_FOUND);
        }
		String keyId = "key-" + UUID.randomUUID();
		String secret = secrets.newCode();
		targets.createServiceKey(targetId, serviceId, keyId, secrets.digest(secret));
		targets.audit(targetId, EAdminAuditAction.KEY_ISSUE, current.configVersion(), current.capacity(), current.maxWaiting(), current.waitingLimitEnabled(), current.useSeconds(), current.landingUrl(), current.presenceDisconnectEnabled(), current.presenceGraceSeconds(), serviceId, keyId);
		return new IssuedKey(serviceId, keyId, secret);
	}

	/**
	 * 대상의 활성 키 식별 정보를 최대 50개 조회한다. 서비스 비밀은 반환하지 않는다.
	 *
	 * @param targetId 조회할 대상 식별자
	 * @param after    이전 페이지의 마지막 키 식별자; 첫 페이지는 null 또는 빈 문자열
	 * @return 키 식별 정보와 다음 페이지 기준
	 * @throws AdminRequestException 대상 또는 페이지 기준 식별자가 유효하지 않은 경우
	 */
	@Transactional(readOnly = true, timeout = 5)
	public ServiceKeyPage listServiceKeys(String targetId, String after)
	{
		identifier(targetId);
        if(after == null)
        {
            after = "";
        }
        if(!after.isEmpty())
        {
            identifier(after);
        }
		List<AdminServiceKey> rows = targets.listActiveServiceKeys(targetId, after, 51);
		boolean more = rows.size() > 50;
		List<AdminServiceKey> page = List.copyOf(rows.subList(0, Math.min(rows.size(), 50)));
		return new ServiceKeyPage(page, more ? page.get(page.size() - 1).keyId() : null);
	}

	/**
	 * 현재 테넌트 대상의 서비스 키 이력을 최신순으로 최대 50개 조회한다.
	 *
	 * @param targetId 조회할 대상 식별자
	 * @param before   이전 페이지의 마지막 이력 UUID 문자열; 첫 페이지는 null 또는 빈 문자열
	 * @return 키 감사 이력과 다음 페이지 기준
	 * @throws AdminRequestException 대상 식별자 또는 이력 페이지 기준이 유효하지 않은 경우
	 */
	@Transactional(readOnly = true, timeout = 5)
	public ServiceKeyAuditPage listServiceKeyAudit(String targetId, String before)
	{
		identifier(targetId);
		UUID cursor = null;
		if(before != null && !before.isEmpty())
		{
			try
			{
                if(before.length() != 36)
                {
                    throw badRequest();
                }
				cursor = UUID.fromString(before);
                if(!cursor.toString().equalsIgnoreCase(before))
                {
                    throw badRequest();
                }
			}
			catch(IllegalArgumentException exception)
			{
				throw badRequest();
			}
		}
		List<AdminServiceKeyAuditEvent> rows = targets.listServiceKeyAudit(targetId, cursor, 51);
		boolean more = rows.size() > 50;
		List<AdminServiceKeyAuditEvent> page = List.copyOf(rows.subList(0, Math.min(rows.size(), 50)));
		return new ServiceKeyAuditPage(page, more ? page.get(page.size() - 1).id() : null);
	}

	/**
	 * 인증 작업과 같은 대상 잠금 순서로 키 폐기와 감사를 원자적으로 처리한다.
	 *
	 * @param targetId  키가 속한 대상 식별자
	 * @param routeId   대상의 활성 경로 식별자
	 * @param serviceId 키가 속한 서비스 식별자
	 * @param keyId     폐기할 키 식별자
	 * @throws AdminRequestException 식별자가 유효하지 않거나 활성 대상·키가 없는 경우
	 */
	@Transactional(timeout = 5)
	public void revokeServiceKey(String targetId, UUID routeId, String serviceId, String keyId)
	{
		identifier(targetId);
		identifier(serviceId);
		identifier(keyId);
        if(routeId == null)
        {
            throw badRequest();
        }
		AdminTarget current = targets.findLocked(targetId, routeId);
		if(current == null || !targets.revokeServiceKey(targetId, serviceId, keyId))
		{
			throw new AdminRequestException(AdminRequestException.EReason.NOT_FOUND);
		}
		targets.auditKeyRevocation(targetId, current, serviceId, keyId);
	}

	/**
	 * 기존 공개 경로의 만료 시각을 줄이지 않고 필요하면 연장해 현재 서명 키로 주소를 발급한다.
	 *
	 * @param targetId 경로가 속한 대상 식별자
	 * @param routeId  재발급할 활성 경로 식별자
	 * @return 대상 정보와 만료 시각 연장 여부
	 * @throws AdminRequestException 식별자가 유효하지 않거나 대상이 없거나 대상 주소가 유효하지 않은 경우
	 * @throws IllegalStateException 연장한 경로를 다시 조회하지 못한 경우
	 */
	@Transactional(timeout = 5)
	public RouteRenewal renewRoute(String targetId, UUID routeId)
	{
		identifier(targetId);
        if(routeId == null)
        {
            throw badRequest();
        }
		AdminTarget current = targets.findLocked(targetId, routeId);
        if(current == null)
        {
            throw new AdminRequestException(AdminRequestException.EReason.NOT_FOUND);
        }
		try
		{
			GateDestination.validate(current.landingUrl(), allowLocalDestination);
		}
		catch(IllegalStateException exception)
		{
			throw new AdminRequestException(AdminRequestException.EReason.CONFLICT);
		}
		Instant candidate = Instant.now().truncatedTo(java.time.temporal.ChronoUnit.DAYS).plus(Duration.ofDays(366));
        if(current.expiresAt() != null && !candidate.isAfter(current.expiresAt()))
        {
            return new RouteRenewal(view(current), false);
        }
		targets.extendRouteExpiry(targetId, routeId, candidate);
		targets.auditRouteRenewal(targetId, current, candidate);
		AdminTarget renewed = targets.findLocked(targetId, routeId);
        if(renewed == null)
        {
            throw new IllegalStateException("renewed route unavailable");
        }
		return new RouteRenewal(view(renewed), true);
	}

	/**
	 * 관리 대상의 응답 자료와 유효한 경우 대기 주소를 만든다.
	 *
	 * @param target 관리 대상
	 * @return 관리자 응답 자료
	 */
	private TargetView view(AdminTarget target)
	{
		String waitingUrl = target.expiresAt() == null || !target.expiresAt().isAfter(Instant.now()) ? null
		                                                                                             : publicOrigin
				                    + "/" + target.targetId();
		return new TargetView(target.targetId(), target.capacity(), target.maxWaiting(), target.waitingLimitEnabled(), target.useSeconds(), target.configVersion(), target.state().name(), target.healthy(), target.landingUrl(), target.routeId(), target.expiresAt(), waitingUrl, target.presenceDisconnectEnabled(), target.presenceGraceSeconds(), target.connectedAdmissions(), target.connectedConnections(), target.clockIncidentId(), target.clockCheckedAt(), target.clockBlockedAt(), target.clockCheckAgeMillis(), target.recoveryRecheckRequired());
	}

	/**
	 * 관리 대상 설정과 입장 주소를 검증한다.
	 *
	 * @param input 검증할 설정
	 * @return 검증된 입장 주소
	 */
	private String validate(Settings input)
	{
        if(input == null || input.capacity() < 1 || input.capacity() > 100_000 || input.useSeconds() < 1
                || input.useSeconds() > 86_400 || (input.maxWaiting() != null && (input.maxWaiting() < 1
                || input.maxWaiting() > 100_000)) || (input.presenceGraceSeconds() != null && (
                input.presenceGraceSeconds() < 5 || input.presenceGraceSeconds() > 3600)))
        {
            throw badRequest();
        }
		try
		{
			return GateDestination.validate(input.landingUrl(), allowLocalDestination);
		}
		catch(IllegalStateException exception)
		{
			throw badRequest();
		}
	}

	/**
	 * 대상 식별자의 허용 문자를 검사한다.
	 *
	 * @param value 검사할 식별자
	 */
	private static void identifier(String value)
	{
        if(value == null || !value.matches("[A-Za-z0-9._~-]{1,128}"))
        {
            throw badRequest();
        }
	}

	/**
	 * 관리 요청 오류를 생성한다.
	 *
	 * @return 잘못된 요청 예외
	 */
	private static AdminRequestException badRequest()
	{
		return new AdminRequestException(AdminRequestException.EReason.INVALID);
	}

	/**
	 * 연결 감지가 활성화된 경우 서명 키가 있는지 확인한다.
	 *
	 * @param enabled 입장 연결 감지 사용 여부
	 */
	private void requirePresenceKey(boolean enabled)
	{
		if(enabled && !presenceCredentials.isAvailable())
			throw new IllegalStateException("presence signing key is unavailable");
	}
}
