/*
 * @(#)PresenceCredentialService.java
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
import per.surisuri.trafficgate.domain.queue.GateRoute;
import per.surisuri.trafficgate.domain.queue.PresenceCredentialPort;
import per.surisuri.trafficgate.domain.queue.QueueGuard;
import per.surisuri.trafficgate.domain.queue.QueueStatePort;

import java.net.URI;
import java.net.URISyntaxException;
import java.util.Locale;
import java.util.UUID;

/**
 * 대상 서버의 입장 검증을 거쳐 대상 페이지에 사용할 단기 자격을 발급한다.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-04
 */
@Service
public class PresenceCredentialService
{
	/**
	 * 입장 발급·교환·검증 서비스.
	 */
	private final AdmissionService admissions;
	/**
	 * 대기열과 대상 상태 저장소 계약.
	 */
	private final QueueStatePort state;
	/**
	 * 공개 경로 조회 및 검증 서비스.
	 */
	private final GateRouteService routes;
	/**
	 * 입장 연결 자격 발급·검증 계약.
	 */
	private final PresenceCredentialPort credentials;

	/**
	 * 입장 확인과 연결 자격 발급에 사용할 구성 요소를 지정한다.
	 *
	 * @param admissions  대상 서버 인증과 입장 검증 서비스
	 * @param state       대상 상태 조회 계약
	 * @param routes      등록된 대상 경로 조회 서비스
	 * @param credentials 연결 자격 발급 계약
	 */
	public PresenceCredentialService(AdmissionService admissions, QueueStatePort state, GateRouteService routes,
									 PresenceCredentialPort credentials)
	{
		this.admissions = admissions;
		this.state = state;
		this.routes = routes;
		this.credentials = credentials;
	}

	/**
	 * 서비스 인증과 현재 입장·Redis 상태를 재확인한 뒤 단기 연결 자격을 발급한다.
	 *
	 * @param route       현재 테넌트의 대상 경로
	 * @param admissionId 확인할 입장 식별자
	 * @param serviceId   대상 서비스 식별자
	 * @param keyId       서비스 인증 키 식별자
	 * @param secret      서비스 인증 비밀
	 * @return 입장과 대상 origin에 묶인 단기 자격
	 * @throws IllegalArgumentException 경로가 없거나 현재 테넌트와 일치하지 않는 경우
	 * @throws IllegalStateException    대상 상태 또는 대상 주소를 확인할 수 없는 경우
	 */
	@Transactional(timeout = 5)
	public PresenceCredentialPort.Issued issue(GateRoute route, UUID admissionId, String serviceId, String keyId,
											   String secret)
	{
		if(route == null || !TenantContext.requireTenantId().equals(route.tenantId()))
		{
			throw new IllegalArgumentException("tenant mismatch");
		}
		AdmissionResult admission = admissions.verify(route.targetId(), serviceId, keyId, secret, admissionId);
		QueueGuard guard = state.share(route.tenantId(), route.targetId()).orElseThrow(
				() -> new IllegalStateException("target is unavailable"));
		String landing = routes.landingUrl(route);
		if(landing == null)
		{
			throw new IllegalStateException("target destination is unavailable");
		}
		return credentials.issue(route, admission.admissionId(), guard.epoch(), origin(landing),
								 admission.activeUntil());
	}

	/**
	 * 등록된 대상 주소에서 기본 포트를 생략한 브라우저 origin을 추출한다.
	 *
	 * @param landing 등록된 대상 주소
	 * @return 스킴과 호스트 및 필요한 경우 포트로 구성된 origin
	 * @throws IllegalArgumentException 주소 형식이 유효하지 않은 경우
	 * @throws IllegalStateException    origin URI를 생성할 수 없는 경우
	 */
	static String origin(String landing)
	{
		URI url = URI.create(landing);
		String scheme = url.getScheme().toLowerCase(Locale.ROOT);
		int port = url.getPort();
		if(("https".equals(scheme) && port == 443) || ("http".equals(scheme) && port == 80))
		{
			port = -1;
		}
		try
		{
			return new URI(scheme, null, url.getHost().toLowerCase(Locale.ROOT), port, null, null,
						   null).toASCIIString();
		}
		catch(URISyntaxException exception)
		{
			throw new IllegalStateException("invalid target origin", exception);
		}
	}
}
