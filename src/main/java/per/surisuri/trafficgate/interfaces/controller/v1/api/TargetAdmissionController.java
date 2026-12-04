/*
 * @(#)TargetAdmissionController.java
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
package per.surisuri.trafficgate.interfaces.controller.v1.api;

import jakarta.servlet.http.HttpServletRequest;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;
import per.surisuri.trafficgate.application.queue.AdmissionResult;
import per.surisuri.trafficgate.application.queue.AdmissionService;
import per.surisuri.trafficgate.application.queue.PresenceCredentialService;
import per.surisuri.trafficgate.common.api.ApiResult;
import per.surisuri.trafficgate.domain.queue.GateRoute;
import per.surisuri.trafficgate.domain.queue.PresenceCredentialPort;
import per.surisuri.trafficgate.interfaces.controller.v1.contract.TargetAdmissionApi;
import per.surisuri.trafficgate.interfaces.security.GateRouteFilter;
import per.surisuri.trafficgate.interfaces.security.TargetCredentials;
import per.surisuri.trafficgate.interfaces.security.TargetServiceAuthenticationFilter;

import java.util.UUID;

/**
 * 인증된 대상에만 입장 교환·확인·종료를 제공한다.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-03
 */
@RestController
public class TargetAdmissionController implements TargetAdmissionApi
{
	/**
	 * 입장 발급·교환·검증 서비스.
	 */
	private final AdmissionService admissions;
	/**
	 * 입장 WebSocket 자격 발급 서비스.
	 */
	private final PresenceCredentialService presence;

	/**
	 * 대상 서버 입장 API 컨트롤러를 만든다.
	 *
	 * @param admissions 입장 처리 서비스
	 * @param presence   입장 연결 자격 발급 서비스
	 */
	public TargetAdmissionController(AdmissionService admissions, PresenceCredentialService presence)
	{
		this.admissions = admissions;
		this.presence = presence;
	}

	/**
	 * {@inheritDoc}
	 */
	@Override
	public ApiResult<AdmissionResult> exchange(HttpServletRequest request, ExchangeRequest body, String idempotencyKey)
	{
		if(body == null || body.code() == null || !body.code().matches("[A-Za-z0-9_-]{43}") || idempotencyKey == null
				|| !idempotencyKey.matches("[A-Za-z0-9._~-]{1,128}"))
		{
			throw badRequest();
		}
		GateRoute route = route(request);
		TargetCredentials credentials = credentials(request);
		return ApiResult.success(admissions.exchange(route.targetId(), credentials.serviceId(), credentials.keyId(),
													 credentials.secret(), body.code(), idempotencyKey));
	}

	/**
	 * {@inheritDoc}
	 */
	@Override
	public ApiResult<AdmissionResult> verify(HttpServletRequest request, UUID admissionId)
	{
		GateRoute route = route(request);
		TargetCredentials credentials = credentials(request);
		return ApiResult.success(
				admissions.verify(route.targetId(), credentials.serviceId(), credentials.keyId(), credentials.secret(),
								  admissionId));
	}

	/**
	 * {@inheritDoc}
	 */
	@Override
	public ApiResult<PresenceCredentialPort.Issued> presenceCredential(HttpServletRequest request, UUID admissionId)
	{
		GateRoute route = route(request);
		TargetCredentials credentials = credentials(request);
		return ApiResult.success(
				presence.issue(route, admissionId, credentials.serviceId(), credentials.keyId(), credentials.secret()));
	}

	/**
	 * {@inheritDoc}
	 */
	@Override
	public ApiResult<Void> release(HttpServletRequest request, UUID admissionId)
	{
		GateRoute route = route(request);
		TargetCredentials credentials = credentials(request);
		admissions.release(route.targetId(), credentials.serviceId(), credentials.keyId(), credentials.secret(),
						   admissionId);
		return ApiResult.success(null);
	}

	/**
	 * 인증 경계에서 검증한 대상 경로를 가져온다.
	 *
	 * @param request HTTP 요청
	 * @return 검증된 공개 경로
	 */
	private static GateRoute route(HttpServletRequest request)
	{
		if(!(request.getAttribute(GateRouteFilter.ROUTE_ATTRIBUTE) instanceof GateRoute route))
		{
			throw new ResponseStatusException(HttpStatus.UNAUTHORIZED);
		}
		return route;
	}

	/**
	 * 인증 경계에서 확인한 대상 자격을 가져온다.
	 *
	 * @param request HTTP 요청
	 * @return 검증된 대상 자격
	 */
	private static TargetCredentials credentials(HttpServletRequest request)
	{
		if(!(request.getAttribute(
				TargetServiceAuthenticationFilter.CREDENTIALS) instanceof TargetCredentials credentials))
		{
			throw new ResponseStatusException(HttpStatus.UNAUTHORIZED);
		}
		return credentials;
	}

	/**
	 * 잘못된 대상 요청에 사용할 예외를 만든다.
	 *
	 * @return HTTP 400 예외
	 */
	private static ResponseStatusException badRequest()
	{
		return new ResponseStatusException(HttpStatus.BAD_REQUEST);
	}
}
