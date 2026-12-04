/*
 * @(#)GateQueueController.java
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

import jakarta.servlet.http.Cookie;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseCookie;
import org.springframework.security.web.csrf.CsrfToken;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;
import per.surisuri.trafficgate.application.queue.AdmissionService;
import per.surisuri.trafficgate.application.queue.ClaimResult;
import per.surisuri.trafficgate.application.queue.GateRouteService;
import per.surisuri.trafficgate.application.queue.QueueCoordinator;
import per.surisuri.trafficgate.application.queue.QueueRegistrationService;
import per.surisuri.trafficgate.application.queue.QueueStatus;
import per.surisuri.trafficgate.common.api.ApiResult;
import per.surisuri.trafficgate.domain.queue.EQueueStatus;
import per.surisuri.trafficgate.domain.queue.GateRoute;
import per.surisuri.trafficgate.external.security.VisitorIdentity;
import per.surisuri.trafficgate.interfaces.controller.v1.contract.GateQueueApi;
import per.surisuri.trafficgate.interfaces.security.GateRouteFilter;

import java.time.Duration;
import java.util.UUID;

/**
 * 서명 경로와 방문자 쿠키에 한정해 대기열을 제공한다.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-03
 */
@RestController
public class GateQueueController implements GateQueueApi
{
	/**
	 * 대기열 등록·조회·승격 조정자.
	 */
	private final QueueCoordinator queue;
	/**
	 * 대기 등록 및 동기화 재시도 서비스.
	 */
	private final QueueRegistrationService registrations;
	/**
	 * 방문자 쿠키 식별 및 검증기.
	 */
	private final VisitorIdentity visitor;
	/**
	 * 입장 발급·교환·검증 서비스.
	 */
	private final AdmissionService admissions;
	/**
	 * 공개 경로 조회 및 검증 서비스.
	 */
	private final GateRouteService routes;

	/**
	 * 방문자의 대기와 입장 요청 처리기를 만든다.
	 *
	 * @param queue         대기열 조정자
	 * @param visitor       방문자 식별 서비스
	 * @param admissions    입장 처리 서비스
	 * @param routes        공개 경로 서비스
	 * @param registrations 대기 등록 서비스
	 */
	public GateQueueController(QueueCoordinator queue, VisitorIdentity visitor, AdmissionService admissions,
							   GateRouteService routes, QueueRegistrationService registrations)
	{
		this.queue = queue;
		this.visitor = visitor;
		this.admissions = admissions;
		this.routes = routes;
		this.registrations = registrations;
	}

	/**
	 * {@inheritDoc}
	 */
	@Override
	public ApiResult<VisitorReady> visitor(HttpServletRequest request, HttpServletResponse response, CsrfToken csrf)
	{
		GateRoute route = route(request);
		String token = token(request);
		if(!visitor.valid(token))
		{
			token = visitor.create();
			visitor.identify(token, route.tenantId(), route.targetId());
			response.addHeader(HttpHeaders.SET_COOKIE, ResponseCookie.from(VisitorIdentity.COOKIE, token).httpOnly(true)
					.secure(true).sameSite("Strict").path("/").maxAge(Duration.ofDays(30)).build().toString());
		}
		else
		{
			visitor.identify(token, route.tenantId(), route.targetId());
		}
		return ApiResult.success(new VisitorReady(csrf.getToken(), routes.landingUrl(route)));
	}

	/**
	 * {@inheritDoc}
	 */
	@Override
	public ApiResult<Registration> register(HttpServletRequest request)
	{
		GateRoute route = route(request);
		return ApiResult.success(new Registration(registrations.register(route.targetId(), identity(request))));
	}

	/**
	 * {@inheritDoc}
	 */
	@Override
	public ApiResult<QueueStatus> status(HttpServletRequest request)
	{
		GateRoute route = route(request);
		return ApiResult.success(queue.status(route.targetId(), identity(request))
				                         .orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND)));
	}

	/**
	 * {@inheritDoc}
	 */
	@Override
	public ApiResult<ClaimResult> claim(HttpServletRequest request, UUID admissionId, String idempotencyKey)
	{
		if(idempotencyKey == null || !idempotencyKey.matches("[A-Za-z0-9._~-]{1,128}"))
		{
			throw new ResponseStatusException(HttpStatus.BAD_REQUEST);
		}
		GateRoute route = route(request);
		String visitorId = identity(request);
		QueueStatus current = queue.status(route.targetId(), visitorId)
				.orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND));
		if(!current.entryId().equals(admissionId))
		{
			throw new ResponseStatusException(HttpStatus.NOT_FOUND);
		}
		if(current.status() != EQueueStatus.RESERVED)
		{
			throw new ResponseStatusException(HttpStatus.CONFLICT);
		}
		return ApiResult.success(admissions.claim(route.targetId(), admissionId, visitorId, idempotencyKey));
	}

	/**
	 * 방문자 쿠키를 검증하고 대상에 결합된 식별자를 얻는다.
	 *
	 * @param request 방문자의 HTTP 요청
	 * @return 방문자 식별자
	 */
	private String identity(HttpServletRequest request)
	{
		String token = token(request);
		if(!visitor.valid(token))
		{
			throw new ResponseStatusException(HttpStatus.UNAUTHORIZED);
		}
		GateRoute route = route(request);
		return visitor.identify(token, route.tenantId(), route.targetId());
	}

	/**
	 * 검증된 요청 경로를 가져온다.
	 *
	 * @param request HTTP 요청
	 * @return 검증된 공개 경로
	 */
	private static GateRoute route(HttpServletRequest request)
	{
		Object value = request.getAttribute(GateRouteFilter.ROUTE_ATTRIBUTE);
		if(!(value instanceof GateRoute route))
		{
			throw new ResponseStatusException(HttpStatus.NOT_FOUND);
		}
		return route;
	}

	/**
	 * 요청에서 단일 방문자 쿠키를 추출한다.
	 *
	 * @param request HTTP 요청
	 * @return 방문자 쿠키 값, 없거나 중복되면 null
	 */
	private static String token(HttpServletRequest request)
	{
		if(request.getCookies() == null)
		{
			return null;
		}
		String found = null;
		for(Cookie cookie : request.getCookies())
		{
			if(VisitorIdentity.COOKIE.equals(cookie.getName()))
			{
				if(found != null)
				{
					return null;
				}
				found = cookie.getValue();
			}
		}
		return found;
	}
}
