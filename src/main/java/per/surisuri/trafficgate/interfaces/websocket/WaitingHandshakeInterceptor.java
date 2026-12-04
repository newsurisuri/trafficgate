/*
 * @(#)WaitingHandshakeInterceptor.java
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
package per.surisuri.trafficgate.interfaces.websocket;

import jakarta.servlet.http.Cookie;
import jakarta.servlet.http.HttpServletRequest;
import org.springframework.http.HttpStatus;
import org.springframework.http.server.ServerHttpRequest;
import org.springframework.http.server.ServerHttpResponse;
import org.springframework.http.server.ServletServerHttpRequest;
import org.springframework.stereotype.Component;
import org.springframework.web.socket.WebSocketHandler;
import org.springframework.web.socket.server.HandshakeInterceptor;
import per.surisuri.trafficgate.application.queue.QueueCoordinator;
import per.surisuri.trafficgate.common.tenant.TenantContext;
import per.surisuri.trafficgate.domain.queue.EQueueStatus;
import per.surisuri.trafficgate.domain.queue.GateRoute;
import per.surisuri.trafficgate.external.security.VisitorIdentity;
import per.surisuri.trafficgate.interfaces.security.GateRouteFilter;

import java.util.Map;

/**
 * 핸드셰이크 전에 방문자 쿠키와 현재 대기 상태를 확인한다.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-03
 */
@Component
public class WaitingHandshakeInterceptor implements HandshakeInterceptor
{
	/**
	 * 검증된 대기 연결 정보를 전달할 세션 속성 이름.
	 */
	static final String CONNECTION = WaitingHandshakeInterceptor.class.getName() + ".connection";
	/**
	 * 방문자 쿠키 식별 및 검증기.
	 */
	private final VisitorIdentity visitors;
	/**
	 * 대기열 등록·조회·승격 조정자.
	 */
	private final QueueCoordinator queue;

	/**
	 * 대기 연결 핸드셰이크 검증기를 만든다.
	 *
	 * @param visitors 방문자 식별 서비스
	 * @param queue    대기열 조정자
	 */
	public WaitingHandshakeInterceptor(VisitorIdentity visitors, QueueCoordinator queue)
	{
		this.visitors = visitors;
		this.queue = queue;
	}

	/**
	 * {@inheritDoc}
	 */
	@Override
	public boolean beforeHandshake(ServerHttpRequest request, ServerHttpResponse response, WebSocketHandler handler,
								   Map<String, Object> attributes)
	{
		if(!(request instanceof ServletServerHttpRequest servlet))
		{
			response.setStatusCode(HttpStatus.UNAUTHORIZED);
			return false;
		}
		HttpServletRequest http = servlet.getServletRequest();
		Object routeValue = http.getAttribute(GateRouteFilter.ROUTE_ATTRIBUTE);
		Object tokenValue = http.getAttribute(GateRouteFilter.ROUTE_TOKEN_ATTRIBUTE);
		String cookie = cookie(http);
		if(!(routeValue instanceof GateRoute route) || !(tokenValue instanceof String routeToken) || !visitors.valid(
				cookie))
		{
			response.setStatusCode(HttpStatus.UNAUTHORIZED);
			return false;
		}
		var previousTenant = TenantContext.currentTenantId();
		try
		{
			TenantContext.set(route.tenantId());
			String visitorId = visitors.identify(cookie, route.tenantId(), route.targetId());
			var status = queue.status(route.targetId(), visitorId);
			if(status.isEmpty() || !(status.get().status() == EQueueStatus.WAITING
					|| status.get().status() == EQueueStatus.RESERVED))
			{
				response.setStatusCode(HttpStatus.UNAUTHORIZED);
				return false;
			}
			attributes.put(CONNECTION, new WaitingConnection(route, routeToken, visitorId));
			return true;
		}
		catch(RuntimeException exception)
		{
			response.setStatusCode(HttpStatus.SERVICE_UNAVAILABLE);
			return false;
		}
		finally
		{
			TenantContext.clear();
			previousTenant.ifPresent(TenantContext::set);
		}
	}

	/**
	 * {@inheritDoc}
	 */
	@Override
	public void afterHandshake(ServerHttpRequest request, ServerHttpResponse response, WebSocketHandler handler,
							   Exception exception)
	{
	}

	/**
	 * 요청의 단일 방문자 쿠키를 조회한다.
	 *
	 * @param request 핸드셰이크 HTTP 요청
	 * @return 쿠키 값, 없거나 중복되면 null
	 */
	private static String cookie(HttpServletRequest request)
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
