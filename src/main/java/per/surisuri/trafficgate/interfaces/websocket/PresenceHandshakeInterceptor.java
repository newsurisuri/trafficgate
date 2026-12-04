/*
 * @(#)PresenceHandshakeInterceptor.java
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

import org.springframework.http.HttpStatus;
import org.springframework.http.server.ServerHttpRequest;
import org.springframework.http.server.ServerHttpResponse;
import org.springframework.http.server.ServletServerHttpRequest;
import org.springframework.stereotype.Component;
import org.springframework.web.socket.WebSocketHandler;
import org.springframework.web.socket.server.HandshakeInterceptor;
import per.surisuri.trafficgate.domain.queue.GateRoute;
import per.surisuri.trafficgate.interfaces.security.GateRouteFilter;

import java.util.Map;

/**
 * 필터에서 확인한 대상 경로와 origin을 연결에 전달한다.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-04
 */
@Component
public class PresenceHandshakeInterceptor implements HandshakeInterceptor
{
	/**
	 * 검증된 입장 연결 정보를 전달할 세션 속성 이름.
	 */
	static final String CONNECTION = PresenceHandshakeInterceptor.class.getName() + ".connection";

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
		var http = servlet.getServletRequest();
		if(!(http.getAttribute(GateRouteFilter.ROUTE_ATTRIBUTE) instanceof GateRoute route) || !(http.getAttribute(
				GateRouteFilter.ROUTE_TOKEN_ATTRIBUTE) instanceof String routeToken) || http.getHeader("Origin")
				== null)
		{
			response.setStatusCode(HttpStatus.UNAUTHORIZED);
			return false;
		}
		attributes.put(CONNECTION, new PresenceConnection(route, routeToken, http.getHeader("Origin")));
		return true;
	}

	/**
	 * {@inheritDoc}
	 */
	@Override
	public void afterHandshake(ServerHttpRequest request, ServerHttpResponse response, WebSocketHandler handler,
							   Exception exception)
	{
	}
}
