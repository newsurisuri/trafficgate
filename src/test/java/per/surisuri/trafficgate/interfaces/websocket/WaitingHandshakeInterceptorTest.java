/*
 * @(#)WaitingHandshakeInterceptorTest.java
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
import org.junit.jupiter.api.Test;
import org.springframework.http.server.ServletServerHttpRequest;
import org.springframework.http.server.ServletServerHttpResponse;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.mock.web.MockHttpServletResponse;
import org.springframework.web.socket.WebSocketHandler;
import per.surisuri.trafficgate.application.queue.QueueCoordinator;
import per.surisuri.trafficgate.application.queue.QueueStatus;
import per.surisuri.trafficgate.common.tenant.TenantContext;
import per.surisuri.trafficgate.domain.queue.EQueueStatus;
import per.surisuri.trafficgate.domain.queue.GateRoute;
import per.surisuri.trafficgate.external.security.VisitorIdentity;
import per.surisuri.trafficgate.interfaces.security.GateRouteFilter;

import java.util.HashMap;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * 대기 WebSocket 핸드셰이크의 테넌트 문맥 복원을 검증한다.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-10
 */
class WaitingHandshakeInterceptorTest
{
	/**
	 * 인증된 대기 조회의 성공과 실패 모두 호출 전 문맥을 복원한다.
	 */
	@Test
	void restoresCallerTenantAfterSuccessAndFailure()
	{
		GateRoute route = new GateRoute("socket-tenant", "target", UUID.randomUUID());
		var visitors = mock(VisitorIdentity.class);
		var queue = mock(QueueCoordinator.class);
		var request = new MockHttpServletRequest();
		request.setAttribute(GateRouteFilter.ROUTE_ATTRIBUTE, route);
		request.setAttribute(GateRouteFilter.ROUTE_TOKEN_ATTRIBUTE, "route-token");
		request.setCookies(new Cookie(VisitorIdentity.COOKIE, "visitor-cookie"));
		when(visitors.valid("visitor-cookie")).thenReturn(true);
		when(visitors.identify("visitor-cookie", "socket-tenant", "target")).thenReturn("visitor-id");
		when(queue.status("target", "visitor-id")).thenAnswer(call ->
															  {
																  assertThat(TenantContext.requireTenantId()).isEqualTo(
																		  "socket-tenant");
																  return Optional.of(new QueueStatus(UUID.randomUUID(),
																									 EQueueStatus.WAITING,
																									 1L, 0L, null));
															  }).thenThrow(new IllegalStateException("synthetic"));
		var interceptor = new WaitingHandshakeInterceptor(visitors, queue);
		var input = new ServletServerHttpRequest(request);
		var handler = mock(WebSocketHandler.class);
		TenantContext.set("caller-tenant");
		try
		{
			var first = new MockHttpServletResponse();
			assertThat(interceptor.beforeHandshake(input, new ServletServerHttpResponse(first), handler,
												   new HashMap<>())).isTrue();
			assertThat(TenantContext.requireTenantId()).isEqualTo("caller-tenant");
			var second = new MockHttpServletResponse();
			assertThat(interceptor.beforeHandshake(input, new ServletServerHttpResponse(second), handler,
												   new HashMap<>())).isFalse();
			assertThat(second.getStatus()).isEqualTo(503);
			assertThat(TenantContext.requireTenantId()).isEqualTo("caller-tenant");
		}
		finally
		{
			TenantContext.clear();
		}
	}
}
