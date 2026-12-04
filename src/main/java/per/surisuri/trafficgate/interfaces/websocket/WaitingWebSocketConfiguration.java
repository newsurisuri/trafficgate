/*
 * @(#)WaitingWebSocketConfiguration.java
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

import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnWebApplication;
import org.springframework.context.annotation.Configuration;
import org.springframework.web.socket.config.annotation.EnableWebSocket;
import org.springframework.web.socket.config.annotation.WebSocketConfigurer;
import org.springframework.web.socket.config.annotation.WebSocketHandlerRegistry;
import per.surisuri.trafficgate.interfaces.security.PublicOriginPolicy;

/**
 * 대기 방문자만 사용하는 WebSocket 경로.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-03
 */
@Configuration
@EnableWebSocket
@ConditionalOnWebApplication(type = ConditionalOnWebApplication.Type.SERVLET)
public class WaitingWebSocketConfiguration implements WebSocketConfigurer
{
	/**
	 * 대기 WebSocket 연결 처리기.
	 */
	private final WaitingWebSocketHandler handler;
	/**
	 * 대기 WebSocket 핸드셰이크 검증기.
	 */
	private final WaitingHandshakeInterceptor handshake;
	/**
	 * 대기 WebSocket 연결에 허용할 공개 origin.
	 */
	private final String origin;
	/**
	 * 로컬 HTTP 시험에서 루프백 호스트 별칭 허용 여부.
	 */
	private final boolean allowLocalHttp;

	/**
	 * 대기 WebSocket 구성을 만든다.
	 *
	 * @param handler        대기 연결 처리기
	 * @param handshake      대기 연결 핸드셰이크 검증기
	 * @param origin         허용할 공개 origin
	 * @param allowLocalHttp 로컬 HTTP 대상 허용 여부
	 */
	public WaitingWebSocketConfiguration(WaitingWebSocketHandler handler, WaitingHandshakeInterceptor handshake,
										 @Value("${trafficgate.public.origin:}") String origin,
										 @Value("${trafficgate.public.allow-local-destination:false}") boolean allowLocalHttp)
	{
		this.handler = handler;
		this.handshake = handshake;
		this.origin = origin;
		this.allowLocalHttp = allowLocalHttp;
	}

	/**
	 * {@inheritDoc}
	 */
	@Override
	public void registerWebSocketHandlers(WebSocketHandlerRegistry registry)
	{
		registry.addHandler(handler, "/api/v1/gates/*/ws").addInterceptors(handshake).setAllowedOrigins(
				PublicOriginPolicy.allowedOrigins(origin, allowLocalHttp));
	}
}
