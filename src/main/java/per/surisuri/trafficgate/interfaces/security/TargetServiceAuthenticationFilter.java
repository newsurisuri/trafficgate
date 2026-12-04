/*
 * @(#)TargetServiceAuthenticationFilter.java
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
package per.surisuri.trafficgate.interfaces.security;

import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.security.authentication.UsernamePasswordAuthenticationToken;
import org.springframework.security.core.authority.SimpleGrantedAuthority;
import org.springframework.security.core.context.SecurityContextHolder;
import org.springframework.web.filter.OncePerRequestFilter;
import per.surisuri.trafficgate.application.queue.TargetAuthenticationException;
import per.surisuri.trafficgate.application.queue.TargetAuthenticationService;
import per.surisuri.trafficgate.domain.queue.GateRoute;

import java.io.IOException;
import java.util.List;
import java.util.UUID;

/**
 * 대상 서버만 Bearer 서비스 키로 인증하며 브라우저 쿠키는 사용하지 않는다.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-03
 */
public class TargetServiceAuthenticationFilter extends OncePerRequestFilter
{
	/**
	 * 검증된 대상 자격을 전달하는 요청 속성의 이름이다.
	 */
	public static final String CREDENTIALS = TargetServiceAuthenticationFilter.class.getName() + ".credentials";
	/**
	 * 운영 이벤트와 실패 유형을 기록하는 로거.
	 */
	private static final Logger LOG = LoggerFactory.getLogger(TargetServiceAuthenticationFilter.class);
	/**
	 * 대상 서버 자격 인증 서비스.
	 */
	private final TargetAuthenticationService authentication;
	/**
	 * 공통 API 실패 응답 작성기.
	 */
	private final ApiFailureWriter failures;

	/**
	 * 대상 서버 인증 필터를 만든다.
	 *
	 * @param authentication 대상 서버 인증 서비스
	 * @param failures       공통 실패 응답 작성기
	 */
	public TargetServiceAuthenticationFilter(TargetAuthenticationService authentication, ApiFailureWriter failures)
	{
		this.authentication = authentication;
		this.failures = failures;
	}

	/**
	 * {@inheritDoc}
	 */
	@Override
	protected boolean shouldNotFilter(HttpServletRequest request)
	{
		return !TargetApiPaths.matches(request);
	}

	/**
	 * {@inheritDoc}
	 */
	@Override
	protected void doFilterInternal(HttpServletRequest request, HttpServletResponse response, FilterChain chain)
			throws ServletException, IOException
	{
		if(!"POST".equals(request.getMethod()))
		{
			failures.write(response, 405, "지원하지 않는 요청입니다.");
			return;
		}
		Object routeValue = request.getAttribute(GateRouteFilter.ROUTE_ATTRIBUTE);
		String service = singleHeader(request, "X-TrafficGate-Service");
		String keyId = singleHeader(request, "X-TrafficGate-Key-Id");
		String authorization = singleHeader(request, "Authorization");
		if(!(routeValue instanceof GateRoute route) || !identifier(service) || !identifier(keyId)
				|| authorization == null || !authorization.matches("Bearer [A-Za-z0-9._~-]{32,256}"))
		{
			LOG.warn("Target authentication rejected: eventId={}, reason=invalid_credentials", UUID.randomUUID());
			failures.write(response, 401, "인증이 필요합니다.");
			return;
		}
		String secret = authorization.substring(7);
		try
		{
			authentication.authenticate(route.targetId(), service, keyId, secret);
		}
		catch(TargetAuthenticationException exception)
		{
			LOG.warn("Target authentication rejected: eventId={}, reason=invalid_credentials", UUID.randomUUID());
			failures.write(response, 401, "인증이 필요합니다.");
			return;
		}
		catch(RuntimeException exception)
		{
			LOG.warn("Target authentication unavailable: eventId={}, failureType={}", UUID.randomUUID(),
					 exception.getClass().getSimpleName());
			failures.write(response, 503, "서비스를 사용할 수 없습니다.");
			return;
		}
		long length = request.getContentLengthLong();
		boolean exchange = request.getRequestURI().endsWith("/target/codes/exchange");
		if(request.getHeader("Transfer-Encoding") != null || length > 1024 || (exchange && length < 0))
		{
			failures.write(response, 413, "요청 크기가 허용 범위를 벗어났습니다.");
			return;
		}
		var context = SecurityContextHolder.createEmptyContext();
		context.setAuthentication(UsernamePasswordAuthenticationToken.authenticated(service, null,
																					List.of(new SimpleGrantedAuthority(
																							"TARGET_SERVICE"))));
		SecurityContextHolder.setContext(context);
		request.setAttribute(CREDENTIALS, new TargetCredentials(service, keyId, secret));
		try
		{
			chain.doFilter(request, response);
		}
		finally
		{
			request.removeAttribute(CREDENTIALS);
			SecurityContextHolder.clearContext();
		}
	}

	/**
	 * 식별자의 형식이 유효한지 검사한다.
	 *
	 * @param value 검사할 식별자
	 * @return 허용된 형식이면 true
	 */
	private static boolean identifier(String value)
	{
		return value != null && value.matches("[A-Za-z0-9._~-]{1,128}");
	}

	/**
	 * 중복되지 않은 단일 요청 헤더를 조회한다.
	 *
	 * @param request HTTP 요청
	 * @param name    헤더 이름
	 * @return 단일 헤더 값, 없거나 중복되면 null
	 */
	private static String singleHeader(HttpServletRequest request, String name)
	{
		var values = request.getHeaders(name);
		if(values == null || !values.hasMoreElements())
		{
			return null;
		}
		String value = values.nextElement();
		return values.hasMoreElements() ? null : value;
	}
}
