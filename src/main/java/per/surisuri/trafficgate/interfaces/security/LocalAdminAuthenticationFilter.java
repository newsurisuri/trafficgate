/*
 * @(#)LocalAdminAuthenticationFilter.java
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
import org.springframework.security.authentication.UsernamePasswordAuthenticationToken;
import org.springframework.security.core.authority.SimpleGrantedAuthority;
import org.springframework.security.core.context.SecurityContextHolder;
import org.springframework.web.filter.OncePerRequestFilter;
import per.surisuri.trafficgate.common.tenant.TenantContext;
import per.surisuri.trafficgate.external.redis.AdminRateLimiter;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.HexFormat;
import java.util.List;
import java.util.Set;

/**
 * 명시적으로 켠 로컬 실험 환경에서만 단일 테넌트 관리자 키를 허용한다.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-03
 */
public class LocalAdminAuthenticationFilter extends OncePerRequestFilter
{
	/**
	 * 로컬 관리자 접속에 허용된 호스트 집합.
	 */
	private static final Set<String> LOCAL = Set.of("localhost", "127.0.0.1", "::1", "[::1]", "0:0:0:0:0:0:0:1");
	/**
	 * 로컬 관리자 API 사용 여부.
	 */
	private final boolean enabled;
	/**
	 * 로컬 관리자에게 허용된 테넌트.
	 */
	private final String tenant;
	/**
	 * 관리자 토큰 검증용 해시.
	 */
	private final String tokenHash;
	/**
	 * 관리자 요청에 허용된 origin.
	 */
	private final String origin;
	/**
	 * 관리자 요청 제한기.
	 */
	private final AdminRateLimiter limiter;
	/**
	 * 공통 API 실패 응답 작성기.
	 */
	private final ApiFailureWriter failures;

	/**
	 * 로컬 관리자 인증 필터를 구성한다.
	 *
	 * @param enabled   로컬 관리자 기능 사용 여부
	 * @param tenant    관리자 요청에 적용할 테넌트
	 * @param tokenHash 관리자 토큰의 SHA-256 소문자 16진수 해시
	 * @param origin    쓰기 요청에 허용할 로컬 출처
	 * @param limiter   관리자 요청 제한기
	 * @param failures  오류 응답 작성기
	 * @throws IllegalArgumentException 사용 설정이 유효하지 않은 경우
	 */
	public LocalAdminAuthenticationFilter(boolean enabled, String tenant, String tokenHash, String origin,
										  AdminRateLimiter limiter, ApiFailureWriter failures)
	{
		if(enabled && (!tenant.matches("[A-Za-z0-9._~-]{1,128}") || !tokenHash.matches("[0-9a-f]{64}") || !localOrigin(
				origin)))
		{
			throw new IllegalArgumentException("invalid local admin configuration");
		}
		this.enabled = enabled;
		this.tenant = tenant;
		this.tokenHash = tokenHash;
		this.origin = origin;
		this.limiter = limiter;
		this.failures = failures;
	}

	/**
	 * {@inheritDoc}
	 */
	@Override
	protected boolean shouldNotFilter(HttpServletRequest request)
	{
		return !request.getRequestURI().startsWith(request.getContextPath() + "/api/v1/admin/");
	}

	/**
	 * {@inheritDoc}
	 */
	@Override
	protected void doFilterInternal(HttpServletRequest request, HttpServletResponse response, FilterChain chain)
			throws ServletException, IOException
	{
		TenantContext.clear();
		response.setHeader("Cache-Control", "no-store");
		if(!enabled)
		{
			failures.write(response, 404, "경로를 찾을 수 없습니다.");
			return;
		}
		if(!LOCAL.contains(request.getRemoteAddr()) || !LOCAL.contains(request.getServerName()) || request.getHeader(
				"Forwarded") != null || request.getHeader("X-Forwarded-For") != null || request.getHeader(
				"X-Forwarded-Host") != null || request.getHeader("X-Forwarded-Proto") != null)
		{
			failures.write(response, 403, "요청을 허용할 수 없습니다.");
			return;
		}
		if(!"GET".equals(request.getMethod()) && !"POST".equals(request.getMethod()) && !"PUT".equals(
				request.getMethod()))
		{
			failures.write(response, 405, "지원하지 않는 요청입니다.");
			return;
		}
		if(!"GET".equals(request.getMethod()) && !origin.equals(request.getHeader("Origin")))
		{
			failures.write(response, 403, "요청을 허용할 수 없습니다.");
			return;
		}
		try
		{
			if(!limiter.allow(tenant, request.getRemoteAddr()))
			{
				failures.write(response, 429, "요청이 너무 많습니다.");
				return;
			}
		}
		catch(RuntimeException exception)
		{
			failures.write(response, 503, "서비스를 사용할 수 없습니다.");
			return;
		}
		var headers = request.getHeaders("Authorization");
		String header = headers.hasMoreElements() ? headers.nextElement() : null;
		if(headers.hasMoreElements() || header == null || !header.matches("Bearer [A-Za-z0-9_-]{43}") || !matches(
				header.substring(7)))
		{
			failures.write(response, 401, "인증이 필요합니다.");
			return;
		}
		long length = request.getContentLengthLong();
		if(request.getHeader("Transfer-Encoding") != null || length > 4096 || (!"GET".equals(request.getMethod())
				&& length < 0))
		{
			failures.write(response, 413, "요청 크기가 허용 범위를 벗어났습니다.");
			return;
		}
		var context = SecurityContextHolder.createEmptyContext();
		context.setAuthentication(UsernamePasswordAuthenticationToken.authenticated("local-admin", null,
																					List.of(new SimpleGrantedAuthority(
																							"LOCAL_ADMIN"))));
		SecurityContextHolder.setContext(context);
		TenantContext.set(tenant);
		try
		{
			chain.doFilter(request, response);
		}
		finally
		{
			TenantContext.clear();
			SecurityContextHolder.clearContext();
		}
	}

	/**
	 * 제공된 관리자 토큰의 해시를 설정된 해시와 비교한다.
	 *
	 * @param token 검증할 관리자 토큰
	 * @return 해시가 일치하면 {@code true}
	 */
	private boolean matches(String token)
	{
		try
		{
			byte[] expected = HexFormat.of().parseHex(tokenHash);
			return MessageDigest.isEqual(expected, MessageDigest.getInstance("SHA-256")
					.digest(token.getBytes(StandardCharsets.US_ASCII)));
		}
		catch(java.security.NoSuchAlgorithmException exception)
		{
			throw new IllegalStateException(exception);
		}
	}

	/**
	 * 출처가 경로와 자격 정보가 없는 로컬 HTTP 주소인지 확인한다.
	 *
	 * @param value 검사할 출처
	 * @return 허용되는 로컬 출처이면 {@code true}
	 */
	private static boolean localOrigin(String value)
	{
		try
		{
			var url = java.net.URI.create(value);
			return "http".equals(url.getScheme()) && LOCAL.contains(url.getHost()) && url.getUserInfo() == null
					&& url.getQuery() == null && url.getFragment() == null && (url.getPath() == null || url.getPath()
					.isEmpty());
		}
		catch(IllegalArgumentException exception)
		{
			return false;
		}
	}
}
