/*
 * @(#)GateRouteFilter.java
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
import org.springframework.web.filter.OncePerRequestFilter;
import per.surisuri.trafficgate.application.queue.GateRouteService;
import per.surisuri.trafficgate.common.tenant.TenantContext;
import per.surisuri.trafficgate.domain.queue.GateRoute;
import per.surisuri.trafficgate.external.redis.PublicRateLimiter;
import per.surisuri.trafficgate.external.redis.TargetRateLimiter;
import per.surisuri.trafficgate.external.security.GateRouteSigner;

import java.io.IOException;
import java.util.UUID;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * 서명 경로를 검증하고 요청 동안에만 tenant 컨텍스트를 설정한다.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-03
 */
public class GateRouteFilter
		extends OncePerRequestFilter
{
	/**
	 * 운영 이벤트와 실패 유형을 기록하는 로거.
	 */
	private static final Logger LOG = LoggerFactory.getLogger(GateRouteFilter.class);
	/**
	 * 검증된 경로를 전달하는 요청 속성의 이름이다.
	 */
	public static final String ROUTE_ATTRIBUTE = GateRouteFilter.class.getName() + ".route";
	/**
	 * 검증에 사용한 경로 토큰을 전달하는 요청 속성의 이름이다.
	 */
	public static final String ROUTE_TOKEN_ATTRIBUTE = GateRouteFilter.class.getName() + ".token";
	/**
	 * 검증할 공개 Gate API 경로 형식.
	 */
	private static final Pattern PATH = Pattern.compile("^/api/v1/gates/([A-Za-z0-9._-]{1,1024})/(visitor|entries|entries/me|ws|presence|admissions/[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}/claim|target/(?:codes/exchange|admissions/[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}/(?:verify|release|presence-credential)))$");
	/**
	 * 공개 경로 토큰 서명 및 검증기.
	 */
	private final GateRouteSigner signer;
	/**
	 * 공개 경로 조회 및 검증 서비스.
	 */
	private final GateRouteService routes;
	/**
	 * 공개 요청 제한기.
	 */
	private final PublicRateLimiter limiter;
	/**
	 * 대상 서버 요청 제한기.
	 */
	private final TargetRateLimiter targetLimiter;
	/**
	 * 공통 API 실패 응답 작성기.
	 */
	private final ApiFailureWriter failures;
	/**
	 * 공개 요청에 허용된 origin.
	 */
	private final String origin;
	/**
	 * 로컬 HTTP 시험에서 루프백 origin 별칭을 허용할지 여부.
	 */
	private final boolean allowLocalHttp;
	/**
	 * 대상 서버 요청에 HTTPS를 요구할지 여부.
	 */
	private final boolean targetRequireHttps;
	/**
	 * 대기 진입 자격 검증기.
	 */
	private final WaitingIngressGuard ingress;
	/**
	 * 대기 진입 자격 관찰 집계기.
	 */
	private final WaitingIngressObservation ingressObservation;

	/**
	 * 공개 경로와 요청 제한 검증 필터를 만든다.
	 *
	 * @param signer             경로 토큰 검증기
	 * @param routes             활성 경로 조회 서비스
	 * @param limiter            공개 요청 제한기
	 * @param targetLimiter      대상 서버 요청 제한기
	 * @param failures           실패 응답 작성기
	 * @param origin             허용할 공개 origin
	 * @param allowLocalHttp     로컬 HTTP 대상 허용 여부
	 * @param targetRequireHttps 대상 요청에 HTTPS 필수 여부
	 * @param ingress            대기 진입 검증기
	 * @param ingressObservation 대기 진입 관찰기
	 */
	public GateRouteFilter(GateRouteSigner signer, GateRouteService routes, PublicRateLimiter limiter, TargetRateLimiter targetLimiter, ApiFailureWriter failures, String origin, boolean allowLocalHttp, boolean targetRequireHttps, WaitingIngressGuard ingress, WaitingIngressObservation ingressObservation)
	{
		this.signer = signer;
		this.routes = routes;
		this.limiter = limiter;
		this.targetLimiter = targetLimiter;
		this.failures = failures;
		this.origin = origin;
		this.allowLocalHttp = allowLocalHttp;
		this.targetRequireHttps = targetRequireHttps;
		this.ingress = ingress;
		this.ingressObservation = ingressObservation;
	}

	/**
	 * {@inheritDoc}
	 */
	@Override
	protected boolean shouldNotFilter(HttpServletRequest request)
	{
		return !request.getRequestURI().startsWith(request.getContextPath() + "/api/v1/gates/");
	}

	/**
	 * {@inheritDoc}
	 */
	@Override
	protected void doFilterInternal(HttpServletRequest request, HttpServletResponse response, FilterChain chain)
			throws ServletException, IOException
	{
		TenantContext.clear();
		try
		{
			String path = request.getRequestURI().substring(request.getContextPath().length());
			Matcher matcher = PATH.matcher(path);
			if(!matcher.matches())
			{
				failures.write(response, 404, "경로를 찾을 수 없습니다.");
				return;
			}
			if(!request.getMethod().equals("GET") && !request.getMethod().equals("POST"))
			{
				failures.write(response, 405, "지원하지 않는 요청입니다.");
				return;
			}
			boolean targetRequest = TargetApiPaths.matches(request);
			var ingressMatch =
					targetRequest || matcher.group(2).equals("presence") ? WaitingIngressGuard.EMatch.DISABLED
					                                                     : ingress.classify(request);
			if(ingressMatch == WaitingIngressGuard.EMatch.REJECTED)
			{
				failures.write(response, 403, "요청을 허용할 수 없습니다.");
				return;
			}
			if(targetRequest && targetRequireHttps && !request.isSecure())
			{
				failures.write(response, 403, "보안 연결이 필요합니다.");
				return;
			}
			if(!targetRequest && (request.getMethod().equals("POST") || matcher.group(2).equals("ws"))
					&& !PublicOriginPolicy.allows(origin, request.getHeader("Origin"), allowLocalHttp))
			{
				failures.write(response, 403, "요청을 허용할 수 없습니다.");
				return;
			}
			GateRoute route;
			try
			{
				route = signer.verify(matcher.group(1));
			}
			catch(IllegalArgumentException exception)
			{
				failures.write(response, 404, "경로를 찾을 수 없습니다.");
				return;
			}
			catch(IllegalStateException exception)
			{
				failures.write(response, 503, "서비스를 사용할 수 없습니다.");
				return;
			}
			TenantContext.set(route.tenantId());
			try
			{
				if(targetRequest)
				{
					if(!targetLimiter.allow(route.tenantId(), request.getRemoteAddr()))
					{
						failures.write(response, 429, "요청이 너무 많습니다.");
						return;
					}
				}
				else
				{
					var decision = limiter.check(route.tenantId(), request.getRemoteAddr());
					if(!decision.allowed())
					{
						response.setHeader("Retry-After", Long.toString(decision.retryAfterSeconds()));
						failures.write(response, 429, "요청이 너무 많습니다.");
						return;
					}
				}
				if(!routes.active(route))
				{
					failures.write(response, 404, "경로를 찾을 수 없습니다.");
					return;
				}
				if(matcher.group(2).equals("presence"))
				{
					var origins = request.getHeaders("Origin");
					String supplied = origins != null && origins.hasMoreElements() ? origins.nextElement() : null;
					if(!"GET".equals(request.getMethod()) || supplied == null || origins.hasMoreElements()
							|| !supplied.equals(routes.targetOrigin(route)))
					{
						failures.write(response, 403, "요청을 허용할 수 없습니다.");
						return;
					}
				}
			}
			catch(RuntimeException exception)
			{
				LOG.warn("Public gate dependency failed: eventId={}, failureType={}", UUID.randomUUID(), exception.getClass().getSimpleName());
				failures.write(response, 503, "서비스를 사용할 수 없습니다.");
				return;
			}
			request.setAttribute(ROUTE_ATTRIBUTE, route);
			request.setAttribute(ROUTE_TOKEN_ATTRIBUTE, matcher.group(1));
			ingressObservation.record(route.tenantId(), ingressMatch);
			response.setHeader("Cache-Control", "no-store");
			chain.doFilter(request, response);
		}
		finally
		{
			TenantContext.clear();
		}
	}
}
