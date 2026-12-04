/*
 * @(#)PublicRouteAliasService.java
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
 * ARISING IN ANY WAY OUT OF THE USE OF THIS SOFTWARE, EVEN IF ADVISED OF THE
 * POSSIBILITY OF SUCH DAMAGE.
 */
package per.surisuri.trafficgate.application.queue;

import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import per.surisuri.trafficgate.external.redis.PublicRateLimiter;
import per.surisuri.trafficgate.external.repository.GateRouteMapper;
import per.surisuri.trafficgate.external.security.GateRouteSigner;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;

/**
 * 대상 식별자 기반 공개 주소를 현재 서명 경로로 해석한다.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-24
 */
@Service
public class PublicRouteAliasService
{
	/**
	 * 활성 공개 경로 조회기.
	 */
	private final GateRouteMapper routes;
	/**
	 * 내부 경로 토큰 발급기.
	 */
	private final GateRouteSigner signer;
	/**
	 * 공개 요청 제한기.
	 */
	private final PublicRateLimiter limiter;

	/**
	 * 공개 주소 해석 의존성을 연결한다.
	 *
	 * @param routes  경로 SQL 매퍼
	 * @param signer  경로 서명기
	 * @param limiter 공개 요청 제한기
	 */
	public PublicRouteAliasService(GateRouteMapper routes, GateRouteSigner signer, PublicRateLimiter limiter)
	{
		this.routes = routes;
		this.signer = signer;
		this.limiter = limiter;
	}

	/**
	 * 유일하게 일치하는 유효한 경로를 서명 토큰으로 반환한다.
	 *
	 * @param targetId      공개 주소 이름
	 * @param remoteAddress 직접 접속한 방문자 주소
	 * @return 내부 대기열 API에서 사용할 서명 토큰
	 */
	@Transactional(readOnly = true, timeout = 5)
	public String resolve(String targetId, String remoteAddress)
	{
		if(targetId == null || !targetId.matches("[A-Za-z0-9._~-]{1,128}") || reserved(targetId))
		{
			throw new IllegalArgumentException("route unavailable");
		}
		List<Map<String, Object>> matches = routes.publicAliases(targetId);
		if(matches.size() != 1)
		{
			throw new IllegalArgumentException("route unavailable");
		}
		Map<String, Object> route = matches.get(0);
		String tenantId = String.valueOf(route.get("tenantId"));
		String resolvedTargetId = String.valueOf(route.get("targetId"));
		UUID routeId = UUID.fromString(String.valueOf(route.get("routeId")));
		Object expiry = route.get("expiresAtMillis");
		if(!(expiry instanceof Number number))
		{
			throw new IllegalStateException("route unavailable");
		}
		PublicRateLimiter.Decision decision = limiter.check(tenantId, remoteAddress);
		if(!decision.allowed())
		{
			throw new RouteAliasRateLimitException(decision.retryAfterSeconds());
		}
		return signer.issue(tenantId, resolvedTargetId, routeId, Instant.ofEpochMilli(number.longValue()));
	}

	/**
	 * 시스템 경로를 공개 대상 별칭으로 사용하는 것을 막는다.
	 *
	 * @param value 검사할 주소 이름
	 * @return 예약된 주소이면 true
	 */
	private static boolean reserved(String value)
	{
		return List.of("api", "admin", "waiting", "actuator", "error", "favicon.ico", "robots.txt")
				.contains(value.toLowerCase(java.util.Locale.ROOT));
	}
}
