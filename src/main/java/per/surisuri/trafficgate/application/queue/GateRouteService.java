/*
 * @(#)GateRouteService.java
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
package per.surisuri.trafficgate.application.queue;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import per.surisuri.trafficgate.domain.queue.GateRoute;
import per.surisuri.trafficgate.domain.queue.GateRoutePort;

/**
 * 서명 검증 후 대상이 활성 경로에 속하는지 확인한다.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-03
 */
@Service
public class GateRouteService
{
	/**
	 * 공개 경로 저장소 계약.
	 */
	private final GateRoutePort routes;
	/**
	 * 로컬 대상 주소에 HTTP를 허용할지 여부.
	 */
	private final boolean allowLocalHttp;

	/**
	 * 등록 경로 저장소와 로컬 HTTP 주소 허용 정책을 지정한다.
	 *
	 * @param routes         대상 경로 저장소
	 * @param allowLocalHttp 로컬 시험용 루프백 HTTP 주소 허용 여부
	 */
	public GateRouteService(GateRoutePort routes,
							@Value("${trafficgate.public.allow-local-destination:false}") boolean allowLocalHttp)
	{
		this.routes = routes;
		this.allowLocalHttp = allowLocalHttp;
	}

	/**
	 * 등록된 경로가 활성 상태인지 확인한다.
	 *
	 * @param route 서명이 검증된 경로
	 * @return 활성 경로이면 {@code true}
	 */
	@Transactional(readOnly = true, timeout = 5)
	public boolean active(GateRoute route)
	{
		return routes.isActive(route);
	}

	/**
	 * 등록된 대상 주소를 정책에 따라 검증해 반환한다.
	 *
	 * @param route 서명이 검증된 경로
	 * @return 대상 주소; 등록된 주소가 없으면 {@code null}
	 */
	@Transactional(readOnly = true, timeout = 5)
	public String landingUrl(GateRoute route)
	{
		String value = routes.landingUrl(route);
		return value == null ? null : GateDestination.validate(value, allowLocalHttp);
	}

	/**
	 * 등록된 대상 주소를 검증하고 브라우저 origin을 반환한다.
	 *
	 * @param route 서명이 검증된 경로
	 * @return 대상 origin; 등록된 주소가 없으면 {@code null}
	 */
	@Transactional(readOnly = true, timeout = 5)
	public String targetOrigin(GateRoute route)
	{
		String value = routes.landingUrl(route);
		return value == null ? null : PresenceCredentialService.origin(GateDestination.validate(value, allowLocalHttp));
	}
}
