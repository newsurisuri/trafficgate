/*
 * @(#)AdminRouteInspectionService.java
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

import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import per.surisuri.trafficgate.common.tenant.TenantContext;
import per.surisuri.trafficgate.domain.queue.GateRoute;
import per.surisuri.trafficgate.domain.queue.GateRoutePort;
import per.surisuri.trafficgate.domain.queue.GateRouteVerifier;

import java.util.UUID;

/**
 * 로컬 관리자가 입력한 경로가 현재 테넌트의 대상과 일치하는지 확인한다.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-07
 */
@Service
public class AdminRouteInspectionService
{
	/**
	 * 공개 경로 토큰 검증 계약.
	 */
	private final GateRouteVerifier verifier;
	/**
	 * 공개 경로 저장소 계약.
	 */
	private final GateRoutePort routes;

	/**
	 * 관리자 경로 검증 서비스를 구성한다.
	 *
	 * @param verifier 공개 경로 서명 검증기
	 * @param routes   활성 경로 조회 저장소
	 */
	public AdminRouteInspectionService(GateRouteVerifier verifier, GateRoutePort routes)
	{
		this.verifier = verifier;
		this.routes = routes;
	}

	/**
	 * 공개 경로 확인 결과다.
	 *
	 * @param matches 요청한 활성 경로와 일치하면 {@code true}
	 * @author changyeob lee(surisuri)
	 * @version 1.0 2026-11-07
	 */
	public record Inspection(boolean matches)
	{
	}

	/**
	 * 유효한 서명과 현재 테넌트·대상·활성 경로가 모두 일치하는지 확인한다.
	 *
	 * @param targetId 확인할 대상 식별자
	 * @param routeId  확인할 경로 식별자
	 * @param token    서명된 공개 경로 토큰
	 * @return 경로가 일치한다는 확인 결과
	 * @throws AdminRequestException 입력이 잘못됐거나 일치하는 활성 경로가 없는 경우
	 */
	@Transactional(readOnly = true, timeout = 5)
	public Inspection inspect(String targetId, UUID routeId, String token)
	{
        if(targetId == null || !targetId.matches("[A-Za-z0-9._~-]{1,128}") || routeId == null || token == null || !token.matches("[A-Za-z0-9._-]{1,1024}"))
        {
            throw new AdminRequestException(AdminRequestException.EReason.INVALID);
        }
		GateRoute route;
		try
		{
			route = verifier.verify(token);
		}
		catch(IllegalArgumentException exception)
		{
			throw new AdminRequestException(AdminRequestException.EReason.NOT_FOUND);
		}
        if(!TenantContext.requireTenantId().equals(route.tenantId()) || !targetId.equals(route.targetId()) || !routeId.equals(route.routeId()) || !routes.isActive(route))
        {
            throw new AdminRequestException(AdminRequestException.EReason.NOT_FOUND);
        }
		return new Inspection(true);
	}
}
