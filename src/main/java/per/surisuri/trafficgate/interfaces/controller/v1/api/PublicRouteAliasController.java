/*
 * @(#)PublicRouteAliasController.java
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
package per.surisuri.trafficgate.interfaces.controller.v1.api;

import jakarta.servlet.http.HttpServletRequest;
import org.springframework.http.CacheControl;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.stereotype.Controller;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.ResponseBody;
import org.springframework.web.server.ResponseStatusException;
import per.surisuri.trafficgate.application.queue.PublicRouteAliasService;
import per.surisuri.trafficgate.application.queue.RouteAliasRateLimitException;
import per.surisuri.trafficgate.common.api.ApiResult;

/**
 * 대상 ID 기반의 짧은 공개 주소를 대기 화면과 내부 서명 경로에 연결한다.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-24
 */
@Controller
public class PublicRouteAliasController
{
	/**
	 * 공개 별칭을 서명 경로로 해석하는 서비스.
	 */
	private final PublicRouteAliasService aliases;

	/**
	 * 공개 별칭 서비스를 연결한다.
	 *
	 * @param aliases 공개 별칭 해석 서비스
	 */
	public PublicRouteAliasController(PublicRouteAliasService aliases)
	{
		this.aliases = aliases;
	}

	/**
	 * 대상별 주소를 대기 화면에 그대로 유지한 채 전달한다.
	 *
	 * @return 대기 화면 내부 전달 경로
	 */
	@GetMapping("/{targetId:[A-Za-z0-9._~-]{1,128}}")
	public String waitingPage()
	{
		return "forward:/waiting/index.html";
	}

	/**
	 * 공개 별칭을 내부 서명 경로로 변환한다.
	 *
	 * @param targetId 주소와 대상 식별자
	 * @param request  방문자 요청
	 * @return 대기열 API용 내부 경로 토큰
	 */
	@GetMapping("/api/v1/public-routes/{targetId:[A-Za-z0-9._~-]{1,128}}")
	@ResponseBody
	public ResponseEntity<ApiResult<String>> resolve(@PathVariable String targetId, HttpServletRequest request)
	{
		try
		{
			String token = aliases.resolve(targetId, request.getRemoteAddr());
			return ResponseEntity.ok().cacheControl(CacheControl.noStore()).body(ApiResult.success(token));
		}
		catch(RouteAliasRateLimitException exception)
		{
			return ResponseEntity.status(HttpStatus.TOO_MANY_REQUESTS)
					.header("Retry-After", Long.toString(exception.retryAfterSeconds()))
					.cacheControl(CacheControl.noStore()).body(ApiResult.failure("요청이 너무 많습니다."));
		}
		catch(IllegalArgumentException exception)
		{
			throw new ResponseStatusException(HttpStatus.NOT_FOUND);
		}
	}
}
