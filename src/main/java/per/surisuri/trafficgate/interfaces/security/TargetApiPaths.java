/*
 * @(#)TargetApiPaths.java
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

import jakarta.servlet.http.HttpServletRequest;

import java.util.regex.Pattern;

/**
 * CSRF 예외와 서버 인증 필터에 공통으로 쓰는 정확한 경로 목록.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-03
 */
public final class TargetApiPaths
{
	/**
	 * 대상 서버 API 요청 경로의 허용 형식.
	 */
	private static final Pattern PATH = Pattern.compile(
			"^/api/v1/gates/[A-Za-z0-9._-]{1,1024}/target/(codes/exchange|admissions/[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}/(verify|release|presence-credential))$");

	/**
	 * 유틸리티 클래스의 인스턴스 생성을 막는다.
	 */
	private TargetApiPaths()
	{
	}

	/**
	 * 요청이 대상 서버 API 경로에 해당하는지 확인한다.
	 *
	 * @param request 검사할 HTTP 요청
	 * @return 대상 서버 API 경로이면 true
	 */
	public static boolean matches(HttpServletRequest request)
	{
		String uri = request.getRequestURI();
		String context = request.getContextPath();
		return uri.startsWith(context) && PATH.matcher(uri.substring(context.length())).matches();
	}
}
