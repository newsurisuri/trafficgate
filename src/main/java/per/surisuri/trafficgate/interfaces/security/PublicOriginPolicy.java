/*
 * @(#)PublicOriginPolicy.java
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
package per.surisuri.trafficgate.interfaces.security;

import java.net.URI;
import java.util.LinkedHashSet;

/**
 * 공개 Gate 요청의 origin을 설정된 origin 또는 제한된 로컬 별칭으로 검증한다.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-24
 */
public final class PublicOriginPolicy
{
	/**
	 * 잘못되거나 지정되지 않은 공개 origin에서는 요청을 허용하지 않는다.
	 */
	private static final String INVALID_ORIGIN = "https://invalid.invalid";

	/**
	 * 유틸리티 클래스의 인스턴스화를 막는다.
	 */
	private PublicOriginPolicy()
	{
	}

	/**
	 * 로컬 HTTP 시험 설정에서 허용할 정확한 origin 목록을 만든다.
	 *
	 * @param configuredOrigin 애플리케이션에 설정된 공개 origin
	 * @param allowLocalHttp   로컬 HTTP 대상 허용 여부
	 * @return 허용할 origin 목록
	 */
	public static String[] allowedOrigins(String configuredOrigin, boolean allowLocalHttp)
	{
		if(configuredOrigin == null || configuredOrigin.isBlank())
		{
			return new String[]{INVALID_ORIGIN};
		}
		LinkedHashSet<String> origins = new LinkedHashSet<>();
		origins.add(configuredOrigin);
		if(!allowLocalHttp)
		{
			return origins.toArray(String[]::new);
		}
		try
		{
			URI uri = URI.create(configuredOrigin);
			String host = uri.getHost();
			if(!"http".equalsIgnoreCase(uri.getScheme()) || uri.getRawUserInfo() != null || (uri.getRawPath() != null
					&& !uri.getRawPath().isEmpty()) || uri.getRawQuery() != null || uri.getRawFragment() != null
					|| host == null || !isLoopbackName(host))
			{
				return origins.toArray(String[]::new);
			}
			String port = uri.getPort() < 0 ? "" : ":" + uri.getPort();
			origins.add("http://localhost" + port);
			origins.add("http://127.0.0.1" + port);
		}
		catch(IllegalArgumentException ignored)
		{
			return origins.toArray(String[]::new);
		}
		return origins.toArray(String[]::new);
	}

	/**
	 * 요청 origin이 제한된 허용 목록에 포함되는지 검사한다.
	 *
	 * @param configuredOrigin 애플리케이션에 설정된 공개 origin
	 * @param requestOrigin    요청의 Origin 헤더
	 * @param allowLocalHttp   로컬 HTTP 대상 허용 여부
	 * @return 요청 origin이 허용되면 true
	 */
	public static boolean allows(String configuredOrigin, String requestOrigin, boolean allowLocalHttp)
	{
		if(requestOrigin == null)
		{
			return false;
		}
		for(String allowed : allowedOrigins(configuredOrigin, allowLocalHttp))
		{
			if(allowed.equals(requestOrigin))
			{
				return true;
			}
		}
		return false;
	}

	/**
	 * localhost 또는 IPv4 루프백만 로컬 HTTP 별칭으로 인정한다.
	 *
	 * @param host URI의 호스트 이름
	 * @return 지원하는 루프백 호스트이면 true
	 */
	private static boolean isLoopbackName(String host)
	{
		return "localhost".equalsIgnoreCase(host) || "127.0.0.1".equals(host);
	}
}
