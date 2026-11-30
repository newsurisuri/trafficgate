/*
 * @(#)GateDestination.java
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

import java.net.URI;

/**
 * 관리자가 등록한 대상만 코드 전달 주소로 사용한다.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-03
 */
public final class GateDestination
{
	/**
	 * 유틸리티 클래스의 인스턴스 생성을 막는다.
	 */
	private GateDestination()
	{
	}

	/**
	 * 등록된 입장 주소의 프로토콜과 구성 요소를 검사하고 ASCII 주소를 반환한다.
	 *
	 * @param value          검사할 대상 주소
	 * @param allowLocalHttp 로컬 호스트의 HTTP 주소 허용 여부
	 * @return 검증된 ASCII 주소
	 * @throws IllegalStateException 주소가 허용 조건에 맞지 않을 때
	 */
	public static String validate(String value, boolean allowLocalHttp)
	{
		try
		{
			if(value == null || value.length() > 2048)
			{
				throw new IllegalArgumentException();
			}
			URI url = URI.create(value);
			String host = url.getHost();
			String path = url.getRawPath();
			boolean local = host != null && (host.equalsIgnoreCase("localhost") || host.equals("127.0.0.1")
					|| host.equals("[::1]"));
			if(host == null || url.getRawUserInfo() != null || url.getRawQuery() != null || url.getRawFragment() != null
					|| path == null || !path.matches("/[A-Za-z0-9/_~.-]+") || path.contains("//")
					|| !url.normalize().equals(url) || url.getPort() > 65535 || !("https".equals(url.getScheme()) || (
					allowLocalHttp && local && "http".equals(url.getScheme()))))
			{
				throw new IllegalArgumentException();
			}
			return url.toASCIIString();
		}
		catch(IllegalArgumentException exception)
		{
			throw new IllegalStateException("invalid destination configuration", exception);
		}
	}
}
