/*
 * @(#)ApiFailureWriter.java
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

import jakarta.servlet.http.HttpServletResponse;
import org.springframework.stereotype.Component;
import per.surisuri.trafficgate.common.api.ApiResult;
import tools.jackson.databind.ObjectMapper;

import java.io.IOException;

/**
 * 인증 경계의 안전한 공통 실패 응답.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-03
 */
@Component
public class ApiFailureWriter
{
	/**
	 * JSON 직렬화 및 역직렬화기.
	 */
	private final ObjectMapper json;

	/**
	 * 공통 실패 응답을 직렬화할 작성기를 만든다.
	 *
	 * @param json JSON 직렬화기
	 */
	public ApiFailureWriter(ObjectMapper json)
	{
		this.json = json;
	}

	/**
	 * 캐시를 금지하고 공통 실패 형식의 JSON 응답을 쓴다.
	 *
	 * @param response HTTP 응답
	 * @param status   HTTP 상태 코드
	 * @param message  클라이언트에 표시할 오류 메시지
	 * @throws IOException 응답 출력에 실패했을 때
	 */
	public void write(HttpServletResponse response, int status, String message) throws IOException
	{
		response.setStatus(status);
		response.setContentType("application/json");
		response.setCharacterEncoding("UTF-8");
		response.setHeader("Cache-Control", "no-store");
		json.writeValue(response.getOutputStream(), ApiResult.failure(message));
	}
}
