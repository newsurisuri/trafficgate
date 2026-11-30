/*
 * @(#)ApiResult.java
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
package per.surisuri.trafficgate.common.api;

/**
 * 공통 API 응답 규약.
 *
 * @param <T>     성공 시 반환할 데이터 형식
 * @param success 요청 성공 여부
 * @param data    성공 데이터
 * @param message 오류 안내 메시지
 * @param details 클라이언트가 구분할 수 있는 오류 상세 코드
 * @param total   목록의 전체 건수
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-03
 */
public record ApiResult<T>(boolean success,
                           T data,
                           String message,
                           String details,
                           Long total)
{
	/**
	 * 성공 응답을 생성한다.
	 *
	 * @param data 반환할 데이터
	 * @param <T>  데이터 형식
	 * @return 성공 응답
	 */
	public static <T> ApiResult<T> success(T data)
	{
		return new ApiResult<>(true, data, null, null, null);
	}

	/**
	 * 상세 코드가 없는 실패 응답을 생성한다.
	 *
	 * @param message 오류 안내 메시지
	 * @param <T>     응답 데이터 형식
	 * @return 실패 응답
	 */
	public static <T> ApiResult<T> failure(String message)
	{
		return new ApiResult<>(false, null, message, null, null);
	}

	/**
	 * 클라이언트가 구분할 상세 코드를 포함한 실패 응답을 생성한다.
	 *
	 * @param message 오류 안내 메시지
	 * @param details 오류 상세 코드
	 * @param <T>     응답 데이터 형식
	 * @return 상세 코드가 포함된 실패 응답
	 */
	public static <T> ApiResult<T> failure(String message, String details)
	{
		return new ApiResult<>(false, null, message, details, null);
	}
}
