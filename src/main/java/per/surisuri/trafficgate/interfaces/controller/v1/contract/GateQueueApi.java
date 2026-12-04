/*
 * @(#)GateQueueApi.java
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
package per.surisuri.trafficgate.interfaces.controller.v1.contract;

import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.Parameter;
import io.swagger.v3.oas.annotations.enums.ParameterIn;
import io.swagger.v3.oas.annotations.media.Content;
import io.swagger.v3.oas.annotations.media.ExampleObject;
import io.swagger.v3.oas.annotations.responses.ApiResponse;
import io.swagger.v3.oas.annotations.responses.ApiResponses;
import io.swagger.v3.oas.annotations.tags.Tag;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.springframework.security.web.csrf.CsrfToken;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestHeader;
import per.surisuri.trafficgate.application.queue.ClaimResult;
import per.surisuri.trafficgate.application.queue.QueueStatus;
import per.surisuri.trafficgate.common.api.ApiResult;

/**
 * 익명 방문자의 대기 등록과 상태 조회 API.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-03
 */
@Tag(name = "방문자 대기열", description = "서명된 공개 경로와 방문자 쿠키를 사용하는 대기열 API")
public interface GateQueueApi
{
	/**
	 * 방문자 식별 쿠키를 확인하거나 발급하고 대기 화면에 필요한 정보를 반환한다.
	 *
	 * @param request  검증된 경로와 기존 방문자 쿠키가 포함된 요청
	 * @param response 새 방문자에게 쿠키를 설정할 응답
	 * @param csrf     요청에 연결된 CSRF 토큰
	 * @return CSRF 토큰과 등록된 대상 페이지 주소
	 */
	@Operation(summary = "방문자 준비", description = "방문자 쿠키가 없으면 발급하고 CSRF 토큰과 등록된 대상 주소를 반환합니다.", parameters = @Parameter(name = "routeToken", in = ParameterIn.PATH, required = true, description = "관리자가 발급한 서명 경로; 예시는 실제 서명이 아닙니다.", example = "v1.demo.payload.signature"))
	@ApiResponses({
			@ApiResponse(responseCode = "200", description = "방문자 준비 완료", useReturnTypeSchema = true, content = @Content(mediaType = "application/json", examples = @ExampleObject(value = "{\"success\":true,\"data\":{\"csrfToken\":\"example-csrf\",\"landingUrl\":\"https://shop.example/landing\"},\"message\":null,\"details\":null,\"total\":null}"))),
			@ApiResponse(responseCode = "404", description = "유효하지 않거나 비활성인 경로", content = @Content(mediaType = "application/json", examples = @ExampleObject(value = "{\"success\":false,\"data\":null,\"message\":\"경로를 찾을 수 없습니다.\",\"details\":null,\"total\":null}")))})
	@GetMapping("/api/v1/gates/{routeToken}/visitor")
	ApiResult<VisitorReady> visitor(HttpServletRequest request, HttpServletResponse response,
									@Parameter(hidden = true) CsrfToken csrf);

	/**
	 * 현재 방문자를 대기열에 등록하거나 기존 항목을 반환한다.
	 *
	 * @param request 검증된 경로와 방문자 쿠키가 포함된 요청
	 * @return 대기 항목 식별자
	 */
	@Operation(summary = "대기열 등록", description = "방문자를 등록하거나 동일 방문자의 기존 대기 항목을 반환합니다. 상한이 켜져 있고 가득 찬 경우 신규 순번은 부여하지 않습니다.", parameters = {
			@Parameter(name = "routeToken", in = ParameterIn.PATH, required = true, description = "관리자가 발급한 서명 경로", example = "v1.demo.payload.signature"),
			@Parameter(name = "Cookie", in = ParameterIn.HEADER, required = true, description = "방문자 쿠키와 CSRF 쿠키", example = "__Host-trafficgate-visitor=example; __Host-trafficgate-csrf=example"),
			@Parameter(name = "X-XSRF-TOKEN", in = ParameterIn.HEADER, required = true, description = "방문자 준비 응답의 CSRF 토큰", example = "example-csrf")})
	@ApiResponses({
			@ApiResponse(responseCode = "200", description = "등록되었거나 기존 항목을 반환함", useReturnTypeSchema = true, content = @Content(mediaType = "application/json", examples = @ExampleObject(value = "{\"success\":true,\"data\":{\"entryId\":\"a64f9330-14de-483d-935a-ed976bc6ee21\"},\"message\":null,\"details\":null,\"total\":null}"))),
			@ApiResponse(responseCode = "409", description = "설정된 대기 인원 상한 도달", content = @Content(mediaType = "application/json", examples = @ExampleObject(value = "{\"success\":false,\"data\":null,\"message\":\"대기 인원이 가득 찼습니다.\",\"details\":\"QUEUE_FULL\",\"total\":null}"))),
			@ApiResponse(responseCode = "503", description = "대상 건강 상태 또는 저장소를 확인할 수 없음")})
	@PostMapping("/api/v1/gates/{routeToken}/entries")
	ApiResult<Registration> register(HttpServletRequest request);

	/**
	 * 현재 방문자의 대기 또는 입장 상태를 조회한다.
	 *
	 * @param request 검증된 경로와 방문자 쿠키가 포함된 요청
	 * @return 방문자의 대기 항목 상태
	 */
	@Operation(summary = "내 대기 상태 조회", description = "현재 방문자의 대기·예약·입장 상태와 순번을 조회합니다. 추정 근거가 부족하면 예상 시간은 null입니다.", parameters = {
			@Parameter(name = "routeToken", in = ParameterIn.PATH, required = true, description = "관리자가 발급한 서명 경로", example = "v1.demo.payload.signature"),
			@Parameter(name = "Cookie", in = ParameterIn.HEADER, required = true, description = "발급받은 방문자 쿠키", example = "__Host-trafficgate-visitor=example")})
	@ApiResponses({
			@ApiResponse(responseCode = "200", description = "현재 상태", useReturnTypeSchema = true, content = @Content(mediaType = "application/json", examples = @ExampleObject(value = "{\"success\":true,\"data\":{\"entryId\":\"a64f9330-14de-483d-935a-ed976bc6ee21\",\"status\":\"WAITING\",\"position\":1,\"peopleAhead\":0,\"estimatedWaitSeconds\":null},\"message\":null,\"details\":null,\"total\":null}"))),
			@ApiResponse(responseCode = "401", description = "유효한 방문자 쿠키가 없음", content = @Content(mediaType = "application/json", examples = @ExampleObject(value = "{\"success\":false,\"data\":null,\"message\":\"인증이 필요합니다.\",\"details\":null,\"total\":null}")))})
	@GetMapping("/api/v1/gates/{routeToken}/entries/me")
	ApiResult<QueueStatus> status(HttpServletRequest request);

	/**
	 * 현재 방문자에게 예약된 입장 항목의 일회용 코드를 발급한다.
	 *
	 * @param request        검증된 경로와 방문자 쿠키가 포함된 요청
	 * @param admissionId    방문자에게 예약된 대기 항목 식별자
	 * @param idempotencyKey 동일한 발급 요청의 재시도를 식별하는 키
	 * @return 대상 서버에서 교환할 수 있는 입장 코드와 관련 정보
	 */
	@Operation(summary = "예약된 입장 처리", description = "현재 방문자의 예약을 자동 처리해 대상 서버에서 교환할 일회용 코드를 발급합니다. 같은 멱등 키의 재시도에는 같은 결과를 반환합니다.", parameters = {
			@Parameter(name = "routeToken", in = ParameterIn.PATH, required = true, description = "관리자가 발급한 서명 경로", example = "v1.demo.payload.signature"),
			@Parameter(name = "Cookie", in = ParameterIn.HEADER, required = true, description = "방문자 쿠키와 CSRF 쿠키", example = "__Host-trafficgate-visitor=example; __Host-trafficgate-csrf=example"),
			@Parameter(name = "X-XSRF-TOKEN", in = ParameterIn.HEADER, required = true, description = "방문자 준비 응답의 CSRF 토큰", example = "example-csrf")})
	@ApiResponses({
			@ApiResponse(responseCode = "200", description = "입장 코드 발급", useReturnTypeSchema = true, content = @Content(mediaType = "application/json", examples = @ExampleObject(value = "{\"success\":true,\"data\":{\"code\":\"BBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBB\",\"exchangeUntil\":\"2030-01-01T00:00:30Z\"},\"message\":null,\"details\":null,\"total\":null}"))),
			@ApiResponse(responseCode = "409", description = "예약 상태가 아니거나 멱등 요청이 충돌함", content = @Content(mediaType = "application/json", examples = @ExampleObject(value = "{\"success\":false,\"data\":null,\"message\":\"현재 입장을 수락할 수 없습니다.\",\"details\":null,\"total\":null}")))})
	@PostMapping("/api/v1/gates/{routeToken}/admissions/{admissionId}/claim")
	ApiResult<ClaimResult> claim(HttpServletRequest request,
								 @Parameter(description = "예약된 입장 항목 식별자", required = true, example = "a64f9330-14de-483d-935a-ed976bc6ee21") @PathVariable("admissionId") java.util.UUID admissionId,
								 @Parameter(description = "동일 요청의 재시도를 식별하는 키", required = true, example = "claim-example-1") @RequestHeader("Idempotency-Key") String idempotencyKey);

	/**
	 * 방문자 준비 응답이다.
	 *
	 * @param csrfToken  방문자 요청에 사용할 CSRF 토큰
	 * @param landingUrl 등록된 대상 페이지 주소
	 * @author changyeob lee(surisuri)
	 * @version 1.0 2026-11-03
	 */
	record VisitorReady(String csrfToken, String landingUrl)
	{
	}

	/**
	 * 대기 등록 응답이다.
	 *
	 * @param entryId 새로 등록했거나 기존에 유지 중인 대기 항목 식별자
	 * @author changyeob lee(surisuri)
	 * @version 1.0 2026-11-03
	 */
	record Registration(java.util.UUID entryId)
	{
	}
}
