/*
 * @(#)TargetAdmissionApi.java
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
import io.swagger.v3.oas.annotations.enums.SecuritySchemeType;
import io.swagger.v3.oas.annotations.media.Content;
import io.swagger.v3.oas.annotations.media.ExampleObject;
import io.swagger.v3.oas.annotations.responses.ApiResponse;
import io.swagger.v3.oas.annotations.responses.ApiResponses;
import io.swagger.v3.oas.annotations.security.SecurityRequirement;
import io.swagger.v3.oas.annotations.security.SecurityScheme;
import io.swagger.v3.oas.annotations.tags.Tag;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.validation.Valid;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Pattern;
import org.springframework.http.MediaType;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import per.surisuri.trafficgate.application.queue.AdmissionResult;
import per.surisuri.trafficgate.common.api.ApiResult;
import per.surisuri.trafficgate.domain.queue.PresenceCredentialPort;

import java.util.UUID;

/**
 * 서비스 키로 인증한 대상 서버의 입장 API.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-03
 */
@Tag(name = "대상 서버 입장", description = "대상 서버가 서비스 키로 인증하고 방문자의 입장을 관리하는 API")
@SecurityScheme(name = "targetServiceBearer", type = SecuritySchemeType.HTTP, scheme = "bearer", bearerFormat = "opaque", description = "대상 서버에 발급된 서비스 키; 서비스 ID와 키 ID 헤더도 필요합니다.")
@SecurityRequirement(name = "targetServiceBearer")
public interface TargetAdmissionApi
{
	/**
	 * 방문자의 일회용 입장 코드를 대상 서버의 입장 정보로 교환한다.
	 *
	 * @param request        검증된 경로와 대상 서버 인증 정보가 포함된 요청
	 * @param body           교환할 입장 코드
	 * @param idempotencyKey 동일한 교환 요청의 재시도를 식별하는 키
	 * @return 교환된 입장 정보
	 */
	@Operation(summary = "입장 코드 교환", description = "대상 서버가 방문자의 일회용 코드를 입장 정보로 교환합니다. 동일한 멱등 키의 재시도는 기존 결과를 반환합니다. 기본 설정에서는 HTTPS가 필요합니다.", parameters = {
			@Parameter(name = "routeToken", in = ParameterIn.PATH, required = true, description = "대상에 등록된 서명 경로", example = "v1.demo.payload.signature"),
			@Parameter(name = "X-TrafficGate-Service", in = ParameterIn.HEADER, required = true, description = "대상 서비스 식별자", example = "shop"),
			@Parameter(name = "X-TrafficGate-Key-Id", in = ParameterIn.HEADER, required = true, description = "발급된 서비스 키 식별자", example = "key-1")})
	@io.swagger.v3.oas.annotations.parameters.RequestBody(required = true, description = "방문자에게 전달된 일회용 입장 코드", content = @Content(mediaType = "application/json", examples = {
			@ExampleObject(name = "입장 코드", value = "{\"code\":\"BBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBB\"}"),
			@ExampleObject(name = "다른 입장 코드", value = "{\"code\":\"CCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCC\"}")}))
	@ApiResponses({
			@ApiResponse(responseCode = "200", description = "교환된 입장 정보", useReturnTypeSchema = true, content = @Content(mediaType = "application/json", examples = @ExampleObject(value = "{\"success\":true,\"data\":{\"admissionId\":\"a64f9330-14de-483d-935a-ed976bc6ee21\",\"activeUntil\":\"2030-01-01T00:30:00Z\"},\"message\":null,\"details\":null,\"total\":null}"))),
			@ApiResponse(responseCode = "401", description = "서비스 인증 실패", content = @Content(mediaType = "application/json", examples = @ExampleObject(value = "{\"success\":false,\"data\":null,\"message\":\"인증이 필요합니다.\",\"details\":null,\"total\":null}"))),
			@ApiResponse(responseCode = "403", description = "입장 코드가 허용되지 않음")})
	@PostMapping(value = "/api/v1/gates/{routeToken}/target/codes/exchange", consumes = MediaType.APPLICATION_JSON_VALUE)
	ApiResult<AdmissionResult> exchange(HttpServletRequest request, @Valid @RequestBody ExchangeRequest body,
										@Parameter(description = "동일한 교환 요청의 재시도를 식별하는 키", required = true, example = "exchange-example-1") @RequestHeader("Idempotency-Key") String idempotencyKey);

	/**
	 * 대상 서버가 기존 입장 항목의 유효 상태를 확인한다.
	 *
	 * @param request     검증된 경로와 대상 서버 인증 정보가 포함된 요청
	 * @param admissionId 확인할 입장 항목 식별자
	 * @return 확인된 입장 정보
	 */
	@Operation(summary = "입장 유효성 확인", description = "대상 서버의 보호 요청에 앞서 현재 입장 상태와 기한을 확인합니다. 실패하거나 응답할 수 없으면 접근을 허용하지 않아야 합니다.", parameters = {
			@Parameter(name = "routeToken", in = ParameterIn.PATH, required = true, description = "대상에 등록된 서명 경로", example = "v1.demo.payload.signature"),
			@Parameter(name = "X-TrafficGate-Service", in = ParameterIn.HEADER, required = true, description = "대상 서비스 식별자", example = "shop"),
			@Parameter(name = "X-TrafficGate-Key-Id", in = ParameterIn.HEADER, required = true, description = "발급된 서비스 키 식별자", example = "key-1")})
	@ApiResponses({
			@ApiResponse(responseCode = "200", description = "유효한 입장", useReturnTypeSchema = true, content = @Content(mediaType = "application/json", examples = @ExampleObject(value = "{\"success\":true,\"data\":{\"admissionId\":\"a64f9330-14de-483d-935a-ed976bc6ee21\",\"activeUntil\":\"2030-01-01T00:30:00Z\"},\"message\":null,\"details\":null,\"total\":null}"))),
			@ApiResponse(responseCode = "403", description = "유효하지 않은 입장", content = @Content(mediaType = "application/json", examples = @ExampleObject(value = "{\"success\":false,\"data\":null,\"message\":\"입장이 허용되지 않습니다.\",\"details\":null,\"total\":null}"))),
			@ApiResponse(responseCode = "503", description = "입장 상태 또는 저장소 확인 불가")})
	@PostMapping("/api/v1/gates/{routeToken}/target/admissions/{admissionId}/verify")
	ApiResult<AdmissionResult> verify(HttpServletRequest request,
									  @Parameter(description = "확인할 입장 식별자", required = true, example = "a64f9330-14de-483d-935a-ed976bc6ee21") @PathVariable("admissionId") UUID admissionId);

	/**
	 * 유효한 입장의 연결 상태를 확인하는 WebSocket 자격을 발급한다.
	 *
	 * @param request     검증된 경로와 대상 서버 인증 정보가 포함된 요청
	 * @param admissionId 자격을 발급할 입장 항목 식별자
	 * @return 발급된 연결 자격과 만료 정보
	 */
	@Operation(summary = "입장 연결 자격 발급", description = "유효한 입장에 대해 대상 페이지의 WebSocket 연결에 사용할 단기 자격을 발급합니다.", parameters = {
			@Parameter(name = "routeToken", in = ParameterIn.PATH, required = true, description = "대상에 등록된 서명 경로", example = "v1.demo.payload.signature"),
			@Parameter(name = "X-TrafficGate-Service", in = ParameterIn.HEADER, required = true, description = "대상 서비스 식별자", example = "shop"),
			@Parameter(name = "X-TrafficGate-Key-Id", in = ParameterIn.HEADER, required = true, description = "발급된 서비스 키 식별자", example = "key-1")})
	@ApiResponses({
			@ApiResponse(responseCode = "200", description = "단기 연결 자격 발급; 예시는 실제 서명이 아닙니다.", useReturnTypeSchema = true, content = @Content(mediaType = "application/json", examples = @ExampleObject(value = "{\"success\":true,\"data\":{\"credential\":\"v1.example.payload.signature\",\"expiresAt\":\"2030-01-01T00:00:30Z\"},\"message\":null,\"details\":null,\"total\":null}"))),
			@ApiResponse(responseCode = "403", description = "유효하지 않은 입장", content = @Content(mediaType = "application/json", examples = @ExampleObject(value = "{\"success\":false,\"data\":null,\"message\":\"입장이 허용되지 않습니다.\",\"details\":null,\"total\":null}")))})
	@PostMapping("/api/v1/gates/{routeToken}/target/admissions/{admissionId}/presence-credential")
	ApiResult<PresenceCredentialPort.Issued> presenceCredential(HttpServletRequest request,
																@Parameter(description = "자격을 발급할 입장 식별자", required = true, example = "a64f9330-14de-483d-935a-ed976bc6ee21") @PathVariable("admissionId") UUID admissionId);

	/**
	 * 대상 서버가 지정한 입장의 이용을 종료한다.
	 *
	 * @param request     검증된 경로와 대상 서버 인증 정보가 포함된 요청
	 * @param admissionId 종료할 입장 항목 식별자
	 * @return 데이터가 없는 성공 응답
	 */
	@Operation(summary = "입장 종료", description = "대상 서버가 입장을 종료해 정원을 반환합니다. 같은 입장에 대한 종료 재시도는 멱등하게 처리합니다.", parameters = {
			@Parameter(name = "routeToken", in = ParameterIn.PATH, required = true, description = "대상에 등록된 서명 경로", example = "v1.demo.payload.signature"),
			@Parameter(name = "X-TrafficGate-Service", in = ParameterIn.HEADER, required = true, description = "대상 서비스 식별자", example = "shop"),
			@Parameter(name = "X-TrafficGate-Key-Id", in = ParameterIn.HEADER, required = true, description = "발급된 서비스 키 식별자", example = "key-1")})
	@ApiResponses({
			@ApiResponse(responseCode = "200", description = "종료 처리 완료", useReturnTypeSchema = true, content = @Content(mediaType = "application/json", examples = @ExampleObject(value = "{\"success\":true,\"data\":null,\"message\":null,\"details\":null,\"total\":null}"))),
			@ApiResponse(responseCode = "401", description = "서비스 인증 실패", content = @Content(mediaType = "application/json", examples = @ExampleObject(value = "{\"success\":false,\"data\":null,\"message\":\"인증이 필요합니다.\",\"details\":null,\"total\":null}")))})
	@PostMapping("/api/v1/gates/{routeToken}/target/admissions/{admissionId}/release")
	ApiResult<Void> release(HttpServletRequest request,
							@Parameter(description = "종료할 입장 식별자", required = true, example = "a64f9330-14de-483d-935a-ed976bc6ee21") @PathVariable("admissionId") UUID admissionId);

	/**
	 * 대상 서버가 제출하는 입장 코드이다. 문자열 표현에는 코드가 포함되지 않는다.
	 *
	 * @param code 방문자로부터 받은 일회용 입장 코드
	 * @author changyeob lee(surisuri)
	 * @version 1.0 2026-11-03
	 */
	record ExchangeRequest(@NotBlank @Pattern(regexp = "[A-Za-z0-9_-]{43}") String code)
	{
		/**
		 * 민감한 자격을 가린 문자열을 반환한다.
		 *
		 * @return 민감정보가 가려진 문자열
		 */
		@Override
		public String toString()
		{
			return "ExchangeRequest[code=<redacted>]";
		}
	}
}
