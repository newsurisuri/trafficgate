/*
 * @(#)LocalAdminRouteInspectionApi.java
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
import io.swagger.v3.oas.annotations.security.SecurityRequirement;
import io.swagger.v3.oas.annotations.tags.Tag;
import jakarta.validation.Valid;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Pattern;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import per.surisuri.trafficgate.application.queue.AdminRouteInspectionService;
import per.surisuri.trafficgate.common.api.ApiResult;

import java.util.UUID;

/**
 * 서명 경로와 대상의 일치 여부를 로컬 관리자에게 제공한다.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-07
 */
@Tag(name = "관리자 경로 확인", description = "서명 경로와 대상의 일치 여부를 확인한다.")
@SecurityRequirement(name = "localAdminBearer")
public interface LocalAdminRouteInspectionApi
{
	/**
	 * 점검할 공개 경로와 서명 토큰을 지정한다.
	 *
	 * @param routeId    점검할 활성 경로 식별자
	 * @param routeToken 대상 서버에 설정된 서명 경로 토큰; 문자열 표현에 포함하지 않는다
	 * @author changyeob lee(surisuri)
	 * @version 1.0 2026-11-07
	 */
	record InspectionRequest(@NotNull UUID routeId,
							 @NotNull @Pattern(regexp = "[A-Za-z0-9._-]{1,1024}") String routeToken)
	{
		/**
		 * 민감한 자격을 가린 문자열을 반환한다.
		 *
		 * @return 민감정보가 가려진 문자열
		 */
		@Override
		public String toString()
		{
			return "InspectionRequest[routeId=" + routeId + ", routeToken=<redacted>]";
		}
	}

	/**
	 * 제출된 서명 경로가 현재 테넌트와 지정된 대상 및 경로에 대응하는지 점검한다.
	 *
	 * @param targetId 점검할 대상 식별자
	 * @param request  경로 식별자와 대상 서버에 설정된 서명 토큰
	 * @return 서명 경로 점검 결과
	 */
	@PostMapping("/api/v1/admin/targets/{targetId}/route-inspection")
	@Operation(summary = "서명 경로 점검", description = "제출된 경로가 현재 테넌트의 지정 대상과 활성 경로에 일치하는지 확인합니다.", parameters = @Parameter(name = "Origin", in = ParameterIn.HEADER, required = true, description = "설정된 로컬 관리자 출처", example = "http://127.0.0.1:8080"))
	@io.swagger.v3.oas.annotations.parameters.RequestBody(required = true, description = "경로 식별자와 서명 경로; 예시는 실제 서명이 아닙니다", content = @Content(mediaType = "application/json", examples = {
			@ExampleObject(name = "기본 예시", value = "{\"routeId\":\"a64f9330-14de-483d-935a-ed976bc6ee21\",\"routeToken\":\"v1.demo.payload.signature\"}"),
			@ExampleObject(name = "추가 예시", value = "{\"routeId\":\"e5f01675-9dc4-4bd8-ae59-c0a37c06351f\",\"routeToken\":\"v1.demo.other.signature\"}")}))
	@ApiResponses({
			@ApiResponse(responseCode = "200", description = "요청 처리 완료", useReturnTypeSchema = true, content = @Content(mediaType = "application/json", examples = @ExampleObject(value = "{\"success\":true,\"data\":{\"matches\":true},\"message\":null,\"details\":null,\"total\":null}"))),
			@ApiResponse(responseCode = "401", description = "관리자 인증 실패", content = @Content(mediaType = "application/json", examples = @ExampleObject(value = "{\"success\":false,\"data\":null,\"message\":\"인증이 필요합니다.\",\"details\":null,\"total\":null}")))})
	ApiResult<AdminRouteInspectionService.Inspection> inspect(
			@Parameter(description = "점검할 대상 식별자", required = true, example = "shop") @PathVariable String targetId,
			@Valid @RequestBody InspectionRequest request);
}
