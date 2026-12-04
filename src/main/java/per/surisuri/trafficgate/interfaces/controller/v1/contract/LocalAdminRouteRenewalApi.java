/*
 * @(#)LocalAdminRouteRenewalApi.java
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
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import per.surisuri.trafficgate.application.queue.AdminTargetService;
import per.surisuri.trafficgate.common.api.ApiResult;

import java.util.UUID;

/**
 * 활성 공개 경로의 유효 기간을 연장한다.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-07
 */
@Tag(name = "관리자 경로 갱신", description = "대상의 서명 경로를 재발급한다.")
@SecurityRequirement(name = "localAdminBearer")
public interface LocalAdminRouteRenewalApi
{
	/**
	 * 갱신할 공개 경로를 지정한다.
	 *
	 * @param routeId 갱신할 활성 경로 식별자
	 * @author changyeob lee(surisuri)
	 * @version 1.0 2026-11-07
	 */
	record RenewalRequest(@NotNull UUID routeId)
	{
	}

	/**
	 * 활성 경로의 기존 만료 시각을 줄이지 않고 필요하면 연장한다.
	 *
	 * @param targetId 경로가 속한 대상 식별자
	 * @param request  갱신할 경로 식별자
	 * @return 경로 정보와 만료 시각 연장 여부
	 */
	@PostMapping("/api/v1/admin/targets/{targetId}/routes/renew")
	@Operation(summary = "대기 경로 재발급", description = "대상의 활성 경로를 확인해 기존 만료 시각을 줄이지 않고 필요한 경우 연장합니다.", parameters = @Parameter(name = "Origin", in = ParameterIn.HEADER, required = true, description = "설정된 로컬 관리자 출처", example = "http://127.0.0.1:8080"))
	@io.swagger.v3.oas.annotations.parameters.RequestBody(required = true, description = "갱신할 활성 경로 식별자", content = @Content(mediaType = "application/json", examples = {
			@ExampleObject(name = "기본 예시", value = "{\"routeId\":\"a64f9330-14de-483d-935a-ed976bc6ee21\"}"),
			@ExampleObject(name = "추가 예시", value = "{\"routeId\":\"e5f01675-9dc4-4bd8-ae59-c0a37c06351f\"}")}))
	@ApiResponses({
			@ApiResponse(responseCode = "200", description = "요청 처리 완료", useReturnTypeSchema = true, content = @Content(mediaType = "application/json", examples = @ExampleObject(value = "{\"success\":true,\"data\":{\"target\":{\"targetId\":\"shop\",\"capacity\":10,\"maxWaiting\":100,\"waitingLimitEnabled\":false,\"useSeconds\":1800,\"configVersion\":1,\"state\":\"RUNNING\",\"healthy\":true,\"landingUrl\":\"https://shop.example/landing\",\"routeId\":\"a64f9330-14de-483d-935a-ed976bc6ee21\",\"expiresAt\":\"2030-01-02T00:00:00Z\",\"waitingUrl\":\"https://gate.example/waiting/index.html?route=v1.demo.payload.signature\",\"presenceDisconnectEnabled\":false,\"presenceGraceSeconds\":60,\"connectedAdmissions\":0,\"connectedConnections\":0,\"clockIncidentId\":null,\"clockCheckedAt\":\"2030-01-01T00:00:00Z\",\"clockBlockedAt\":null,\"clockCheckAgeMillis\":0,\"recoveryRecheckRequired\":false},\"extended\":true},\"message\":null,\"details\":null,\"total\":null}"))),
			@ApiResponse(responseCode = "401", description = "관리자 인증 실패", content = @Content(mediaType = "application/json", examples = @ExampleObject(value = "{\"success\":false,\"data\":null,\"message\":\"인증이 필요합니다.\",\"details\":null,\"total\":null}")))})
	ApiResult<AdminTargetService.RouteRenewal> renew(
			@Parameter(description = "경로가 속한 대상 식별자", required = true, example = "shop") @PathVariable String targetId,
			@Valid @RequestBody RenewalRequest request);
}
