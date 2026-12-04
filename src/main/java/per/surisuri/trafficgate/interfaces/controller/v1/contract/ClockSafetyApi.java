/*
 * @(#)ClockSafetyApi.java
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
import org.springframework.http.MediaType;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import per.surisuri.trafficgate.common.api.ApiResult;

import java.util.UUID;

/**
 * 시각 이상으로 중단된 대상을 관리자가 재개한다.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-05
 */
@Tag(name = "관리자 시각 복구", description = "시각 사고를 확인하고 대상의 처리를 재개한다.")
@SecurityRequirement(name = "localAdminBearer")
public interface ClockSafetyApi
{
	/**
	 * 시각 이상 사건과 현재 상태를 확인한 뒤 해당 대상의 처리를 재개한다.
	 *
	 * @param targetId 재개할 대상 식별자
	 * @param request  관리자가 확인한 시각 이상 사건 식별자
	 * @return 데이터가 없는 성공 응답
	 */
	@PostMapping(value = "/api/v1/admin/targets/{targetId}/clock-resume", consumes = MediaType.APPLICATION_JSON_VALUE)
	@Operation(summary = "시각 사고 복구", description = "확인한 시각 사고와 대상 상태를 검증한 뒤 처리를 재개합니다. 상태와 일치하지 않으면 변경하지 않습니다.", parameters = @Parameter(name = "Origin", in = ParameterIn.HEADER, required = true, description = "설정된 로컬 관리자 출처", example = "http://127.0.0.1:8080"))
	@io.swagger.v3.oas.annotations.parameters.RequestBody(required = true, description = "확인한 시각 사고 식별자", content = @Content(mediaType = "application/json", examples = {
			@ExampleObject(name = "기본 예시", value = "{\"incidentId\":\"a64f9330-14de-483d-935a-ed976bc6ee21\"}"),
			@ExampleObject(name = "추가 예시", value = "{\"incidentId\":\"e5f01675-9dc4-4bd8-ae59-c0a37c06351f\"}")}))
	@ApiResponses({
			@ApiResponse(responseCode = "200", description = "요청 처리 완료", useReturnTypeSchema = true, content = @Content(mediaType = "application/json", examples = @ExampleObject(value = "{\"success\":true,\"data\":null,\"message\":null,\"details\":null,\"total\":null}"))),
			@ApiResponse(responseCode = "401", description = "관리자 인증 실패", content = @Content(mediaType = "application/json", examples = @ExampleObject(value = "{\"success\":false,\"data\":null,\"message\":\"인증이 필요합니다.\",\"details\":null,\"total\":null}")))})
	ApiResult<Void> resume(
			@Parameter(description = "대상 식별자", required = true, example = "shop") @PathVariable("targetId") String targetId,
			@RequestBody ResumeRequest request);

	/**
	 * 재개하려는 시각 이상 사건을 지정한다.
	 *
	 * @param incidentId 관리자가 확인한 현재 사건 식별자
	 * @author changyeob lee(surisuri)
	 * @version 1.0 2026-11-05
	 */
	record ResumeRequest(UUID incidentId)
	{
	}
}
