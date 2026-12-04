/*
 * @(#)LocalAdminGateInventoryConfigApi.java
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
import per.surisuri.trafficgate.application.queue.GateInventoryConfigService;
import per.surisuri.trafficgate.common.api.ApiResult;
import tools.jackson.databind.JsonNode;

/**
 * 현재 테넌트의 예상 Gate 구성과 변경 이력을 관리한다.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-10
 */
@Tag(name = "관리자 Gate 구성", description = "예상 Gate 슬롯과 변경 이력을 관리한다.")
@SecurityRequirement(name = "localAdminBearer")
public interface LocalAdminGateInventoryConfigApi
{
	/**
	 * @return 공유 구성 또는 공유 구성이 없을 때의 환경 기준
	 */
	@Operation(summary = "예상 Gate 구성 조회", description = "공유 구성이 있으면 반환하고 없으면 환경 기준을 반환합니다.")
	@ApiResponses({
			@ApiResponse(responseCode = "200", description = "요청 처리 완료", useReturnTypeSchema = true, content = @Content(mediaType = "application/json", examples = @ExampleObject(value = "{\"success\":true,\"data\":{\"source\":\"NONE\",\"version\":0,\"slots\":[],\"updatedAt\":null},\"message\":null,\"details\":null,\"total\":null}"))),
			@ApiResponse(responseCode = "401", description = "관리자 인증 실패", content = @Content(mediaType = "application/json", examples = @ExampleObject(value = "{\"success\":false,\"data\":null,\"message\":\"인증이 필요합니다.\",\"details\":null,\"total\":null}")))})
	ApiResult<GateInventoryConfigService.View> current();

	/**
	 * 구성 변경 이력을 조회한다.
	 *
	 * @param cursor 이 버전보다 이전의 이력을 조회하며 첫 페이지는 {@code null}
	 * @return 변경 이력과 다음 조회 기준
	 */
	@Operation(summary = "예상 Gate 구성 이력 조회", description = "현재 테넌트의 구성 변경 이력을 버전 내림차순으로 최대 20건 조회합니다.")
	@ApiResponses({
			@ApiResponse(responseCode = "200", description = "요청 처리 완료", useReturnTypeSchema = true, content = @Content(mediaType = "application/json", examples = @ExampleObject(value = "{\"success\":true,\"data\":{\"events\":[],\"truncated\":false,\"nextBeforeVersion\":null},\"message\":null,\"details\":null,\"total\":null}"))),
			@ApiResponse(responseCode = "401", description = "관리자 인증 실패", content = @Content(mediaType = "application/json", examples = @ExampleObject(value = "{\"success\":false,\"data\":null,\"message\":\"인증이 필요합니다.\",\"details\":null,\"total\":null}")))})
	ApiResult<GateInventoryConfigService.AuditPage> audit(
			@Parameter(name = "beforeVersion", description = "이 버전보다 이전의 이력을 조회", required = false, example = "10") String cursor);

	/**
	 * 예상 버전을 확인하고 Gate 예상 슬롯을 변경한다.
	 *
	 * @param request 예상 버전과 슬롯 목록이 포함된 JSON 객체
	 * @return 저장된 구성
	 */
	@Operation(summary = "예상 Gate 구성 저장", description = "예상 버전이 일치하면 슬롯을 저장하고 변경 이력을 기록합니다. 충돌 시 저장하지 않습니다.", parameters = @Parameter(name = "Origin", in = ParameterIn.HEADER, required = true, description = "설정된 로컬 관리자 출처", example = "http://127.0.0.1:8080"))
	@io.swagger.v3.oas.annotations.parameters.RequestBody(required = true, description = "현재 버전과 예상 슬롯; 빈 목록도 허용", content = @Content(mediaType = "application/json", examples = {
			@ExampleObject(name = "기본 예시", value = "{\"expectedVersion\":0,\"slots\":[\"gate-a\",\"gate-b\"]}"),
			@ExampleObject(name = "추가 예시", value = "{\"expectedVersion\":1,\"slots\":[]}")}))
	@ApiResponses({
			@ApiResponse(responseCode = "200", description = "요청 처리 완료", useReturnTypeSchema = true, content = @Content(mediaType = "application/json", examples = @ExampleObject(value = "{\"success\":true,\"data\":{\"source\":\"DATABASE\",\"version\":1,\"slots\":[\"gate-a\"],\"updatedAt\":\"2030-01-01T00:00:00Z\"},\"message\":null,\"details\":null,\"total\":null}"))),
			@ApiResponse(responseCode = "401", description = "관리자 인증 실패", content = @Content(mediaType = "application/json", examples = @ExampleObject(value = "{\"success\":false,\"data\":null,\"message\":\"인증이 필요합니다.\",\"details\":null,\"total\":null}")))})
	ApiResult<GateInventoryConfigService.View> save(JsonNode request);
}
