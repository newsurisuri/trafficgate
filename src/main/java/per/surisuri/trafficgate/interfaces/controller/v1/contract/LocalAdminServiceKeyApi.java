/*
 * @(#)LocalAdminServiceKeyApi.java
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
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Pattern;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import per.surisuri.trafficgate.application.queue.AdminTargetService;
import per.surisuri.trafficgate.common.api.ApiResult;

import java.util.UUID;

/**
 * 로컬 관리자의 서비스 키 조회와 폐기 계약.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-05
 */
@RequestMapping("/api/v1/admin/targets/{targetId}/service-keys")
@Tag(name = "관리자 서비스 키", description = "대상 서비스 키의 상태와 폐기를 관리한다.")
@SecurityRequirement(name = "localAdminBearer")
public interface LocalAdminServiceKeyApi
{
	/**
	 * 대상의 활성 경로와 폐기할 서비스 키가 속한 서비스를 지정한다.
	 *
	 * @param routeId   대상의 활성 경로 식별자
	 * @param serviceId 키가 속한 대상 서버 서비스 식별자
	 * @author changyeob lee(surisuri)
	 * @version 1.0 2026-11-05
	 */
	record RevokeRequest(@NotNull UUID routeId, @NotBlank @Pattern(regexp = "[A-Za-z0-9._~-]{1,128}") String serviceId)
	{
	}

	/**
	 * 대상의 활성 서비스 키를 페이지 단위로 조회한다.
	 *
	 * @param targetId 조회할 대상 식별자
	 * @param after    이전 페이지의 마지막 키 식별자; 첫 페이지는 빈 문자열
	 * @return 키 식별 정보와 다음 페이지 정보
	 */
	@Operation(summary = "서비스 키 목록 조회", description = "대상의 활성 서비스 키를 페이지 단위로 조회하며 비밀은 반환하지 않습니다.")
	@ApiResponses({
			@ApiResponse(responseCode = "200", description = "요청 처리 완료", useReturnTypeSchema = true, content = @Content(mediaType = "application/json", examples = @ExampleObject(value = "{\"success\":true,\"data\":{\"keys\":[],\"nextAfter\":null},\"message\":null,\"details\":null,\"total\":null}"))),
			@ApiResponse(responseCode = "401", description = "관리자 인증 실패", content = @Content(mediaType = "application/json", examples = @ExampleObject(value = "{\"success\":false,\"data\":null,\"message\":\"인증이 필요합니다.\",\"details\":null,\"total\":null}")))})
	@GetMapping
	ApiResult<AdminTargetService.ServiceKeyPage> list(
			@Parameter(description = "대상 식별자", required = true, example = "shop") @PathVariable String targetId,
			@Parameter(description = "이전 페이지의 마지막 키 식별자", required = false, example = "key-1") @RequestParam(defaultValue = "") String after);

	/**
	 * 대상의 서비스 키 변경 이력을 페이지 단위로 조회한다.
	 *
	 * @param targetId 조회할 대상 식별자
	 * @param before   이전 페이지의 기준 이력 식별자; 첫 페이지는 빈 문자열
	 * @return 키 변경 이력과 다음 페이지 정보
	 */
	@Operation(summary = "서비스 키 이력 조회", description = "대상의 서비스 키 변경 이력을 페이지 단위로 조회합니다.")
	@ApiResponses({
			@ApiResponse(responseCode = "200", description = "요청 처리 완료", useReturnTypeSchema = true, content = @Content(mediaType = "application/json", examples = @ExampleObject(value = "{\"success\":true,\"data\":{\"events\":[],\"nextBefore\":null},\"message\":null,\"details\":null,\"total\":null}"))),
			@ApiResponse(responseCode = "401", description = "관리자 인증 실패", content = @Content(mediaType = "application/json", examples = @ExampleObject(value = "{\"success\":false,\"data\":null,\"message\":\"인증이 필요합니다.\",\"details\":null,\"total\":null}")))})
	@GetMapping("/audit")
	ApiResult<AdminTargetService.ServiceKeyAuditPage> audit(
			@Parameter(description = "대상 식별자", required = true, example = "shop") @PathVariable String targetId,
			@Parameter(description = "이전 페이지의 기준 이력 식별자", required = false, example = "a64f9330-14de-483d-935a-ed976bc6ee21") @RequestParam(defaultValue = "") String before);

	/**
	 * 대상의 활성 경로를 확인한 뒤 지정한 서비스의 활성 키를 폐기한다.
	 *
	 * @param targetId 키가 속한 대상 식별자
	 * @param keyId    폐기할 키 식별자
	 * @param request  대상의 활성 경로와 키가 속한 서비스 식별자
	 * @return 데이터가 없는 성공 응답
	 */
	@Operation(summary = "서비스 키 폐기", description = "활성 경로와 서비스를 확인한 뒤 지정한 서비스 키를 폐기합니다.", parameters = @Parameter(name = "Origin", in = ParameterIn.HEADER, required = true, description = "설정된 로컬 관리자 출처", example = "http://127.0.0.1:8080"))
	@io.swagger.v3.oas.annotations.parameters.RequestBody(required = true, description = "활성 경로와 키가 속한 서비스", content = @Content(mediaType = "application/json", examples = {
			@ExampleObject(name = "기본 예시", value = "{\"routeId\":\"a64f9330-14de-483d-935a-ed976bc6ee21\",\"serviceId\":\"shop\"}"),
			@ExampleObject(name = "추가 예시", value = "{\"routeId\":\"e5f01675-9dc4-4bd8-ae59-c0a37c06351f\",\"serviceId\":\"booking\"}")}))
	@ApiResponses({
			@ApiResponse(responseCode = "200", description = "요청 처리 완료", useReturnTypeSchema = true, content = @Content(mediaType = "application/json", examples = @ExampleObject(value = "{\"success\":true,\"data\":null,\"message\":null,\"details\":null,\"total\":null}"))),
			@ApiResponse(responseCode = "401", description = "관리자 인증 실패", content = @Content(mediaType = "application/json", examples = @ExampleObject(value = "{\"success\":false,\"data\":null,\"message\":\"인증이 필요합니다.\",\"details\":null,\"total\":null}")))})
	@PostMapping("/{keyId}/revoke")
	ApiResult<Void> revoke(
			@Parameter(description = "대상 식별자", required = true, example = "shop") @PathVariable String targetId,
			@Parameter(description = "폐기할 키 식별자", required = true, example = "a64f9330-14de-483d-935a-ed976bc6ee21") @PathVariable String keyId,
			@Valid @RequestBody RevokeRequest request);
}
