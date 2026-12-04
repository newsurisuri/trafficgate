/*
 * @(#)LocalAdminTargetPageApi.java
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
import io.swagger.v3.oas.annotations.media.Content;
import io.swagger.v3.oas.annotations.media.ExampleObject;
import io.swagger.v3.oas.annotations.responses.ApiResponse;
import io.swagger.v3.oas.annotations.responses.ApiResponses;
import io.swagger.v3.oas.annotations.security.SecurityRequirement;
import io.swagger.v3.oas.annotations.tags.Tag;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestParam;
import per.surisuri.trafficgate.application.queue.AdminTargetService;
import per.surisuri.trafficgate.common.api.ApiResult;

/**
 * 현재 테넌트의 활성 경로를 페이지 단위로 조회한다.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-06
 */
@Tag(name = "관리자 대상 목록", description = "대상 목록을 페이지 단위로 조회한다.")
@SecurityRequirement(name = "localAdminBearer")
public interface LocalAdminTargetPageApi
{
	/**
	 * 활성 경로를 대상 및 경로 식별자 순서로 조회한다.
	 *
	 * @param afterTarget  이전 페이지의 마지막 대상 식별자; 첫 페이지는 null
	 * @param afterRoute   이전 페이지의 마지막 경로 식별자; 첫 페이지는 null이며 afterTarget과 함께 지정한다
	 * @param targetPrefix 대상 식별자 접두어 필터; 지정하지 않으면 null
	 * @return 조회된 대상과 다음 페이지 기준 정보
	 */
	@GetMapping("/api/v1/admin/target-pages")
	@Operation(summary = "대상 페이지 조회", description = "활성 경로의 대상 목록을 조건과 커서에 따라 페이지 단위로 조회합니다.")
	@ApiResponses({
			@ApiResponse(responseCode = "200", description = "요청 처리 완료", useReturnTypeSchema = true, content = @Content(mediaType = "application/json", examples = @ExampleObject(value = "{\"success\":true,\"data\":{\"targets\":[],\"nextCursor\":null},\"message\":null,\"details\":null,\"total\":null}"))),
			@ApiResponse(responseCode = "401", description = "관리자 인증 실패", content = @Content(mediaType = "application/json", examples = @ExampleObject(value = "{\"success\":false,\"data\":null,\"message\":\"인증이 필요합니다.\",\"details\":null,\"total\":null}")))})
	ApiResult<AdminTargetService.TargetPage> list(
			@Parameter(description = "이전 페이지의 마지막 대상 식별자", required = false, example = "shop") @RequestParam(value = "afterTarget", required = false) String afterTarget,
			@Parameter(description = "이전 페이지의 마지막 경로 식별자", required = false, example = "a64f9330-14de-483d-935a-ed976bc6ee21") @RequestParam(value = "afterRoute", required = false) String afterRoute,
			@Parameter(description = "대상 식별자 접두어", required = false, example = "shop") @RequestParam(value = "targetPrefix", required = false) String targetPrefix);
}
