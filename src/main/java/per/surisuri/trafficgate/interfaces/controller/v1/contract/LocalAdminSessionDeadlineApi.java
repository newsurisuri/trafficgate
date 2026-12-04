/*
 * @(#)LocalAdminSessionDeadlineApi.java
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
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestParam;
import per.surisuri.trafficgate.common.api.ApiResult;
import per.surisuri.trafficgate.domain.queue.AdminSessionDeadlineStatus;

import java.util.UUID;

/**
 * 대상의 입장 기한 집계 API.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-07
 */
@Tag(name = "관리자 입장 기한", description = "대상 입장의 종료 시각을 조회한다.")
@SecurityRequirement(name = "localAdminBearer")
public interface LocalAdminSessionDeadlineApi
{
	/**
	 * 대상의 현재 세대 입장 기한을 집계한다. 비교 기준을 사용할 때는 세 기준 값을 모두 지정한다.
	 *
	 * @param targetId         조회할 대상 식별자
	 * @param routeId          비교 기준의 경로 식별자; 비교하지 않으면 null
	 * @param baselineEpoch    비교 기준의 대기열 세대; 비교하지 않으면 null
	 * @param baselineSequence 비교 기준의 작업 순번; 비교하지 않으면 null
	 * @return 현재 입장 기한과 비교 기준에 따른 집계 정보
	 */
	@GetMapping("/api/v1/admin/targets/{targetId}/session-deadlines")
	@Operation(summary = "입장 기한 집계 조회", description = "대상의 현재 입장 기한을 집계합니다. 이전 기준과 비교하려면 세 기준 값을 모두 전달해야 합니다.")
	@ApiResponses({
			@ApiResponse(responseCode = "200", description = "요청 처리 완료", useReturnTypeSchema = true, content = @Content(mediaType = "application/json", examples = @ExampleObject(value = "{\"success\":true,\"data\":{\"targetId\":\"shop\",\"observedAt\":\"2030-01-01T00:00:00Z\",\"currentEpoch\":1,\"currentSequence\":0,\"baselineReady\":false,\"activeCount\":0,\"missingDeadlineCount\":0,\"latestActiveUntil\":null},\"message\":null,\"details\":null,\"total\":null}"))),
			@ApiResponse(responseCode = "401", description = "관리자 인증 실패", content = @Content(mediaType = "application/json", examples = @ExampleObject(value = "{\"success\":false,\"data\":null,\"message\":\"인증이 필요합니다.\",\"details\":null,\"total\":null}")))})
	ApiResult<AdminSessionDeadlineStatus> getSessionDeadlines(
			@Parameter(description = "대상 식별자", required = true, example = "shop") @PathVariable String targetId,
			@Parameter(description = "비교 기준 경로 식별자; 비교 시 세 기준을 모두 지정", required = false, example = "a64f9330-14de-483d-935a-ed976bc6ee21") @RequestParam(value = "routeId", required = false) UUID routeId,
			@Parameter(description = "비교 기준 세대", required = false, example = "1") @RequestParam(value = "baselineEpoch", required = false) Long baselineEpoch,
			@Parameter(description = "비교 기준 작업 순번", required = false, example = "10") @RequestParam(value = "baselineSequence", required = false) Long baselineSequence);
}
