/*
 * @(#)LocalAdminTargetApi.java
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
import org.springframework.http.ResponseEntity;
import per.surisuri.trafficgate.application.queue.AdminTargetService;
import per.surisuri.trafficgate.common.api.ApiResult;

import java.util.List;
import java.util.UUID;

/**
 * 현재 테넌트의 대상 구성과 서비스 키 발급 계약이다.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-10
 */
@Tag(name = "관리자 대상 설정", description = "대상, 정원, 이용 시간과 서비스 키를 관리한다.")
@SecurityScheme(name = "localAdminBearer", type = SecuritySchemeType.HTTP, scheme = "bearer", bearerFormat = "opaque", description = "로컬 관리자 키; 로컬 접속과 쓰기 요청의 Origin 검사도 필요합니다.")
@SecurityRequirement(name = "localAdminBearer")
public interface LocalAdminTargetApi
{
	/**
	 * 새 대상 등록 요청이다.
	 *
	 * @param targetId                  대상 식별자
	 * @param serviceId                 대상 서버의 서비스 식별자
	 * @param capacity                  입장 정원
	 * @param maxWaiting                선택적 대기 인원 상한
	 * @param waitingLimitEnabled       대기 인원 상한 사용 여부
	 * @param useSeconds                입장 이용 시간(초)
	 * @param landingUrl                입장 후 이동할 등록 대상 주소
	 * @param presenceDisconnectEnabled 연결 중단 후 입장 종료 사용 여부
	 * @param presenceGraceSeconds      연결 중단 유예 시간(초)
	 * @author changyeob lee(surisuri)
	 * @version 1.0 2026-11-03
	 */
	record CreateRequest(String targetId,
	                     String serviceId,
	                     int capacity,
	                     Integer maxWaiting,
						 Boolean waitingLimitEnabled,
	                     int useSeconds,
	                     String landingUrl,
						 Boolean presenceDisconnectEnabled,
	                     Integer presenceGraceSeconds)
	{
	}

	/**
	 * 기존 대상 설정 변경 요청이다.
	 *
	 * @param routeId                   변경할 공개 경로 식별자
	 * @param expectedVersion           변경 전 예상 설정 버전
	 * @param capacity                  입장 정원
	 * @param maxWaiting                선택적 대기 인원 상한
	 * @param waitingLimitEnabled       대기 인원 상한 사용 여부
	 * @param useSeconds                입장 이용 시간(초)
	 * @param landingUrl                등록된 대상 주소
	 * @param presenceDisconnectEnabled 연결 중단 후 입장 종료 사용 여부
	 * @param presenceGraceSeconds      연결 중단 유예 시간(초)
	 * @author changyeob lee(surisuri)
	 * @version 1.0 2026-11-03
	 */
	record UpdateRequest(UUID routeId,
	                     long expectedVersion,
	                     int capacity,
	                     Integer maxWaiting,
						 Boolean waitingLimitEnabled,
	                     int useSeconds,
	                     String landingUrl,
						 Boolean presenceDisconnectEnabled,
	                     Integer presenceGraceSeconds)
	{
	}

	/**
	 * 대상 서버 인증 키 발급 요청이다.
	 *
	 * @param routeId   대상 공개 경로 식별자
	 * @param serviceId 대상 서버의 서비스 식별자
	 * @author changyeob lee(surisuri)
	 * @version 1.0 2026-11-03
	 */
	record KeyRequest(UUID routeId,
	                  String serviceId)
	{
	}

	/**
	 * @return 현재 테넌트의 대상 목록과 잘림 여부를 나타내는 응답 헤더
	 */
	@Operation(summary = "대상 목록 조회", description = "현재 테넌트의 대상을 조회하고 응답 헤더로 목록 잘림 여부를 알립니다.")
	@ApiResponses({@ApiResponse(responseCode = "200", description = "요청 처리 완료", useReturnTypeSchema = true, content = @Content(mediaType = "application/json", examples = @ExampleObject(value = "{\"success\":true,\"data\":[],\"message\":null,\"details\":null,\"total\":null}"))), @ApiResponse(responseCode = "401", description = "관리자 인증 실패", content = @Content(mediaType = "application/json", examples = @ExampleObject(value = "{\"success\":false,\"data\":null,\"message\":\"인증이 필요합니다.\",\"details\":null,\"total\":null}")))})
	ResponseEntity<ApiResult<List<AdminTargetService.TargetView>>> list();

	/**
	 * 대상과 초기 서비스 인증 키를 생성한다.
	 *
	 * @param request 대상과 초기 설정
	 * @return 생성된 대상과 발급된 서비스 키
	 */
	@Operation(summary = "대상 등록", description = "새 대상과 초기 서비스 키를 생성합니다. 발급된 비밀은 생성 응답에 포함됩니다.", parameters = @Parameter(name = "Origin", in = ParameterIn.HEADER, required = true, description = "설정된 로컬 관리자 출처", example = "http://127.0.0.1:8080"))
	@io.swagger.v3.oas.annotations.parameters.RequestBody(required = true, description = "새 대상과 초기 서비스 설정", content = @Content(mediaType = "application/json", examples = {@ExampleObject(name = "기본 예시", value = "{\"targetId\":\"shop\",\"serviceId\":\"shop\",\"capacity\":10,\"useSeconds\":1800,\"landingUrl\":\"https://shop.example/landing\"}"), @ExampleObject(name = "추가 예시", value = "{\"targetId\":\"booking\",\"serviceId\":\"booking\",\"capacity\":5,\"maxWaiting\":100,\"waitingLimitEnabled\":true,\"useSeconds\":900,\"landingUrl\":\"https://booking.example/landing\"}")}))
	@ApiResponses({@ApiResponse(responseCode = "200", description = "요청 처리 완료", useReturnTypeSchema = true, content = @Content(mediaType = "application/json", examples = @ExampleObject(value = "{\"success\":true,\"data\":{\"target\":{\"targetId\":\"shop\",\"capacity\":10,\"maxWaiting\":100,\"waitingLimitEnabled\":false,\"useSeconds\":1800,\"configVersion\":1,\"state\":\"RUNNING\",\"healthy\":true,\"landingUrl\":\"https://shop.example/landing\",\"routeId\":\"a64f9330-14de-483d-935a-ed976bc6ee21\",\"expiresAt\":\"2030-01-02T00:00:00Z\",\"waitingUrl\":\"https://gate.example/waiting/index.html?route=v1.demo.payload.signature\",\"presenceDisconnectEnabled\":false,\"presenceGraceSeconds\":60,\"connectedAdmissions\":0,\"connectedConnections\":0,\"clockIncidentId\":null,\"clockCheckedAt\":\"2030-01-01T00:00:00Z\",\"clockBlockedAt\":null,\"clockCheckAgeMillis\":0,\"recoveryRecheckRequired\":false},\"serviceId\":\"shop\",\"keyId\":\"a64f9330-14de-483d-935a-ed976bc6ee21\",\"serviceSecret\":\"BBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBB\"},\"message\":null,\"details\":null,\"total\":null}"))), @ApiResponse(responseCode = "401", description = "관리자 인증 실패", content = @Content(mediaType = "application/json", examples = @ExampleObject(value = "{\"success\":false,\"data\":null,\"message\":\"인증이 필요합니다.\",\"details\":null,\"total\":null}")))})
	ApiResult<AdminTargetService.Created> create(CreateRequest request);

	/**
	 * 기존 대상의 설정을 예상 버전과 비교해 변경한다.
	 *
	 * @param targetId 변경할 대상 식별자
	 * @param request  대상 경로와 변경할 설정
	 * @return 변경된 대상 상태
	 */
	@Operation(summary = "대상 설정 변경", description = "활성 경로와 예상 버전을 확인해 정원과 이용 시간 등 대상 설정을 변경합니다.", parameters = @Parameter(name = "Origin", in = ParameterIn.HEADER, required = true, description = "설정된 로컬 관리자 출처", example = "http://127.0.0.1:8080"))
	@io.swagger.v3.oas.annotations.parameters.RequestBody(required = true, description = "활성 경로, 예상 버전과 변경할 설정", content = @Content(mediaType = "application/json", examples = {@ExampleObject(name = "기본 예시", value = "{\"routeId\":\"a64f9330-14de-483d-935a-ed976bc6ee21\",\"expectedVersion\":1,\"capacity\":10,\"useSeconds\":1800,\"landingUrl\":\"https://shop.example/landing\"}"), @ExampleObject(name = "추가 예시", value = "{\"routeId\":\"a64f9330-14de-483d-935a-ed976bc6ee21\",\"expectedVersion\":2,\"capacity\":5,\"maxWaiting\":100,\"waitingLimitEnabled\":true,\"useSeconds\":900,\"landingUrl\":\"https://shop.example/landing\"}")}))
	@ApiResponses({@ApiResponse(responseCode = "200", description = "요청 처리 완료", useReturnTypeSchema = true, content = @Content(mediaType = "application/json", examples = @ExampleObject(value = "{\"success\":true,\"data\":{\"targetId\":\"shop\",\"capacity\":10,\"maxWaiting\":100,\"waitingLimitEnabled\":false,\"useSeconds\":1800,\"configVersion\":1,\"state\":\"RUNNING\",\"healthy\":true,\"landingUrl\":\"https://shop.example/landing\",\"routeId\":\"a64f9330-14de-483d-935a-ed976bc6ee21\",\"expiresAt\":\"2030-01-02T00:00:00Z\",\"waitingUrl\":\"https://gate.example/waiting/index.html?route=v1.demo.payload.signature\",\"presenceDisconnectEnabled\":false,\"presenceGraceSeconds\":60,\"connectedAdmissions\":0,\"connectedConnections\":0,\"clockIncidentId\":null,\"clockCheckedAt\":\"2030-01-01T00:00:00Z\",\"clockBlockedAt\":null,\"clockCheckAgeMillis\":0,\"recoveryRecheckRequired\":false},\"message\":null,\"details\":null,\"total\":null}"))), @ApiResponse(responseCode = "401", description = "관리자 인증 실패", content = @Content(mediaType = "application/json", examples = @ExampleObject(value = "{\"success\":false,\"data\":null,\"message\":\"인증이 필요합니다.\",\"details\":null,\"total\":null}")))})
	ApiResult<AdminTargetService.TargetView> update(@Parameter(name = "targetId", in = ParameterIn.PATH, description = "변경할 대상 식별자", required = true, example = "shop") String targetId, UpdateRequest request);

	/**
	 * 대상 서버가 사용할 새 서비스 키를 발급한다.
	 *
	 * @param targetId 대상 식별자
	 * @param request  대상 경로와 서비스 식별자
	 * @return 새 키 식별자와 일회성 비밀
	 */
	@Operation(summary = "서비스 키 발급", description = "대상에 새 서비스 키를 발급합니다. 새 비밀은 발급 응답에 포함됩니다.", parameters = @Parameter(name = "Origin", in = ParameterIn.HEADER, required = true, description = "설정된 로컬 관리자 출처", example = "http://127.0.0.1:8080"))
	@io.swagger.v3.oas.annotations.parameters.RequestBody(required = true, description = "대상 경로와 서비스를 지정", content = @Content(mediaType = "application/json", examples = {@ExampleObject(name = "기본 예시", value = "{\"routeId\":\"a64f9330-14de-483d-935a-ed976bc6ee21\",\"serviceId\":\"shop\"}"), @ExampleObject(name = "추가 예시", value = "{\"routeId\":\"e5f01675-9dc4-4bd8-ae59-c0a37c06351f\",\"serviceId\":\"booking\"}")}))
	@ApiResponses({@ApiResponse(responseCode = "200", description = "요청 처리 완료", useReturnTypeSchema = true, content = @Content(mediaType = "application/json", examples = @ExampleObject(value = "{\"success\":true,\"data\":{\"serviceId\":\"shop\",\"keyId\":\"a64f9330-14de-483d-935a-ed976bc6ee21\",\"serviceSecret\":\"BBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBB\"},\"message\":null,\"details\":null,\"total\":null}"))), @ApiResponse(responseCode = "401", description = "관리자 인증 실패", content = @Content(mediaType = "application/json", examples = @ExampleObject(value = "{\"success\":false,\"data\":null,\"message\":\"인증이 필요합니다.\",\"details\":null,\"total\":null}")))})
	ApiResult<AdminTargetService.IssuedKey> issueKey(@Parameter(name = "targetId", in = ParameterIn.PATH, description = "키를 발급할 대상 식별자", required = true, example = "shop") String targetId, KeyRequest request);
}
