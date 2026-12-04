/*
 * @(#)LocalAdminTargetController.java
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
package per.surisuri.trafficgate.interfaces.controller.v1.api;

import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import per.surisuri.trafficgate.application.queue.AdminRequestException;
import per.surisuri.trafficgate.application.queue.AdminTargetService;
import per.surisuri.trafficgate.common.api.ApiResult;
import per.surisuri.trafficgate.interfaces.controller.v1.contract.LocalAdminTargetApi;

import java.util.List;

/**
 * 로컬 관리자의 대상 설정과 서비스 키 발급 요청을 처리한다.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-03
 */
@RestController
@RequestMapping("/api/v1/admin/targets")
public class LocalAdminTargetController implements LocalAdminTargetApi
{
	/**
	 * 관리 대상과 서비스 키 처리 서비스.
	 */
	private final AdminTargetService service;

	/**
	 * 대상 관리 서비스를 연결한다.
	 *
	 * @param service 관리자 대상 관리 서비스
	 */
	public LocalAdminTargetController(AdminTargetService service)
	{
		this.service = service;
	}

	/**
	 * 현재 테넌트의 대상 목록을 조회한다.
	 *
	 * @return 대상 목록과 잘림 여부를 나타내는 응답 헤더
	 */
	@Override
	@GetMapping
	public ResponseEntity<ApiResult<List<AdminTargetService.TargetView>>> list()
	{
		var result = service.listForDisplay();
		return ResponseEntity.ok().header("X-TrafficGate-Targets-Truncated", Boolean.toString(result.truncated())).body(
				ApiResult.success(result.targets()));
	}

	/**
	 * 대상과 초기 서비스 인증 키를 생성한다.
	 *
	 * @param request 대상과 초기 설정
	 * @return 생성된 대상과 발급된 서비스 키
	 */
	@Override
	@PostMapping
	public ApiResult<AdminTargetService.Created> create(@RequestBody CreateRequest request)
	{
		return ApiResult.success(service.create(request.targetId(), request.serviceId(),
												new AdminTargetService.Settings(request.capacity(),
																				request.maxWaiting(),
																				request.waitingLimitEnabled(),
																				request.useSeconds(),
																				request.landingUrl(),
																				request.presenceDisconnectEnabled(),
																				request.presenceGraceSeconds())));
	}

	/**
	 * 기존 대상의 설정을 버전 조건으로 변경한다.
	 *
	 * @param targetId 변경할 대상 식별자
	 * @param request  경로, 예상 버전과 변경할 설정
	 * @return 변경된 대상 상태
	 */
	@Override
	@PutMapping("/{targetId}")
	public ApiResult<AdminTargetService.TargetView> update(@PathVariable String targetId,
														   @RequestBody UpdateRequest request)
	{
		return ApiResult.success(service.update(targetId, request.routeId(), request.expectedVersion(),
												new AdminTargetService.Settings(request.capacity(),
																				request.maxWaiting(),
																				request.waitingLimitEnabled(),
																				request.useSeconds(),
																				request.landingUrl(),
																				request.presenceDisconnectEnabled(),
																				request.presenceGraceSeconds())));
	}

	/**
	 * 대상 서버가 사용할 새 서비스 인증 키를 발급한다.
	 *
	 * @param targetId 대상 식별자
	 * @param request  대상 경로와 서비스 식별자
	 * @return 새 키 식별자와 일회성 비밀
	 */
	@Override
	@PostMapping("/{targetId}/service-keys")
	public ApiResult<AdminTargetService.IssuedKey> issueKey(@PathVariable String targetId,
															@RequestBody KeyRequest request)
	{
		return ApiResult.success(service.issueKey(targetId, request.routeId(), request.serviceId()));
	}

	/**
	 * 저장 충돌을 관리자에게 일반 충돌 응답으로 알린다.
	 *
	 * @return HTTP 409 실패 응답
	 */
	@ExceptionHandler(DataIntegrityViolationException.class)
	public ResponseEntity<ApiResult<Void>> conflict()
	{
		return ResponseEntity.status(HttpStatus.CONFLICT).body(ApiResult.failure("이미 등록된 대상이거나 설정이 충돌했습니다."));
	}

	/**
	 * 관리자 요청 오류를 사유에 맞는 HTTP 상태로 변환한다.
	 *
	 * @param exception 관리자 요청 오류
	 * @return 사유에 따른 실패 응답
	 */
	@ExceptionHandler(AdminRequestException.class)
	public ResponseEntity<ApiResult<Void>> rejected(AdminRequestException exception)
	{
		HttpStatus status = switch(exception.reason())
		{
			case INVALID -> HttpStatus.BAD_REQUEST;
			case NOT_FOUND -> HttpStatus.NOT_FOUND;
			case CONFLICT -> HttpStatus.CONFLICT;
		};
		return ResponseEntity.status(status).body(ApiResult.failure("요청을 처리할 수 없습니다."));
	}
}
