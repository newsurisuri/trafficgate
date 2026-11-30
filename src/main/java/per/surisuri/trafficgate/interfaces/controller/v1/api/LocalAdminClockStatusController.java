/*
 * @(#)LocalAdminClockStatusController.java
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

import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestController;
import per.surisuri.trafficgate.application.queue.AdminRequestException;
import per.surisuri.trafficgate.application.queue.AdminTargetService;
import per.surisuri.trafficgate.common.api.ApiResult;
import per.surisuri.trafficgate.domain.queue.AdminClockStatus;
import per.surisuri.trafficgate.interfaces.controller.v1.contract.LocalAdminClockStatusApi;

import java.util.List;

/**
 * 시각 상태 자동 확인을 위한 경량 관리자 API.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-06
 */
@RestController
public class LocalAdminClockStatusController
		implements LocalAdminClockStatusApi
{
	/**
	 * 관리 대상과 서비스 키 처리 서비스.
	 */
	private final AdminTargetService service;

	/**
	 * 요청을 처리할 컨트롤러를 만든다.
	 *
	 * @param service 대상 시각 상태 조회 서비스
	 */
	public LocalAdminClockStatusController(AdminTargetService service)
	{
		this.service = service;
	}

	/**
	 * {@inheritDoc}
	 */
	@Override
	public ApiResult<List<AdminClockStatus>> list(List<String> targetIds)
	{
		return ApiResult.success(
				targetIds == null ? service.listClockStatuses() : service.listClockStatusesFor(targetIds));
	}

	/**
	 * 관리 요청 오류를 HTTP 400과 공통 실패 응답으로 반환한다.
	 *
	 * @param exception 처리할 관리자 요청 오류
	 * @return 공통 실패 응답
	 */
	@ExceptionHandler(AdminRequestException.class)
	public ResponseEntity<ApiResult<Void>> rejected(AdminRequestException exception)
	{
		return ResponseEntity.status(HttpStatus.BAD_REQUEST).body(ApiResult.failure("요청을 처리할 수 없습니다."));
	}
}
