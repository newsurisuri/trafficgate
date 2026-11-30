/*
 * @(#)LocalAdminGateInventoryConfigController.java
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
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import per.surisuri.trafficgate.application.queue.AdminRequestException;
import per.surisuri.trafficgate.application.queue.GateInventoryConfigService;
import per.surisuri.trafficgate.common.api.ApiResult;
import per.surisuri.trafficgate.interfaces.controller.v1.contract.LocalAdminGateInventoryConfigApi;
import tools.jackson.databind.JsonNode;

import java.util.ArrayList;
import java.util.List;

/**
 * 예상 Gate 구성과 감사 이력을 관리한다.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-08
 */
@RestController
@RequestMapping("/api/v1/admin/gate-inventory/config")
public class LocalAdminGateInventoryConfigController
		implements LocalAdminGateInventoryConfigApi
{
	/**
	 * Gate 예상 구성 관리 서비스.
	 */
	private final GateInventoryConfigService configs;

	/**
	 * 관리자 요청 처리에 필요한 서비스를 연결한다.
	 *
	 * @param configs 예상 Gate 구성 서비스
	 */
	public LocalAdminGateInventoryConfigController(GateInventoryConfigService configs)
	{
		this.configs = configs;
	}

	/**
	 * {@inheritDoc}
	 */
	@Override
	@GetMapping
	public ApiResult<GateInventoryConfigService.View> current()
	{
		return ApiResult.success(configs.current());
	}

	/**
	 * {@inheritDoc}
	 */
	@Override
	@GetMapping("/audit")
	public ApiResult<GateInventoryConfigService.AuditPage> audit(@RequestParam(value = "beforeVersion", required = false) String cursor)
	{
		if(cursor == null)
		{
			return ApiResult.success(configs.audit(null));
		}
		if(!cursor.matches("[1-9][0-9]{0,15}"))
		{
			throw new AdminRequestException(AdminRequestException.EReason.INVALID);
		}
		return ApiResult.success(configs.audit(Long.parseLong(cursor)));
	}

	/**
	 * {@inheritDoc}
	 */
	@Override
	@PutMapping
	public ApiResult<GateInventoryConfigService.View> save(@RequestBody JsonNode request)
	{
		JsonNode version = request.path("expectedVersion"), values = request.path("slots");
		if(!request.isObject() || !version.isIntegralNumber() || !version.canConvertToLong() || !values.isArray()
				|| values.size() > 50)
		{
			throw new AdminRequestException(AdminRequestException.EReason.INVALID);
		}
		List<String> slots = new ArrayList<>();
		for(JsonNode value : values)
		{
			if(!value.isTextual())
			{
				throw new AdminRequestException(AdminRequestException.EReason.INVALID);
			}
			slots.add(value.asText());
		}
		return ApiResult.success(configs.save(version.longValue(), slots));
	}

	/**
	 * 요청 거부를 관리자 오류 응답으로 변환한다.
	 *
	 * @param exception 요청 거부 사유
	 * @return 처리할 수 없는 요청에 대한 실패 응답
	 */
	@ExceptionHandler(AdminRequestException.class)
	public ResponseEntity<ApiResult<Void>> rejected(AdminRequestException exception)
	{
		HttpStatus status = exception.reason() == AdminRequestException.EReason.INVALID ? HttpStatus.BAD_REQUEST
		                                                                                : HttpStatus.CONFLICT;
		return ResponseEntity.status(status).body(ApiResult.failure("예상 식별자 설정을 처리할 수 없습니다."));
	}
}
