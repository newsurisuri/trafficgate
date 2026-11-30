/*
 * @(#)LocalAdminRecoveryPolicyController.java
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
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import per.surisuri.trafficgate.application.queue.AdminRequestException;
import per.surisuri.trafficgate.application.queue.TenantRecoveryPolicyService;
import per.surisuri.trafficgate.common.api.ApiResult;
import per.surisuri.trafficgate.interfaces.controller.v1.contract.LocalAdminRecoveryPolicyApi;

/**
 * 테넌트 복구 보호 정책 요청을 처리한다.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-08
 */
@RestController
@RequestMapping("/api/v1/admin/recovery-policy")
public class LocalAdminRecoveryPolicyController
		implements LocalAdminRecoveryPolicyApi
{
	/**
	 * 테넌트 복구 보호 정책 서비스.
	 */
	private final TenantRecoveryPolicyService policy;

	/**
	 * 관리자 요청 처리에 필요한 서비스를 연결한다.
	 *
	 * @param policy 테넌트 복구 정책 서비스
	 */
	public LocalAdminRecoveryPolicyController(TenantRecoveryPolicyService policy)
	{
		this.policy = policy;
	}

	/**
	 * {@inheritDoc}
	 */
	@Override
	@GetMapping
	public ApiResult<TenantRecoveryPolicyService.View> status()
	{
		return ApiResult.success(policy.status());
	}

	/**
	 * {@inheritDoc}
	 */
	@Override
	@PostMapping
	public ApiResult<TenantRecoveryPolicyService.View> activate()
	{
		return ApiResult.success(policy.activate());
	}

	/**
	 * 요청 거부를 관리자 오류 응답으로 변환한다.
	 *
	 * @return 처리할 수 없는 요청에 대한 실패 응답
	 */
	@ExceptionHandler(AdminRequestException.class)
	public ResponseEntity<ApiResult<Void>> conflict()
	{
		return ResponseEntity.status(HttpStatus.CONFLICT).body(ApiResult.failure("로컬 보존 설정과 진행 중인 복구를 확인해 주세요."));
	}
}
