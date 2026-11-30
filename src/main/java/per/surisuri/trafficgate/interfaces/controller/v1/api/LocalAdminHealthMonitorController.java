/*
 * @(#)LocalAdminHealthMonitorController.java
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

import org.springframework.web.bind.annotation.RestController;
import per.surisuri.trafficgate.application.queue.QueueHealthMonitor;
import per.surisuri.trafficgate.common.api.ApiResult;
import per.surisuri.trafficgate.interfaces.controller.v1.contract.LocalAdminHealthMonitorApi;

/**
 * 인증된 로컬 관리자의 테넌트 범위에서만 집계를 조회한다.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-05
 */
@RestController
public class LocalAdminHealthMonitorController
		implements LocalAdminHealthMonitorApi
{
	/**
	 * 독립 대기열 건강 확인 모니터.
	 */
	private final QueueHealthMonitor monitor;

	/**
	 * 관리자 건강 상태 조회 컨트롤러를 만든다.
	 *
	 * @param monitor 대기열 건강 상태 모니터
	 */
	public LocalAdminHealthMonitorController(QueueHealthMonitor monitor)
	{
		this.monitor = monitor;
	}

	/**
	 * {@inheritDoc}
	 */
	@Override
	public ApiResult<QueueHealthMonitor.AdminView> status()
	{
		return ApiResult.success(monitor.forCurrentAdmin());
	}
}
