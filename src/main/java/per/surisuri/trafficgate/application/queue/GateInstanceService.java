/*
 * @(#)GateInstanceService.java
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
package per.surisuri.trafficgate.application.queue;

import org.springframework.stereotype.Service;
import per.surisuri.trafficgate.common.tenant.TenantContext;
import per.surisuri.trafficgate.domain.queue.GateInstanceReportPort;
import per.surisuri.trafficgate.domain.queue.GateInstanceSnapshot;

import java.util.List;

/**
 * 현재 테넌트에 보고한 Gate 인스턴스 목록을 조회한다.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-08
 */
@Service
public class GateInstanceService
{
	/**
	 * Gate 인스턴스 보고 저장소 계약.
	 */
	private final GateInstanceReportPort reports;

	/**
	 * Gate 보고 조회 서비스를 구성한다.
	 *
	 * @param reports Gate 보고 저장소
	 */
	public GateInstanceService(GateInstanceReportPort reports)
	{
		this.reports = reports;
	}

	/**
	 * 제한된 Gate 보고 목록이다.
	 *
	 * @param instances 최근 보고 최대 50건
	 * @param truncated 조회 제한을 넘어 표시하지 않은 보고 존재 여부
	 * @author changyeob lee(surisuri)
	 * @version 1.0 2026-11-08
	 */
	public record Page(List<GateInstanceSnapshot> instances,
	                   boolean truncated)
	{
	}

	/**
	 * @return 현재 테넌트가 보고받은 Gate 목록과 생략 여부
	 */
	public Page list()
	{
		List<GateInstanceSnapshot> result = reports.list(TenantContext.requireTenantId());
		return new Page(List.copyOf(result.subList(0, Math.min(result.size(), 50))), result.size() > 50);
	}
}
