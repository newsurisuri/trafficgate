/*
 * @(#)GateInstanceMapper.java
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
package per.surisuri.trafficgate.external.repository;

import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;
import per.surisuri.trafficgate.domain.queue.GateInstanceReport;

import java.util.List;

/**
 * Gate 인스턴스 보고를 저장하고 제한된 범위에서 조회한다.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-08
 */
@Mapper
public interface GateInstanceMapper
{
	/**
	 * 인스턴스 보고를 삽입하거나 기존 보고를 갱신한다.
	 *
	 * @param tenant   대상 테넌트
	 * @param report   보고 내용
	 * @param instance UUID 형식의 인스턴스 식별자
	 * @return 변경된 행 수
	 */
	int publish(@Param("tenant") String tenant, @Param("report") GateInstanceReport report,
				@Param("instance") String instance);

	/**
	 * 24시간이 지난 보고 중 잠그지 못한 행을 제외하고 최대 100건을 제거한다.
	 *
	 * @param tenant 대상 테넌트
	 * @return 삭제된 행 수
	 */
	int cleanup(@Param("tenant") String tenant);

	/**
	 * 최근 보고부터 최대 51건을 조회한다.
	 *
	 * @param tenant 대상 테넌트
	 * @return 인스턴스 보고 행 목록
	 */
	List<GateInstanceRow> list(@Param("tenant") String tenant);
}
