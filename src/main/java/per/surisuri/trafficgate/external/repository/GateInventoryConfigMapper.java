/*
 * @(#)GateInventoryConfigMapper.java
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

import java.util.List;

/**
 * 예상 Gate 구성과 변경 감사를 조회하고 조건부로 저장한다.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-08
 */
@Mapper
public interface GateInventoryConfigMapper
{
	/**
	 * 테넌트의 예상 Gate 구성을 조회한다.
	 *
	 * @param tenant 대상 테넌트
	 * @return 구성 행 또는 구성이 없는 경우 {@code null}
	 */
	GateInventoryConfigRow find(@Param("tenant") String tenant);

	/**
	 * 예상 버전이 일치하면 구성을 변경하고 같은 SQL 문에서 감사를 기록한다.
	 *
	 * @param tenant          대상 테넌트
	 * @param expectedVersion 이전 버전; 최초 생성 시 0
	 * @param slots           JSON 형식의 예상 배포 슬롯
	 * @param eventId         UUID 형식의 감사 식별자
	 * @return 삽입된 감사 행 수; 버전 불일치 시 0
	 */
	int save(@Param("tenant") String tenant, @Param("expectedVersion") long expectedVersion,
			 @Param("slots") String slots, @Param("eventId") String eventId);

	/**
	 * 지정 버전보다 이전의 변경 감사를 버전 내림차순으로 최대 21건 조회한다.
	 *
	 * @param tenant        대상 테넌트
	 * @param beforeVersion 상한 버전; {@code null}이면 최신부터 조회
	 * @return 감사 행 목록
	 */
	List<GateInventoryConfigAuditRow> audit(@Param("tenant") String tenant, @Param("beforeVersion") Long beforeVersion);
}
