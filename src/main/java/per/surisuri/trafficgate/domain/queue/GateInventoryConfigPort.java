/*
 * @(#)GateInventoryConfigPort.java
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
package per.surisuri.trafficgate.domain.queue;

import java.util.List;
import java.util.Optional;
import java.util.UUID;

/**
 * 현재 테넌트의 예상 Gate 설정과 감사 이력을 관리한다.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-08
 */
public interface GateInventoryConfigPort
{
	/**
	 * 저장된 예상 Gate 설정을 조회한다.
	 *
	 * @param tenant 현재 문맥과 일치하는 테넌트 식별자
	 * @return 설정; 아직 저장되지 않았으면 빈 값
	 * @throws IllegalArgumentException 테넌트가 현재 문맥과 다른 경우
	 * @throws IllegalStateException    테넌트 문맥이 없는 경우
	 */
	Optional<GateInventoryConfiguration> find(String tenant);

	/**
	 * 예상 버전이 일치할 때 설정과 감사 기록을 저장한다.
	 *
	 * @param tenant          현재 문맥과 일치하는 테넌트 식별자
	 * @param expectedVersion 변경 전 예상 버전; 최초 생성은 0
	 * @param slots           저장할 예상 Gate 식별자 목록
	 * @param eventId         감사 이벤트 식별자
	 * @return 저장에 성공했으면 {@code true}, 버전이 맞지 않으면 {@code false}
	 * @throws IllegalArgumentException 테넌트가 현재 문맥과 다른 경우
	 * @throws IllegalStateException    테넌트 문맥이 없거나 목록 직렬화가 실패한 경우
	 */
	boolean save(String tenant, long expectedVersion, List<String> slots, UUID eventId);

	/**
	 * 지정 버전보다 이전인 감사 기록을 최신순으로 최대 21건 조회한다.
	 *
	 * @param tenant        현재 문맥과 일치하는 테넌트 식별자
	 * @param beforeVersion 미포함 상한 버전; 처음 조회할 때는 {@code null}
	 * @return 감사 기록 목록
	 * @throws IllegalArgumentException 테넌트가 현재 문맥과 다른 경우
	 * @throws IllegalStateException    테넌트 문맥이 없는 경우
	 */
	List<GateInventoryConfigAudit> audit(String tenant, Long beforeVersion);

	/**
	 * 가장 최근 감사 기록을 조회한다.
	 *
	 * @param tenant 현재 문맥과 일치하는 테넌트 식별자
	 * @return 감사 기록 목록
	 */
	default List<GateInventoryConfigAudit> audit(String tenant)
	{
		return audit(tenant, null);
	}
}
