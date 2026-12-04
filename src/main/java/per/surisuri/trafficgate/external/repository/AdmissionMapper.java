/*
 * @(#)AdmissionMapper.java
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

/**
 * 입장 코드와 서비스 인증 조회 SQL.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-03
 */
@Mapper
public interface AdmissionMapper
{
	/**
	 * 지정 세대의 입장 항목을 조회한다.
	 *
	 * @param tenant 검증된 테넌트 식별자
	 * @param target 대상 식별자
	 * @param id     입장 항목의 UUID 문자열
	 * @param epoch  대기열 세대
	 * @return 입장 항목 행; 없으면 null
	 */
	AdmissionRow find(@Param("tenant") String tenant, @Param("target") String target, @Param("id") String id,
					  @Param("epoch") long epoch);

	/**
	 * 지정 세대의 입장 항목을 배타적으로 잠그고 조회한다.
	 *
	 * @param tenant 검증된 테넌트 식별자
	 * @param target 대상 식별자
	 * @param id     입장 항목의 UUID 문자열
	 * @param epoch  대기열 세대
	 * @return 잠긴 입장 항목 행; 없으면 null
	 */
	AdmissionRow findForUpdate(@Param("tenant") String tenant, @Param("target") String target, @Param("id") String id,
							   @Param("epoch") long epoch);

	/**
	 * 코드 해시로 입장 항목을 찾아 배타적으로 잠근다.
	 *
	 * @param tenant   검증된 테넌트 식별자
	 * @param target   대상 식별자
	 * @param codeHash 입장 코드 해시
	 * @param epoch    대기열 세대
	 * @return 잠긴 입장 항목 행; 없으면 null
	 */
	AdmissionRow findByCode(@Param("tenant") String tenant, @Param("target") String target,
							@Param("codeHash") String codeHash, @Param("epoch") long epoch);

	/**
	 * 활성 서비스 키를 공유 잠금으로 조회한다.
	 *
	 * @param tenant    검증된 테넌트 식별자
	 * @param target    대상 식별자
	 * @param serviceId 대상 서버 서비스 식별자
	 * @param keyId     서비스 키 식별자
	 * @return 서비스 비밀 해시; 활성 키가 없으면 null
	 */
	String serviceSecretHash(@Param("tenant") String tenant, @Param("target") String target,
							 @Param("serviceId") String serviceId, @Param("keyId") String keyId);

	/**
	 * 방문자가 소유한 유효 예약에 최초 입장 코드와 교환 기한을 기록한다.
	 *
	 * @param tenant          검증된 테넌트 식별자
	 * @param target          대상 식별자
	 * @param id              예약 항목의 UUID 문자열
	 * @param visitor         예약 소유 방문자 식별자
	 * @param epoch           대기열 세대
	 * @param codeHash        입장 코드 해시
	 * @param ciphertext      재전달할 코드의 암호문
	 * @param claimKeyHash    발급 요청 멱등 키의 해시
	 * @param exchangeSeconds 코드 교환 허용 시간(초)
	 * @return 코드 발급 정보를 기록한 행 수
	 */
	int claim(@Param("tenant") String tenant, @Param("target") String target, @Param("id") String id,
			  @Param("visitor") String visitor, @Param("epoch") long epoch, @Param("codeHash") String codeHash,
			  @Param("ciphertext") String ciphertext, @Param("claimKeyHash") String claimKeyHash,
			  @Param("exchangeSeconds") int exchangeSeconds);

	/**
	 * 코드 교환 기한 내 예약을 입장으로 변경하고 절대 이용 기한을 설정한다.
	 *
	 * @param tenant          검증된 테넌트 식별자
	 * @param target          대상 식별자
	 * @param id              예약 항목의 UUID 문자열
	 * @param epoch           대기열 세대
	 * @param serviceId       코드를 교환하는 서비스 식별자
	 * @param exchangeKeyHash 교환 요청 멱등 키의 해시
	 * @return 입장으로 전환된 행 수
	 */
	int exchange(@Param("tenant") String tenant, @Param("target") String target, @Param("id") String id,
				 @Param("epoch") long epoch, @Param("serviceId") String serviceId,
				 @Param("exchangeKeyHash") String exchangeKeyHash);

	/**
	 * 대상의 건강·동기화 상태와 요청 종류별 입장 자격을 검사한다.
	 *
	 * @param tenant      검증된 테넌트 식별자
	 * @param target      대상 식별자
	 * @param id          입장 항목의 UUID 문자열
	 * @param epoch       대기열 세대
	 * @param eligibility 검사할 자격 종류 이름
	 * @return 해당 자격을 만족하면 true; 항목이 없거나 조건이 맞지 않으면 false
	 */
	boolean eligible(@Param("tenant") String tenant, @Param("target") String target, @Param("id") String id,
					 @Param("epoch") long epoch, @Param("eligibility") String eligibility);

	/**
	 * 활성 입장을 종료 상태로 변경하고 코드 암호문을 제거한다.
	 *
	 * @param tenant 검증된 테넌트 식별자
	 * @param target 대상 식별자
	 * @param id     종료할 입장 항목의 UUID 문자열
	 * @param epoch  대기열 세대
	 * @return 종료 상태로 변경된 행 수
	 */
	int release(@Param("tenant") String tenant, @Param("target") String target, @Param("id") String id,
				@Param("epoch") long epoch);

	/**
	 * 건강한 대상의 기한이 지난 예약·입장을 만료한다.
	 *
	 * @param tenant 검증된 테넌트 식별자
	 * @param target 대상 식별자
	 * @param epoch  만료할 대기열 세대
	 * @return 만료 상태로 변경된 항목 행 수
	 */
	int expireDue(@Param("tenant") String tenant, @Param("target") String target, @Param("epoch") long epoch);

	/**
	 * 건강한 대상에서 더 이상 필요한 상태가 아닌 입장 연결 기록을 삭제한다.
	 *
	 * @param tenant 검증된 테넌트 식별자
	 * @param target 대상 식별자
	 * @return 삭제된 연결 기록 수
	 */
	int cleanupPresence(@Param("tenant") String tenant, @Param("target") String target);
}
