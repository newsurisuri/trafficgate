/*
 * @(#)AdmissionStatePort.java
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

import java.util.Optional;

/**
 * 잠긴 대상에 대한 입장 교환 데이터의 영속 계약.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-03
 */
public interface AdmissionStatePort
{
	/**
	 * 지정 세대의 입장 항목을 조회하고 필요하면 행을 잠근다.
	 *
	 * @param tenant 현재 테넌트 식별자
	 * @param target 대상 식별자
	 * @param id     입장 항목의 UUID 문자열
	 * @param epoch  조회할 대기열 세대
	 * @param lock   항목에 배타적 잠금을 적용할지 여부
	 * @return 조회한 입장 항목; 없으면 빈 값
	 */
	Optional<AdmissionRecord> find(String tenant, String target, String id, long epoch, boolean lock);

	/**
	 * 코드 해시로 입장 항목을 찾아 잠근다.
	 *
	 * @param tenant   현재 테넌트 식별자
	 * @param target   대상 식별자
	 * @param codeHash 조회할 입장 코드의 해시
	 * @param epoch    조회할 대기열 세대
	 * @return 조회한 입장 항목; 없으면 빈 값
	 */
	Optional<AdmissionRecord> findByCode(String tenant, String target, String codeHash, long epoch);

	/**
	 * 대상 서버의 활성 서비스 키 해시를 공유 잠금으로 조회한다.
	 *
	 * @param tenant    현재 테넌트 식별자
	 * @param target    대상 식별자
	 * @param serviceId 대상 서버 서비스 식별자
	 * @param keyId     서비스 키 식별자
	 * @return 활성 키의 비밀 해시; 없거나 폐기됐으면 빈 값
	 */
	Optional<String> serviceSecretHash(String tenant, String target, String serviceId, String keyId);

	/**
	 * 기한 내 예약에 코드와 재시도 정보를 최초로 기록한다.
	 *
	 * @param tenant          현재 테넌트 식별자
	 * @param target          대상 식별자
	 * @param id              예약 항목의 UUID 문자열
	 * @param visitor         예약 소유 방문자 식별자
	 * @param epoch           대기열 세대
	 * @param codeHash        발급 코드의 해시
	 * @param ciphertext      재전달을 위해 암호화한 코드
	 * @param claimKeyHash    요청 멱등 키의 해시
	 * @param exchangeSeconds 코드 교환 허용 시간(초)
	 * @return 최초 코드 발급 정보를 기록했으면 true; 예약 상태·소유자·기한이 맞지 않으면 false
	 */
	boolean claim(String tenant, String target, String id, String visitor, long epoch, String codeHash,
				  String ciphertext, String claimKeyHash, int exchangeSeconds);

	/**
	 * 교환 기한 내 예약을 입장으로 전환하고 대상 설정에 따른 이용 기한을 기록한다.
	 *
	 * @param tenant          현재 테넌트 식별자
	 * @param target          대상 식별자
	 * @param id              예약 항목의 UUID 문자열
	 * @param epoch           대기열 세대
	 * @param serviceId       코드를 교환한 서비스 식별자
	 * @param exchangeKeyHash 교환 요청 멱등 키의 해시
	 * @return 입장으로 전환했으면 true; 상태·세대·기한 조건이 맞지 않으면 false
	 */
	boolean exchange(String tenant, String target, String id, long epoch, String serviceId, String exchangeKeyHash);

	/**
	 * 대상의 건강·동기화 상태와 요청 종류별 입장 기한을 확인한다.
	 *
	 * @param tenant      현재 테넌트 식별자
	 * @param target      대상 식별자
	 * @param id          입장 항목의 UUID 문자열
	 * @param epoch       대기열 세대
	 * @param eligibility 확인할 코드 발급·입장·교환 재시도 자격
	 * @return 해당 요청에 필요한 조건을 모두 만족하면 true
	 */
	boolean eligible(String tenant, String target, String id, long epoch, EAdmissionEligibility eligibility);

	/**
	 * 입장 중인 항목을 종료 상태로 변경한다.
	 *
	 * @param tenant 현재 테넌트 식별자
	 * @param target 대상 식별자
	 * @param id     종료할 입장 항목의 UUID 문자열
	 * @param epoch  대기열 세대
	 * @return 입장 항목을 종료했으면 true; 대상 항목이 활성 상태가 아니면 false
	 */
	boolean release(String tenant, String target, String id, long epoch);

	/**
	 * 기한이 지난 예약·입장을 만료하고 불필요한 입장 연결 기록을 정리한다.
	 *
	 * @param tenant 현재 테넌트 식별자
	 * @param target 대상 식별자
	 * @param epoch  만료할 대기열 세대
	 * @return 만료된 예약·입장 항목 수; 연결 기록 삭제 수는 포함하지 않는다
	 */
	int expireDue(String tenant, String target, long epoch);
}
