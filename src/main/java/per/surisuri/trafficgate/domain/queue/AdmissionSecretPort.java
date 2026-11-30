/*
 * @(#)AdmissionSecretPort.java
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

/**
 * 일회용 입장 코드 생성, 비교 및 암호화.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-03
 */
public interface AdmissionSecretPort
{
	/**
	 * 입장 코드를 안전하게 암호화할 키가 준비되었는지 확인한다.
	 *
	 * @return 암호화 키를 사용할 수 있으면 {@code true}
	 */
	boolean isAvailable();

	/**
	 * 새로운 입장 코드를 생성한다.
	 *
	 * @return 무작위 입장 코드
	 */
	String newCode();

	/**
	 * 입장 코드를 비교용 다이제스트로 변환한다.
	 *
	 * @param value 원본 입장 코드
	 * @return 코드의 다이제스트
	 */
	String digest(String value);

	/**
	 * 저장된 다이제스트와 입력 코드가 일치하는지 확인한다.
	 *
	 * @param expectedDigest 저장된 비교용 다이제스트
	 * @param value          확인할 입장 코드
	 * @return 코드가 다이제스트와 일치하면 {@code true}
	 */
	boolean matches(String expectedDigest, String value);

	/**
	 * 입장 코드를 테넌트·대상·세대·항목에 묶어 암호화한다.
	 *
	 * @param value   암호화할 입장 코드
	 * @param tenant  테넌트 식별자
	 * @param target  대상 식별자
	 * @param epoch   대기열 세대
	 * @param entryId 대기 항목 식별자
	 * @return 암호화된 코드
	 */
	String seal(String value, String tenant, String target, long epoch, String entryId);

	/**
	 * 암호화 시 사용한 테넌트·대상·세대·항목을 확인하며 코드를 복호화한다.
	 *
	 * @param sealed  암호화된 코드
	 * @param tenant  테넌트 식별자
	 * @param target  대상 식별자
	 * @param epoch   대기열 세대
	 * @param entryId 대기 항목 식별자
	 * @return 복호화된 입장 코드
	 */
	String open(String sealed, String tenant, String target, long epoch, String entryId);
}
