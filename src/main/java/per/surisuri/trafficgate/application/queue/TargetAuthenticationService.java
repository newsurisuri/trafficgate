/*
 * @(#)TargetAuthenticationService.java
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
import org.springframework.transaction.annotation.Transactional;
import per.surisuri.trafficgate.common.tenant.TenantContext;
import per.surisuri.trafficgate.domain.queue.AdmissionSecretPort;
import per.surisuri.trafficgate.domain.queue.AdmissionStatePort;
import per.surisuri.trafficgate.domain.queue.QueueStatePort;

/**
 * 테넌트와 대상에 귀속된 대상 서버 자격을 검증한다.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-03
 */
@Service
public class TargetAuthenticationService
{
	/**
	 * 대기열과 대상 상태 저장소 계약.
	 */
	private final QueueStatePort state;
	/**
	 * 입장 상태 저장소 계약.
	 */
	private final AdmissionStatePort admissions;
	/**
	 * 입장 코드 생성·암호화 계약.
	 */
	private final AdmissionSecretPort secrets;

	/**
	 * 대상과 서비스 자격 증명을 검증할 구성 요소를 연결한다.
	 *
	 * @param state      대상 상태 조회 포트
	 * @param admissions 대상 서버 자격 증명 조회 포트
	 * @param secrets    저장된 해시와 제공된 비밀 값을 비교하는 포트
	 */
	public TargetAuthenticationService(QueueStatePort state, AdmissionStatePort admissions, AdmissionSecretPort secrets)
	{
		this.state = state;
		this.admissions = admissions;
		this.secrets = secrets;
	}

	/**
	 * 현재 테넌트와 대상에 귀속된 서비스 자격 증명을 검증한다.
	 *
	 * @param target    접근할 대상 식별자
	 * @param serviceId 대상 서버 서비스 식별자
	 * @param keyId     사용할 자격 증명의 키 식별자
	 * @param secret    검증할 비밀 값; 로그에 기록하지 않는다
	 * @throws IllegalStateException         현재 테넌트 문맥이 없는 경우
	 * @throws TargetAuthenticationException 대상 또는 자격 증명이 없거나 비밀 값이 일치하지 않는 경우
	 */
	@Transactional(timeout = 5)
	public void authenticate(String target, String serviceId, String keyId, String secret)
	{
		String tenant = TenantContext.requireTenantId();
		state.share(tenant, target).orElseThrow(TargetAuthenticationException::new);
		String expected = admissions.serviceSecretHash(tenant, target, serviceId, keyId).orElseThrow(
				TargetAuthenticationException::new);
		if(!secrets.matches(expected, secret))
		{
			throw new TargetAuthenticationException();
		}
	}
}
