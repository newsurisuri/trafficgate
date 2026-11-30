/*
 * @(#)TenantRecoveryPolicyPort.java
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
import java.util.UUID;

/**
 * 현재 테넌트의 Redis 복구 보호 정책을 관리한다.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-08
 */
public interface TenantRecoveryPolicyPort
{
	/**
	 * 활성 정책과 최근 감사 정보를 조회한다.
	 *
	 * @param tenant 현재 문맥과 일치하는 테넌트 식별자
	 * @return 정책; 활성화되지 않았으면 빈 값
	 * @throws IllegalArgumentException 테넌트가 현재 문맥과 다른 경우
	 * @throws IllegalStateException    테넌트 문맥이 없는 경우
	 */
	Optional<TenantRecoveryPolicy> find(String tenant);

	/**
	 * 복구 보호 정책을 활성화하고 결과를 반환한다.
	 *
	 * @param tenant  현재 문맥과 일치하는 테넌트 식별자
	 * @param eventId 감사 이벤트 식별자
	 * @return 활성화, 이미 활성화됨 또는 복구 진행 중 상태
	 * @throws IllegalArgumentException 테넌트가 현재 문맥과 다른 경우
	 * @throws IllegalStateException    테넌트 문맥이 없는 경우
	 */
	ETenantRecoveryActivation activate(String tenant, UUID eventId);
}
