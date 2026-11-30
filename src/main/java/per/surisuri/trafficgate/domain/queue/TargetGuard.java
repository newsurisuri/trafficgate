/*
 * @(#)TargetGuard.java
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
 * 대상별 대기열의 정원과 복구 상태.
 *
 * @param tenantId 대상이 속한 테넌트 식별자
 * @param targetId 대상 식별자
 * @param state    대상의 현재 처리 상태
 * @param epoch    대기열 세대
 * @param capacity 동시 예약·입장 정원
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-03
 */
public record TargetGuard(String tenantId,
                          String targetId,
                          ETargetGuardState state,
                          long epoch,
                          int capacity)
{
	/**
	 * 필수 식별자와 설정 값을 검증한다.
	 *
	 * @param tenantId 대상이 속한 테넌트 식별자
	 * @param targetId 대상 식별자
	 * @param state    대상의 현재 처리 상태
	 * @param epoch    대기열 세대
	 * @param capacity 동시 예약·입장 정원
	 * @throws IllegalArgumentException 식별자 또는 설정 값이 유효하지 않을 때
	 */
	public TargetGuard
	{
		if(tenantId == null || tenantId.isBlank() || targetId == null || targetId.isBlank())
		{
			throw new IllegalArgumentException("tenantId and targetId are required");
		}
		if(state == null)
		{
			throw new IllegalArgumentException("invalid target state");
		}
		if(epoch < 1 || capacity < 1)
		{
			throw new IllegalArgumentException("epoch and capacity must be positive");
		}
	}
}
