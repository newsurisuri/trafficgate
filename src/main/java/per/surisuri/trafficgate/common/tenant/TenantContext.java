/*
 * @(#)TenantContext.java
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
package per.surisuri.trafficgate.common.tenant;

import java.util.Optional;

/**
 * 검증된 테넌트 식별자를 현재 실행 스레드에 보관한다.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-03
 */
public final class TenantContext
{
	/**
	 * 현재 스레드의 테넌트 식별자.
	 */
	private static final ThreadLocal<String> CURRENT = new ThreadLocal<>();

	/**
	 * 유틸리티 클래스의 인스턴스 생성을 막는다.
	 */
	private TenantContext()
	{
	}

	/**
	 * 검증된 테넌트 식별자를 설정한다. 호출자는 반드시 finally에서 정리해야 한다.
	 *
	 * @param tenantId 검증된 테넌트 식별자
	 * @throws IllegalArgumentException 식별자가 null이거나 공백인 경우; 기존 문맥도 제거된다
	 */
	public static void set(String tenantId)
	{
		CURRENT.remove();
		if(tenantId == null || tenantId.isBlank())
		{
			throw new IllegalArgumentException("tenantId must not be blank");
		}
		CURRENT.set(tenantId);
	}

	/**
	 * 현재 스레드의 테넌트 식별자를 반환한다.
	 *
	 * @return 현재 테넌트 식별자
	 * @throws IllegalStateException 식별자가 설정되지 않은 경우
	 */
	public static String requireTenantId()
	{
		String tenantId = CURRENT.get();
		if(tenantId == null)
		{
			throw new IllegalStateException("tenant context is required");
		}
		return tenantId;
	}

	/**
	 * 중첩된 내부 작업이 기존 스레드 문맥을 복원할 수 있도록 현재 값을 조회한다.
	 *
	 * @return 현재 테넌트 식별자; 설정되지 않았으면 빈 값
	 */
	public static Optional<String> currentTenantId()
	{
		return Optional.ofNullable(CURRENT.get());
	}

	/**
	 * 스레드에서 현재 테넌트를 제거한다.
	 */
	public static void clear()
	{
		CURRENT.remove();
	}
}
