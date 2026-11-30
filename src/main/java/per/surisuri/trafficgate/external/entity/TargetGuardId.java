/*
 * @(#)TargetGuardId.java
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
package per.surisuri.trafficgate.external.entity;

import jakarta.persistence.Column;
import jakarta.persistence.Embeddable;

import java.io.Serializable;
import java.util.Objects;

/**
 * 대상 기준 행의 테넌트별 복합 식별자.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-03
 */
@Embeddable
public class TargetGuardId
		implements Serializable
{
	/**
	 * 대상이 속한 테넌트 식별자다.
	 */
	@Column(name = "tenant_id", nullable = false, length = 128)
	private String tenantId;

	/**
	 * 대상 식별자다.
	 */
	@Column(name = "target_id", nullable = false, length = 128)
	private String targetId;

	/**
	 * JPA에서 사용할 기본 생성자다.
	 */
	protected TargetGuardId()
	{
	}

	/**
	 * @param tenantId 테넌트 식별자
	 * @param targetId 대상 식별자
	 */
	public TargetGuardId(String tenantId, String targetId)
	{
		this.tenantId = tenantId;
		this.targetId = targetId;
	}

	/**
	 * {@inheritDoc}
	 */
	@Override
	public boolean equals(Object other)
	{
		if(this == other)
		{
			return true;
		}
		if(!(other instanceof TargetGuardId that))
		{
			return false;
		}
		return Objects.equals(tenantId, that.tenantId) && Objects.equals(targetId, that.targetId);
	}

	/**
	 * {@inheritDoc}
	 */
	@Override
	public int hashCode()
	{
		return Objects.hash(tenantId, targetId);
	}
}
