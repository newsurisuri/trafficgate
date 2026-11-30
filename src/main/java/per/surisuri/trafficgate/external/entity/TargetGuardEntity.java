/*
 * @(#)TargetGuardEntity.java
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
import jakarta.persistence.EmbeddedId;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.Table;
import per.surisuri.trafficgate.domain.queue.ETargetGuardState;
import per.surisuri.trafficgate.domain.queue.TargetGuard;

/**
 * 대상별 정원과 복구 상태의 JPA 생성 모델.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-03
 */
@Entity
@Table(name = "target_guard")
public class TargetGuardEntity
{
	/**
	 * 테넌트와 대상의 복합 식별자.
	 */
	@EmbeddedId
	private TargetGuardId id;

	/**
	 * 대상 대기열의 처리 상태.
	 */
	@Column(nullable = false, length = 16)
	@Enumerated(EnumType.STRING)
	private ETargetGuardState state;

	/**
	 * 현재 대기열 세대.
	 */
	@Column(nullable = false)
	private long epoch;

	/**
	 * 동시 예약·입장 정원.
	 */
	@Column(nullable = false)
	private int capacity;

	/**
	 * 다음 대기 순번을 위한 순서 값.
	 */
	@Column(name = "next_queue_sequence", nullable = false)
	private long nextQueueSequence;

	/**
	 * Redis 투영에 반영된 작업 순번.
	 */
	@Column(name = "applied_sequence", nullable = false)
	private long appliedSequence;

	/**
	 * JPA에서 사용할 기본 생성자다.
	 */
	protected TargetGuardEntity()
	{
	}

	/**
	 * @param guard 생성할 도메인 상태
	 */
	public TargetGuardEntity(TargetGuard guard)
	{
		id = new TargetGuardId(guard.tenantId(), guard.targetId());
		state = guard.state();
		epoch = guard.epoch();
		capacity = guard.capacity();
		nextQueueSequence = 0;
		appliedSequence = 0;
	}
}
