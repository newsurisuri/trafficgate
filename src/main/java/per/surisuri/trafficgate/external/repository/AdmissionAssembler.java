/*
 * @(#)AdmissionAssembler.java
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

import per.surisuri.trafficgate.domain.queue.AdmissionRecord;
import per.surisuri.trafficgate.domain.queue.EQueueStatus;

import java.sql.Timestamp;
import java.time.Instant;

/**
 * 영속 조회 결과를 도메인 자료로 변환한다.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-03
 */
public final class AdmissionAssembler
{
	/**
	 * 유틸리티 클래스의 인스턴스 생성을 막는다.
	 */
	private AdmissionAssembler()
	{
	}

	/**
	 * 조회 행을 입장 도메인 자료로 변환한다.
	 *
	 * @param row 입장 조회 행
	 * @return 변환된 입장 기록
	 */
	public static AdmissionRecord toDomain(AdmissionRow row)
	{
		return new AdmissionRecord(row.id(), row.visitorId(), EQueueStatus.valueOf(row.status()),
								   instant(row.claimUntil()), instant(row.claimedAt()), instant(row.exchangeUntil()),
								   instant(row.activeUntil()), row.codeCiphertext(), row.claimKeyHash(),
								   row.exchangeKeyHash(), row.exchangeServiceId(), instant(row.exchangeResultUntil()));
	}

	/**
	 * DB 시각을 Instant로 변환한다.
	 *
	 * @param timestamp 변환할 DB 시각
	 * @return 변환된 시각, 입력이 null이면 null
	 */
	private static Instant instant(Timestamp timestamp)
	{
		return timestamp == null ? null : timestamp.toInstant();
	}
}
