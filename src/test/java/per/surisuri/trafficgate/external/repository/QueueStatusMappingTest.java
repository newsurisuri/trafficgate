/*
 * @(#)QueueStatusMappingTest.java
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

import org.junit.jupiter.api.Test;
import per.surisuri.trafficgate.domain.queue.EQueueStatus;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * 대기 상태 조회 결과의 매핑을 검증한다.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-04
 */
class QueueStatusMappingTest
{
	/**
	 * 기존 DB 상태 이름을 대기열과 입장 매핑에서 읽는지 검증한다.
	 */
	@Test
	void readsExistingDatabaseStatusNamesAcrossQueueAndAdmissionMappings()
	{
		for(EQueueStatus status : EQueueStatus.values())
		{
			String stored = status.name();
			assertThat(QueueAssembler.item(new QueueItemRow("entry", 1, stored)).status()).isEqualTo(status);
			assertThat(QueueAssembler.visitorStatus(new QueueVisitorStatusRow("visitor", "entry", stored, null))
							   .status()).isEqualTo(status);
			assertThat(AdmissionAssembler.toDomain(admissionRow(stored)).status()).isEqualTo(status);
		}
	}

	/**
	 * 알 수 없는 DB 상태 이름을 거부하는지 검증한다.
	 */
	@Test
	void rejectsUnknownDatabaseStatus()
	{
		assertThatThrownBy(() -> QueueAssembler.item(new QueueItemRow("entry", 1, "UNKNOWN"))).isInstanceOf(
				IllegalArgumentException.class);
		assertThatThrownBy(() -> QueueAssembler.visitorStatus(
				new QueueVisitorStatusRow("visitor", "entry", "UNKNOWN", null))).isInstanceOf(
				IllegalArgumentException.class);
		assertThatThrownBy(() -> AdmissionAssembler.toDomain(admissionRow("UNKNOWN"))).isInstanceOf(
				IllegalArgumentException.class);
	}

	/**
	 * 지정한 상태 이름의 입장 조회 행을 만든다.
	 *
	 * @param status DB 상태 이름
	 * @return 시험용 입장 조회 행
	 */
	private static AdmissionRow admissionRow(String status)
	{
		return new AdmissionRow("entry", "visitor", status, null, null, null, null, null, null, null, null, null);
	}
}
