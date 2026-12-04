/*
 * @(#)TargetGuardAssemblerTest.java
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
import per.surisuri.trafficgate.domain.queue.TargetGuard;

import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * 대상 상태 조회 결과의 도메인 변환을 검증한다.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-04
 */
class TargetGuardAssemblerTest
{
	/**
	 * 알 수 없는 DB 상태와 누락된 도메인 상태를 거부하는지 검증한다.
	 */
	@Test
	void rejectsUnknownDatabaseStateAndMissingDomainState()
	{
		var row = new TargetGuardRow("tenant", "target", "UNKNOWN", 1, 10);
		assertThatThrownBy(() -> TargetGuardAssembler.toDomain(row)).isInstanceOf(IllegalArgumentException.class);
		assertThatThrownBy(() -> new TargetGuard("tenant", "target", null, 1, 10)).isInstanceOf(
				IllegalArgumentException.class);
	}
}
