/*
 * @(#)AdminTargetServiceRedactionTest.java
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

import org.junit.jupiter.api.Test;
import tools.jackson.databind.ObjectMapper;

import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 관리자 응답의 문자열 표현과 실제 JSON 직렬화를 확인한다.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-09
 */
class AdminTargetServiceRedactionTest
{
	/**
	 * 시험 요청과 응답의 JSON 처리기.
	 */
	private final ObjectMapper json = new ObjectMapper();

	/**
	 * 직접 및 중첩 문자열에서 자격을 가리면서 JSON 필드는 유지하는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void redactsCredentialsInDirectAndNestedStringRepresentationsButKeepsJsonFields() throws Exception
	{
		String waitingUrl = "https://gate.example/waiting?route=synthetic-route";
		String secret = "synthetic-service-secret";
		var target = new AdminTargetService.TargetView("target", 10, 100, false, 60, 1, "RUNNING", true,
													   "https://target.example", UUID.randomUUID(), null, waitingUrl,
													   false, 30, 0, 0, null, null, null, 0, false);
		var created = new AdminTargetService.Created(target, "service", "key", secret);
		var issued = new AdminTargetService.IssuedKey("service", "key", secret);

		assertThat(target.toString()).contains("<redacted>").doesNotContain(waitingUrl);
		assertThat(created.toString()).contains("<redacted>").doesNotContain(secret, waitingUrl);
		assertThat(issued.toString()).contains("<redacted>").doesNotContain(secret);
		assertThat(new AdminTargetService.TargetList(java.util.List.of(target), false).toString()).doesNotContain(
				waitingUrl);
		assertThat(json.readTree(json.writeValueAsString(created)).path("serviceSecret").asText()).isEqualTo(secret);
		assertThat(json.readTree(json.writeValueAsString(created)).path("target").path("waitingUrl")
						   .asText()).isEqualTo(waitingUrl);
		assertThat(json.readTree(json.writeValueAsString(issued)).path("serviceSecret").asText()).isEqualTo(secret);
	}
}
