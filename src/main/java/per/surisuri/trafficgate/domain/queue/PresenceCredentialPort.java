/*
 * @(#)PresenceCredentialPort.java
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

import java.time.Instant;
import java.util.UUID;

/**
 * 대상 페이지의 단기 연결 자격을 발급하고 서명을 확인한다.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-04
 */
public interface PresenceCredentialPort
{
	/**
	 * @return 자격 서명에 필요한 키가 설정되어 있으면 {@code true}
	 */
	boolean isAvailable();

	/**
	 * 대상 경로와 origin에 묶인 단기 연결 자격을 발급한다.
	 *
	 * @param route       대상 경로
	 * @param admissionId 입장 식별자
	 * @param epoch       입장 세대
	 * @param origin      허용할 대상 페이지 출처
	 * @param activeUntil 입장의 절대 만료 시각
	 * @return 발급된 자격과 만료 시각
	 */
	Issued issue(GateRoute route, UUID admissionId, long epoch, String origin, Instant activeUntil);

	/**
	 * 자격의 서명·기한·경로와 출처를 확인한다. 활성 입장 여부는 호출자가 별도로 확인한다.
	 *
	 * @param credential 검증할 연결 자격
	 * @param route      기대하는 대상 경로
	 * @param origin     기대하는 페이지 출처
	 * @return 검증된 입장 식별자와 세대 및 자격 만료 시각
	 */
	Claims verify(String credential, GateRoute route, String origin);

	/**
	 * 브라우저에 전달할 단기 비밀과 그 기한.
	 *
	 * @param credential 서명된 연결 자격
	 * @param expiresAt  자격 만료 시각
	 * @author changyeob lee(surisuri)
	 * @version 1.0 2026-11-04
	 */
	record Issued(String credential,
	              Instant expiresAt)
	{
		/**
		 * 민감한 자격을 가린 문자열을 반환한다.
		 *
		 * @return 민감정보가 가려진 문자열
		 */
		@Override
		public String toString()
		{
			return "Issued[credential=<redacted>, expiresAt=" + expiresAt + "]";
		}
	}

	/**
	 * 서명과 경계를 통과한 입장 식별자 및 복구 세대.
	 *
	 * @param admissionId 입장 식별자
	 * @param epoch       입장 세대
	 * @param expiresAt   자격 만료 시각
	 * @author changyeob lee(surisuri)
	 * @version 1.0 2026-11-04
	 */
	record Claims(UUID admissionId,
	              long epoch,
	              Instant expiresAt)
	{
	}
}
