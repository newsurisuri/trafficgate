/*
 * @(#)PresenceLeasePort.java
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

import java.util.UUID;

/**
 * 대상별 잠금 안에서 여러 Gate의 연결 리스를 기록한다.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-04
 */
public interface PresenceLeasePort
{
	/**
	 * 현재 입장에 새 연결 리스를 기록한다.
	 *
	 * @param tenant       현재 테넌트 식별자
	 * @param target       대상 식별자
	 * @param admissionId  입장 식별자
	 * @param epoch        입장 세대
	 * @param connectionId 새 연결 식별자
	 * @param leaseSeconds 리스 유효 시간(초)
	 * @throws IllegalStateException 연결을 생성할 수 없는 경우
	 */
	void open(String tenant, String target, UUID admissionId, long epoch, UUID connectionId, int leaseSeconds);

	/**
	 * 기존 연결 리스의 기한을 갱신한다.
	 *
	 * @param tenant       현재 테넌트 식별자
	 * @param target       대상 식별자
	 * @param admissionId  입장 식별자
	 * @param epoch        입장 세대
	 * @param connectionId 연결 식별자
	 * @param leaseSeconds 리스 유효 시간(초)
	 * @return 연결이 갱신되면 {@code true}
	 */
	boolean renew(String tenant, String target, UUID admissionId, long epoch, UUID connectionId, int leaseSeconds);

	/**
	 * 유효한 연결 리스를 제거하고 조건에 맞는 입장의 연결 관측 시각을 갱신한다.
	 *
	 * @param tenant       현재 테넌트 식별자
	 * @param target       대상 식별자
	 * @param admissionId  입장 식별자
	 * @param epoch        입장 세대
	 * @param connectionId 연결 식별자
	 * @return 연결이 제거되면 {@code true}
	 */
	boolean close(String tenant, String target, UUID admissionId, long epoch, UUID connectionId);
}
