/*
 * @(#)ClockSafetyPort.java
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
import java.util.Optional;

/**
 * 검증된 테넌트 문맥과 트랜잭션에서 시각 차단 상태와 복구 작업을 관리한다.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-05
 */
public interface ClockSafetyPort
{
	/**
	 * 시각 이상으로 차단된 대상과 사건을 잠그고 조회한다.
	 *
	 * @param tenant 현재 테넌트 식별자
	 * @param target 대상 식별자
	 * @return 차단 사건; 없으면 빈 값
	 */
	Optional<ClockIncident> lock(String tenant, String target);

	/**
	 * 현재 데이터베이스 시각을 조회한다.
	 *
	 * @return 데이터베이스가 관측한 시각
	 */
	Instant databaseTime();

	/**
	 * 마지막 확인 시점에 유효했던 예약 기한과 입장 연결 확인 시각을 보정한다.
	 * 입장의 절대 이용 기한은 변경하지 않는다.
	 *
	 * @param tenant    현재 테넌트 식별자
	 * @param target    잠긴 대상 식별자
	 * @param epoch     보정할 대기열 세대
	 * @param checkedAt 이상 전 마지막으로 확인된 DB 시각
	 * @param millis    추가할 시간(밀리초)
	 */
	void shiftEntries(String tenant, String target, long epoch, Instant checkedAt, long millis);

	/**
	 * 마지막 확인 시점에 유예 시간이 남아 있던 입장 연결 리스의 기한을 보정한다.
	 *
	 * @param tenant    현재 테넌트 식별자
	 * @param target    잠긴 대상 식별자
	 * @param epoch     보정할 대기열 세대
	 * @param checkedAt 이상 전 마지막으로 확인된 DB 시각
	 * @param millis    추가할 시간(밀리초)
	 */
	void shiftConnections(String tenant, String target, long epoch, Instant checkedAt, long millis);

	/**
	 * 현재 세대 대기 연결의 기준 기한을 차단 전 상대 시간에 맞춰 보정한다.
	 *
	 * @param tenant 현재 테넌트 식별자
	 * @param target 잠긴 대상 식별자
	 * @param epoch  보정할 대기열 세대
	 * @param millis 추가할 시간(밀리초)
	 */
	void shiftWaitingConnections(String tenant, String target, long epoch, long millis);

	/**
	 * 현재 대기 항목의 압축된 연결 종료 기준을 동일한 차단 구간만큼 보정한다.
	 *
	 * @param tenant 현재 테넌트 식별자
	 * @param target 잠긴 대상 식별자
	 * @param epoch  보정할 대기열 세대
	 * @param millis 추가할 시간(밀리초)
	 */
	void shiftWaitingCheckpoints(String tenant, String target, long epoch, long millis);

	/**
	 * 현재 세대 대기 항목의 최초 연결 전 기준 시각을 보정한다.
	 *
	 * @param tenant 현재 테넌트 식별자
	 * @param target 잠긴 대상 식별자
	 * @param epoch  보정할 대기열 세대
	 * @param millis 추가할 시간(밀리초)
	 */
	void shiftWaitingAnchors(String tenant, String target, long epoch, long millis);

	/**
	 * 복구 감사를 기록하고 일치하는 시각 차단 사건의 이전 상태로 되돌린다.
	 *
	 * @param tenant    현재 테넌트 식별자
	 * @param target    잠긴 대상 식별자
	 * @param incident  잠근 시각 이상 사건
	 * @param resumedAt 복구 기준 DB 시각
	 * @param millis    보정한 시간(밀리초)
	 * @throws IllegalStateException 감사 기록 또는 대상 상태 변경이 실패한 경우
	 */
	void resume(String tenant, String target, ClockIncident incident, Instant resumedAt, long millis);
}
