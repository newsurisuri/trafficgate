/*
 * @(#)ClockSafetyMapper.java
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

import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;

import java.sql.Timestamp;

/**
 * 대상 잠금과 시각 복구 SQL이다. 호출자는 테넌트와 트랜잭션을 검증해야 한다.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-05
 */
@Mapper
public interface ClockSafetyMapper
{
	/**
	 * 시각 이상으로 차단된 대상 행을 잠그고 사건을 조회한다.
	 *
	 * @param tenant 검증된 테넌트 식별자
	 * @param target 대상 식별자
	 * @return 차단 사건 행; 대상이 차단 상태가 아니거나 없으면 null
	 */
	ClockIncidentRow lock(@Param("tenant") String tenant, @Param("target") String target);

	/**
	 * 현재 데이터베이스 시각을 조회한다.
	 *
	 * @return DB가 관측한 시각
	 */
	Timestamp databaseTime();

	/**
	 * 마지막 확인 시점에 유효했던 예약 기한과 입장 연결 확인 시각을 보정한다.
	 * 입장의 절대 이용 기한은 변경하지 않는다.
	 *
	 * @param tenant  검증된 테넌트 식별자
	 * @param target  잠긴 대상 식별자
	 * @param epoch   보정할 세대
	 * @param checked 이상 전 마지막 확인 시각
	 * @param millis  추가할 시간(밀리초)
	 * @return UPDATE 조건에 일치한 예약·입장 행 수
	 */
	int shiftEntries(@Param("tenant") String tenant, @Param("target") String target, @Param("epoch") long epoch,
					 @Param("checked") Timestamp checked, @Param("millis") long millis);

	/**
	 * 마지막 확인 시점에 유예 시간이 남아 있던 입장 연결의 리스 기한을 보정한다.
	 *
	 * @param tenant  검증된 테넌트 식별자
	 * @param target  잠긴 대상 식별자
	 * @param epoch   보정할 세대
	 * @param checked 이상 전 마지막 확인 시각
	 * @param millis  추가할 시간(밀리초)
	 * @return 변경된 입장 연결 리스 행 수
	 */
	int shiftConnections(@Param("tenant") String tenant, @Param("target") String target, @Param("epoch") long epoch,
						 @Param("checked") Timestamp checked, @Param("millis") long millis);

	/**
	 * 현재 대기 항목의 연결 리스 기한을 보정한다.
	 *
	 * @param tenant 검증된 테넌트 식별자
	 * @param target 잠긴 대상 식별자
	 * @param epoch  보정할 세대
	 * @param millis 추가할 시간(밀리초)
	 * @return 변경된 대기 연결 리스 행 수
	 */
	int shiftWaitingConnections(@Param("tenant") String tenant, @Param("target") String target,
								@Param("epoch") long epoch, @Param("millis") long millis);

	/**
	 * 현재 대기 항목의 압축된 연결 종료 기준을 보정한다.
	 *
	 * @param tenant 검증된 테넌트 식별자
	 * @param target 잠긴 대상 식별자
	 * @param epoch  보정할 세대
	 * @param millis 추가할 시간(밀리초)
	 * @return 변경된 압축 기준 행 수
	 */
	int shiftWaitingCheckpoints(@Param("tenant") String tenant, @Param("target") String target,
								@Param("epoch") long epoch, @Param("millis") long millis);

	/**
	 * 현재 대기 항목에 기록된 최초 연결 전 기준 시각을 보정한다.
	 *
	 * @param tenant 검증된 테넌트 식별자
	 * @param target 잠긴 대상 식별자
	 * @param epoch  보정할 세대
	 * @param millis 추가할 시간(밀리초)
	 * @return 기준 시각이 있어 변경된 대기 항목 행 수
	 */
	int shiftWaitingAnchors(@Param("tenant") String tenant, @Param("target") String target, @Param("epoch") long epoch,
							@Param("millis") long millis);

	/**
	 * 시각 이상 복구의 감사 기록을 저장한다.
	 *
	 * @param id       감사 기록의 UUID 문자열
	 * @param tenant   검증된 테넌트 식별자
	 * @param target   대상 식별자
	 * @param incident 복구할 시각 이상 사건의 UUID 문자열
	 * @param checked  이상 전 마지막 확인 시각
	 * @param blocked  시각 이상 차단 시각
	 * @param resumed  복구 기준 DB 시각
	 * @param previous 차단 전 대상 상태 이름
	 * @param millis   보정한 시간(밀리초)
	 * @return 생성된 감사 기록 행 수
	 */
	int audit(@Param("id") String id, @Param("tenant") String tenant, @Param("target") String target,
			  @Param("incident") String incident, @Param("checked") Timestamp checked,
			  @Param("blocked") Timestamp blocked, @Param("resumed") Timestamp resumed,
			  @Param("previous") String previous, @Param("millis") long millis);

	/**
	 * 사건과 시각 조건이 일치하는 대상을 차단 전 상태로 되돌린다. 건강 기한은 초기화한다.
	 *
	 * @param tenant   검증된 테넌트 식별자
	 * @param target   대상 식별자
	 * @param incident 복구할 시각 이상 사건의 UUID 문자열
	 * @param resumed  복구 기준 DB 시각
	 * @return 이전 상태로 변경된 대상 행 수
	 */
	int resume(@Param("tenant") String tenant, @Param("target") String target, @Param("incident") String incident,
			   @Param("resumed") Timestamp resumed);
}
