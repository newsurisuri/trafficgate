/*
 * @(#)WaitingConnectionLeaseMapper.java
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

import java.util.List;

/**
 * 대기 연결의 조건부 생성 및 일괄 갱신.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-08
 */
@Mapper
public interface WaitingConnectionLeaseMapper
{
	/**
	 * 현재 대기 항목에 연결 리스를 생성한다.
	 *
	 * @param tenant       테넌트 식별자
	 * @param target       대상 식별자
	 * @param entryId      대기 항목 식별자
	 * @param epoch        대기열 세대
	 * @param connectionId 새 연결 식별자
	 * @param seconds      리스 유효 시간(초)
	 * @return 생성된 행 수
	 */
	int open(@Param("tenant") String tenant, @Param("target") String target, @Param("entryId") String entryId,
			 @Param("epoch") long epoch, @Param("connectionId") String connectionId, @Param("seconds") int seconds);

	/**
	 * 만료되지 않은 현재 대기 연결의 리스를 일괄 갱신한다.
	 *
	 * @param tenant      테넌트 식별자
	 * @param target      대상 식별자
	 * @param epoch       대기열 세대
	 * @param connections 갱신할 대기 항목과 연결 식별자 목록
	 * @param seconds     연장할 리스 유효 시간(초)
	 * @return 실제 갱신된 연결 식별자 목록
	 */
	List<String> renew(@Param("tenant") String tenant, @Param("target") String target, @Param("epoch") long epoch,
					   @Param("connections") List<WaitingConnectionLeaseParameter> connections,
					   @Param("seconds") int seconds);

	/**
	 * 지정된 연결의 종료 시각을 기록한다.
	 *
	 * @param tenant       테넌트 식별자
	 * @param target       대상 식별자
	 * @param entryId      대기 항목 식별자
	 * @param epoch        대기열 세대
	 * @param connectionId 종료할 연결 식별자
	 * @return 종료 표시를 갱신한 행 수
	 */
	int close(@Param("tenant") String tenant, @Param("target") String target, @Param("entryId") String entryId,
			  @Param("epoch") long epoch, @Param("connectionId") String connectionId);

	/**
	 * 현재 대기 항목에 속하지 않는 기한 지난 연결 기록을 제한된 수만큼 삭제한다.
	 *
	 * @param tenant 테넌트 식별자
	 * @param target 대상 식별자
	 * @param epoch  현재 대기열 세대
	 * @param limit  삭제할 최대 행 수
	 * @return 삭제된 행 수
	 */
	int pruneInactive(@Param("tenant") String tenant, @Param("target") String target, @Param("epoch") long epoch,
					  @Param("limit") int limit);

	/**
	 * 현재 대기의 기한 지난 리스 종료 기준을 압축하고 원본을 삭제한다.
	 *
	 * @param tenant 테넌트 식별자
	 * @param target 대상 식별자
	 * @param epoch  현재 대기열 세대
	 * @param limit  압축할 최대 행 수
	 * @return 삭제된 원본 행 수
	 */
	int compactWaiting(@Param("tenant") String tenant, @Param("target") String target, @Param("epoch") long epoch,
					   @Param("limit") int limit);

	/**
	 * 현재 대기 항목에 속하지 않는 압축 기준을 제한된 수만큼 삭제한다.
	 *
	 * @param tenant 테넌트 식별자
	 * @param target 대상 식별자
	 * @param epoch  현재 대기열 세대
	 * @param limit  삭제할 최대 행 수
	 * @return 삭제된 압축 기준 행 수
	 */
	int pruneInactiveCheckpoints(@Param("tenant") String tenant, @Param("target") String target,
								 @Param("epoch") long epoch, @Param("limit") int limit);
}
