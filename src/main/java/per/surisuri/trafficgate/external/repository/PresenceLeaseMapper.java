/*
 * @(#)PresenceLeaseMapper.java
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

/**
 * 테넌트와 입장에 귀속된 연결 리스의 복합 생성·갱신·삭제.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-04
 */
@Mapper
public interface PresenceLeaseMapper
{
	/**
	 * 유효한 입장에 새 연결 리스를 생성한다.
	 *
	 * @param tenant     테넌트 식별자
	 * @param target     대상 식별자
	 * @param admission  UUID 형식의 입장 식별자
	 * @param epoch      입장 세대
	 * @param connection UUID 형식의 연결 식별자
	 * @param seconds    리스 유효 시간(초)
	 * @return 삽입된 행 수
	 */
	int open(@Param("tenant") String tenant, @Param("target") String target, @Param("admission") String admission,
			 @Param("epoch") long epoch, @Param("connection") String connection, @Param("seconds") int seconds);

	/**
	 * 유효한 입장에 속한 연결의 리스 기한을 갱신한다.
	 *
	 * @param tenant     테넌트 식별자
	 * @param target     대상 식별자
	 * @param admission  UUID 형식의 입장 식별자
	 * @param epoch      입장 세대
	 * @param connection UUID 형식의 연결 식별자
	 * @param seconds    리스 유효 시간(초)
	 * @return 갱신된 행 수
	 */
	int renew(@Param("tenant") String tenant, @Param("target") String target, @Param("admission") String admission,
			  @Param("epoch") long epoch, @Param("connection") String connection, @Param("seconds") int seconds);

	/**
	 * 기한이 지나지 않은 지정 연결 리스를 제거한다.
	 *
	 * @param tenant     테넌트 식별자
	 * @param target     대상 식별자
	 * @param admission  UUID 형식의 입장 식별자
	 * @param epoch      입장 세대
	 * @param connection UUID 형식의 연결 식별자
	 * @return 삭제된 행 수
	 */
	int close(@Param("tenant") String tenant, @Param("target") String target, @Param("admission") String admission,
			  @Param("epoch") long epoch, @Param("connection") String connection);

	/**
	 * 연결 중단 유예가 설정된 활성 입장의 마지막 관측 시각을 갱신한다.
	 *
	 * @param tenant    테넌트 식별자
	 * @param target    대상 식별자
	 * @param admission UUID 형식의 입장 식별자
	 * @param epoch     입장 세대
	 * @return 갱신된 행 수
	 */
	int touch(@Param("tenant") String tenant, @Param("target") String target, @Param("admission") String admission,
			  @Param("epoch") long epoch);
}
