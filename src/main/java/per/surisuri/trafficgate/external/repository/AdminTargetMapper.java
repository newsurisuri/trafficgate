/*
 * @(#)AdminTargetMapper.java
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
import per.surisuri.trafficgate.domain.queue.AdminQueueStatus;
import per.surisuri.trafficgate.domain.queue.AdminServiceKey;

import java.sql.Timestamp;
import java.util.List;

/**
 * 현재 테넌트의 관리자 대상 설정·서비스 키·감사 정보를 처리하는 SQL 매퍼이다.
 * 호출자는 테넌트 문맥과 트랜잭션을 확인해야 한다.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-03
 */
@Mapper
public interface AdminTargetMapper
{
	/**
	 * 활성 경로가 있는 대상 설정을 식별자 순으로 조회한다.
	 *
	 * @param tenant 검증된 테넌트 식별자
	 * @param limit  최대 조회 행 수
	 * @return 대상 및 경로 설정 행 목록
	 */
	List<AdminTargetRow> list(@Param("tenant") String tenant, @Param("limit") int limit);

	/**
	 * 활성 경로 설정을 대상·경로 식별자 기준으로 최대 21개 조회한다.
	 *
	 * @param tenant        검증된 테넌트 식별자
	 * @param afterTarget   이전 페이지의 대상 식별자; 첫 페이지는 null
	 * @param afterRoute    이전 페이지의 경로 UUID 문자열; 첫 페이지는 null
	 * @param prefixPattern LIKE 이스케이프 처리가 적용된 접두어 패턴; 필터가 없으면 null
	 * @return 기준 뒤의 대상 설정 행 목록
	 */
	List<AdminTargetRow> listPage(@Param("tenant") String tenant, @Param("afterTarget") String afterTarget,
								  @Param("afterRoute") String afterRoute, @Param("prefixPattern") String prefixPattern);

	/**
	 * 활성 경로를 가진 대상의 시각 점검 상태를 조회한다.
	 *
	 * @param tenant 검증된 테넌트 식별자
	 * @return 대상별 시각 상태 행; 최대 1,000개
	 */
	List<AdminClockStatusRow> listClockStatuses(@Param("tenant") String tenant);

	/**
	 * 요청한 대상 중 활성 경로가 있는 대상의 시각 점검 상태를 조회한다.
	 *
	 * @param tenant    검증된 테넌트 식별자
	 * @param targetIds 조회할 대상 식별자 목록; 비어 있지 않아야 한다
	 * @return 대상별 시각 상태 행
	 */
	List<AdminClockStatusRow> listClockStatusesFor(@Param("tenant") String tenant,
												   @Param("targetIds") List<String> targetIds);

	/**
	 * 요청한 활성 대상의 현재 세대 대기·예약·입장 인원을 집계한다.
	 *
	 * @param tenant    검증된 테넌트 식별자
	 * @param targetIds 조회할 대상 식별자 목록; 비어 있지 않아야 한다
	 * @return 대상별 대기열 인원 집계
	 */
	List<AdminQueueStatus> listQueueStatusesFor(@Param("tenant") String tenant,
												@Param("targetIds") List<String> targetIds);

	/**
	 * 대상의 현재 세대 입장 기한과 기준 상태를 집계한다.
	 *
	 * @param tenant           검증된 테넌트 식별자
	 * @param target           대상 식별자
	 * @param route            활성 여부를 확인할 경로 UUID 문자열; 지정하지 않으면 null
	 * @param baselineSequence 집계에 포함할 최대 대기 순번; 지정하지 않으면 null
	 * @return 입장 기한 집계 행; 대상 또는 해당 활성 경로가 없으면 null
	 */
	AdminSessionDeadlineRow getSessionDeadlines(@Param("tenant") String tenant, @Param("target") String target,
												@Param("route") String route,
												@Param("baselineSequence") Long baselineSequence);

	/**
	 * 대상과 지정한 활성 경로를 배타적으로 잠그고 조회한다.
	 *
	 * @param tenant 검증된 테넌트 식별자
	 * @param target 대상 식별자
	 * @param route  활성 경로의 UUID 문자열
	 * @return 대상 설정 행; 일치하는 활성 경로가 없으면 null
	 */
	AdminTargetRow findLocked(@Param("tenant") String tenant, @Param("target") String target,
							  @Param("route") String route);

	/**
	 * 새 대상의 이용 시간·대기 상한·연결 중단 설정을 초기화한다.
	 *
	 * @param tenant              검증된 테넌트 식별자
	 * @param target              대상 식별자
	 * @param seconds             입장 이용 시간(초)
	 * @param maxWaiting          대기 상한 설정값
	 * @param waitingLimitEnabled 대기 상한 사용 여부
	 * @param presenceEnabled     연결 중단 후 입장 종료 기능 사용 여부
	 * @param presenceGrace       연결 중단 유예 시간(초)
	 * @return 변경된 대상 설정 행 수
	 */
	int setInitialLimits(@Param("tenant") String tenant, @Param("target") String target, @Param("seconds") int seconds,
						 @Param("maxWaiting") int maxWaiting, @Param("waitingLimitEnabled") boolean waitingLimitEnabled,
						 @Param("presenceEnabled") boolean presenceEnabled, @Param("presenceGrace") int presenceGrace);

	/**
	 * 대상의 공개 경로를 저장한다.
	 *
	 * @param tenant  검증된 테넌트 식별자
	 * @param target  대상 식별자
	 * @param route   생성할 경로의 UUID 문자열
	 * @param expires 경로 만료 시각
	 * @param landing 대상 페이지 주소
	 * @return 생성된 경로 행 수
	 */
	int route(@Param("tenant") String tenant, @Param("target") String target, @Param("route") String route,
			  @Param("expires") Timestamp expires, @Param("landing") String landing);

	/**
	 * 대상 서버의 서비스 키 해시를 저장한다.
	 *
	 * @param tenant  검증된 테넌트 식별자
	 * @param target  대상 식별자
	 * @param service 대상 서버 서비스 식별자
	 * @param key     서비스 키 식별자
	 * @param hash    서비스 비밀의 저장용 해시
	 * @return 생성된 키 행 수
	 */
	int serviceKey(@Param("tenant") String tenant, @Param("target") String target, @Param("service") String service,
				   @Param("key") String key, @Param("hash") String hash);

	/**
	 * 활성 서비스 키의 식별 정보를 키 식별자 순으로 조회한다.
	 *
	 * @param tenant 검증된 테넌트 식별자
	 * @param target 대상 식별자
	 * @param after  이전 페이지의 기준 키 식별자
	 * @param limit  최대 조회 행 수
	 * @return 기준 키 뒤의 활성 키 식별 정보 목록
	 */
	List<AdminServiceKey> listActiveServiceKeys(@Param("tenant") String tenant, @Param("target") String target,
												@Param("after") String after, @Param("limit") int limit);

	/**
	 * 대상의 서비스 키 관련 감사 이력을 최신순으로 조회한다.
	 *
	 * @param tenant 검증된 테넌트 식별자
	 * @param target 대상 식별자
	 * @param before 이전 페이지의 기준 이력 UUID 문자열; 첫 페이지는 null
	 * @param limit  최대 조회 행 수
	 * @return 기준보다 이전의 서비스 키 감사 이력 행 목록
	 */
	List<AdminServiceKeyAuditRow> listServiceKeyAudit(@Param("tenant") String tenant, @Param("target") String target,
													  @Param("before") String before, @Param("limit") int limit);

	/**
	 * 대상 서버의 활성 서비스 키를 폐기한다.
	 *
	 * @param tenant  검증된 테넌트 식별자
	 * @param target  대상 식별자
	 * @param service 서비스 식별자
	 * @param key     폐기할 키 식별자
	 * @return 폐기된 키 행 수
	 */
	int revokeServiceKey(@Param("tenant") String tenant, @Param("target") String target,
						 @Param("service") String service, @Param("key") String key);

	/**
	 * 활성 경로와 현재 대상 설정을 사용해 키 폐기 이력을 기록한다.
	 *
	 * @param id      감사 기록의 UUID 문자열
	 * @param tenant  검증된 테넌트 식별자
	 * @param target  대상 식별자
	 * @param route   활성 경로의 UUID 문자열
	 * @param service 폐기한 키의 서비스 식별자
	 * @param key     폐기한 키 식별자
	 * @return 생성된 감사 기록 행 수
	 */
	int auditKeyRevocation(@Param("id") String id, @Param("tenant") String tenant, @Param("target") String target,
						   @Param("route") String route, @Param("service") String service, @Param("key") String key);

	/**
	 * 예상 설정 버전이 일치하는 대상의 정원과 이용 정책을 변경한다.
	 *
	 * @param tenant              검증된 테넌트 식별자
	 * @param target              대상 식별자
	 * @param version             변경 전 예상 설정 버전
	 * @param capacity            새 입장 정원
	 * @param maxWaiting          대기 상한 설정값
	 * @param waitingLimitEnabled 대기 상한 사용 여부
	 * @param seconds             입장 이용 시간(초)
	 * @param presenceEnabled     연결 중단 후 입장 종료 기능 사용 여부
	 * @param presenceGrace       연결 중단 유예 시간(초)
	 * @return 변경된 대상 설정 행 수
	 */
	int updateGuard(@Param("tenant") String tenant, @Param("target") String target, @Param("version") long version,
					@Param("capacity") int capacity, @Param("maxWaiting") int maxWaiting,
					@Param("waitingLimitEnabled") boolean waitingLimitEnabled, @Param("seconds") int seconds,
					@Param("presenceEnabled") boolean presenceEnabled, @Param("presenceGrace") int presenceGrace);

	/**
	 * 지정한 활성 경로의 대상 페이지 주소를 변경한다.
	 *
	 * @param tenant  검증된 테넌트 식별자
	 * @param target  대상 식별자
	 * @param route   활성 경로의 UUID 문자열
	 * @param landing 대상 페이지 주소
	 * @return 변경된 경로 행 수
	 */
	int updateRoute(@Param("tenant") String tenant, @Param("target") String target, @Param("route") String route,
					@Param("landing") String landing);

	/**
	 * 활성 경로의 만료 시각이 제안한 시각보다 이르면 연장한다.
	 *
	 * @param tenant  검증된 테넌트 식별자
	 * @param target  대상 식별자
	 * @param route   활성 경로의 UUID 문자열
	 * @param expires 새 만료 시각
	 * @return 만료 시각이 연장된 경로 행 수
	 */
	int extendRouteExpiry(@Param("tenant") String tenant, @Param("target") String target, @Param("route") String route,
						  @Param("expires") Timestamp expires);
}
