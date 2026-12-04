/*
 * @(#)QueueMapper.java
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
 * 테넌트별 대기열 상태와 outbox를 조회·변경하는 MyBatis 매퍼이다.
 * 호출자는 테넌트 문맥을 검증하고 필요한 트랜잭션과 대상 잠금을 확보해야 한다.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-03
 */
@Mapper
public interface QueueMapper
{
	/**
	 * 대상 행을 배타적으로 잠그고 현재 설정과 건강 정보를 조회한다.
	 *
	 * @param tenant 검증된 테넌트 식별자
	 * @param target 대상 식별자
	 * @return 대상 행; 존재하지 않으면 null
	 */
	QueueGuardRow lock(@Param("tenant") String tenant, @Param("target") String target);

	/**
	 * 대상 행을 공유 잠금으로 보호하고 현재 설정과 건강 정보를 조회한다.
	 *
	 * @param tenant 검증된 테넌트 식별자
	 * @param target 대상 식별자
	 * @return 대상 행; 존재하지 않으면 null
	 */
	QueueGuardRow share(@Param("tenant") String tenant, @Param("target") String target);

	/**
	 * 대상이 지정 세대에서 실행 중이며 DB 시각 기준 건강 확인이 유효한지 검사한다.
	 *
	 * @param tenant 검증된 테넌트 식별자
	 * @param target 대상 식별자
	 * @param epoch  확인할 대기열 세대
	 * @return 모든 조건을 만족하면 true; 대상이 없거나 조건을 만족하지 않으면 false
	 */
	boolean healthy(@Param("tenant") String tenant, @Param("target") String target, @Param("epoch") long epoch);

	/**
	 * 방문자의 대기·예약·입장 중인 항목을 조회한다.
	 *
	 * @param tenant  검증된 테넌트 식별자
	 * @param target  대상 식별자
	 * @param visitor 방문자 식별자
	 * @param epoch   조회할 대기열 세대
	 * @return 유효 항목 행; 없으면 null
	 */
	QueueItemRow live(@Param("tenant") String tenant, @Param("target") String target, @Param("visitor") String visitor,
					  @Param("epoch") long epoch);

	/**
	 * 대기 순번이 가장 빠른 항목을 조회한다.
	 *
	 * @param tenant 검증된 테넌트 식별자
	 * @param target 대상 식별자
	 * @param epoch  조회할 대기열 세대
	 * @return 선두 대기 항목 행; 대기자가 없으면 null
	 */
	QueueItemRow head(@Param("tenant") String tenant, @Param("target") String target, @Param("epoch") long epoch);

	/**
	 * 순번 기준으로 제한된 대기 페이지를 조회한다.
	 *
	 * @param tenant        테넌트 식별자
	 * @param target        대상 식별자
	 * @param epoch         대기열 세대
	 * @param afterSequence 마지막 순번
	 * @param limit         최대 항목 수
	 * @return 순번순 항목 행
	 */
	List<QueueItemRow> waitingPage(@Param("tenant") String tenant, @Param("target") String target,
								   @Param("epoch") long epoch, @Param("afterSequence") long afterSequence,
								   @Param("limit") int limit);

	/**
	 * 대기 선두, 기한이 도래한 정리 작업과 승격에 사용할 빈자리를 한 번에 조회한다.
	 * 대기 선두가 없으면 빈자리 표시도 false이다.
	 *
	 * @param tenant   검증된 테넌트 식별자
	 * @param target   대상 식별자
	 * @param epoch    조회할 대기열 세대
	 * @param capacity 빈자리 계산에 사용할 정원; 1 이상이어야 한다
	 * @return 선두 식별자와 기한 도래·정원 상태를 담은 행
	 */
	QueueHealthSnapshotRow healthSnapshot(@Param("tenant") String tenant, @Param("target") String target,
										  @Param("epoch") long epoch, @Param("capacity") int capacity);

	/**
	 * 기준 순번보다 앞선 대기 인원을 센다.
	 *
	 * @param tenant   검증된 테넌트 식별자
	 * @param target   대상 식별자
	 * @param epoch    조회할 대기열 세대
	 * @param sequence 기준 대기 순번
	 * @return 기준 순번보다 앞선 WAITING 항목 수
	 */
	long waitingAhead(@Param("tenant") String tenant, @Param("target") String target, @Param("epoch") long epoch,
					  @Param("sequence") long sequence);

	/**
	 * 지정 세대의 대기 인원을 센다.
	 *
	 * @param tenant 검증된 테넌트 식별자
	 * @param target 대상 식별자
	 * @param epoch  조회할 대기열 세대
	 * @return WAITING 항목 수
	 */
	long waitingCount(@Param("tenant") String tenant, @Param("target") String target, @Param("epoch") long epoch);

	/**
	 * 지정한 방문자들의 유효 항목과 대기 순위를 일괄 조회한다.
	 *
	 * @param tenant   검증된 테넌트 식별자
	 * @param target   대상 식별자
	 * @param epoch    조회할 대기열 세대
	 * @param visitors 조회할 방문자 식별자 목록; 비어 있지 않아야 한다
	 * @return 대기·예약·입장 항목의 상태 행 목록; 없으면 빈 목록
	 */
	List<QueueVisitorStatusRow> visitorStatuses(@Param("tenant") String tenant, @Param("target") String target,
												@Param("epoch") long epoch, @Param("visitors") List<String> visitors);

	/**
	 * 최근 예약 시각부터 조회 시각까지 경과한 시간을 조회한다.
	 *
	 * @param tenant 검증된 테넌트 식별자
	 * @param target 대상 식별자
	 * @param epoch  조회할 대기열 세대
	 * @return 최근 15분 이내 예약의 경과 시간(밀리초); 최근순 최대 32개
	 */
	List<Long> recentPromotionAges(@Param("tenant") String tenant, @Param("target") String target,
								   @Param("epoch") long epoch);

	/**
	 * 현재 정원, 예약 수 및 정렬된 활성 만료 분포를 SQL 문 하나로 조회한다.
	 *
	 * @param tenant 검증된 테넌트 식별자
	 * @param target 대상 식별자
	 * @param epoch  현재 대기열 세대
	 * @return 집계된 ETA 스냅샷 조회 결과 행
	 */
	List<QueueEtaSnapshotRow> etaSnapshot(@Param("tenant") String tenant, @Param("target") String target,
										  @Param("epoch") long epoch);

	/**
	 * 지정 세대의 예약 및 입장 인원을 센다.
	 *
	 * @param tenant 검증된 테넌트 식별자
	 * @param target 대상 식별자
	 * @param epoch  조회할 대기열 세대
	 * @return RESERVED와 ACTIVE 항목의 합계
	 */
	long occupied(@Param("tenant") String tenant, @Param("target") String target, @Param("epoch") long epoch);

	/**
	 * 실행 중인 대상의 작업 순번과 대기 순번을 증가시킨다.
	 *
	 * @param tenant         검증된 테넌트 식별자
	 * @param target         잠긴 대상 식별자
	 * @param epoch          변경할 대기열 세대
	 * @param queueIncrement 대기 순번 증가량; 작업 순번은 별도로 1 증가한다
	 * @return 조건에 맞아 변경된 대상 행 수
	 */
	int advance(@Param("tenant") String tenant, @Param("target") String target, @Param("epoch") long epoch,
				@Param("queueIncrement") int queueIncrement);

	/**
	 * 새 대기 항목과 최초 연결 관찰 기준 시각을 저장한다.
	 *
	 * @param tenant   검증된 테넌트 식별자
	 * @param target   대상 식별자
	 * @param visitor  방문자 식별자
	 * @param id       새 대기 항목의 UUID 문자열
	 * @param epoch    저장할 대기열 세대
	 * @param sequence 부여할 대기 순번
	 * @return 생성된 대기 항목 행 수
	 */
	int insertEntry(@Param("tenant") String tenant, @Param("target") String target, @Param("visitor") String visitor,
					@Param("id") String id, @Param("epoch") long epoch, @Param("sequence") long sequence);

	/**
	 * 대기 항목을 예약으로 전환하고 DB 시각 기준 15초의 claim 기한을 설정한다.
	 *
	 * @param tenant 검증된 테넌트 식별자
	 * @param target 대상 식별자
	 * @param id     예약할 대기 항목의 UUID 문자열
	 * @param epoch  변경할 대기열 세대
	 * @return 대기 상태에서 예약으로 변경된 행 수
	 */
	int reserve(@Param("tenant") String tenant, @Param("target") String target, @Param("id") String id,
				@Param("epoch") long epoch);

	/**
	 * 건강하고 동기화된 대상을 잠근 상태에서 지정 대기 항목을 만료하고 EXPIRE outbox 작업을 기록한다.
	 * 연결 상태와 유예 시간에 따른 만료 자격 검증은 호출자의 책임이다.
	 *
	 * @param tenant                    검증된 테넌트 식별자
	 * @param target                    대상 식별자
	 * @param id                        만료할 대기 항목의 UUID 문자열
	 * @param epoch                     변경할 대기열 세대
	 * @param queueSequence             만료할 항목의 대기 순번
	 * @param previousOperationSequence 대상에서 확인한 이전 작업 순번
	 * @param operationId               생성할 outbox 작업의 UUID 문자열
	 * @param digest                    작업 내용의 무결성 검증값
	 * @return 생성된 EXPIRE outbox 행 수; 조건이 맞지 않으면 0
	 */
	int expireWaiting(@Param("tenant") String tenant, @Param("target") String target, @Param("id") String id,
					  @Param("epoch") long epoch, @Param("queueSequence") long queueSequence,
					  @Param("previousOperationSequence") long previousOperationSequence,
					  @Param("operationId") String operationId, @Param("digest") String digest);

	/**
	 * Redis 반영을 위한 outbox 작업을 저장한다.
	 *
	 * @param tenant    검증된 테넌트 식별자
	 * @param target    대상 식별자
	 * @param id        생성할 작업의 UUID 문자열
	 * @param entryId   작업 대상 대기 항목의 UUID 문자열
	 * @param epoch     작업이 속한 대기열 세대
	 * @param sequence  부여할 작업 순번
	 * @param operation 작업 종류
	 * @param digest    작업 내용의 무결성 검증값
	 * @return 생성된 outbox 행 수
	 */
	int insertOperation(@Param("tenant") String tenant, @Param("target") String target, @Param("id") String id,
						@Param("entryId") String entryId, @Param("epoch") long epoch, @Param("sequence") long sequence,
						@Param("operation") String operation, @Param("digest") String digest);

	/**
	 * 지정 세대에서 작업 순번이 가장 빠른 미처리 outbox를 조회한다.
	 *
	 * @param tenant 검증된 테넌트 식별자
	 * @param target 대상 식별자
	 * @param epoch  조회할 대기열 세대
	 * @return 미처리 작업 행; 없으면 null
	 */
	QueueOperationRow pending(@Param("tenant") String tenant, @Param("target") String target,
							  @Param("epoch") long epoch);

	/**
	 * 지정한 미처리 outbox 작업을 완료 상태로 변경한다.
	 *
	 * @param tenant   검증된 테넌트 식별자
	 * @param target   대상 식별자
	 * @param id       완료할 작업의 UUID 문자열
	 * @param epoch    작업이 속한 대기열 세대
	 * @param sequence 완료할 작업 순번
	 * @return 완료 상태로 변경된 작업 행 수
	 */
	int complete(@Param("tenant") String tenant, @Param("target") String target, @Param("id") String id,
				 @Param("epoch") long epoch, @Param("sequence") long sequence);

	/**
	 * 이전 적용 순번이 연속할 때 대상의 Redis 반영 순번을 갱신한다.
	 *
	 * @param tenant   검증된 테넌트 식별자
	 * @param target   대상 식별자
	 * @param epoch    변경할 대기열 세대
	 * @param sequence 새로 적용할 작업 순번
	 * @return 순번이 갱신된 대상 행 수; 상태나 이전 순번이 맞지 않으면 0
	 */
	int updateWatermark(@Param("tenant") String tenant, @Param("target") String target, @Param("epoch") long epoch,
						@Param("sequence") long sequence);
}
