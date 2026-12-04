/*
 * @(#)QueueMaintenanceMapper.java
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
import java.util.List;

/**
 * 대상별 복구 SQL 매퍼.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-03
 */
@Mapper
public interface QueueMaintenanceMapper
{
	/**
	 * 테넌트의 대상 식별자를 순서대로 조회한다.
	 *
	 * @param tenant 검증된 테넌트 식별자
	 * @return 대상 식별자 목록
	 */
	List<String> targets(@Param("tenant") String tenant);

	/**
	 * 테넌트의 대상 식별자를 페이지 단위로 조회한다.
	 *
	 * @param tenant      검증된 테넌트 식별자
	 * @param afterTarget 이전 페이지의 마지막 대상 식별자
	 * @param limit       최대 조회 개수
	 * @return 기준 식별자 뒤의 대상 목록
	 */
	List<String> targetPage(@Param("tenant") String tenant, @Param("afterTarget") String afterTarget,
							@Param("limit") int limit);

	/**
	 * 테넌트별 무결성 검사 커서 행을 보장한다.
	 *
	 * @param tenant 테넌트 식별자
	 * @return 새 행을 생성했으면 1
	 */
	int insertIntegrityScanCursor(@Param("tenant") String tenant);

	/**
	 * 만료 또는 빈 잠금을 획득하고 커서 위치를 반환한다.
	 *
	 * @param tenant      테넌트 식별자
	 * @param ownerId     잠금 소유 식별자
	 * @param leaseMillis 소유권 유효 시간
	 * @return 잠금 획득 시 현재 커서; 획득하지 못하면 null
	 */
	String claimIntegrityScanCursor(@Param("tenant") String tenant, @Param("ownerId") String ownerId,
									@Param("leaseMillis") int leaseMillis);

	/**
	 * 소유한 커서 위치를 갱신하고 잠금을 해제한다.
	 *
	 * @param tenant      테넌트 식별자
	 * @param ownerId     잠금 소유 식별자
	 * @param afterTarget 완료한 페이지의 마지막 대상
	 * @return 갱신한 행 수
	 */
	int completeIntegrityScanCursor(@Param("tenant") String tenant, @Param("ownerId") String ownerId,
									@Param("afterTarget") String afterTarget);

	/**
	 * 실패한 실행의 잠금만 해제한다.
	 *
	 * @param tenant  테넌트 식별자
	 * @param ownerId 잠금 소유 식별자
	 * @return 갱신한 행 수
	 */
	int releaseIntegrityScanCursor(@Param("tenant") String tenant, @Param("ownerId") String ownerId);

	/**
	 * 건강 기한 또는 시각 확인이 임박한 처리 가능 대상을 조회한다.
	 *
	 * @param tenant      검증된 테넌트 식별자
	 * @param afterTarget 이전 페이지의 마지막 대상 식별자
	 * @param limit       최대 조회 개수
	 * @param leadMillis  건강 기한 전에 미리 조회할 시간(밀리초)
	 * @return 확인이 필요한 대상 식별자 목록
	 */
	List<String> healthCandidates(@Param("tenant") String tenant, @Param("afterTarget") String afterTarget,
								  @Param("limit") int limit, @Param("leadMillis") int leadMillis);

	/**
	 * 건강 확인 또는 대기열 유지보수 작업이 필요한 대상을 조회한다.
	 *
	 * @param tenant      대상 테넌트
	 * @param afterTarget 이전 페이지의 마지막 대상 식별자
	 * @param limit       최대 조회 개수
	 * @param leadMillis  건강 기한 전에 미리 조회할 시간(밀리초)
	 * @param autoPromote 자동 승격이 활성화되었는지 여부
	 * @return 다음 처리 대상의 식별자 목록
	 */
	List<String> workerCandidates(@Param("tenant") String tenant, @Param("afterTarget") String afterTarget,
								  @Param("limit") int limit, @Param("leadMillis") int leadMillis,
								  @Param("autoPromote") boolean autoPromote);

	/**
	 * 대상 행을 배타적으로 잠그고 복구 상태를 조회한다.
	 *
	 * @param tenant 검증된 테넌트 식별자
	 * @param target 대상 식별자
	 * @return 복구 상태 행; 대상이 없으면 null
	 */
	RecoveryRow lock(@Param("tenant") String tenant, @Param("target") String target);

	/**
	 * 잠글 수 있는 대상의 DB 시각을 점검하고 이상이면 차단한다.
	 *
	 * @param tenant          검증된 테넌트 식별자
	 * @param target          대상 식별자
	 * @param incidentId      이상 발생 시 기록할 사건의 UUID 문자열
	 * @param protectRecovery 직접 복구 전환의 재확인 보호 표시를 설정할지 여부
	 * @return 점검 후 복구 상태 행; 잠금을 얻지 못하거나 처리 대상이 아니면 null
	 */
	RecoveryRow checkClock(@Param("tenant") String tenant, @Param("target") String target,
						   @Param("incidentId") String incidentId, @Param("protectRecovery") boolean protectRecovery);

	/**
	 * 대상 페이지의 시계 점검과 outbox backlog 힌트를 set-based SQL로 조회한다.
	 *
	 * @param tenant          검증된 테넌트 식별자
	 * @param targets         시계 점검 대상 페이지
	 * @param protectRecovery 복구 중인 대상을 보호할지 여부
	 * @return 점검 결과와 outbox 상태가 포함된 대상 행 목록
	 */
	List<QueueWorkerSnapshotRow> checkClockSnapshots(@Param("tenant") String tenant,
													 @Param("targets") List<ClockCheckTargetRow> targets,
													 @Param("protectRecovery") boolean protectRecovery);

	/**
	 * 실행 중인 현재 세대를 Redis 불확실성으로 차단한다.
	 *
	 * @param tenant 검증된 테넌트 식별자
	 * @param target 대상 식별자
	 * @param epoch  장애를 관측한 세대
	 * @return REDIS_BLOCKED로 전환된 대상 행 수
	 */
	int blockRedis(@Param("tenant") String tenant, @Param("target") String target, @Param("epoch") long epoch);

	/**
	 * 차단된 세대의 동기화·시각 조건이 맞으면 건강 기한을 설정하고 재개한다.
	 *
	 * @param tenant          검증된 테넌트 식별자
	 * @param target          잠긴 대상 식별자
	 * @param epoch           재개할 세대
	 * @param sequence        확인한 적용 순번
	 * @param started         건강 확인을 시작한 DB 시각
	 * @param validitySeconds 확인 시작 시각부터의 건강 유효 시간(초)
	 * @return RUNNING으로 변경된 대상 행 수
	 */
	int resumeRedis(@Param("tenant") String tenant, @Param("target") String target, @Param("epoch") long epoch,
					@Param("sequence") long sequence, @Param("started") Timestamp started,
					@Param("validitySeconds") long validitySeconds);

	/**
	 * 실행 또는 Redis 차단 대상의 유실 복구를 새 세대에서 시작한다.
	 *
	 * @param tenant     검증된 테넌트 식별자
	 * @param target     잠긴 대상 식별자
	 * @param epoch      복구 시작 전에 관측한 세대
	 * @param recoveryId 새 복구의 UUID 문자열
	 * @return RECOVERING으로 변경된 대상 행 수
	 */
	int start(@Param("tenant") String tenant, @Param("target") String target, @Param("epoch") long epoch,
			  @Param("recoveryId") String recoveryId);

	/**
	 * 유실 복구 시작 사건을 저장한다.
	 *
	 * @param tenant  검증된 테넌트 식별자
	 * @param target  대상 식별자
	 * @param epoch   복구 시작 전에 관측한 세대
	 * @param eventId 사건의 UUID 문자열
	 * @return 생성된 사건 행 수
	 */
	int event(@Param("tenant") String tenant, @Param("target") String target, @Param("epoch") long epoch,
			  @Param("eventId") String eventId);

	/**
	 * 대상의 기존 대기·예약·입장을 만료하고 코드 암호문을 제거한다.
	 *
	 * @param tenant 검증된 테넌트 식별자
	 * @param target 대상 식별자
	 * @return 만료 상태로 변경된 항목 행 수
	 */
	int expire(@Param("tenant") String tenant, @Param("target") String target);

	/**
	 * 대상의 미처리 outbox 작업을 폐기 상태로 변경한다.
	 *
	 * @param tenant 검증된 테넌트 식별자
	 * @param target 대상 식별자
	 * @return 폐기 상태로 변경된 작업 행 수
	 */
	int discard(@Param("tenant") String tenant, @Param("target") String target);

	/**
	 * 현재 복구 세대의 초기화 시작을 기록한다.
	 *
	 * @param tenant     검증된 테넌트 식별자
	 * @param target     잠긴 대상 식별자
	 * @param epoch      초기화할 세대
	 * @param recoveryId 현재 복구의 UUID 문자열
	 * @return 초기화 시작이 기록된 대상 행 수
	 */
	int prepare(@Param("tenant") String tenant, @Param("target") String target, @Param("epoch") long epoch,
				@Param("recoveryId") String recoveryId);

	/**
	 * 초기화가 시작된 복구 대상을 다음 세대로 옮긴다.
	 *
	 * @param tenant     검증된 테넌트 식별자
	 * @param target     잠긴 대상 식별자
	 * @param epoch      변경 전 복구 세대
	 * @param recoveryId 새 복구의 UUID 문자열
	 * @return 세대가 변경된 대상 행 수
	 */
	int nextEpoch(@Param("tenant") String tenant, @Param("target") String target, @Param("epoch") long epoch,
				  @Param("recoveryId") String recoveryId);

	/**
	 * 초기화가 시작된 복구 대상을 실행 상태로 되돌린다.
	 *
	 * @param tenant          검증된 테넌트 식별자
	 * @param target          잠긴 대상 식별자
	 * @param epoch           복구한 세대
	 * @param recoveryId      현재 복구의 UUID 문자열
	 * @param started         건강 확인을 시작한 DB 시각
	 * @param validitySeconds 확인 시작 시각부터의 건강 유효 시간(초)
	 * @return 실행 상태로 변경된 대상 행 수
	 */
	int finish(@Param("tenant") String tenant, @Param("target") String target, @Param("epoch") long epoch,
			   @Param("recoveryId") String recoveryId, @Param("started") Timestamp started,
			   @Param("validitySeconds") long validitySeconds);

	/**
	 * 현재 데이터베이스 시각을 조회한다.
	 *
	 * @return 데이터베이스가 관측한 시각
	 */
	Timestamp databaseTime();

	/**
	 * 실행 중인 대상의 세대·적용 순번·시각 조건이 맞으면 건강 기한을 갱신한다.
	 *
	 * @param tenant          검증된 테넌트 식별자
	 * @param target          잠긴 대상 식별자
	 * @param epoch           확인한 세대
	 * @param sequence        확인한 적용 순번
	 * @param started         건강 확인을 시작한 DB 시각
	 * @param validitySeconds 확인 시작 시각부터의 건강 유효 시간(초)
	 * @return 건강 기한이 갱신된 대상 행 수
	 */
	int refresh(@Param("tenant") String tenant, @Param("target") String target, @Param("epoch") long epoch,
				@Param("sequence") long sequence, @Param("started") Timestamp started,
				@Param("validitySeconds") long validitySeconds);
}
