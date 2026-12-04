/*
 * @(#)QueueMaintenancePort.java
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

import java.sql.Timestamp;
import java.util.List;
import java.util.Optional;

/**
 * 테넌트별 대상 상태와 복구 기록의 영속성 계약.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-03
 */
public interface QueueMaintenancePort
{
	/**
	 * 현재 테넌트에 등록된 대상 식별자를 순서대로 조회한다.
	 *
	 * @param tenant 현재 테넌트 식별자
	 * @return 대상 식별자 목록; 없으면 빈 목록
	 */
	List<String> targets(String tenant);

	/**
	 * 정리 작업을 위한 대상 식별자 페이지를 조회한다.
	 *
	 * @param tenant      현재 테넌트 식별자
	 * @param afterTarget 이전 페이지의 마지막 대상 식별자; 첫 페이지는 빈 문자열
	 * @param limit       최대 조회 개수
	 * @return 기준 식별자 뒤의 대상 목록; 없으면 빈 목록
	 */
	List<String> targetPage(String tenant, String afterTarget, int limit);

	/**
	 * 현재 테넌트의 무결성 검사 커서를 단독 소유하고 커서 값을 반환한다.
	 *
	 * @param tenant      현재 테넌트 식별자
	 * @param ownerId     이 스캔 실행의 고유 잠금 식별자
	 * @param leaseMillis 소유 잠금 유효 시간(밀리초)
	 * @return 잠금 소유권과 마지막 커서가 있으면 커서 문자열; 이미 다른 실행이 소유하면 빈 값
	 */
	Optional<String> claimIntegrityScanCursor(String tenant, String ownerId, int leaseMillis);

	/**
	 * 소유한 무결성 검사 커서를 전진시키고 잠금을 해제한다.
	 *
	 * @param tenant      현재 테넌트 식별자
	 * @param ownerId     현재 스캔 실행의 고유 잠금 식별자
	 * @param afterTarget 마지막 검사 대상; 다음 페이지가 처음부터 시작하면 빈 문자열
	 * @return 커서 소유권이 유지되어 갱신한 경우 true
	 */
	boolean completeIntegrityScanCursor(String tenant, String ownerId, String afterTarget);

	/**
	 * 실패한 스캔의 잠금을 해제하되 커서는 유지한다.
	 *
	 * @param tenant  현재 테넌트 식별자
	 * @param ownerId 현재 스캔 실행의 고유 잠금 식별자
	 */
	void releaseIntegrityScanCursor(String tenant, String ownerId);

	/**
	 * 테넌트에서 건강 확인 기한이 가까운 대상을 식별자 순서로 조회한다.
	 *
	 * @param tenant      대상이 속한 테넌트
	 * @param afterTarget 마지막으로 조회한 대상 식별자; 처음이면 빈 문자열
	 * @param limit       최대 조회 개수
	 * @param leadMillis  건강 기한 전에 미리 조회할 시간(밀리초)
	 * @return 확인이 필요한 대상 식별자 목록
	 */
	List<String> healthCandidates(String tenant, String afterTarget, int limit, int leadMillis);

	/**
	 * 작업자용으로 건강 확인 또는 대기열 작업이 필요한 대상을 조회한다.
	 *
	 * @param tenant      대상 테넌트
	 * @param afterTarget 이전 페이지의 마지막 대상 식별자
	 * @param limit       최대 조회 개수
	 * @param leadMillis  건강 기한 전에 미리 조회할 시간(밀리초)
	 * @param autoPromote 자동 승격이 활성화되었는지 여부
	 * @return 다음 처리 대상의 식별자 목록
	 */
	List<String> workerCandidates(String tenant, String afterTarget, int limit, int leadMillis, boolean autoPromote);

	/**
	 * 대상 행을 잠그고 현재 복구 상태를 조회한다.
	 *
	 * @param tenant 현재 테넌트 식별자
	 * @param target 대상 식별자
	 * @return 잠긴 대상의 복구 상태; 대상이 없으면 빈 값
	 */
	Optional<RecoverySnapshot> lock(String tenant, String target);

	/**
	 * 대상의 DB 시각을 점검하고 이상이 있으면 사건을 기록하며 차단한다.
	 *
	 * @param tenant          현재 테넌트 식별자
	 * @param target          대상 식별자
	 * @param incidentId      이상 발생 시 기록할 사건의 UUID 문자열
	 * @param protectRecovery 직접 복구 전환을 재확인하도록 보호 표시를 설정할지 여부
	 * @return 점검 후 대상이 RUNNING·RECOVERING·REDIS_BLOCKED 중 하나이면 true; 잠금을 얻지 못하거나 처리 불가 상태이면 false
	 */
	boolean checkClock(String tenant, String target, String incidentId, boolean protectRecovery);

	/**
	 * 시각 점검과 같은 행 변경에서 복구 상태를 반환한다.
	 * 결과는 트랜잭션 종료 후 오래될 수 있으므로 이후 변경은 다시 잠그고 조건을 확인해야 한다.
	 *
	 * @param tenant          현재 테넌트 식별자
	 * @param target          대상 식별자
	 * @param incidentId      이상 발생 시 기록할 사건의 UUID 문자열
	 * @param protectRecovery 직접 복구 전환 보호 표시 설정 여부
	 * @return 처리 가능한 상태와 세대; 잠금 경합 또는 차단 상태이면 빈 값
	 */
	Optional<RecoverySnapshot> checkClockSnapshot(String tenant, String target, String incidentId,
												  boolean protectRecovery);

	/**
	 * 한 테넌트의 고유 대상 페이지를 target_id 순으로 잠금 점검하고 outbox 상태를 함께 읽는다.
	 * 잠금을 얻지 못하거나 처리 불가 상태인 대상은 결과에서 제외한다. 반환 상태는 트랜잭션
	 * 종료 후 오래될 수 있으므로 이후 outbox 반영·복구는 각 대상 잠금과 epoch를 다시 검증해야 한다.
	 *
	 * @param tenant          현재 테넌트
	 * @param targets         최대 256개의 고유 대상 식별자
	 * @param protectRecovery 직접 복구 전환 보호 표시 설정 여부
	 * @return 잠금 획득에 성공한 대상의 순서 보존 스냅샷
	 */
	List<QueueWorkerSnapshot> checkClockSnapshots(String tenant, List<String> targets, boolean protectRecovery);

	/**
	 * 현재 세대의 실행 중인 대상을 Redis 불확실성으로 차단하고 건강 기한을 지운다.
	 *
	 * @param tenant 현재 테넌트 식별자
	 * @param target 대상 식별자
	 * @param epoch  장애를 관측한 세대
	 * @return 해당 세대를 REDIS_BLOCKED로 전환했으면 true; 조건이 맞지 않으면 false
	 */
	boolean blockRedis(String tenant, String target, long epoch);

	/**
	 * Redis 차단 대상이 현재 세대와 동기화 순번에 일치하면 건강 기한을 설정하고 재개한다.
	 *
	 * @param tenant          현재 테넌트 식별자
	 * @param target          잠긴 대상 식별자
	 * @param epoch           재개할 세대
	 * @param sequence        확인한 DB·Redis 적용 순번
	 * @param started         건강 확인을 시작한 DB 시각
	 * @param validitySeconds 확인 시작 시각부터의 건강 유효 시간(초)
	 * @throws IllegalStateException 차단·순번·시각 조건이 맞지 않아 대상을 재개하지 못한 경우
	 */
	void resumeRedis(String tenant, String target, long epoch, long sequence, Timestamp started, long validitySeconds);

	/**
	 * 새 세대의 유실 복구를 시작하고 기존 대기·예약·입장 및 미처리 outbox를 무효화한다.
	 *
	 * @param tenant     현재 테넌트 식별자
	 * @param target     잠긴 대상 식별자
	 * @param epoch      복구 시작 전에 관측한 세대
	 * @param recoveryId 새 복구의 UUID 문자열
	 * @param eventId    복구 사건의 UUID 문자열
	 * @throws IllegalStateException 대상의 상태·세대가 바뀌었거나 사건을 기록하지 못한 경우
	 */
	void start(String tenant, String target, long epoch, String recoveryId, String eventId);

	/**
	 * 복구 대상의 Redis 초기화 시작을 DB에 기록한다.
	 *
	 * @param tenant     현재 테넌트 식별자
	 * @param target     잠긴 대상 식별자
	 * @param epoch      초기화할 세대
	 * @param recoveryId 현재 복구의 UUID 문자열
	 * @throws IllegalStateException 복구 상태나 식별자가 일치하지 않는 경우
	 */
	void prepare(String tenant, String target, long epoch, String recoveryId);

	/**
	 * 초기화가 시작된 복구 대상을 다음 세대로 옮기고 새 복구 식별자를 설정한다.
	 *
	 * @param tenant     현재 테넌트 식별자
	 * @param target     잠긴 대상 식별자
	 * @param epoch      변경 전 복구 세대
	 * @param recoveryId 새 복구의 UUID 문자열
	 * @throws IllegalStateException 복구 상태나 세대 조건이 맞지 않는 경우
	 */
	void nextEpoch(String tenant, String target, long epoch, String recoveryId);

	/**
	 * 초기화된 복구 대상을 실행 상태로 전환하고 건강 기한을 설정한다.
	 *
	 * @param tenant          현재 테넌트 식별자
	 * @param target          잠긴 대상 식별자
	 * @param epoch           복구한 세대
	 * @param recoveryId      현재 복구의 UUID 문자열
	 * @param started         건강 확인을 시작한 DB 시각
	 * @param validitySeconds 확인 시작 시각부터의 건강 유효 시간(초)
	 * @throws IllegalStateException 복구 상태·세대·식별자가 일치하지 않는 경우
	 */
	void finish(String tenant, String target, long epoch, String recoveryId, Timestamp started, long validitySeconds);

	/**
	 * 현재 데이터베이스 시각을 조회한다.
	 *
	 * @return 데이터베이스가 관측한 시각
	 */
	Timestamp databaseTime();

	/**
	 * 실행 중인 대상의 세대와 동기화 순번이 일치하면 건강 기한을 갱신한다.
	 *
	 * @param tenant          현재 테넌트 식별자
	 * @param target          잠긴 대상 식별자
	 * @param epoch           확인한 세대
	 * @param sequence        확인한 적용 순번
	 * @param started         건강 확인을 시작한 DB 시각
	 * @param validitySeconds 확인 시작 시각부터의 건강 유효 시간(초)
	 * @throws IllegalStateException 상태·세대·순번 또는 시각 조건이 맞지 않는 경우
	 */
	void refresh(String tenant, String target, long epoch, long sequence, Timestamp started, long validitySeconds);
}
