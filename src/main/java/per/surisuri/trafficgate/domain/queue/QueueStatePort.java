/*
 * @(#)QueueStatePort.java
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

import java.util.List;
import java.util.Optional;
import java.util.UUID;

/**
 * 대상 잠금과 대기열의 영속 상태를 다루는 계약. 모든 메서드는 호출자의 트랜잭션에서 실행한다.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-03
 */
public interface QueueStatePort
{
	/**
	 * 대상을 배타적으로 잠그고 상태를 조회한다.
	 *
	 * @param tenantId 현재 실행 문맥의 테넌트 식별자
	 * @param targetId 잠글 대상 식별자
	 * @return 대상 상태; 대상이 없으면 빈 값
	 */
	Optional<QueueGuard> lock(String tenantId, String targetId);

	/**
	 * 검증 작업 동안 대상을 공유 잠금으로 보호한다.
	 *
	 * @param tenantId 현재 실행 문맥의 테넌트 식별자
	 * @param targetId 잠글 대상 식별자
	 * @return 대상 상태; 대상이 없으면 빈 값
	 */
	Optional<QueueGuard> share(String tenantId, String targetId);

	/**
	 * 현재 DB 시각을 기준으로 대상의 실행 상태와 건강 상태를 다시 확인한다.
	 *
	 * @param tenantId 현재 실행 문맥의 테넌트 식별자
	 * @param targetId 확인할 대상 식별자
	 * @param epoch    확인할 대기열 세대
	 * @return 대상이 해당 세대에서 실행 중이고 건강 확인이 유효하면 true
	 */
	boolean isHealthy(String tenantId, String targetId, long epoch);

	/**
	 * 방문자의 대기·예약·입장 항목을 조회한다.
	 *
	 * @param tenantId  현재 실행 문맥의 테넌트 식별자
	 * @param targetId  조회할 대상 식별자
	 * @param visitorId 방문자 식별자
	 * @param epoch     조회할 대기열 세대
	 * @return 유효 항목; 존재하지 않으면 빈 값
	 */
	Optional<QueueItem> findLive(String tenantId, String targetId, String visitorId, long epoch);

	/**
	 * 대기 상태의 선두 항목을 조회한다.
	 *
	 * @param tenantId 현재 실행 문맥의 테넌트 식별자
	 * @param targetId 조회할 대상 식별자
	 * @param epoch    조회할 대기열 세대
	 * @return 가장 앞선 대기 항목; 대기자가 없으면 빈 값
	 */
	Optional<QueueItem> waitingHead(String tenantId, String targetId, long epoch);

	/**
	 * 대상 행 잠금 아래 지정 순번 다음의 대기 항목을 제한된 페이지로 읽는다.
	 *
	 * @param tenantId      현재 테넌트 식별자
	 * @param targetId      대상 식별자
	 * @param epoch         대기열 세대
	 * @param afterSequence 마지막으로 읽은 순번; 처음에는 0
	 * @param limit         페이지 최대 크기
	 * @return 순번순 대기 항목
	 */
	List<QueueItem> waitingPage(String tenantId, String targetId, long epoch, long afterSequence, int limit);

	/**
	 * 건강 확인에 필요한 대기 선두, 처리 기한과 정원 정보를 한 번에 조회한다.
	 *
	 * @param tenantId 현재 실행 문맥의 테넌트 식별자
	 * @param targetId 조회할 대상 식별자
	 * @param epoch    조회할 대기열 세대
	 * @param capacity 빈자리 판단에 사용할 입장 정원
	 * @return 선두 항목과 기한 도래 작업 및 정원 상태
	 * @throws IllegalArgumentException 정원이 1보다 작은 경우
	 */
	QueueHealthSnapshot healthSnapshot(String tenantId, String targetId, long epoch, int capacity);

	/**
	 * 해당 순번 앞에서 아직 대기 중인 인원을 센다.
	 *
	 * @param tenantId 현재 실행 문맥의 테넌트 식별자
	 * @param targetId 조회할 대상 식별자
	 * @param epoch    조회할 대기열 세대
	 * @param sequence 기준 대기 순번
	 * @return 기준 순번보다 앞선 대기 인원
	 */
	long waitingAhead(String tenantId, String targetId, long epoch, long sequence);

	/**
	 * 지정한 세대에서 대기 중인 인원을 센다.
	 *
	 * @param tenantId 현재 실행 문맥의 테넌트 식별자
	 * @param targetId 조회할 대상 식별자
	 * @param epoch    조회할 대기열 세대
	 * @return 대기 상태인 인원
	 */
	long waitingCount(String tenantId, String targetId, long epoch);

	/**
	 * 여러 방문자의 유효 상태를 한 번에 조회한다.
	 *
	 * @param tenantId 현재 실행 문맥의 테넌트 식별자
	 * @param targetId 조회할 대상 식별자
	 * @param epoch    조회할 대기열 세대
	 * @param visitors 조회할 방문자 식별자 목록; 1개 이상 200개 이하
	 * @return 해당 세대에서 유효 항목이 있는 방문자의 상태 목록; 없으면 빈 목록
	 * @throws IllegalArgumentException 목록이 비었거나 200개를 초과한 경우
	 */
	List<QueueVisitorStatus> visitorStatuses(String tenantId, String targetId, long epoch, List<String> visitors);

	/**
	 * 최근 예약들의 예약 시각부터 조회 시각까지 경과한 시간을 조회한다.
	 *
	 * @param tenantId 현재 실행 문맥의 테넌트 식별자
	 * @param targetId 조회할 대상 식별자
	 * @param epoch    조회할 대기열 세대
	 * @return 최근 15분 이내 예약의 경과 시간(밀리초), 최근순 최대 32개
	 */
	List<Long> recentPromotionAges(String tenantId, String targetId, long epoch);

	/**
	 * 참고용 ETA를 위해 현재 입장 기한의 테넌트 범위 집계를 제한된 크기로 한 번 조회한다.
	 *
	 * @param tenantId 현재 테넌트 식별자
	 * @param targetId 대상 식별자
	 * @param epoch    현재 대기열 세대
	 * @param capacity 대상 공유 잠금 중 관측한 정원
	 * @return 현재 점유, ACTIVE 종료 기한 및 데이터베이스 관측 시각
	 */
	QueueEtaSnapshot etaSnapshot(String tenantId, String targetId, long epoch, int capacity);

	/**
	 * 지정한 세대의 예약과 입장 인원을 센다.
	 *
	 * @param tenantId 현재 실행 문맥의 테넌트 식별자
	 * @param targetId 조회할 대상 식별자
	 * @param epoch    조회할 대기열 세대
	 * @return 예약 중이거나 입장한 인원의 합계
	 */
	long occupied(String tenantId, String targetId, long epoch);

	/**
	 * 잠긴 대상에 새 대기 항목과 동기화 작업을 기록한다.
	 *
	 * @param tenantId  현재 실행 문맥의 테넌트 식별자
	 * @param targetId  등록할 대상 식별자
	 * @param visitorId 등록할 방문자 식별자
	 * @param guard     같은 트랜잭션에서 잠근 대상 상태
	 * @return 생성한 대기 항목 식별자
	 */
	UUID register(String tenantId, String targetId, String visitorId, QueueGuard guard);

	/**
	 * 잠긴 대상의 대기 항목을 예약하고 동기화 작업을 기록한다.
	 *
	 * @param tenantId 현재 실행 문맥의 테넌트 식별자
	 * @param targetId 예약할 대상 식별자
	 * @param item     예약할 대기 항목
	 * @param guard    같은 트랜잭션에서 잠근 대상 상태
	 */
	void reserve(String tenantId, String targetId, QueueItem item, QueueGuard guard);

	/**
	 * 잠긴 대상에서 대기 상태와 만료 outbox를 함께 기록한다.
	 * 호출자는 같은 트랜잭션의 대상 잠금 아래 만료 자격과 DB·Redis 정합성을 확인하고,
	 * 커밋 전 건강 상태를 다시 확인해야 한다. 아직 연결 상태나 유예 기한을 확인하지
	 * 않으므로 외부 요청에 직접 노출하거나 자동 만료 판단에 단독으로 사용하지 않는다.
	 *
	 * @param tenantId 현재 실행 문맥의 테넌트 식별자
	 * @param targetId 만료할 항목이 속한 대상 식별자
	 * @param item     만료할 대기 항목
	 * @param guard    같은 트랜잭션에서 잠근 대상 상태
	 * @throws IllegalStateException 대기 항목 또는 대상의 동기화 상태가 만료 조건을 만족하지 않는 경우
	 */
	void expireWaiting(String tenantId, String targetId, QueueItem item, QueueGuard guard);

	/**
	 * 가장 앞선 미처리 동기화 작업을 조회한다.
	 *
	 * @param tenantId 현재 실행 문맥의 테넌트 식별자
	 * @param targetId 조회할 대상 식별자
	 * @param epoch    조회할 대기열 세대
	 * @return 가장 앞선 작업; 미처리 작업이 없으면 빈 값
	 * @throws IllegalStateException 저장된 작업 내용과 무결성 값이 일치하지 않는 경우
	 */
	Optional<QueueOperation> pending(String tenantId, String targetId, long epoch);

	/**
	 * Redis에 반영된 작업을 완료 처리하고 적용 순번을 갱신한다.
	 *
	 * @param tenantId  현재 실행 문맥의 테넌트 식별자
	 * @param targetId  작업이 속한 대상 식별자
	 * @param operation 완료할 동기화 작업
	 */
	void complete(String tenantId, String targetId, QueueOperation operation);
}
