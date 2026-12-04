/*
 * @(#)AdminTargetPort.java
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
import java.util.List;
import java.util.UUID;

/**
 * 현재 테넌트의 대상 설정과 감사 기록을 다루는 저장소 계약이다.
 * 모든 메서드는 테넌트 실행 문맥이 설정된 트랜잭션 안에서 호출해야 한다.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-03
 */
public interface AdminTargetPort
{
	/**
	 * 활성 경로를 가진 대상의 설정을 조회한다.
	 *
	 * @return 대상 및 경로 식별자 순으로 최대 1,000개의 설정; 없으면 빈 목록
	 */
	List<AdminTarget> list();

	/**
	 * 관리자 목록의 초과 여부를 판단할 수 있도록 활성 경로 설정을 조회한다.
	 *
	 * @return 대상 및 경로 식별자 순으로 최대 1,001개의 설정; 없으면 빈 목록
	 */
	List<AdminTarget> listForDisplay();

	/**
	 * 활성 경로 설정을 대상 및 경로 식별자 순서로 조회한다.
	 *
	 * @param afterTarget  이전 페이지 기준 대상 식별자; 첫 페이지는 null
	 * @param afterRoute   이전 페이지 기준 경로 식별자; 첫 페이지는 null이며 afterTarget과 함께 지정
	 * @param targetPrefix 검색할 대상 식별자 접두어; 필터가 없으면 null
	 * @return 기준 다음의 설정을 최대 21개 담은 목록; 없으면 빈 목록
	 */
	List<AdminTarget> listPage(String afterTarget, UUID afterRoute, String targetPrefix);

	/**
	 * 활성 경로를 가진 대상의 시각 점검 상태를 조회한다.
	 *
	 * @return 대상 식별자 순으로 최대 1,000개의 상태; 없으면 빈 목록
	 */
	List<AdminClockStatus> listClockStatuses();

	/**
	 * 지정한 대상 중 활성 경로가 있는 대상의 시각 점검 상태를 조회한다.
	 *
	 * @param targetIds 조회할 대상 식별자 목록; 비어 있지 않아야 한다
	 * @return 조회된 대상별 상태; 일치하는 대상이 없으면 빈 목록
	 */
	List<AdminClockStatus> listClockStatusesFor(List<String> targetIds);

	/**
	 * 지정한 대상 중 활성 경로가 있는 대상의 현재 세대 대기열 인원을 집계한다.
	 *
	 * @param targetIds 조회할 대상 식별자 목록; 비어 있지 않아야 한다
	 * @return 대기·예약·입장 인원의 대상별 집계; 일치하는 대상이 없으면 빈 목록
	 */
	List<AdminQueueStatus> listQueueStatusesFor(List<String> targetIds);

	/**
	 * 대상의 현재 세대 입장 기한과 비교 기준의 준비 상태를 조회한다.
	 *
	 * @param targetId         조회할 대상 식별자
	 * @param routeId          활성 여부를 확인할 경로 식별자; 경로를 지정하지 않으면 null
	 * @param baselineSequence 입장 항목을 제한할 기준 대기 순번; 제한하지 않으면 null
	 * @return 입장 기한 집계; 대상이나 조건에 맞는 활성 경로가 없으면 null
	 */
	AdminSessionDeadlineStatus getSessionDeadlines(String targetId, UUID routeId, Long baselineSequence);

	/**
	 * 활성 경로와 대상 설정을 잠근 뒤 조회한다.
	 *
	 * @param targetId 조회하고 잠글 대상 식별자
	 * @param routeId  조회하고 잠글 활성 경로 식별자
	 * @return 대상 설정; 일치하는 활성 경로가 없으면 null
	 */
	AdminTarget findLocked(String targetId, UUID routeId);

	/**
	 * 새 대상의 이용 시간, 대기 상한과 연결 중단 정책을 초기화한다.
	 *
	 * @param targetId                  초기화할 대상 식별자
	 * @param useSeconds                입장 이용 시간(초)
	 * @param maxWaiting                대기 인원 상한 설정값
	 * @param waitingLimitEnabled       대기 인원 상한 적용 여부
	 * @param presenceDisconnectEnabled 연결 중단 후 입장 종료 기능의 사용 여부
	 * @param presenceGraceSeconds      연결 중단 유예 시간(초)
	 * @throws IllegalStateException 대상 설정을 한 건 변경하지 못한 경우
	 */
	void setInitialLimits(String targetId, int useSeconds, int maxWaiting, boolean waitingLimitEnabled,
						  boolean presenceDisconnectEnabled, int presenceGraceSeconds);

	/**
	 * 공개 경로와 대상 서버 서비스 키의 해시를 생성한다.
	 *
	 * @param targetId   경로와 키가 속할 대상 식별자
	 * @param routeId    생성할 경로 식별자
	 * @param expiresAt  경로 만료 시각
	 * @param landingUrl 등록할 대상 페이지 주소
	 * @param serviceId  대상 서버 서비스 식별자
	 * @param keyId      생성할 키 식별자
	 * @param secretHash 서비스 비밀의 저장용 해시
	 * @throws IllegalStateException 경로 또는 키를 한 건 생성하지 못한 경우
	 */
	void createRouteAndKey(String targetId, UUID routeId, Instant expiresAt, String landingUrl, String serviceId,
						   String keyId, String secretHash);

	/**
	 * 대상 서버의 새 서비스 키 해시를 저장한다.
	 *
	 * @param targetId   키가 속할 대상 식별자
	 * @param serviceId  대상 서버 서비스 식별자
	 * @param keyId      생성할 키 식별자
	 * @param secretHash 서비스 비밀의 저장용 해시
	 * @throws IllegalStateException 키를 한 건 생성하지 못한 경우
	 */
	void createServiceKey(String targetId, String serviceId, String keyId, String secretHash);

	/**
	 * 대상의 활성 서비스 키 식별 정보를 키 식별자 순서로 조회한다.
	 *
	 * @param targetId   조회할 대상 식별자
	 * @param afterKeyId 조회를 시작할 기준 키 식별자; 해당 키보다 뒤의 항목을 조회
	 * @param limit      반환할 최대 항목 수
	 * @return 서비스와 키 식별 정보 목록; 일치하는 키가 없으면 빈 목록
	 */
	List<AdminServiceKey> listActiveServiceKeys(String targetId, String afterKeyId, int limit);

	/**
	 * 대상의 생성·키 발급·폐기 감사 이력을 최신순으로 조회한다.
	 *
	 * @param targetId 조회할 대상 식별자
	 * @param before   이전 페이지의 기준 감사 이력 식별자; 첫 페이지는 null
	 * @param limit    반환할 최대 항목 수
	 * @return 기준보다 이전의 이력 목록; 일치하는 이력이 없으면 빈 목록
	 */
	List<AdminServiceKeyAuditEvent> listServiceKeyAudit(String targetId, UUID before, int limit);

	/**
	 * 대상 서버의 활성 서비스 키를 폐기한다.
	 *
	 * @param targetId  키가 속한 대상 식별자
	 * @param serviceId 키가 속한 서비스 식별자
	 * @param keyId     폐기할 키 식별자
	 * @return 일치하는 활성 키를 폐기했으면 true; 없거나 이미 폐기됐으면 false
	 */
	boolean revokeServiceKey(String targetId, String serviceId, String keyId);

	/**
	 * 활성 경로와 대상의 현재 설정을 사용해 서비스 키 폐기를 감사 기록으로 남긴다.
	 *
	 * @param targetId  키가 속한 대상 식별자
	 * @param target    감사 기록에 사용할 활성 경로를 포함한 대상 설정
	 * @param serviceId 폐기한 키의 서비스 식별자
	 * @param keyId     폐기한 키 식별자
	 * @throws IllegalStateException 감사 기록을 한 건 생성하지 못한 경우
	 */
	void auditKeyRevocation(String targetId, AdminTarget target, String serviceId, String keyId);

	/**
	 * 활성 경로의 만료 시각이 제안한 시각보다 이르면 연장한다.
	 *
	 * @param targetId  경로가 속한 대상 식별자
	 * @param routeId   연장할 활성 경로 식별자
	 * @param expiresAt 새 만료 시각
	 * @throws IllegalStateException 해당 경로를 한 건 연장하지 못한 경우
	 */
	void extendRouteExpiry(String targetId, UUID routeId, Instant expiresAt);

	/**
	 * 경로의 변경 전후 만료 시각을 감사 기록으로 남긴다.
	 *
	 * @param targetId  경로가 속한 대상 식별자
	 * @param target    변경 전 경로와 대상 설정
	 * @param expiresAt 변경할 만료 시각
	 */
	void auditRouteRenewal(String targetId, AdminTarget target, Instant expiresAt);

	/**
	 * 설정 버전이 일치할 때 대상 설정과 활성 경로의 주소를 변경한다.
	 *
	 * @param targetId                  변경할 대상 식별자
	 * @param routeId                   변경할 활성 경로 식별자
	 * @param version                   변경 전 예상 설정 버전
	 * @param capacity                  새 입장 정원
	 * @param maxWaiting                새 대기 인원 상한 설정값
	 * @param waitingLimitEnabled       대기 인원 상한 적용 여부
	 * @param useSeconds                새 입장 이용 시간(초)
	 * @param landingUrl                대상 페이지 주소
	 * @param presenceDisconnectEnabled 연결 중단 후 입장 종료 기능의 사용 여부
	 * @param presenceGraceSeconds      연결 중단 유예 시간(초)
	 * @return 대상 설정을 변경했으면 true; 대상이 없거나 예상 버전이 일치하지 않으면 false
	 * @throws IllegalStateException 활성 경로를 한 건 변경하지 못한 경우
	 */
	boolean update(String targetId, UUID routeId, long version, int capacity, int maxWaiting,
				   boolean waitingLimitEnabled, int useSeconds, String landingUrl, boolean presenceDisconnectEnabled,
				   int presenceGraceSeconds);

	/**
	 * 대상 설정 또는 키 발급의 감사 기록을 생성한다.
	 *
	 * @param targetId                  감사 대상 식별자
	 * @param action                    기록할 관리자 작업
	 * @param version                   작업 시점의 설정 버전
	 * @param capacity                  입장 정원
	 * @param maxWaiting                대기 인원 상한 설정값
	 * @param waitingLimitEnabled       대기 인원 상한 적용 여부
	 * @param useSeconds                입장 이용 시간(초)
	 * @param landingUrl                대상 페이지 주소; 설정되지 않았으면 null
	 * @param presenceDisconnectEnabled 연결 중단 후 입장 종료 기능의 사용 여부
	 * @param presenceGraceSeconds      연결 중단 유예 시간(초)
	 * @param serviceId                 관련 서비스 식별자; 해당하지 않으면 null
	 * @param keyId                     관련 키 식별자; 해당하지 않으면 null
	 */
	void audit(String targetId, EAdminAuditAction action, long version, int capacity, int maxWaiting,
			   boolean waitingLimitEnabled, int useSeconds, String landingUrl, boolean presenceDisconnectEnabled,
			   int presenceGraceSeconds, String serviceId, String keyId);
}
