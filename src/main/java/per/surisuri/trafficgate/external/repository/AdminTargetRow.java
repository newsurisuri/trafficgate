/*
 * @(#)AdminTargetRow.java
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

import java.sql.Timestamp;

/**
 * 관리 대상과 경로 및 상태의 조회 결과.
 *
 * @param targetId                  대상 식별자
 * @param capacity                  동시 입장 정원
 * @param maxWaiting                설정된 대기 인원 한도
 * @param waitingLimitEnabled       대기 인원 한도 사용 여부
 * @param useSeconds                입장 이용 시간(초)
 * @param configVersion             설정 버전
 * @param state                     대상 상태
 * @param healthy                   건강 확인 결과
 * @param landingUrl                입장 주소
 * @param routeId                   경로 식별자
 * @param expiresAt                 경로 만료 시각
 * @param presenceDisconnectEnabled 입장 연결 종료 감지 사용 여부
 * @param presenceGraceSeconds      입장 연결 종료 유예 시간(초)
 * @param connectedAdmissions       연결이 있는 입장 수
 * @param connectedConnections      기록된 연결 수
 * @param clockIncidentId           시각 사고 식별자
 * @param clockCheckedAt            마지막 시각 확인 시각
 * @param clockBlockedAt            시각 차단 시각
 * @param clockCheckAgeMillis       마지막 시각 확인 후 경과 밀리초
 * @param recoveryRecheckRequired   직접 복구 전 재확인 필요 여부
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-03
 */
public record AdminTargetRow(String targetId,
                             int capacity,
                             int maxWaiting,
                             boolean waitingLimitEnabled,
                             int useSeconds,
							 long configVersion,
                             String state,
                             boolean healthy,
                             String landingUrl,
                             String routeId,
							 Timestamp expiresAt,
                             boolean presenceDisconnectEnabled,
                             int presenceGraceSeconds,
							 long connectedAdmissions,
                             long connectedConnections,
                             String clockIncidentId,
							 Timestamp clockCheckedAt,
                             Timestamp clockBlockedAt,
                             long clockCheckAgeMillis,
							 boolean recoveryRecheckRequired)
{
}
