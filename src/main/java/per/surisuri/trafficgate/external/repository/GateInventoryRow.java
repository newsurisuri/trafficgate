/*
 * @(#)GateInventoryRow.java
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
 * 예상 Gate 슬롯별 보고 집계의 DB 조회 결과.
 *
 * @param slot                        예상 배포 슬롯
 * @param totalReports                슬롯의 전체 보고 수
 * @param recentReports               슬롯의 최근 보고 수
 * @param recentPreserveDisabled      최근 보고 중 장애 보존 설정이 꺼진 수
 * @param recentWorkerConfigured      최근 보고 중 작업자가 설정된 수
 * @param lastSeenAt                  슬롯의 마지막 보고 시각
 * @param unexpectedRecentReports     예상 밖 슬롯의 최근 보고 수
 * @param recentWaitingLeasesDisabled 최근 보고 중 대기 리스 설정이 꺼진 수
 * @param recentWaitingLeasesUnknown  최근 보고 중 대기 리스 설정을 알 수 없는 수
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-08
 */
public record GateInventoryRow(String slot,
                               long totalReports,
                               long recentReports,
                               long recentPreserveDisabled,
							   long recentWorkerConfigured,
                               Timestamp lastSeenAt,
                               long unexpectedRecentReports,
							   long recentWaitingLeasesDisabled,
                               long recentWaitingLeasesUnknown)
{
}
