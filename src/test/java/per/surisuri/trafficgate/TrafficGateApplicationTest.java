/*
 * @(#)TrafficGateApplicationTest.java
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
package per.surisuri.trafficgate;

import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.transaction.PlatformTransactionManager;
import per.surisuri.trafficgate.domain.queue.AdminTargetPort;
import per.surisuri.trafficgate.domain.queue.AdmissionStatePort;
import per.surisuri.trafficgate.domain.queue.ClockSafetyPort;
import per.surisuri.trafficgate.domain.queue.GateInstanceReportPort;
import per.surisuri.trafficgate.domain.queue.GateInventoryConfigPort;
import per.surisuri.trafficgate.domain.queue.GateInventoryPort;
import per.surisuri.trafficgate.domain.queue.GateRoutePort;
import per.surisuri.trafficgate.domain.queue.PresenceLeasePort;
import per.surisuri.trafficgate.domain.queue.QueueMaintenancePort;
import per.surisuri.trafficgate.domain.queue.QueueStatePort;
import per.surisuri.trafficgate.domain.queue.TargetGuardRepository;
import per.surisuri.trafficgate.domain.queue.TenantRecoveryPolicyPort;
import per.surisuri.trafficgate.domain.queue.WaitingConnectionLeasePort;
import per.surisuri.trafficgate.domain.queue.WaitingLivenessEvidencePort;

/**
 * 애플리케이션 컨텍스트의 시작을 검증한다.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-03
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.NONE, properties = {
		"spring.autoconfigure.exclude=org.springframework.boot.jdbc.autoconfigure.DataSourceAutoConfiguration,"
				+ "org.springframework.boot.hibernate.autoconfigure.HibernateJpaAutoConfiguration,="
				+ "org.springframework.boot.flyway.autoconfigure.FlywayAutoConfiguration="})
class TrafficGateApplicationTest
{
	/**
	 * 트랜잭션 경계 계약.
	 */
	@MockitoBean
	private PlatformTransactionManager transactionManager;

	/**
	 * 관리 대상 저장소 계약.
	 */
	@MockitoBean
	private AdminTargetPort adminTargetPort;
	/**
	 * 공개 경로 저장소 계약.
	 */
	@MockitoBean
	private GateRoutePort gateRoutePort;
	/**
	 * 입장 상태 저장소 계약.
	 */
	@MockitoBean
	private AdmissionStatePort admissionStatePort;
	/**
	 * 대기열 건강·복구 유지보수 저장소 계약.
	 */
	@MockitoBean
	private QueueMaintenancePort queueMaintenancePort;
	/**
	 * 대상 상태 저장소 계약.
	 */
	@MockitoBean
	private TargetGuardRepository guardRepository;

	/**
	 * 대기열과 대상 상태 저장소 계약.
	 */
	@MockitoBean
	private QueueStatePort queueStatePort;

	/**
	 * 입장 연결 리스 저장소 계약.
	 */
	@MockitoBean
	private PresenceLeasePort presenceLeasePort;

	/**
	 * 대기 연결 리스 저장소 계약.
	 */
	@MockitoBean
	private WaitingConnectionLeasePort waitingConnectionLeasePort;

	/**
	 * 대기 연결 관찰 근거 저장소 계약.
	 */
	@MockitoBean
	private WaitingLivenessEvidencePort waitingLivenessEvidencePort;

	/**
	 * 시각 사고 및 기한 보정 저장소 계약.
	 */
	@MockitoBean
	private ClockSafetyPort clockSafetyPort;

	/**
	 * 테넌트 복구 정책 저장소 계약.
	 */
	@MockitoBean
	private TenantRecoveryPolicyPort tenantRecoveryPolicyPort;
	/**
	 * Gate 인스턴스 보고 저장소 계약.
	 */
	@MockitoBean
	private GateInstanceReportPort gateInstanceReportPort;
	/**
	 * Gate 보고 비교 저장소 계약.
	 */
	@MockitoBean
	private GateInventoryPort gateInventoryPort;
	/**
	 * Gate 예상 구성 저장소 계약.
	 */
	@MockitoBean
	private GateInventoryConfigPort gateInventoryConfigPort;

	/**
	 * 애플리케이션 컨텍스트가 시작되는지 검증한다.
	 */
	@Test
	void applicationContextStarts()
	{
	}
}
