/*
 * @(#)AdminConfigAuditEntity.java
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
package per.surisuri.trafficgate.external.entity;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import per.surisuri.trafficgate.domain.queue.EAdminAuditAction;

import java.time.Instant;
import java.util.UUID;

/**
 * 관리자 설정 및 키 발급의 단순 감사 기록 생성 모델.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-06
 */
@Entity
@Table(name = "admin_config_audit")
public class AdminConfigAuditEntity
{
	/**
	 * 감사 기록 식별자.
	 */
	@Id
	private UUID id;
	/**
	 * 대상이 속한 테넌트 식별자.
	 */
	@Column(name = "tenant_id", nullable = false, length = 128)
	private String tenantId;
	/**
	 * 변경된 대상 식별자.
	 */
	@Column(name = "target_id", nullable = false, length = 128)
	private String targetId;
	/**
	 * 감사 대상 작업.
	 */
	@Enumerated(EnumType.STRING)
	@Column(nullable = false, length = 16)
	private EAdminAuditAction action;
	/**
	 * 변경 당시 설정 버전.
	 */
	@Column(name = "config_version", nullable = false)
	private long configVersion;
	/**
	 * 입장 정원.
	 */
	@Column(nullable = false)
	private int capacity;
	/**
	 * 설정된 대기 인원 한도.
	 */
	@Column(name = "max_waiting")
	private int maxWaiting;
	/**
	 * 대기 인원 한도 적용 여부.
	 */
	@Column(name = "waiting_limit_enabled")
	private boolean waitingLimitEnabled;
	/**
	 * 입장 이용 시간(초).
	 */
	@Column(name = "use_seconds", nullable = false)
	private int useSeconds;
	/**
	 * 등록된 대상 입장 주소.
	 */
	@Column(name = "landing_url", length = 2048)
	private String landingUrl;
	/**
	 * 입장 연결 종료 감지 사용 여부.
	 */
	@Column(name = "presence_disconnect_enabled")
	private boolean presenceDisconnectEnabled;
	/**
	 * 입장 연결 종료 유예 시간(초).
	 */
	@Column(name = "presence_grace_seconds")
	private int presenceGraceSeconds;
	/**
	 * 관련 대상 서비스 식별자.
	 */
	@Column(name = "service_id", length = 128)
	private String serviceId;
	/**
	 * 관련 서비스 키 식별자.
	 */
	@Column(name = "key_id", length = 128)
	private String keyId;
	/**
	 * 관련 공개 경로 식별자.
	 */
	@Column(name = "route_id")
	private UUID routeId;
	/**
	 * 변경 전 경로 만료 시각.
	 */
	@Column(name = "route_old_expires_at")
	private Instant routeOldExpiresAt;
	/**
	 * 변경 후 경로 만료 시각.
	 */
	@Column(name = "route_new_expires_at")
	private Instant routeNewExpiresAt;

	/**
	 * JPA에서 사용할 기본 생성자다.
	 */
	protected AdminConfigAuditEntity()
	{
	}

	/**
	 * 설정 또는 키 변경 감사 기록을 생성한다. 기록 시각은 DB 기본값을 사용하며 비밀이나 해시는 전달하지 않는다.
	 *
	 * @param id                        감사 기록 식별자
	 * @param tenantId                  대상이 속한 테넌트 식별자
	 * @param targetId                  설정이 변경된 대상 식별자
	 * @param action                    감사 대상 작업
	 * @param configVersion             변경 당시 설정 버전
	 * @param capacity                  입장 정원
	 * @param maxWaiting                대기 인원 상한 설정값
	 * @param waitingLimitEnabled       대기 인원 상한 적용 여부
	 * @param useSeconds                이용 시간(초)
	 * @param landingUrl                등록된 대상 페이지 주소; 미설정이면 null
	 * @param presenceDisconnectEnabled 연결 중단에 따른 이용 종료 기능의 사용 여부
	 * @param presenceGraceSeconds      연결 중단 유예 시간(초)
	 * @param serviceId                 관련 서비스 식별자; 해당하지 않으면 null
	 * @param keyId                     관련 키 식별자; 해당하지 않으면 null
	 */
	public AdminConfigAuditEntity(UUID id, String tenantId, String targetId, EAdminAuditAction action,
								  long configVersion, int capacity, int maxWaiting, boolean waitingLimitEnabled,
								  int useSeconds, String landingUrl, boolean presenceDisconnectEnabled,
								  int presenceGraceSeconds, String serviceId, String keyId)
	{
		this(id, tenantId, targetId, action, configVersion, capacity, maxWaiting, waitingLimitEnabled, useSeconds,
			 landingUrl, presenceDisconnectEnabled, presenceGraceSeconds, serviceId, keyId, null, null, null);
	}

	/**
	 * 경로 정보가 포함된 감사 기록을 생성한다. 서명 토큰 대신 경로 식별자와 변경 전후 기한을 저장한다.
	 *
	 * @param id                        감사 기록 식별자
	 * @param tenantId                  대상이 속한 테넌트 식별자
	 * @param targetId                  설정이 변경된 대상 식별자
	 * @param action                    감사 대상 작업
	 * @param configVersion             변경 당시 설정 버전
	 * @param capacity                  입장 정원
	 * @param maxWaiting                대기 인원 상한 설정값
	 * @param waitingLimitEnabled       대기 인원 상한 적용 여부
	 * @param useSeconds                이용 시간(초)
	 * @param landingUrl                등록된 대상 페이지 주소; 미설정이면 null
	 * @param presenceDisconnectEnabled 연결 중단에 따른 이용 종료 기능의 사용 여부
	 * @param presenceGraceSeconds      연결 중단 유예 시간(초)
	 * @param serviceId                 관련 서비스 식별자; 해당하지 않으면 null
	 * @param keyId                     관련 키 식별자; 해당하지 않으면 null
	 * @param routeId                   변경된 경로 식별자; 해당하지 않으면 null
	 * @param oldExpiresAt              기존 경로 만료 시각; 해당하지 않으면 null
	 * @param newExpiresAt              변경된 경로 만료 시각; 해당하지 않으면 null
	 */
	public AdminConfigAuditEntity(UUID id, String tenantId, String targetId, EAdminAuditAction action,
								  long configVersion, int capacity, int maxWaiting, boolean waitingLimitEnabled,
								  int useSeconds, String landingUrl, boolean presenceDisconnectEnabled,
								  int presenceGraceSeconds, String serviceId, String keyId, UUID routeId,
								  Instant oldExpiresAt, Instant newExpiresAt)
	{
		this.id = id;
		this.tenantId = tenantId;
		this.targetId = targetId;
		this.action = action;
		this.configVersion = configVersion;
		this.capacity = capacity;
		this.maxWaiting = maxWaiting;
		this.waitingLimitEnabled = waitingLimitEnabled;
		this.useSeconds = useSeconds;
		this.landingUrl = landingUrl;
		this.presenceDisconnectEnabled = presenceDisconnectEnabled;
		this.presenceGraceSeconds = presenceGraceSeconds;
		this.serviceId = serviceId;
		this.keyId = keyId;
		this.routeId = routeId;
		this.routeOldExpiresAt = oldExpiresAt;
		this.routeNewExpiresAt = newExpiresAt;
	}
}
