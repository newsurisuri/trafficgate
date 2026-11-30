/*
 * @(#)AdmissionService.java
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
package per.surisuri.trafficgate.application.queue;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import per.surisuri.trafficgate.common.tenant.TenantContext;
import per.surisuri.trafficgate.domain.queue.AdmissionRecord;
import per.surisuri.trafficgate.domain.queue.AdmissionSecretPort;
import per.surisuri.trafficgate.domain.queue.AdmissionStatePort;
import per.surisuri.trafficgate.domain.queue.EAdmissionEligibility;
import per.surisuri.trafficgate.domain.queue.EQueueStatus;
import per.surisuri.trafficgate.domain.queue.ETargetGuardState;
import per.surisuri.trafficgate.domain.queue.QueueGuard;
import per.surisuri.trafficgate.domain.queue.QueueProjectionInconsistentException;
import per.surisuri.trafficgate.domain.queue.QueueProjectionPort;
import per.surisuri.trafficgate.domain.queue.QueueStatePort;

import java.util.UUID;

/**
 * 예약 수락, 서비스 인증, 일회용 코드 교환과 입장 검증을 수행한다.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-03
 */
@Service
public class AdmissionService
{
	/**
	 * 입장 상태 저장소 계약.
	 */
	private final AdmissionStatePort admissions;
	/**
	 * 입장 코드 생성·암호화 계약.
	 */
	private final AdmissionSecretPort secrets;
	/**
	 * 대기열과 대상 상태 저장소 계약.
	 */
	private final QueueStatePort state;
	/**
	 * Redis 대기열 투영 계약.
	 */
	private final QueueProjectionPort projection;
	/**
	 * 입장 코드의 교환 가능 시간(초).
	 */
	private final int exchangeSeconds;
	/**
	 * request-time 불일치 차단 서비스.
	 */
	private final QueueRecoveryService recovery;

	/**
	 * 입장 상태, 비밀 처리와 대기열 정합성 확인 기능을 연결한다.
	 *
	 * @param admissions      입장 상태 저장소
	 * @param secrets         코드·서비스 비밀 처리 포트
	 * @param state           대상 및 대기열 상태 저장소
	 * @param projection      Redis 대기열 투영 확인 포트
	 * @param recovery        Redis 불일치 차단 서비스
	 * @param exchangeSeconds 입장 코드 교환 허용 시간(1~3,600초)
	 * @throws IllegalArgumentException 교환 허용 시간이 범위를 벗어난 경우
	 */
	public AdmissionService(AdmissionStatePort admissions, AdmissionSecretPort secrets, QueueStatePort state, QueueProjectionPort projection, QueueRecoveryService recovery, @Value("${trafficgate.admission.exchange-seconds:30}") int exchangeSeconds)
	{
        if(exchangeSeconds < 1 || exchangeSeconds > 3600)
        {
            throw new IllegalArgumentException("invalid exchange window");
        }
		this.admissions = admissions;
		this.secrets = secrets;
		this.state = state;
		this.projection = projection;
		this.recovery = recovery;
		this.exchangeSeconds = exchangeSeconds;
	}

	/**
	 * 입장 코드 발급에 필요한 키가 준비되었는지 확인한다.
	 *
	 * @return 코드 암호화 기능을 사용할 수 있으면 true
	 */
	public boolean canIssueCode()
	{
		return secrets.isAvailable();
	}

	/**
	 * 예약된 방문자에게 교환 코드를 발급한다. 같은 멱등 키의 재시도에는 기존 코드를 반환한다.
	 *
	 * @param target         대상 식별자
	 * @param admissionId    예약 항목 식별자
	 * @param visitor        상위 인증 경계에서 확인한 방문자 식별자
	 * @param idempotencyKey 코드 발급 재시도를 식별할 키
	 * @return 입장 코드와 교환 기한
	 * @throws IllegalArgumentException   식별자나 입장 항목 ID가 유효하지 않은 경우
	 * @throws AdmissionConflictException 이미 다른 멱등 키로 코드를 발급한 경우
	 * @throws AdmissionDeniedException   코드 발급 자격 또는 기한이 유효하지 않은 경우
	 * @throws IllegalStateException      테넌트 문맥이나 대상 상태를 사용할 수 없는 경우
	 */
	@Transactional(timeout = 5, noRollbackFor = QueueProjectionInconsistentException.class)
	public ClaimResult claim(String target, UUID admissionId, String visitor, String idempotencyKey)
	{
		String tenant = TenantContext.requireTenantId();
		identifier(target);
		identifier(visitor);
		identifier(idempotencyKey);
		requireId(admissionId);
		QueueGuard guard = guard(tenant, target);
		AdmissionRecord entry = admissions.find(tenant, target, admissionId.toString(), guard.epoch(), true).orElseThrow(AdmissionService::unavailable);
        if(!entry.visitorId().equals(visitor) || entry.status() != EQueueStatus.RESERVED)
        {
            throw unavailable();
        }
		String code;
		if(entry.claimedAt() == null)
		{
			code = secrets.newCode();
			String encrypted = secrets.seal(code, tenant, target, guard.epoch(), entry.id());
            if(!admissions.claim(tenant, target, entry.id(), visitor, guard.epoch(), secrets.digest(code), encrypted, secrets.digest(idempotencyKey), exchangeSeconds))
            {
                throw unavailable();
            }
			entry = admissions.find(tenant, target, entry.id(), guard.epoch(), true).orElseThrow(AdmissionService::unavailable);
		}
		else
		{
            if(!secrets.matches(entry.claimKeyHash(), idempotencyKey))
            {
                throw new AdmissionConflictException();
            }
            if(entry.codeCiphertext() == null)
            {
                throw unavailable();
            }
			code = secrets.open(entry.codeCiphertext(), tenant, target, guard.epoch(), entry.id());
		}
		requireValid(tenant, target, guard, entry.id(), EAdmissionEligibility.CLAIM);
		return new ClaimResult(code, entry.exchangeUntil());
	}

	/**
	 * 인증된 대상 서버가 발급된 코드를 교환해 예약을 입장 상태로 전환한다.
	 * 동일 서비스와 멱등 키의 재시도는 허용된 기간에 기존 입장 결과를 반환한다.
	 *
	 * @param target         대상 식별자
	 * @param serviceId      대상 서버 서비스 식별자
	 * @param keyId          서비스 키 식별자
	 * @param serviceSecret  대상 서버 서비스 비밀
	 * @param code           방문자에게 발급된 입장 코드
	 * @param idempotencyKey 코드 교환 재시도를 식별할 키
	 * @return 입장 항목 식별자와 절대 이용 기한
	 * @throws IllegalArgumentException      식별자 또는 비밀의 형식이 유효하지 않은 경우
	 * @throws TargetAuthenticationException 서비스 자격이 유효하지 않은 경우
	 * @throws AdmissionDeniedException      코드·교환 기한 또는 입장 자격이 유효하지 않은 경우
	 * @throws AdmissionConflictException    이미 다른 서비스 또는 멱등 키로 교환한 경우
	 * @throws IllegalStateException         테넌트 문맥이나 대상 상태를 사용할 수 없는 경우
	 */
	@Transactional(timeout = 5, noRollbackFor = QueueProjectionInconsistentException.class)
	public AdmissionResult exchange(String target, String serviceId, String keyId, String serviceSecret, String code, String idempotencyKey)
	{
		String tenant = TenantContext.requireTenantId();
		identifier(target);
		identifier(serviceId);
		identifier(keyId);
		secret(serviceSecret);
		secret(code);
		identifier(idempotencyKey);
		QueueGuard guard = guard(tenant, target);
		authenticate(tenant, target, serviceId, keyId, serviceSecret);
		AdmissionRecord entry = admissions.findByCode(tenant, target, secrets.digest(code), guard.epoch()).orElseThrow(AdmissionDeniedException::new);
		EAdmissionEligibility eligibility;
        if(entry.status() == EQueueStatus.RESERVED)
        {
            if(!admissions.exchange(tenant, target, entry.id(), guard.epoch(), serviceId, secrets.digest(idempotencyKey)))
            {
                throw new AdmissionDeniedException();
            }
            entry = admissions.find(tenant, target, entry.id(), guard.epoch(), true).orElseThrow(AdmissionService::unavailable);
            eligibility = EAdmissionEligibility.ACTIVE;
        }
        else
        {
            if(entry.status() == EQueueStatus.ACTIVE && serviceId.equals(entry.exchangeServiceId())
                    && secrets.matches(entry.exchangeKeyHash(), idempotencyKey))
            {
                eligibility = EAdmissionEligibility.RETRY;
            }
            else
            {
                if(entry.status() == EQueueStatus.ACTIVE)
                {
                    throw new AdmissionConflictException();
                }
                else
                {
                    throw new AdmissionDeniedException();
                }
            }
        }
		requireValid(tenant, target, guard, entry.id(), eligibility);
		return result(entry);
	}

	/**
	 * 인증된 대상 서버의 입장 항목이 현재 이용 가능한지 확인한다.
	 *
	 * @param target        대상 식별자
	 * @param serviceId     대상 서버 서비스 식별자
	 * @param keyId         서비스 키 식별자
	 * @param serviceSecret 대상 서버 서비스 비밀
	 * @param admissionId   확인할 입장 항목 식별자
	 * @return 유효한 입장의 식별자와 절대 이용 기한
	 * @throws IllegalArgumentException      식별자 또는 서비스 비밀의 형식이 유효하지 않은 경우
	 * @throws TargetAuthenticationException 서비스 자격이 유효하지 않은 경우
	 * @throws AdmissionDeniedException      입장 항목이나 이용 자격이 유효하지 않은 경우
	 * @throws IllegalStateException         테넌트 문맥이나 대상 상태를 사용할 수 없는 경우
	 */
	@Transactional(timeout = 5, noRollbackFor = QueueProjectionInconsistentException.class)
	public AdmissionResult verify(String target, String serviceId, String keyId, String serviceSecret, UUID admissionId)
	{
		String tenant = TenantContext.requireTenantId();
		identifier(target);
		identifier(serviceId);
		identifier(keyId);
		secret(serviceSecret);
		requireId(admissionId);
		QueueGuard guard = guard(tenant, target);
		authenticate(tenant, target, serviceId, keyId, serviceSecret);
		AdmissionRecord entry = admissions.find(tenant, target, admissionId.toString(), guard.epoch(), false).orElseThrow(AdmissionDeniedException::new);
		requireValid(tenant, target, guard, entry.id(), EAdmissionEligibility.ACTIVE);
		return result(entry);
	}

	/**
	 * 인증된 대상 서비스가 입장을 명시적으로 종료한다. 이미 종료된 항목의 재요청은 성공한다.
	 *
	 * @param target        대상 식별자
	 * @param serviceId     대상 서버 서비스 식별자
	 * @param keyId         서비스 키 식별자
	 * @param serviceSecret 대상 서버 서비스 비밀
	 * @param admissionId   종료할 입장 항목 식별자
	 * @throws IllegalArgumentException      식별자 또는 서비스 비밀의 형식이 유효하지 않은 경우
	 * @throws TargetAuthenticationException 서비스 자격이 유효하지 않은 경우
	 * @throws AdmissionDeniedException      종료할 항목이 없거나 입장 상태가 아닌 경우
	 * @throws IllegalStateException         테넌트 문맥이나 대상 상태를 사용할 수 없는 경우
	 */
	@Transactional(timeout = 5)
	public void release(String target, String serviceId, String keyId, String serviceSecret, UUID admissionId)
	{
		String tenant = TenantContext.requireTenantId();
		identifier(target);
		identifier(serviceId);
		identifier(keyId);
		secret(serviceSecret);
		requireId(admissionId);
		QueueGuard guard = state.lock(tenant, target).orElseThrow(AdmissionService::unavailable);
        if(guard.state() != ETargetGuardState.RUNNING)
        {
            throw unavailable();
        }
		authenticate(tenant, target, serviceId, keyId, serviceSecret);
		AdmissionRecord entry = admissions.find(tenant, target, admissionId.toString(), guard.epoch(), true).orElseThrow(AdmissionDeniedException::new);
        if(entry.status() == EQueueStatus.RELEASED)
        {
            return;
        }
        if(entry.status() != EQueueStatus.ACTIVE || !admissions.release(tenant, target, entry.id(), guard.epoch()))
        {
            throw new AdmissionDeniedException();
        }
	}

	/**
	 * 건강한 대상의 기한이 지난 예약·입장을 만료하고 관련 연결 기록을 정리한다.
	 *
	 * @param target 대상 식별자
	 * @return 만료된 예약·입장 항목 수
	 * @throws IllegalArgumentException 대상 식별자가 유효하지 않은 경우
	 * @throws IllegalStateException    테넌트 문맥이나 대상의 건강 상태를 사용할 수 없는 경우
	 */
	@Transactional(timeout = 5)
	public int expireDue(String target)
	{
		String tenant = TenantContext.requireTenantId();
		identifier(target);
		QueueGuard guard = state.lock(tenant, target).orElseThrow(AdmissionService::unavailable);
        if(guard.state() != ETargetGuardState.RUNNING || !guard.healthy())
        {
            throw unavailable();
        }
		int expired = admissions.expireDue(tenant, target, guard.epoch());
        if(!state.isHealthy(tenant, target, guard.epoch()))
        {
            throw unavailable();
        }
		return expired;
	}

	/**
	 * 대상 잠금과 건강·동기화 상태 및 Redis 투영 접근을 확인한다.
	 *
	 * @param tenant 현재 테넌트 식별자
	 * @param target 대상 식별자
	 * @return 확인한 대상 상태
	 * @throws IllegalStateException 대상을 사용할 수 없거나 상태가 유효하지 않은 경우
	 */
	private QueueGuard guard(String tenant, String target)
	{
		QueueGuard guard = state.lock(tenant, target).orElseThrow(AdmissionService::unavailable);
        if(guard.state() != ETargetGuardState.RUNNING || !guard.healthy() || guard.nextOperationSequence() != guard.appliedSequence())
        {
            throw unavailable();
        }
		try
		{
			var redisHead = projection.head(tenant, target, guard.epoch(), guard.appliedSequence());
			var databaseHead = state.waitingHead(tenant, target, guard.epoch());
			if(!databaseHead.map(item -> UUID.fromString(item.id())).equals(redisHead))
			{
				throw new QueueProjectionInconsistentException();
			}
		}
		catch(QueueProjectionInconsistentException exception)
		{
			recovery.blockRedis(target, guard.epoch());
			throw exception;
		}
		return guard;
	}

	/**
	 * 대상에 귀속된 활성 서비스 키로 인증한다.
	 *
	 * @param tenant        현재 테넌트 식별자
	 * @param target        대상 식별자
	 * @param serviceId     대상 서버 서비스 식별자
	 * @param keyId         서비스 키 식별자
	 * @param serviceSecret 확인할 서비스 비밀
	 * @throws TargetAuthenticationException 키가 없거나 비밀이 일치하지 않는 경우
	 */
	private void authenticate(String tenant, String target, String serviceId, String keyId, String serviceSecret)
	{
		String expected = admissions.serviceSecretHash(tenant, target, serviceId, keyId).orElseThrow(TargetAuthenticationException::new);
        if(!secrets.matches(expected, serviceSecret))
        {
            throw new TargetAuthenticationException();
        }
	}

	/**
	 * 요청별 입장 자격을 확인하고, 거부 시 대상 건강 실패와 자격 실패를 구분한다.
	 *
	 * @param tenant      현재 테넌트 식별자
	 * @param target      대상 식별자
	 * @param guard       잠긴 대상 상태
	 * @param id          입장 항목의 UUID 문자열
	 * @param eligibility 확인할 요청 종류
	 * @throws AdmissionDeniedException 대상은 건강하지만 입장 자격이 없는 경우
	 * @throws IllegalStateException    대상의 건강 상태가 만료된 경우
	 */
	private void requireValid(String tenant, String target, QueueGuard guard, String id, EAdmissionEligibility eligibility)
	{
		if(!admissions.eligible(tenant, target, id, guard.epoch(), eligibility))
		{
            if(!state.isHealthy(tenant, target, guard.epoch()))
            {
                throw unavailable();
            }
			throw new AdmissionDeniedException();
		}
	}

	/**
	 * 입장 항목을 대상 서버에 반환할 결과로 변환한다.
	 *
	 * @param entry 입장 항목
	 * @return 항목 식별자와 절대 이용 기한
	 */
	private static AdmissionResult result(AdmissionRecord entry)
	{
		return new AdmissionResult(UUID.fromString(entry.id()), entry.activeUntil());
	}

	/**
	 * @return 내부 대상 상태를 노출하지 않는 입장 불가 예외
	 */
	private static IllegalStateException unavailable()
	{
		return new IllegalStateException("admission unavailable");
	}

	/**
	 * 입장 항목 ID가 지정됐는지 확인한다.
	 *
	 * @param value 확인할 입장 항목 ID
	 * @throws IllegalArgumentException ID가 null인 경우
	 */
	private static void requireId(UUID value)
	{
        if(value == null)
        {
            throw new IllegalArgumentException("admission id required");
        }
	}

	/**
	 * 식별자의 빈 값과 최대 길이를 확인한다.
	 *
	 * @param value 확인할 식별자
	 * @throws IllegalArgumentException null, 공백 또는 128자를 초과한 경우
	 */
	private static void identifier(String value)
	{
        if(value == null || value.isBlank() || value.length() > 128)
        {
            throw new IllegalArgumentException("invalid identifier");
        }
	}

	/**
	 * 서비스 비밀 또는 입장 코드의 길이를 확인한다.
	 *
	 * @param value 확인할 비밀 값
	 * @throws IllegalArgumentException null이거나 32~256자 범위를 벗어난 경우
	 */
	private static void secret(String value)
	{
		if(value == null || value.length() < 32 || value.length() > 256)
			throw new IllegalArgumentException("invalid credential");
	}
}
