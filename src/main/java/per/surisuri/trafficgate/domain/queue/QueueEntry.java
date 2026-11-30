/*
 * @(#)QueueEntry.java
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

import java.time.Duration;
import java.time.Instant;
import java.util.Objects;

/**
 * 한 방문자의 한 대상에 대한 대기 및 입장 상태를 관리한다.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-03
 */
public final class QueueEntry
{
	/**
	 * 대기 항목이 속한 테넌트 식별자.
	 */
	private final String tenantId;
	/**
	 * 대기 항목이 속한 대상 식별자.
	 */
	private final String targetId;
	/**
	 * 대기 방문자 식별자.
	 */
	private final String visitorId;
	/**
	 * 대기 항목의 현재 상태.
	 */
	private EQueueStatus status;
	/**
	 * 입장이 예약된 시각.
	 */
	private Instant reservedAt;
	/**
	 * 입장 코드 발급 기한.
	 */
	private Instant claimUntil;
	/**
	 * 입장 코드가 발급된 시각.
	 */
	private Instant claimedAt;
	/**
	 * 입장 코드 교환 기한.
	 */
	private Instant exchangeUntil;
	/**
	 * 입장 이용 종료 기한.
	 */
	private Instant activeUntil;

	/**
	 * 대기 상태의 새 항목을 만든다.
	 *
	 * @param tenantId  테넌트 식별자
	 * @param targetId  대상 식별자
	 * @param visitorId 방문자 식별자
	 */
	private QueueEntry(String tenantId, String targetId, String visitorId)
	{
		this.tenantId = requireIdentifier(tenantId, "tenantId");
		this.targetId = requireIdentifier(targetId, "targetId");
		this.visitorId = requireIdentifier(visitorId, "visitorId");
		this.status = EQueueStatus.WAITING;
	}

	/**
	 * 대기 상태의 방문자를 생성한다.
	 *
	 * @param tenantId  테넌트 식별자
	 * @param targetId  보호 대상 식별자
	 * @param visitorId 방문자 식별자
	 * @return 새 대기 항목
	 */
	public static QueueEntry waiting(String tenantId, String targetId, String visitorId)
	{
		return new QueueEntry(tenantId, targetId, visitorId);
	}

	/**
	 * 대기 중인 방문자에게 정해진 시간 동안 입장을 예약한다.
	 *
	 * @param now         예약 시각
	 * @param claimWindow 입장 요청을 수락하는 시간
	 */
	public void reserve(Instant now, Duration claimWindow)
	{
		requireStatus(EQueueStatus.WAITING);
		Objects.requireNonNull(now, "now");
		requirePositive(claimWindow, "claimWindow");
		Instant deadline = now.plus(claimWindow);
		reservedAt = now;
		claimUntil = deadline;
		status = EQueueStatus.RESERVED;
	}

	/**
	 * 예약을 수락하고 최초 수락 시각부터 고정된 교환 기한을 부여한다.
	 *
	 * @param now            입장 요청 시각
	 * @param exchangeWindow 코드 교환에 허용되는 시간
	 */
	public void claim(Instant now, Duration exchangeWindow)
	{
		requireStatus(EQueueStatus.RESERVED);
		Objects.requireNonNull(now, "now");
		requirePositive(exchangeWindow, "exchangeWindow");
		if(now.isBefore(reservedAt))
		{
			throw new IllegalArgumentException("claim time precedes reservation");
		}
		if(claimedAt != null)
		{
			if(now.isBefore(claimedAt) || !now.isBefore(exchangeUntil))
			{
				throw new IllegalStateException("claim is outside the exchange window");
			}
			return;
		}
		if(!now.isBefore(claimUntil))
		{
			throw new IllegalStateException("claim deadline has passed");
		}
		Instant deadline = now.plus(exchangeWindow);
		claimedAt = now;
		exchangeUntil = deadline;
	}

	/**
	 * 코드 교환에 성공한 예약을 입장 상태로 전환한다.
	 *
	 * @param now       코드 교환 시각
	 * @param useWindow 최대 이용 시간
	 */
	public void activate(Instant now, Duration useWindow)
	{
		requireStatus(EQueueStatus.RESERVED);
		Objects.requireNonNull(now, "now");
		requirePositive(useWindow, "useWindow");
		if(claimedAt == null || now.isBefore(claimedAt) || !now.isBefore(exchangeUntil))
		{
			throw new IllegalStateException("reservation cannot be activated at this time");
		}
		Instant deadline = now.plus(useWindow);
		activeUntil = deadline;
		status = EQueueStatus.ACTIVE;
	}

	/**
	 * 입장 중인 방문자의 자리를 해제한다.
	 */
	public void release()
	{
		requireStatus(EQueueStatus.ACTIVE);
		status = EQueueStatus.RELEASED;
	}

	/**
	 * 예약 또는 이용 기한이 지난 경우 항목을 만료한다.
	 *
	 * @param now 만료 여부를 확인할 시각
	 * @return 이 호출에서 만료한 경우 true
	 */
	public boolean expireIfDue(Instant now)
	{
		Objects.requireNonNull(now, "now");
		Instant deadline = switch(status)
		{
			case RESERVED -> claimedAt == null ? claimUntil : exchangeUntil;
			case ACTIVE -> activeUntil;
			default -> null;
		};
		if(deadline == null || now.isBefore(deadline))
		{
			return false;
		}
		status = EQueueStatus.EXPIRED;
		return true;
	}

	/**
	 * @return 현재 상태
	 */
	public EQueueStatus status()
	{
		return status;
	}

	/**
	 * @return 코드 교환 기한; 아직 수락하지 않았다면 null
	 */
	public Instant exchangeUntil()
	{
		return exchangeUntil;
	}

	/**
	 * @return 이용 기한; 아직 입장하지 않았다면 null
	 */
	public Instant activeUntil()
	{
		return activeUntil;
	}

	/**
	 * 현재 상태가 필요한 상태인지 확인한다.
	 *
	 * @param expected 필요한 대기 상태
	 */
	private void requireStatus(EQueueStatus expected)
	{
		if(status != expected)
		{
			throw new IllegalStateException("invalid queue state: " + status);
		}
	}

	/**
	 * 식별자가 비어 있지 않은지 확인한다.
	 *
	 * @param value 검사할 식별자
	 * @param name  오류에 사용할 필드명
	 * @return 검증된 식별자
	 */
	private static String requireIdentifier(String value, String name)
	{
		if(value == null || value.isBlank())
		{
			throw new IllegalArgumentException(name + " must not be blank");
		}
		return value;
	}

	/**
	 * 시간이 존재하고 양수인지 확인한다.
	 *
	 * @param value 검사할 시간
	 * @param name  오류에 사용할 필드명
	 */
	private static void requirePositive(Duration value, String name)
	{
		Objects.requireNonNull(value, name);
		if(value.isNegative() || value.isZero())
		{
			throw new IllegalArgumentException(name + " must be positive");
		}
	}
}
