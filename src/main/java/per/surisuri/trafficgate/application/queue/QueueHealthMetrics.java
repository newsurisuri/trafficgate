/*
 * @(#)QueueHealthMetrics.java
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

import java.util.function.LongSupplier;

/**
 * 한 Gate 인스턴스의 작업 점유와 포화 시간을 단조 시각으로 집계한다.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-05
 */
final class QueueHealthMetrics
{
	/**
	 * 건강 확인 작업의 처리 결과.
	 *
	 * @author changyeob lee(surisuri)
	 * @version 1.0 2026-11-05
	 */
	enum EOutcome
	{
		/**
		 * 대상 건강 상태를 갱신했다.
		 */
		REFRESHED,
		/**
		 * 대상 건강 상태를 갱신하지 않았다.
		 */
		NOT_REFRESHED,
		/**
		 * 시각 상태로 인해 건강 확인을 건너뛰었다.
		 */
		CLOCK_SKIPPED,
		/**
		 * 건강 확인이 실패했다.
		 */
		FAILED
	}

	/**
	 * 건강 확인 작업과 포화 지표의 스냅샷.
	 *
	 * @param capacity               최대 예약 작업 수
	 * @param pending                예약된 작업 수
	 * @param running                실행 중인 작업 수
	 * @param peakPending            최대 예약 작업 수 관측값
	 * @param submitted              제출된 작업 수
	 * @param completed              완료된 작업 수
	 * @param refreshed              건강 정보를 갱신한 작업 수
	 * @param notRefreshed           건강 정보를 갱신하지 않은 작업 수
	 * @param clockSkipped           시각 상태로 건너뛴 작업 수
	 * @param failed                 실패한 작업 수
	 * @param dispatchFailures       작업 발송 실패 수
	 * @param rejected               거부된 작업 수
	 * @param cancelled              취소된 작업 수
	 * @param duplicates             중복 제출 수
	 * @param saturationEvents       포화 진입 횟수
	 * @param saturationNanos        누적 포화 시간(나노초)
	 * @param currentSaturationNanos 현재 포화 구간의 경과 시간(나노초)
	 * @param saturated              현재 포화 여부
	 * @author changyeob lee(surisuri)
	 * @version 1.0 2026-11-05
	 */
	record Snapshot(int capacity,
	                int pending,
	                int running,
	                int peakPending,
	                long submitted,
	                long completed,
					long refreshed,
	                long notRefreshed,
	                long clockSkipped,
	                long failed,
	                long dispatchFailures,
					long rejected,
	                long cancelled,
	                long duplicates,
	                long saturationEvents,
	                long saturationNanos,
					long currentSaturationNanos,
	                boolean saturated)
	{
	}

	/**
	 * 동시에 예약할 수 있는 건강 확인 작업 수.
	 */
	private final int capacity;
	/**
	 * 단조 시각 공급자.
	 */
	private final LongSupplier clock;
	/**
	 * 예약된 건강 확인 작업 수.
	 */
	private int pending;
	/**
	 * 실행 중인 건강 확인 작업 수.
	 */
	private int running;
	/**
	 * 최대 예약 작업 수 관측값.
	 */
	private int peakPending;
	/**
	 * 제출된 건강 확인 작업 수.
	 */
	private long submitted;
	/**
	 * 완료된 건강 확인 작업 수.
	 */
	private long completed;
	/**
	 * 건강 상태를 갱신한 작업 수.
	 */
	private long refreshed;
	/**
	 * 건강 상태를 갱신하지 않은 작업 수.
	 */
	private long notRefreshed;
	/**
	 * 시각 상태 때문에 건너뛴 작업 수.
	 */
	private long clockSkipped;
	/**
	 * 실패한 건강 확인 작업 수.
	 */
	private long failed;
	/**
	 * 건강 확인 발송 실패 수.
	 */
	private long dispatchFailures;
	/**
	 * 실행기가 거부한 작업 수.
	 */
	private long rejected;
	/**
	 * 실행 전 취소된 작업 수.
	 */
	private long cancelled;
	/**
	 * 중복 제출된 작업 수.
	 */
	private long duplicates;
	/**
	 * 작업 용량 포화 진입 횟수.
	 */
	private long saturationEvents;
	/**
	 * 종료된 포화 구간의 누적 시간(나노초).
	 */
	private long saturationNanos;
	/**
	 * 현재 포화 구간의 시작 단조 시각, 포화가 아니면 null.
	 */
	private Long saturationStarted;

	/**
	 * 시스템 단조 시각을 사용하는 지표 집계기를 만든다.
	 *
	 * @param capacity 동시에 예약할 수 있는 작업 수
	 */
	QueueHealthMetrics(int capacity)
	{
		this(capacity, System::nanoTime);
	}

	/**
	 * 지정된 단조 시각 공급자를 사용하는 지표 집계기를 만든다.
	 *
	 * @param capacity 동시에 예약할 수 있는 작업 수
	 * @param clock    단조 나노초 시각 공급자
	 */
	QueueHealthMetrics(int capacity, LongSupplier clock)
	{
		this.capacity = capacity;
		this.clock = clock;
	}

	/**
	 * @return 추가로 예약 가능한 작업 수
	 */
	synchronized int available()
	{
		return capacity - pending;
	}

	/**
	 * 작업 자리를 예약하고 필요하면 포화 구간을 시작한다.
	 *
	 * @return 예약에 성공하면 true
	 */
	synchronized boolean reserve()
	{
		if(pending == capacity)
		{
			return false;
		}
		pending++;
		submitted++;
		peakPending = Math.max(peakPending, pending);
		if(pending == capacity)
		{
			saturationStarted = clock.getAsLong();
			saturationEvents++;
		}
		return true;
	}

	/**
	 * 중복 제출을 집계한다.
	 */
	synchronized void duplicate()
	{
		duplicates++;
	}

	/**
	 * 발송 실패를 집계한다.
	 */
	synchronized void dispatchFailed()
	{
		dispatchFailures++;
	}

	/**
	 * 예약된 작업의 실행 시작을 집계한다.
	 */
	synchronized void started()
	{
		running++;
	}

	/**
	 * 작업 결과를 집계하고 예약을 해제한다.
	 *
	 * @param outcome 종료된 작업의 결과
	 * @throws IllegalStateException 실행 또는 예약 수가 부족할 때
	 */
	synchronized void completed(EOutcome outcome)
	{
		if(running < 1 || pending < 1)
		{
			throw new IllegalStateException("health work accounting underflow");
		}
		running--;
		completed++;
		switch(outcome)
		{
			case REFRESHED -> refreshed++;
			case NOT_REFRESHED -> notRefreshed++;
			case CLOCK_SKIPPED -> clockSkipped++;
			case FAILED -> failed++;
		}
		release();
	}

	/**
	 * 거부된 작업의 예약을 해제하고 거부를 집계한다.
	 */
	synchronized void rejected()
	{
		release();
		rejected++;
	}

	/**
	 * 취소된 작업의 예약을 해제하고 취소를 집계한다.
	 */
	synchronized void cancelled()
	{
		release();
		cancelled++;
	}

	/**
	 * 예약을 해제하고 진행 중인 포화 구간을 누적한다.
	 *
	 * @throws IllegalStateException 해제할 예약이 없을 때
	 */
	private void release()
	{
		if(pending < 1)
		{
			throw new IllegalStateException("health work accounting underflow");
		}
		if(saturationStarted != null)
		{
			saturationNanos += Math.max(0, clock.getAsLong() - saturationStarted);
			saturationStarted = null;
		}
		pending--;
	}

	/**
	 * @return 현재 포화 구간을 포함한 집계 스냅샷
	 */
	synchronized Snapshot snapshot()
	{
		long current = saturationStarted == null ? 0 : Math.max(0, clock.getAsLong() - saturationStarted);
		return new Snapshot(capacity, pending, running, peakPending, submitted, completed, refreshed, notRefreshed, clockSkipped, failed, dispatchFailures, rejected, cancelled, duplicates, saturationEvents,
		                    saturationNanos + current, current, saturationStarted != null);
	}
}
