/*
 * @(#)QueueRecoveryProjectionPort.java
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

/**
 * 복구 초기화의 원자적이고 세대별로 분리된 계약.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-03
 */
public interface QueueRecoveryProjectionPort
{
	/**
	 * 복구 식별자와 세대에 결합된 빈 투영을 원자적으로 초기화한다.
	 *
	 * @param tenant     테넌트 식별자
	 * @param target     대상 식별자
	 * @param epoch      복구할 대기열 세대
	 * @param recoveryId 복구 식별자
	 */
	void initialize(String tenant, String target, long epoch, String recoveryId);

	/**
	 * 같은 복구로 초기화된 투영이 아직 비어 있는지 확인한다.
	 *
	 * @param tenant     테넌트 식별자
	 * @param target     대상 식별자
	 * @param epoch      확인할 대기열 세대
	 * @param recoveryId 복구 식별자
	 * @return 초기 메타데이터와 빈 대기열이 일치하면 true
	 */
	boolean isInitializedEmpty(String tenant, String target, long epoch, String recoveryId);
}
