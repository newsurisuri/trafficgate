/*
 * @(#)WaitingConnectionLeasePort.java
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
import java.util.UUID;

/**
 * 현재 테넌트의 대상 잠금과 트랜잭션 아래 대기 연결 리스를 저장한다.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-08
 */
public interface WaitingConnectionLeasePort
{
	/**
	 * 대기 중인 항목에 연결 리스를 생성한다.
	 *
	 * @param tenant     현재 실행 문맥의 테넌트 식별자
	 * @param target     대상 식별자
	 * @param connection 대기 항목, 연결 및 세대 식별자
	 * @param seconds    리스 유효 시간(초)
	 * @throws IllegalStateException 대기 항목이 없거나 리스를 생성하지 못한 경우
	 */
	void open(String tenant, String target, WaitingConnectionLease connection, int seconds);

	/**
	 * 현재 대기 항목에 속하고 닫히지 않았으며 만료되지 않은 리스를 일괄 갱신한다.
	 *
	 * @param tenant      현재 실행 문맥의 테넌트 식별자
	 * @param target      대상 식별자
	 * @param epoch       갱신할 대기열 세대
	 * @param connections 갱신을 요청할 리스 식별자 목록
	 * @param seconds     갱신 시 적용할 리스 유효 시간(초)
	 * @return 실제로 갱신된 연결 식별자 목록; 갱신된 연결이 없으면 빈 목록
	 */
	List<UUID> renew(String tenant, String target, long epoch, List<WaitingConnectionLease> connections, int seconds);

	/**
	 * 해당 연결의 종료 시각을 기록하고 리스 기한이 현재를 넘지 않도록 한다.
	 *
	 * @param tenant     현재 실행 문맥의 테넌트 식별자
	 * @param target     대상 식별자
	 * @param connection 종료할 리스 식별자
	 * @return 닫히지 않은 리스를 찾아 종료 처리했으면 true
	 */
	boolean close(String tenant, String target, WaitingConnectionLease connection);

	/**
	 * 현재 대기에 필요한 기록을 보존하며 만료된 비활성 리스를 제한된 수만 삭제한다.
	 *
	 * @param tenant 현재 실행 문맥의 테넌트 식별자
	 * @param target 대상 식별자
	 * @param epoch  유지할 현재 대기열 세대
	 * @param limit  삭제할 리스의 최대 수
	 * @return 삭제한 리스 수
	 */
	int pruneInactive(String tenant, String target, long epoch, int limit);

	/**
	 * 현재 대기 항목의 기한이 지난 리스를 마지막 종료 기준으로 기록하고 삭제한다.
	 *
	 * @param tenant 현재 실행 문맥의 테넌트 식별자
	 * @param target 대상 식별자
	 * @param epoch  압축할 현재 대기열 세대
	 * @param limit  압축할 리스의 최대 수
	 * @return 압축하여 삭제한 리스 수
	 */
	int compactWaiting(String tenant, String target, long epoch, int limit);

	/**
	 * 더 이상 현재 대기가 아닌 항목의 압축 기준을 정리한다.
	 *
	 * @param tenant 현재 실행 문맥의 테넌트 식별자
	 * @param target 대상 식별자
	 * @param epoch  유지할 현재 대기열 세대
	 * @param limit  삭제할 압축 기준의 최대 수
	 * @return 삭제한 압축 기준 수
	 */
	int pruneInactiveCheckpoints(String tenant, String target, long epoch, int limit);
}
