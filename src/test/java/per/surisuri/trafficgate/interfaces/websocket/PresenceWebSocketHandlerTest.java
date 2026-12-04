/*
 * @(#)PresenceWebSocketHandlerTest.java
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
package per.surisuri.trafficgate.interfaces.websocket;

import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;
import org.springframework.transaction.TransactionTimedOutException;
import org.springframework.web.socket.CloseStatus;
import org.springframework.web.socket.TextMessage;
import org.springframework.web.socket.WebSocketSession;
import per.surisuri.trafficgate.application.queue.PresenceValidationService;
import per.surisuri.trafficgate.application.queue.QueueSynchronizationPendingException;
import per.surisuri.trafficgate.application.queue.TargetHealthUnavailableException;
import per.surisuri.trafficgate.common.tenant.TenantContext;
import per.surisuri.trafficgate.domain.queue.GateRoute;
import per.surisuri.trafficgate.domain.queue.PresenceCredentialPort;
import per.surisuri.trafficgate.external.security.GateRouteSigner;
import tools.jackson.databind.ObjectMapper;

import java.time.Instant;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * 대상 페이지 연결의 최초 인증과 주기적 재검증을 확인한다.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-04
 */
class PresenceWebSocketHandlerTest
{
	/**
	 * 인증과 연결 종료 중 임시 문맥을 사용한 뒤 호출자의 문맥을 복원한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void restoresCallerTenantAfterAuthenticationAndClose() throws Exception
	{
		GateRoute route = new GateRoute("socket-tenant", "target", UUID.randomUUID());
		UUID admission = UUID.randomUUID();
		var credentials = mock(PresenceCredentialPort.class);
		var admissions = mock(PresenceValidationService.class);
		var signer = mock(GateRouteSigner.class);
		var session = mock(WebSocketSession.class);
		when(session.getId()).thenReturn("session");
		when(session.isOpen()).thenReturn(true);
		when(session.getAttributes()).thenReturn(Map.of(PresenceHandshakeInterceptor.CONNECTION,
														new PresenceConnection(route, "route-token",
																			   "https://shop.example")));
		when(credentials.verify("credential", route, "https://shop.example")).thenReturn(
				new PresenceCredentialPort.Claims(admission, 1, Instant.now().plusSeconds(60)));
		when(signer.verify("route-token")).thenReturn(route);
		var handler = new PresenceWebSocketHandler(new ObjectMapper(), credentials, admissions, signer, 10, 5, 10, 30,
												   1, 1000);
		TenantContext.set("caller-tenant");
		try
		{
			handler.afterConnectionEstablished(session);
			handler.handleMessage(session, new TextMessage("{\"type\":\"AUTH\",\"credential\":\"credential\"}"));
			assertThat(TenantContext.requireTenantId()).isEqualTo("caller-tenant");
			Thread.sleep(1100);
			handler.check();
			assertThat(TenantContext.requireTenantId()).isEqualTo("caller-tenant");
			handler.afterConnectionClosed(session, CloseStatus.NORMAL);
			assertThat(TenantContext.requireTenantId()).isEqualTo("caller-tenant");
			verify(admissions).open(eq(route), eq(admission), eq(1L), any(UUID.class), anyInt());
			verify(admissions).renew(eq(route), eq(admission), eq(1L), any(UUID.class), anyInt());
			verify(admissions).close(eq(route), eq(admission), eq(1L), any(UUID.class));
		}
		finally
		{
			TenantContext.clear();
		}
	}

	/**
	 * 최초 인증의 서버 오류는 민감정보 없이 제한된 횟수로 진단한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void initialServerFailuresAreRateLimitedAndDoNotLogCredentials() throws Exception
	{
		GateRoute route = new GateRoute("private-tenant", "private-target", UUID.randomUUID());
		UUID admission = UUID.randomUUID();
		var credentials = mock(PresenceCredentialPort.class);
		var admissions = mock(PresenceValidationService.class);
		var signer = mock(GateRouteSigner.class);
		when(credentials.verify("private-credential", route, "https://shop.example")).thenReturn(
				new PresenceCredentialPort.Claims(admission, 1, Instant.now().plusSeconds(60)));
		doThrow(new IllegalStateException("private exception detail")).when(admissions).open(eq(route), eq(admission),
																							 eq(1L), any(UUID.class),
																							 anyInt());
		var handler = new PresenceWebSocketHandler(new ObjectMapper(), credentials, admissions, signer, 10, 5, 10, 30,
												   1, 1000);
		var logger = (Logger) LoggerFactory.getLogger(PresenceWebSocketHandler.class);
		var events = new ListAppender<ILoggingEvent>();
		events.start();
		logger.addAppender(events);
		try
		{
			for(int i = 0; i < 2; i++)
			{
				var session = mock(WebSocketSession.class);
				when(session.getId()).thenReturn("session-" + i);
				when(session.isOpen()).thenReturn(true);
				when(session.getAttributes()).thenReturn(Map.of(PresenceHandshakeInterceptor.CONNECTION,
																new PresenceConnection(route, "private-route-token",
																					   "https://shop.example")));
				handler.afterConnectionEstablished(session);
				handler.handleMessage(session,
									  new TextMessage("{\"type\":\"AUTH\",\"credential\":\"private-credential\"}"));
				verify(session).close(CloseStatus.SERVER_ERROR);
			}
			assertThat(events.list.stream().filter(event -> event.getFormattedMessage()
					.contains("Presence authentication failed"))).hasSize(1).allSatisfy(event -> assertThat(
					event.getFormattedMessage()).contains("failureType=IllegalStateException", "category=other")
					.doesNotContain("private-tenant", "private-target", "private-route-token", "private-credential",
									"private exception detail"));
		}
		finally
		{
			logger.detachAppender(events);
			events.stop();
		}
	}

	/**
	 * 미반영 outbox가 있는 동안 유효한 연결을 닫지 않고 재시도하는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void pendingOutboxRetriesWithoutClosingAnOtherwiseValidConnection() throws Exception
	{
		retryThenRecover(new QueueSynchronizationPendingException());
	}

	/**
	 * 트랜잭션 시간 초과 시 유효한 연결을 닫지 않고 재시도하는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void transactionTimeoutRetriesWithoutClosingAnOtherwiseValidConnection() throws Exception
	{
		retryThenRecover(new TransactionTimedOutException("synthetic timeout"));
	}

	/**
	 * 일시적으로 건강하지 않은 대상의 유효 연결을 닫지 않고 재시도하는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void temporarilyUnhealthyTargetRetriesWithoutClosingAnOtherwiseValidConnection() throws Exception
	{
		retryThenRecover(new TargetHealthUnavailableException());
	}

	/**
	 * 일시적인 건강 상태 오류도 무한 재시도하지 않는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void temporarilyUnhealthyTargetCannotBeRetriedIndefinitely() throws Exception
	{
		verifyFailureCloses(new TargetHealthUnavailableException(), 11200);
	}

	/**
	 * 오래된 검증 결과로 무한 재시도를 허용하지 않는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void staleValidationDoesNotAllowIndefiniteRetries() throws Exception
	{
		verifyFailureCloses(new QueueSynchronizationPendingException(), 11200);
	}

	/**
	 * 유효하지 않은 입장 연결은 재시도하지 않고 종료하는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void invalidAdmissionClosesWithoutRetry() throws Exception
	{
		verifyFailureCloses(new IllegalStateException("synthetic invalid admission"), 1100);
	}

	/**
	 * 일시적 검증 오류 후 연결이 복구되는지 확인한다.
	 *
	 * @param transientFailure 재현할 일시적 오류
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	private void retryThenRecover(RuntimeException transientFailure) throws Exception
	{
		exerciseFailure(transientFailure, 1100, false);
	}

	/**
	 * 지정된 지연 뒤 검증 오류로 연결이 종료되는지 확인한다.
	 *
	 * @param failure     재현할 검증 오류
	 * @param delayMillis 검증 전 대기 시간(밀리초)
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	private void verifyFailureCloses(RuntimeException failure, long delayMillis) throws Exception
	{
		exerciseFailure(failure, delayMillis, true);
	}

	/**
	 * 지정된 검증 오류의 재시도 및 종료 동작을 확인한다.
	 *
	 * @param transientFailure 재현할 검증 오류
	 * @param delayMillis      검증 전 대기 시간(밀리초)
	 * @param mustClose        연결 종료를 기대하는지 여부
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	private void exerciseFailure(RuntimeException transientFailure, long delayMillis, boolean mustClose)
			throws Exception
	{
		GateRoute route = new GateRoute("tenant", "target", UUID.randomUUID());
		UUID admission = UUID.randomUUID();
		var credentials = mock(PresenceCredentialPort.class);
		var admissions = mock(PresenceValidationService.class);
		var signer = mock(GateRouteSigner.class);
		var session = mock(WebSocketSession.class);
		when(session.getId()).thenReturn("session");
		when(session.isOpen()).thenReturn(true);
		when(session.getAttributes()).thenReturn(Map.of(PresenceHandshakeInterceptor.CONNECTION,
														new PresenceConnection(route, "route-token",
																			   "https://shop.example")));
		when(credentials.verify("credential", route, "https://shop.example")).thenReturn(
				new PresenceCredentialPort.Claims(admission, 1, Instant.now().plusSeconds(60)));
		when(signer.verify("route-token")).thenReturn(route);
		doThrow(transientFailure).doNothing().when(admissions).renew(eq(route), eq(admission), eq(1L), any(UUID.class),
																	 anyInt());
		var handler = new PresenceWebSocketHandler(new ObjectMapper(), credentials, admissions, signer, 10, 5, 10, 30,
												   1, 1000);
		handler.afterConnectionEstablished(session);
		handler.handleMessage(session, new TextMessage("{\"type\":\"AUTH\",\"credential\":\"credential\"}"));
		Thread.sleep(delayMillis);
		handler.check();
		if(mustClose)
		{
			verify(session).close(any(CloseStatus.class));
			return;
		}
		verify(session, never()).close(any(CloseStatus.class));
		handler.check();
		verify(admissions, times(2)).renew(eq(route), eq(admission), anyLong(), any(UUID.class), anyInt());
		verify(session, never()).close(any(CloseStatus.class));
	}
}
