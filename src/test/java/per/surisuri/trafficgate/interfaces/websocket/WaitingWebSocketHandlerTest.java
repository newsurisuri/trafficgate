/*
 * @(#)WaitingWebSocketHandlerTest.java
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
import org.mockito.ArgumentCaptor;
import org.slf4j.LoggerFactory;
import org.springframework.test.util.ReflectionTestUtils;
import org.springframework.web.socket.CloseStatus;
import org.springframework.web.socket.TextMessage;
import org.springframework.web.socket.WebSocketSession;
import per.surisuri.trafficgate.application.queue.GateRouteService;
import per.surisuri.trafficgate.application.queue.QueueStatus;
import per.surisuri.trafficgate.application.queue.TargetHealthUnavailableException;
import per.surisuri.trafficgate.application.queue.WaitingConnectionLeaseService;
import per.surisuri.trafficgate.application.queue.WaitingStatusService;
import per.surisuri.trafficgate.common.tenant.TenantContext;
import per.surisuri.trafficgate.domain.queue.EQueueStatus;
import per.surisuri.trafficgate.domain.queue.GateRoute;
import per.surisuri.trafficgate.domain.queue.QueueProjectionUnavailableException;
import per.surisuri.trafficgate.domain.queue.WaitingConnectionLease;
import per.surisuri.trafficgate.external.security.GateRouteSigner;
import tools.jackson.databind.ObjectMapper;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.any;
import static org.mockito.Mockito.anyList;
import static org.mockito.Mockito.argThat;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

/**
 * 대기 WebSocket의 상태 전달과 연결 처리 경계를 검증한다.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-08
 */
class WaitingWebSocketHandlerTest
{
	/**
	 * 상태 조회가 실패해도 호출자가 보유한 문맥을 복원한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void restoresCallerTenantWhenPublishingFails() throws Exception
	{
		GateRoute route = new GateRoute("socket-tenant", "target", UUID.randomUUID());
		var queue = mock(WaitingStatusService.class);
		var routes = mock(GateRouteService.class);
		var signer = mock(GateRouteSigner.class);
		when(routes.active(route)).thenReturn(true);
		when(signer.verify("token")).thenReturn(route);
		when(queue.statuses("target", List.of("visitor"))).thenThrow(new TargetHealthUnavailableException());
		var handler = new WaitingWebSocketHandler(new ObjectMapper(), queue, routes, signer,
												  mock(WaitingConnectionLeaseService.class), 10, 10, 30, 1000, false,
												  10000);
		WebSocketSession session = session(route);
		handler.afterConnectionEstablished(session);
		TenantContext.set("caller-tenant");
		try
		{
			handler.publish();
			assertThat(TenantContext.requireTenantId()).isEqualTo("caller-tenant");
		}
		finally
		{
			handler.afterConnectionClosed(session, CloseStatus.NORMAL);
			TenantContext.clear();
		}
	}

	/**
	 * 장애 알림을 중복 전송하지 않고 복구 후 같은 대기 상태를 다시 전송하는지 검증한다.
	 *
	 * @throws Exception 테스트 준비 또는 실행에 실패했을 때
	 */
	@Test
	void repeatedUnavailableIsSentOnceAndTheSameStatusIsSentAgainAfterRecovery() throws Exception
	{
		GateRoute route = new GateRoute("private-tenant", "private-target", UUID.randomUUID());
		UUID entry = UUID.randomUUID();
		var queue = mock(WaitingStatusService.class);
		var routes = mock(GateRouteService.class);
		var signer = mock(GateRouteSigner.class);
		var status = new QueueStatus(entry, EQueueStatus.WAITING, 1L, 0L, null);
		when(routes.active(route)).thenReturn(true);
		when(signer.verify("token")).thenReturn(route);
		when(queue.statuses("private-target", List.of("visitor"))).thenReturn(Map.of("visitor", status)).thenThrow(
						new QueueProjectionUnavailableException()).thenThrow(new QueueProjectionUnavailableException())
				.thenReturn(Map.of("visitor", status)).thenThrow(new QueueProjectionUnavailableException());
		var handler = new WaitingWebSocketHandler(new ObjectMapper(), queue, routes, signer,
												  mock(WaitingConnectionLeaseService.class), 10, 10, 30, 1000, false,
												  10000);
		WebSocketSession session = session(route);
		handler.afterConnectionEstablished(session);
		Logger logger = (Logger) LoggerFactory.getLogger(WaitingWebSocketHandler.class);
		var events = new ListAppender<ILoggingEvent>();
		events.start();
		logger.addAppender(events);
		try
		{
			for(int i = 0; i < 5; i++)
			{
				handler.publish();
			}
			ArgumentCaptor<TextMessage> messages = ArgumentCaptor.forClass(TextMessage.class);
			verify(session, times(4)).sendMessage(messages.capture());
			assertThat(messages.getAllValues().stream().map(TextMessage::getPayload).toList()).satisfies(values ->
																										 {
																											 assertThat(
																													 values.get(
																															 0)).contains(
																													 "QUEUE_STATUS",
																													 entry.toString());
																											 assertThat(
																													 values.get(
																															 1)).contains(
																													 "UNAVAILABLE");
																											 assertThat(
																													 values.get(
																															 2)).contains(
																													 "QUEUE_STATUS",
																													 entry.toString());
																											 assertThat(
																													 values.get(
																															 3)).contains(
																													 "UNAVAILABLE");
																										 });
			verify(queue, times(5)).statuses("private-target", List.of("visitor"));
			var warnings = events.list.stream().filter(
					event -> event.getLevel().isGreaterOrEqual(ch.qos.logback.classic.Level.WARN)).toList();
			assertThat(warnings).hasSize(1);
			assertThat(warnings.get(0).getFormattedMessage()).doesNotContain("private-tenant", "private-target",
																			 "visitor");
		}
		finally
		{
			logger.detachAppender(events);
			events.stop();
			handler.afterConnectionClosed(session, CloseStatus.NORMAL);
		}
	}

	/**
	 * 장애 중 새로 연결한 방문자도 자신의 장애 알림을 받는지 검증한다.
	 *
	 * @throws Exception 테스트 준비 또는 실행에 실패했을 때
	 */
	@Test
	void aNewConnectionDuringAnOutageReceivesItsOwnUnavailableEvent() throws Exception
	{
		GateRoute route = new GateRoute("tenant", "target", UUID.randomUUID());
		var queue = mock(WaitingStatusService.class);
		var routes = mock(GateRouteService.class);
		var signer = mock(GateRouteSigner.class);
		when(routes.active(route)).thenReturn(true);
		when(signer.verify("token")).thenReturn(route);
		when(queue.statuses("target", List.of("visitor"))).thenThrow(new TargetHealthUnavailableException());
		var handler = new WaitingWebSocketHandler(new ObjectMapper(), queue, routes, signer,
												  mock(WaitingConnectionLeaseService.class), 10, 10, 30, 1000, false,
												  10000);
		WebSocketSession first = session(route), second = session(route);
		when(second.getId()).thenReturn("socket-2");
		handler.afterConnectionEstablished(first);
		handler.publish();
		handler.afterConnectionEstablished(second);
		handler.publish();
		handler.publish();
		verify(first, times(1)).sendMessage(
				argThat(message -> message instanceof TextMessage text && text.getPayload().contains("UNAVAILABLE")));
		verify(second, times(1)).sendMessage(
				argThat(message -> message instanceof TextMessage text && text.getPayload().contains("UNAVAILABLE")));
		handler.afterConnectionClosed(first, CloseStatus.NORMAL);
		handler.afterConnectionClosed(second, CloseStatus.NORMAL);
	}

	/**
	 * Redis 장애와 대상 건강 장애의 경고 제한이 각각 적용되는지 검증한다.
	 *
	 * @throws Exception 테스트 준비 또는 실행에 실패했을 때
	 */
	@Test
	void redisAndHealthWarningsHaveSeparateRateLimits() throws Exception
	{
		GateRoute route = new GateRoute("private-tenant", "private-target", UUID.randomUUID());
		var queue = mock(WaitingStatusService.class);
		var routes = mock(GateRouteService.class);
		var signer = mock(GateRouteSigner.class);
		when(routes.active(route)).thenReturn(true);
		when(signer.verify("token")).thenReturn(route);
		when(queue.statuses("private-target", List.of("visitor"))).thenThrow(new QueueProjectionUnavailableException())
				.thenThrow(new TargetHealthUnavailableException()).thenThrow(new QueueProjectionUnavailableException())
				.thenThrow(new TargetHealthUnavailableException());
		var handler = new WaitingWebSocketHandler(new ObjectMapper(), queue, routes, signer,
												  mock(WaitingConnectionLeaseService.class), 10, 10, 30, 1000, false,
												  10000);
		WebSocketSession session = session(route);
		handler.afterConnectionEstablished(session);
		Logger logger = (Logger) LoggerFactory.getLogger(WaitingWebSocketHandler.class);
		var events = new ListAppender<ILoggingEvent>();
		events.start();
		logger.addAppender(events);
		try
		{
			for(int i = 0; i < 4; i++)
			{
				handler.publish();
			}
			verify(session, times(1)).sendMessage(
					argThat(message -> message instanceof TextMessage text && text.getPayload()
							.contains("UNAVAILABLE")));
			var warnings = events.list.stream().filter(
							event -> event.getFormattedMessage().contains("Waiting websocket update temporarily unavailable"))
					.toList();
			assertThat(warnings).hasSize(2);
			assertThat(warnings.stream().map(ILoggingEvent::getFormattedMessage)).anyMatch(
					message -> message.contains("reason=redis_unavailable")).anyMatch(
					message -> message.contains("reason=target_health_unavailable"));
			assertThat(warnings).allSatisfy(
					event -> assertThat(event.getFormattedMessage()).doesNotContain("private-tenant", "private-target",
																					"visitor"));
		}
		finally
		{
			logger.detachAppender(events);
			events.stop();
			handler.afterConnectionClosed(session, CloseStatus.NORMAL);
		}
	}

	/**
	 * 장애 알림 중복 제거와 별개로 예상하지 못한 오류가 기록되는지 검증한다.
	 *
	 * @throws Exception 테스트 준비 또는 실행에 실패했을 때
	 */
	@Test
	void unexpectedFailuresRemainVisibleWhileUnavailableEventsAreDeduplicated() throws Exception
	{
		GateRoute route = new GateRoute("tenant", "target", UUID.randomUUID());
		var queue = mock(WaitingStatusService.class);
		var routes = mock(GateRouteService.class);
		var signer = mock(GateRouteSigner.class);
		when(routes.active(route)).thenReturn(true);
		when(signer.verify("token")).thenReturn(route);
		when(queue.statuses("target", List.of("visitor"))).thenThrow(new IllegalStateException("private detail"));
		var handler = new WaitingWebSocketHandler(new ObjectMapper(), queue, routes, signer,
												  mock(WaitingConnectionLeaseService.class), 10, 10, 30, 1000, false,
												  10000);
		WebSocketSession session = session(route);
		handler.afterConnectionEstablished(session);
		Logger logger = (Logger) LoggerFactory.getLogger(WaitingWebSocketHandler.class);
		var events = new ListAppender<ILoggingEvent>();
		events.start();
		logger.addAppender(events);
		try
		{
			handler.publish();
			handler.publish();
			verify(session, times(1)).sendMessage(
					argThat(message -> message instanceof TextMessage text && text.getPayload()
							.contains("UNAVAILABLE")));
			assertThat(events.list.stream().filter(event -> event.getFormattedMessage()
					.contains("Waiting websocket update failed"))).hasSize(2).allSatisfy(event -> assertThat(
					event.getFormattedMessage()).contains("IllegalStateException").doesNotContain("private detail"));
		}
		finally
		{
			logger.detachAppender(events);
			events.stop();
			handler.afterConnectionClosed(session, CloseStatus.NORMAL);
		}
	}

	/**
	 * 장애 알림 전송에 실패하면 재시도할 수 있도록 연결을 종료하는지 검증한다.
	 *
	 * @throws Exception 테스트 준비 또는 실행에 실패했을 때
	 */
	@Test
	void unavailableSendFailureClosesTheConnectionForAClientRetry() throws Exception
	{
		GateRoute route = new GateRoute("tenant", "target", UUID.randomUUID());
		var queue = mock(WaitingStatusService.class);
		var routes = mock(GateRouteService.class);
		var signer = mock(GateRouteSigner.class);
		when(routes.active(route)).thenReturn(true);
		when(signer.verify("token")).thenReturn(route);
		when(queue.statuses("target", List.of("visitor"))).thenThrow(new QueueProjectionUnavailableException());
		var handler = new WaitingWebSocketHandler(new ObjectMapper(), queue, routes, signer,
												  mock(WaitingConnectionLeaseService.class), 10, 10, 30, 1000, false,
												  10000);
		WebSocketSession session = session(route);
		doThrow(new java.io.IOException("disconnected")).when(session).sendMessage(any());
		handler.afterConnectionEstablished(session);
		handler.publish();
		handler.publish();
		verify(session).close(CloseStatus.SERVER_ERROR);
		verify(queue, times(1)).statuses("target", List.of("visitor"));
	}

	/**
	 * 상태 전송 주기가 겹쳐도 장애 후 이전 상태가 늦게 전송되지 않는지 검증한다.
	 *
	 * @throws Exception 테스트 준비 또는 실행에 실패했을 때
	 */
	@Test
	void overlappingPublishCyclesDoNotReorderAnOlderStatusAfterAnOutage() throws Exception
	{
		GateRoute route = new GateRoute("tenant", "target", UUID.randomUUID());
		var queue = mock(WaitingStatusService.class);
		var routes = mock(GateRouteService.class);
		var signer = mock(GateRouteSigner.class);
		var entered = new CountDownLatch(1);
		var release = new CountDownLatch(1);
		when(routes.active(route)).thenReturn(true);
		when(signer.verify("token")).thenReturn(route);
		when(queue.statuses("target", List.of("visitor"))).thenAnswer(call ->
																	  {
																		  entered.countDown();
																		  if(!release.await(5, TimeUnit.SECONDS))
																		  {
																			  throw new IllegalStateException(
																					  "timed out");
																		  }
																		  return Map.of("visitor", new QueueStatus(
																				  UUID.randomUUID(),
																				  EQueueStatus.WAITING, 1L, 0L, null));
																	  }).thenThrow(
				new QueueProjectionUnavailableException());
		var handler = new WaitingWebSocketHandler(new ObjectMapper(), queue, routes, signer,
												  mock(WaitingConnectionLeaseService.class), 10, 10, 30, 1000, false,
												  10000);
		WebSocketSession session = session(route);
		handler.afterConnectionEstablished(session);
		var executor = Executors.newSingleThreadExecutor();
		try
		{
			var pending = executor.submit(handler::publish);
			assertThat(entered.await(5, TimeUnit.SECONDS)).isTrue();
			handler.publish();
			verify(queue, times(1)).statuses("target", List.of("visitor"));
			release.countDown();
			pending.get(5, TimeUnit.SECONDS);
			handler.publish();
			ArgumentCaptor<TextMessage> messages = ArgumentCaptor.forClass(TextMessage.class);
			verify(session, times(2)).sendMessage(messages.capture());
			assertThat(messages.getAllValues().get(0).getPayload()).contains("QUEUE_STATUS");
			assertThat(messages.getAllValues().get(1).getPayload()).contains("UNAVAILABLE");
		}
		finally
		{
			release.countDown();
			executor.shutdownNow();
			handler.afterConnectionClosed(session, CloseStatus.NORMAL);
		}
	}

	/**
	 * 소켓 종료와 리스 생성이 경합할 때 늦게 열린 리스가 남지 않는지 검증한다.
	 *
	 * @throws Exception 테스트 준비 또는 실행에 실패했을 때
	 */
	@Test
	void closedSocketCannotLeaveALateOpenedLeaseBehind() throws Exception
	{
		GateRoute route = new GateRoute("tenant", "target", UUID.randomUUID());
		var lease = new WaitingConnectionLease(UUID.randomUUID(), UUID.randomUUID(), 1);
		var leases = mock(WaitingConnectionLeaseService.class);
		var opened = new CountDownLatch(1);
		var finishOpen = new CountDownLatch(1);
		when(leases.openIfWaiting(route, "visitor", 60)).thenAnswer(call ->
																	{
																		assertThat(
																				TenantContext.requireTenantId()).isEqualTo(
																				"tenant");
																		opened.countDown();
																		assertThat(finishOpen.await(5,
																									TimeUnit.SECONDS)).isTrue();
																		return Optional.of(lease);
																	});
		when(leases.close(route, lease)).thenAnswer(call ->
													{
														assertThat(TenantContext.requireTenantId()).isEqualTo("tenant");
														return true;
													});
		WebSocketSession session = session(route);
		var handler = handler(leases, true);
		var threads = Executors.newFixedThreadPool(2);
		try
		{
			var opening = threads.submit(() ->
										 {
											 handler.afterConnectionEstablished(session);
											 return null;
										 });
			assertThat(opened.await(5, TimeUnit.SECONDS)).isTrue();
			var closing = threads.submit(() ->
										 {
											 handler.afterConnectionClosed(session, CloseStatus.NORMAL);
											 return null;
										 });
			@SuppressWarnings("unchecked") Map<String, ?> peers = (Map<String, ?>) ReflectionTestUtils.getField(handler,
																												"peers");
			long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
			while(!peers.isEmpty() && System.nanoTime() < deadline)
			{
				Thread.sleep(10);
			}
			assertThat(peers).isEmpty();
			finishOpen.countDown();
			opening.get(5, TimeUnit.SECONDS);
			closing.get(5, TimeUnit.SECONDS);
		}
		finally
		{
			finishOpen.countDown();
			threads.shutdownNow();
		}
		verify(leases).close(route, lease);
		assertThat(TenantContext.currentTenantId()).isEmpty();
	}

	/**
	 * 대기 연결 추적이 꺼진 경우 리스 서비스를 호출하지 않는지 검증한다.
	 *
	 * @throws Exception 테스트 준비 또는 실행에 실패했을 때
	 */
	@Test
	void disabledTrackingDoesNotCallLeaseService() throws Exception
	{
		var leases = mock(WaitingConnectionLeaseService.class);
		var handler = handler(leases, false);
		WebSocketSession session = session(new GateRoute("tenant", "target", UUID.randomUUID()));
		handler.afterConnectionEstablished(session);
		handler.afterConnectionClosed(session, CloseStatus.NORMAL);
		verifyNoInteractions(leases);
	}

	/**
	 * 리스 처리 후 기존 테넌트 문맥이 복원되는지 검증한다.
	 *
	 * @throws Exception 테스트 준비 또는 실행에 실패했을 때
	 */
	@Test
	void leaseOperationsRestoreAnExistingTenantContext() throws Exception
	{
		GateRoute route = new GateRoute("tenant", "target", UUID.randomUUID());
		var lease = new WaitingConnectionLease(UUID.randomUUID(), UUID.randomUUID(), 1);
		var leases = mock(WaitingConnectionLeaseService.class);
		when(leases.openIfWaiting(route, "visitor", 60)).thenAnswer(call ->
																	{
																		assertThat(
																				TenantContext.requireTenantId()).isEqualTo(
																				"tenant");
																		return Optional.of(lease);
																	});
		when(leases.close(route, lease)).thenAnswer(call ->
													{
														assertThat(TenantContext.requireTenantId()).isEqualTo("tenant");
														return true;
													});
		var handler = handler(leases, true);
		WebSocketSession session = session(route);
		TenantContext.set("outer");
		try
		{
			handler.afterConnectionEstablished(session);
			assertThat(TenantContext.requireTenantId()).isEqualTo("outer");
			handler.afterConnectionClosed(session, CloseStatus.NORMAL);
			assertThat(TenantContext.requireTenantId()).isEqualTo("outer");
		}
		finally
		{
			TenantContext.clear();
		}
	}

	/**
	 * 리스 갱신 중 승격되면 연결을 닫지 않고 예약 상태를 전달하는지 검증한다.
	 *
	 * @throws Exception 테스트 준비 또는 실행에 실패했을 때
	 */
	@Test
	void promotionDuringRenewalIsDeliveredInsteadOfClosingTheSocket() throws Exception
	{
		renewalRace(true);
	}

	/**
	 * 갱신되지 않은 대기 리스의 연결을 재시도 가능한 상태로 종료하는지 검증한다.
	 *
	 * @throws Exception 테스트 준비 또는 실행에 실패했을 때
	 */
	@Test
	void missingWaitingLeaseClosesWithRetryableStatus() throws Exception
	{
		renewalRace(false);
	}

	/**
	 * 리스 갱신 실패 시 민감정보 대신 안전한 종료 유형만 기록하는지 검증한다.
	 *
	 * @throws Exception 테스트 준비 또는 실행에 실패했을 때
	 */
	@Test
	void failedLeaseRenewalReportsOnlyTheSafeCloseCause() throws Exception
	{
		GateRoute route = new GateRoute("private-tenant", "private-target", UUID.randomUUID());
		var lease = new WaitingConnectionLease(UUID.randomUUID(), UUID.randomUUID(), 1);
		var leases = mock(WaitingConnectionLeaseService.class);
		var queue = mock(WaitingStatusService.class);
		var routes = mock(GateRouteService.class);
		var signer = mock(GateRouteSigner.class);
		when(leases.openIfWaiting(route, "visitor", 60)).thenReturn(Optional.of(lease));
		when(leases.renew(route, 1, List.of(lease), 60)).thenThrow(new IllegalStateException("private failure detail"));
		when(queue.statuses("private-target", List.of("visitor"))).thenReturn(
				Map.of("visitor", new QueueStatus(lease.entryId(), EQueueStatus.WAITING, 1L, 0L, null)));
		when(routes.active(route)).thenReturn(true);
		when(signer.verify("token")).thenReturn(route);
		var handler = new WaitingWebSocketHandler(new ObjectMapper(), queue, routes, signer, leases, 10, 10, 30, 1000,
												  true, 10000);
		WebSocketSession session = session(route);
		handler.afterConnectionEstablished(session);
		Map<?, ?> peers = (Map<?, ?>) ReflectionTestUtils.getField(handler, "peers");
		ReflectionTestUtils.setField(peers.get("socket"), "lastLeaseRenew", 0L);
		Logger logger = (Logger) LoggerFactory.getLogger(WaitingWebSocketHandler.class);
		var previousLevel = logger.getLevel();
		logger.setLevel(ch.qos.logback.classic.Level.DEBUG);
		var events = new ListAppender<ILoggingEvent>();
		events.start();
		logger.addAppender(events);
		try
		{
			handler.publish();
			verify(session).close(CloseStatus.SERVER_ERROR);
			assertThat(events.list.stream().map(ILoggingEvent::getFormattedMessage)).anyMatch(
					message -> message.contains("cause=lease_renew_failed"));
			assertThat(events.list.stream().map(ILoggingEvent::getFormattedMessage)).noneMatch(
					message -> message.contains("private-tenant") || message.contains("private-target")
							|| message.contains("private failure detail") || message.contains("visitor"));
		}
		finally
		{
			logger.detachAppender(events);
			events.stop();
			logger.setLevel(previousLevel);
		}
	}

	/**
	 * 같은 대상의 연결 리스가 한 번에 갱신되는지 검증한다.
	 *
	 * @throws Exception 테스트 준비 또는 실행에 실패했을 때
	 */
	@Test
	@SuppressWarnings("unchecked")
	void connectionsForTheSameTargetRenewInOneBatch() throws Exception
	{
		GateRoute route = new GateRoute("tenant", "target", UUID.randomUUID());
		UUID entry = UUID.randomUUID();
		var first = new WaitingConnectionLease(entry, UUID.randomUUID(), 1);
		var second = new WaitingConnectionLease(entry, UUID.randomUUID(), 1);
		var leases = mock(WaitingConnectionLeaseService.class);
		var queue = mock(WaitingStatusService.class);
		var routes = mock(GateRouteService.class);
		var signer = mock(GateRouteSigner.class);
		when(leases.openIfWaiting(route, "visitor", 60)).thenReturn(Optional.of(first), Optional.of(second));
		when(leases.renew(eq(route), eq(1L), anyList(), eq(60))).thenAnswer(call ->
																			{
																				List<WaitingConnectionLease> batch = call.getArgument(
																						2);
																				assertThat(
																						batch).containsExactlyInAnyOrder(
																						first, second);
																				return batch.stream().map(
																								WaitingConnectionLease::connectionId)
																						.toList();
																			});
		when(queue.statuses("target", List.of("visitor"))).thenReturn(
				Map.of("visitor", new QueueStatus(entry, EQueueStatus.WAITING, 1L, 0L, null)));
		when(routes.active(route)).thenReturn(true);
		when(signer.verify("token")).thenReturn(route);
		var handler = new WaitingWebSocketHandler(new ObjectMapper(), queue, routes, signer, leases, 10, 10, 30, 1000,
												  true, 10000);
		WebSocketSession firstSocket = session(route);
		WebSocketSession secondSocket = session(route);
		when(secondSocket.getId()).thenReturn("socket-2");
		handler.afterConnectionEstablished(firstSocket);
		handler.afterConnectionEstablished(secondSocket);
		Map<?, ?> peers = (Map<?, ?>) ReflectionTestUtils.getField(handler, "peers");
		peers.values().forEach(peer -> ReflectionTestUtils.setField(peer, "lastLeaseRenew", 0L));
		handler.publish();
		verify(leases, times(1)).renew(eq(route), eq(1L), anyList(), eq(60));
		handler.afterConnectionClosed(firstSocket, CloseStatus.NORMAL);
		handler.afterConnectionClosed(secondSocket, CloseStatus.NORMAL);
	}

	/**
	 * 리스 갱신과 승격의 경합에서 연결 처리 결과를 확인한다.
	 *
	 * @param promoted 갱신 시점에 방문자가 승격됐는지 여부
	 * @throws Exception 테스트 준비 또는 실행에 실패했을 때
	 */
	private void renewalRace(boolean promoted) throws Exception
	{
		GateRoute route = new GateRoute("tenant", "target", UUID.randomUUID());
		var lease = new WaitingConnectionLease(UUID.randomUUID(), UUID.randomUUID(), 1);
		var leases = mock(WaitingConnectionLeaseService.class);
		var queue = mock(WaitingStatusService.class);
		var routes = mock(GateRouteService.class);
		var signer = mock(GateRouteSigner.class);
		var waiting = new QueueStatus(lease.entryId(), EQueueStatus.WAITING, 1L, 0L, null);
		var reserved = new QueueStatus(lease.entryId(), EQueueStatus.RESERVED, null, null, null);
		when(leases.openIfWaiting(route, "visitor", 60)).thenReturn(Optional.of(lease));
		when(leases.renew(route, 1, List.of(lease), 60)).thenReturn(List.of());
		when(queue.statuses("target", List.of("visitor"))).thenReturn(Map.of("visitor", waiting),
																	  Map.of("visitor", promoted ? reserved : waiting));
		when(routes.active(route)).thenReturn(true);
		when(signer.verify("token")).thenReturn(route);
		var handler = new WaitingWebSocketHandler(new ObjectMapper(), queue, routes, signer, leases, 10, 10, 30, 1000,
												  true, 10000);
		WebSocketSession session = session(route);
		handler.afterConnectionEstablished(session);
		Map<?, ?> peers = (Map<?, ?>) ReflectionTestUtils.getField(handler, "peers");
		ReflectionTestUtils.setField(peers.get("socket"), "lastLeaseRenew", 0L);
		handler.publish();
		if(promoted)
		{
			verify(session, never()).close(any(CloseStatus.class));
			verify(session).sendMessage(
					argThat(message -> message instanceof TextMessage text && text.getPayload().contains("RESERVED")));
			handler.afterConnectionClosed(session, CloseStatus.NORMAL);
		}
		else
		{
			verify(session).close(CloseStatus.SERVER_ERROR);
		}
		verify(leases).close(route, lease);
		assertThat(TenantContext.currentTenantId()).isEmpty();
	}

	/**
	 * 추적 설정을 지정한 대기 연결 처리기를 만든다.
	 *
	 * @param leases  사용할 리스 서비스
	 * @param enabled 대기 연결 추적 사용 여부
	 * @return 테스트용 처리기
	 */
	private WaitingWebSocketHandler handler(WaitingConnectionLeaseService leases, boolean enabled)
	{
		return new WaitingWebSocketHandler(new ObjectMapper(), mock(WaitingStatusService.class),
										   mock(GateRouteService.class), mock(GateRouteSigner.class), leases, 10, 10,
										   30, 1000, enabled, 10000);
	}

	/**
	 * 지정한 경로가 결합된 테스트 세션을 만든다.
	 *
	 * @param route 연결할 대상 경로
	 * @return 열린 상태의 모의 WebSocket 세션
	 */
	private WebSocketSession session(GateRoute route)
	{
		WebSocketSession session = mock(WebSocketSession.class);
		when(session.getId()).thenReturn("socket");
		when(session.isOpen()).thenReturn(true);
		when(session.getAttributes()).thenReturn(
				Map.of(WaitingHandshakeInterceptor.CONNECTION, new WaitingConnection(route, "token", "visitor")));
		return session;
	}
}
