/*
 * @(#)PresenceWebSocketHandler.java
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

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.TransactionTimedOutException;
import org.springframework.web.socket.CloseStatus;
import org.springframework.web.socket.PingMessage;
import org.springframework.web.socket.PongMessage;
import org.springframework.web.socket.TextMessage;
import org.springframework.web.socket.WebSocketSession;
import org.springframework.web.socket.handler.ConcurrentWebSocketSessionDecorator;
import org.springframework.web.socket.handler.TextWebSocketHandler;
import per.surisuri.trafficgate.application.queue.PresenceValidationService;
import per.surisuri.trafficgate.application.queue.QueueSynchronizationPendingException;
import per.surisuri.trafficgate.application.queue.TargetHealthUnavailableException;
import per.surisuri.trafficgate.common.tenant.TenantContext;
import per.surisuri.trafficgate.domain.queue.PresenceCredentialPort;
import per.surisuri.trafficgate.external.security.GateRouteSigner;
import tools.jackson.databind.ObjectMapper;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * 첫 메시지의 단기 자격과 현재 입장을 확인하고 연결을 감시한다.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-04
 */
@Component
public class PresenceWebSocketHandler extends TextWebSocketHandler
{
	/**
	 * 운영 이벤트와 실패 유형을 기록하는 로거.
	 */
	private static final Logger LOG = LoggerFactory.getLogger(PresenceWebSocketHandler.class);
	/**
	 * 현재 이 Gate에서 관리하는 입장 WebSocket 연결.
	 */
	private final Map<String, Peer> peers = new ConcurrentHashMap<>();
	/**
	 * 마지막 인증 실패 경고의 단조 시각.
	 */
	private final AtomicLong lastAuthenticationFailureWarning = new AtomicLong();
	/**
	 * 입장 WebSocket 연결 수 제한을 위한 허가량.
	 */
	private final Semaphore slots;
	/**
	 * JSON 직렬화 및 역직렬화기.
	 */
	private final ObjectMapper json;
	/**
	 * 입장 연결 자격 발급·검증 계약.
	 */
	private final PresenceCredentialPort credentials;
	/**
	 * 입장 연결 자격 및 상태 검증 서비스.
	 */
	private final PresenceValidationService admissions;
	/**
	 * 공개 경로 토큰 서명 및 검증기.
	 */
	private final GateRouteSigner routes;
	/**
	 * 입장 연결 인증 제한 시간(나노초).
	 */
	private final long authNanos;
	/**
	 * ping 전송 간격(나노초).
	 */
	private final long pingNanos;
	/**
	 * pong 응답 제한 시간(나노초).
	 */
	private final long pongNanos;
	/**
	 * 입장 재검증 간격(나노초).
	 */
	private final long verifyNanos;
	/**
	 * 마지막 유효 검증의 최대 경과 시간(나노초).
	 */
	private final long maxValidationAgeNanos;
	/**
	 * 입장 연결 리스의 유효 시간(초).
	 */
	private final int leaseSeconds;

	/**
	 * 대상 입장 연결 처리기와 연결 제한을 구성한다.
	 *
	 * @param json          JSON 직렬화기
	 * @param credentials   입장 연결 자격 검증기
	 * @param admissions    입장 연결 검증 서비스
	 * @param routes        경로 토큰 검증기
	 * @param maxSessions   최대 연결 수
	 * @param authSeconds   최초 인증 제한 시간(초)
	 * @param pingSeconds   ping 전송 간격(초)
	 * @param pongSeconds   pong 응답 제한 시간(초)
	 * @param verifySeconds 입장 재검증 간격(초)
	 * @param checkMillis   연결 상태 확인 간격(밀리초)
	 */
	public PresenceWebSocketHandler(ObjectMapper json, PresenceCredentialPort credentials,
									PresenceValidationService admissions, GateRouteSigner routes,
									@Value("${trafficgate.presence.max-sessions:1000}") int maxSessions,
									@Value("${trafficgate.presence.auth-seconds:5}") int authSeconds,
									@Value("${trafficgate.presence.ping-seconds:10}") int pingSeconds,
									@Value("${trafficgate.presence.pong-timeout-seconds:30}") int pongSeconds,
									@Value("${trafficgate.presence.verify-seconds:5}") int verifySeconds,
									@Value("${trafficgate.presence.check-ms:1000}") int checkMillis)
	{
		if(maxSessions < 1 || maxSessions > 100000)
		{
			throw new IllegalArgumentException("invalid presence session limit");
		}
		if(authSeconds < 2 || authSeconds > 30 || pingSeconds < 1 || pingSeconds > 120 || pongSeconds <= pingSeconds
				|| pongSeconds > 600 || verifySeconds < 1 || verifySeconds > 60 || checkMillis < 50
				|| checkMillis > 10000 || checkMillis > Math.min(authSeconds, Math.min(pingSeconds, verifySeconds))
				* 1000)
		{
			throw new IllegalArgumentException("invalid presence timing");
		}
		this.json = json;
		this.credentials = credentials;
		this.admissions = admissions;
		this.routes = routes;
		this.slots = new Semaphore(maxSessions);
		this.authNanos = TimeUnit.SECONDS.toNanos(authSeconds);
		this.pingNanos = TimeUnit.SECONDS.toNanos(pingSeconds);
		this.pongNanos = TimeUnit.SECONDS.toNanos(pongSeconds);
		this.verifyNanos = TimeUnit.SECONDS.toNanos(verifySeconds);
		this.leaseSeconds = Math.max(pongSeconds, verifySeconds) + (checkMillis + 999) / 1000 + 5;
		this.maxValidationAgeNanos = Math.min(verifyNanos + TimeUnit.SECONDS.toNanos(10),
											  TimeUnit.SECONDS.toNanos(leaseSeconds - 1L));
	}

	/**
	 * {@inheritDoc}
	 */
	@Override
	public void afterConnectionEstablished(WebSocketSession session) throws Exception
	{
		Object value = session.getAttributes().get(PresenceHandshakeInterceptor.CONNECTION);
		if(!(value instanceof PresenceConnection connection))
		{
			session.close(CloseStatus.POLICY_VIOLATION);
			return;
		}
		if(!slots.tryAcquire())
		{
			session.close(new CloseStatus(1013, "capacity"));
			return;
		}
		session.setTextMessageSizeLimit(8192);
		var peer = new Peer(connection, new ConcurrentWebSocketSessionDecorator(session, 1000, 16 * 1024));
		if(peers.putIfAbsent(session.getId(), peer) != null)
		{
			slots.release();
			session.close(CloseStatus.POLICY_VIOLATION);
		}
	}

	/**
	 * {@inheritDoc}
	 */
	@Override
	protected void handleTextMessage(WebSocketSession session, TextMessage message)
	{
		Peer peer = peers.get(session.getId());
		if(peer == null)
		{
			return;
		}
		var previousTenant = TenantContext.currentTenantId();
		try
		{
			var body = json.readTree(message.getPayload());
			if(body == null || !body.isObject())
			{
				remove(session.getId(), CloseStatus.POLICY_VIOLATION);
				return;
			}
			if(peer.admissionId == null)
			{
				if(System.nanoTime() - peer.createdAt > authNanos || body.size() != 2 || !"AUTH".equals(
						body.path("type").asText()) || !body.path("credential").isTextual())
				{
					remove(session.getId(), CloseStatus.POLICY_VIOLATION);
					return;
				}
				var claims = credentials.verify(body.path("credential").asText(), peer.connection.route(),
												peer.connection.origin());
				TenantContext.set(peer.connection.route().tenantId());
				admissions.open(peer.connection.route(), claims.admissionId(), claims.epoch(), peer.connectionId,
								leaseSeconds);
				peer.epoch = claims.epoch();
				peer.admissionId = claims.admissionId();
				peer.lastValidation = System.nanoTime();
				peer.session.sendMessage(new TextMessage("{\"type\":\"READY\"}"));
			}
			else
			{
				if(body.size() == 1 && "ACTIVITY".equals(body.path("type").asText()))
				{
					long now = System.nanoTime();
					if(now - peer.lastActivity >= TimeUnit.SECONDS.toNanos(1))
					{
						peer.lastActivity = now;
					}
				}
				else
				{
					remove(session.getId(), CloseStatus.POLICY_VIOLATION);
				}
			}
		}
		catch(IllegalArgumentException exception)
		{
			remove(session.getId(), CloseStatus.POLICY_VIOLATION);
		}
		catch(Exception exception)
		{
			if(peer.admissionId == null)
			{
				warnAuthenticationFailure(exception);
			}
			remove(session.getId(), CloseStatus.SERVER_ERROR);
		}
		finally
		{
			TenantContext.clear();
			previousTenant.ifPresent(TenantContext::set);
		}
	}

	/**
	 * {@inheritDoc}
	 */
	@Override
	protected void handlePongMessage(WebSocketSession session, PongMessage message)
	{
		Peer peer = peers.get(session.getId());
		if(peer != null)
		{
			peer.lastPong = System.nanoTime();
		}
	}

	/**
	 * {@inheritDoc}
	 */
	@Override
	public void handleTransportError(WebSocketSession session, Throwable exception)
	{
		remove(session.getId(), CloseStatus.SERVER_ERROR);
	}

	/**
	 * {@inheritDoc}
	 */
	@Override
	public void afterConnectionClosed(WebSocketSession session, CloseStatus status)
	{
		remove(session.getId(), null);
	}

	/**
	 * 만료·복구·명시적 종료를 주기적으로 확인하고 유효한 연결의 리스를 갱신한다.
	 */
	@Scheduled(fixedDelayString = "${trafficgate.presence.check-ms:1000}")
	public void check()
	{
		for(Peer peer : peers.values())
		{
			long now = System.nanoTime();
			if(!peer.session.isOpen())
			{
				remove(peer.session.getId(), null);
				continue;
			}
			if(peer.admissionId == null)
			{
				if(now - peer.createdAt > authNanos)
				{
					remove(peer.session.getId(), CloseStatus.POLICY_VIOLATION);
				}
				continue;
			}
			if(now - peer.lastPong > pongNanos)
			{
				remove(peer.session.getId(), CloseStatus.SESSION_NOT_RELIABLE);
				continue;
			}
			var previousTenant = TenantContext.currentTenantId();
			try
			{
				if(now - peer.lastValidation >= verifyNanos)
				{
					if(!routes.verify(peer.connection.routeToken()).equals(peer.connection.route()))
					{
						throw new IllegalStateException("route changed");
					}
					TenantContext.set(peer.connection.route().tenantId());
					try
					{
						admissions.renew(peer.connection.route(), peer.admissionId, peer.epoch, peer.connectionId,
										 leaseSeconds);
						peer.lastValidation = System.nanoTime();
					}
					catch(QueueSynchronizationPendingException |
						  TransactionTimedOutException |
						  TargetHealthUnavailableException transientFailure)
					{
						// 실패한 검증으로 리스를 늘리지 않고, 제한된 시간에만 다음 검사에서 재시도한다.
						if(System.nanoTime() - peer.lastValidation >= maxValidationAgeNanos)
						{
							throw transientFailure;
						}
					}
				}
				if(now - peer.lastPing >= pingNanos)
				{
					peer.session.sendMessage(new PingMessage(ByteBuffer.allocate(0)));
					peer.lastPing = now;
				}
			}
			catch(Exception exception)
			{
				LOG.warn("Presence validation failed: eventId={}, failureType={}, category={}", UUID.randomUUID(),
						 exception.getClass().getSimpleName(), failureCategory(exception));
				remove(peer.session.getId(), CloseStatus.SERVER_ERROR);
			}
			finally
			{
				TenantContext.clear();
				previousTenant.ifPresent(TenantContext::set);
			}
		}
	}

	/**
	 * 최초 인증 중 서버 오류의 유형과 고정 분류만 빈도 제한해 기록한다.
	 *
	 * @param exception 오류 유형 분류에 사용할 예외; 메시지는 기록하지 않는다
	 */
	private void warnAuthenticationFailure(Exception exception)
	{
		long now = System.nanoTime(), previous = lastAuthenticationFailureWarning.get();
		if((previous == 0 || now - previous >= TimeUnit.SECONDS.toNanos(5))
				&& lastAuthenticationFailureWarning.compareAndSet(previous, now))
		{
			LOG.warn("Presence authentication failed: eventId={}, failureType={}, category={}", UUID.randomUUID(),
					 exception.getClass().getSimpleName(), failureCategory(exception));
		}
	}

	/**
	 * 입장 연결 검증 실패를 로그용 유형으로 분류한다.
	 *
	 * @param exception 발생한 예외
	 * @return 민감정보를 제외한 실패 유형
	 */
	private static String failureCategory(Exception exception)
	{
		if(exception instanceof QueueSynchronizationPendingException)
		{
			return "synchronization_pending";
		}
		if(exception instanceof TransactionTimedOutException)
		{
			return "transaction_timeout";
		}
		if(exception instanceof TargetHealthUnavailableException)
		{
			return "target_health_unavailable";
		}
		if("presence admission is unavailable".equals(exception.getMessage()))
		{
			return "admission_unavailable";
		}
		if("presence connection is unavailable".equals(exception.getMessage()))
		{
			return "connection_unavailable";
		}
		if("target is unavailable".equals(exception.getMessage()))
		{
			return "target_unavailable";
		}
		return "other";
	}

	/**
	 * 입장 연결과 리스를 정리하고 필요한 경우 세션을 닫는다.
	 *
	 * @param id     세션 식별자
	 * @param reason 종료 상태
	 */
	private void remove(String id, CloseStatus reason)
	{
		Peer peer = peers.remove(id);
		if(peer == null)
		{
			return;
		}
		slots.release();
		if(peer.admissionId != null)
		{
			var previousTenant = TenantContext.currentTenantId();
			try
			{
				TenantContext.set(peer.connection.route().tenantId());
				admissions.close(peer.connection.route(), peer.admissionId, peer.epoch, peer.connectionId);
			}
			catch(RuntimeException exception)
			{
				LOG.warn("Presence connection cleanup failed: eventId={}, failureType={}", UUID.randomUUID(),
						 exception.getClass().getSimpleName());
			}
			finally
			{
				TenantContext.clear();
				previousTenant.ifPresent(TenantContext::set);
			}
		}
		if(reason != null && peer.session.isOpen())
		{
			try
			{
				peer.session.close(reason);
			}
			catch(IOException ignored)
			{
			}
		}
	}

	/**
	 * 한 입장 WebSocket 연결의 처리 상태.
	 *
	 * @author changyeob lee(surisuri)
	 * @version 1.0 2026-11-04
	 */
	private static final class Peer
	{
		/**
		 * 핸드셰이크에서 검증된 입장 연결 정보.
		 */
		final PresenceConnection connection;
		/**
		 * 입장 WebSocket 세션.
		 */
		final WebSocketSession session;
		/**
		 * 입장 연결 리스 식별자.
		 */
		final UUID connectionId = UUID.randomUUID();
		/**
		 * 연결 생성 단조 시각.
		 */
		final long createdAt = System.nanoTime();
		/**
		 * 연결이 인증한 입장 항목 식별자.
		 */
		volatile UUID admissionId;
		/**
		 * 인증된 입장의 대기열 세대.
		 */
		volatile long epoch;
		/**
		 * 마지막 입장 검증 단조 시각.
		 */
		volatile long lastValidation = createdAt;
		/**
		 * 마지막 pong 수신 단조 시각.
		 */
		volatile long lastPong = createdAt;
		/**
		 * 마지막 ping 전송 단조 시각.
		 */
		volatile long lastPing = createdAt;
		/**
		 * 마지막 활동 관찰 단조 시각.
		 */
		volatile long lastActivity = createdAt;

		/**
		 * 입장 연결의 처리 상태를 만든다.
		 *
		 * @param connection 인증 전 연결 정보
		 * @param session    WebSocket 세션
		 */
		Peer(PresenceConnection connection, WebSocketSession session)
		{
			this.connection = connection;
			this.session = session;
		}
	}
}
