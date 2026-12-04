/*
 * @(#)WaitingWebSocketHandler.java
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
import org.springframework.web.socket.CloseStatus;
import org.springframework.web.socket.PingMessage;
import org.springframework.web.socket.PongMessage;
import org.springframework.web.socket.TextMessage;
import org.springframework.web.socket.WebSocketSession;
import org.springframework.web.socket.handler.ConcurrentWebSocketSessionDecorator;
import org.springframework.web.socket.handler.TextWebSocketHandler;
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

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Supplier;

/**
 * 대상별 일괄 조회로 연결된 방문자에게 자신의 상태만 전달한다.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-03
 */
@Component
public class WaitingWebSocketHandler extends TextWebSocketHandler
{
	/**
	 * 운영 이벤트와 실패 유형을 기록하는 로거.
	 */
	private static final Logger LOG = LoggerFactory.getLogger(WaitingWebSocketHandler.class);
	/**
	 * 대기 연결 리스의 유효 시간(초).
	 */
	private static final int LEASE_SECONDS = 60;
	/**
	 * 현재 이 Gate에서 관리하는 대기 WebSocket 연결.
	 */
	private final Map<String, Peer> peers = new ConcurrentHashMap<>();
	/**
	 * 대기 WebSocket 연결 수 제한을 위한 허가량.
	 */
	private final Semaphore slots;
	/**
	 * 상태 갱신 작업의 중복 실행 방지 표시.
	 */
	private final AtomicBoolean publishing = new AtomicBoolean();
	/**
	 * Redis 일시 장애의 경고 집계기.
	 */
	private final RetryWarning redisWarning = new RetryWarning();
	/**
	 * 대상 건강 확인 장애의 경고 집계기.
	 */
	private final RetryWarning healthWarning = new RetryWarning();
	/**
	 * JSON 직렬화 및 역직렬화기.
	 */
	private final ObjectMapper json;
	/**
	 * 대기 상태 조회 및 동기화 조정 서비스.
	 */
	private final WaitingStatusService queue;
	/**
	 * 공개 경로 조회 및 검증 서비스.
	 */
	private final GateRouteService routes;
	/**
	 * 공개 경로 토큰 서명 및 검증기.
	 */
	private final GateRouteSigner signer;
	/**
	 * 대기 WebSocket 연결 리스 서비스.
	 */
	private final WaitingConnectionLeaseService leases;
	/**
	 * 대기 연결 리스 추적 사용 여부.
	 */
	private final boolean waitingLeasesEnabled;
	/**
	 * 대기 연결 리스 갱신 간격(나노초).
	 */
	private final long leaseRenewNanos;
	/**
	 * ping 전송 간격(나노초).
	 */
	private final long pingNanos;
	/**
	 * pong 응답 제한 시간(나노초).
	 */
	private final long pongTimeoutNanos;

	/**
	 * 대기 WebSocket 연결 처리기와 연결 제한을 구성한다.
	 *
	 * @param json                 JSON 직렬화기
	 * @param queue                대기 상태 조회 서비스
	 * @param routes               공개 경로 서비스
	 * @param signer               경로 토큰 검증기
	 * @param leases               대기 연결 리스 서비스
	 * @param maxSessions          최대 연결 수
	 * @param pingSeconds          ping 전송 간격(초)
	 * @param pongTimeoutSeconds   pong 응답 제한 시간(초)
	 * @param updateMillis         대기 상태 갱신 간격(밀리초)
	 * @param waitingLeasesEnabled 대기 연결 리스 사용 여부
	 * @param leaseRenewMillis     리스 갱신 간격(밀리초)
	 */
	public WaitingWebSocketHandler(ObjectMapper json, WaitingStatusService queue, GateRouteService routes,
								   GateRouteSigner signer, WaitingConnectionLeaseService leases,
								   @Value("${trafficgate.websocket.max-sessions:1000}") int maxSessions,
								   @Value("${trafficgate.websocket.ping-seconds:10}") int pingSeconds,
								   @Value("${trafficgate.websocket.pong-timeout-seconds:30}") int pongTimeoutSeconds,
								   @Value("${trafficgate.websocket.update-ms:1000}") long updateMillis,
								   @Value("${trafficgate.websocket.waiting-leases-enabled:false}") boolean waitingLeasesEnabled,
								   @Value("${trafficgate.websocket.waiting-lease-renew-ms:10000}") long leaseRenewMillis)
	{
		if(maxSessions < 1 || maxSessions > 100000)
		{
			throw new IllegalArgumentException("invalid websocket session limit");
		}
		if(pingSeconds < 1 || pingSeconds > 120 || pongTimeoutSeconds <= pingSeconds || pongTimeoutSeconds > 600)
		{
			throw new IllegalArgumentException("invalid websocket heartbeat");
		}
		if(updateMillis < 50 || updateMillis > TimeUnit.SECONDS.toMillis(pingSeconds))
		{
			throw new IllegalArgumentException("invalid websocket update interval");
		}
		if(leaseRenewMillis < 500 || leaseRenewMillis > 15000)
		{
			throw new IllegalArgumentException("invalid waiting lease renewal interval");
		}
		if(waitingLeasesEnabled && updateMillis > leaseRenewMillis)
		{
			throw new IllegalArgumentException(
					"waiting lease renewal interval is shorter than websocket update interval");
		}
		this.json = json;
		this.queue = queue;
		this.routes = routes;
		this.signer = signer;
		this.slots = new Semaphore(maxSessions);
		this.leases = leases;
		this.waitingLeasesEnabled = waitingLeasesEnabled;
		this.leaseRenewNanos = TimeUnit.MILLISECONDS.toNanos(leaseRenewMillis);
		this.pingNanos = TimeUnit.SECONDS.toNanos(pingSeconds);
		this.pongTimeoutNanos = TimeUnit.SECONDS.toNanos(pongTimeoutSeconds);
	}

	/**
	 * {@inheritDoc}
	 */
	@Override
	public void afterConnectionEstablished(WebSocketSession session) throws Exception
	{
		Object value = session.getAttributes().get(WaitingHandshakeInterceptor.CONNECTION);
		if(!(value instanceof WaitingConnection connection))
		{
			session.close(CloseStatus.POLICY_VIOLATION);
			return;
		}
		if(!slots.tryAcquire())
		{
			session.close(new CloseStatus(1013, "capacity"));
			return;
		}
		session.setTextMessageSizeLimit(512);
		WebSocketSession safe = new ConcurrentWebSocketSessionDecorator(session, 1000, 16 * 1024);
		Peer peer = new Peer(connection, safe);
		if(peers.putIfAbsent(session.getId(), peer) != null)
		{
			slots.release();
			session.close(CloseStatus.POLICY_VIOLATION);
			return;
		}
		if(waitingLeasesEnabled)
		{
			try
			{
				synchronized(peer)
				{
					if(peers.containsKey(session.getId()) && session.isOpen())
					{
						peer.lease = withTenant(connection.route(),
												() -> leases.openIfWaiting(connection.route(), connection.visitorId(),
																		   LEASE_SECONDS)).orElse(null);
						peer.lastLeaseRenew = System.nanoTime();
						peer.ready = true;
					}
				}
				if(!session.isOpen())
				{
					remove(session.getId(), null);
				}
			}
			catch(Exception exception)
			{
				LOG.warn("Waiting websocket lease open failed: eventId={}, failureType={}", UUID.randomUUID(),
						 exception.getClass().getSimpleName());
				remove(session.getId(), CloseStatus.SERVER_ERROR, "lease_open_failed");
			}
		}
		else
		{
			peer.ready = true;
		}
	}

	/**
	 * {@inheritDoc}
	 */
	@Override
	protected void handleTextMessage(WebSocketSession session, TextMessage message)
	{
		remove(session.getId(), CloseStatus.NOT_ACCEPTABLE);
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
		remove(session.getId(), CloseStatus.SERVER_ERROR, "transport_error");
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
	 * 모든 Gate 인스턴스가 자신의 연결만 대상으로 내구성 있는 상태를 재조회한다.
	 */
	@Scheduled(fixedDelayString = "${trafficgate.websocket.update-ms:1000}")
	public void publish()
	{
		if(!publishing.compareAndSet(false, true))
		{
			return;
		}
		try
		{
			Map<WaitingConnection, List<Peer>> groups = new LinkedHashMap<>();
			for(Peer peer : peers.values())
			{
				if(!peer.session.isOpen())
				{
					remove(peer.session.getId(), null);
					continue;
				}
				if(!peer.ready)
				{
					continue;
				}
				long now = System.nanoTime();
				if(now - peer.lastPong > pongTimeoutNanos)
				{
					remove(peer.session.getId(), CloseStatus.SESSION_NOT_RELIABLE);
					continue;
				}
				if(now - peer.lastPing >= pingNanos)
				{
					try
					{
						send(peer, new PingMessage(ByteBuffer.allocate(0)));
						peer.lastPing = now;
					}
					catch(IOException |
						  IllegalStateException exception)
					{
						remove(peer.session.getId(), CloseStatus.SERVER_ERROR, "ping_send_failed");
						continue;
					}
				}
				WaitingConnection group = new WaitingConnection(peer.connection.route(), peer.connection.routeToken(),
																"");
				groups.computeIfAbsent(group, ignored -> new ArrayList<>()).add(peer);
			}
			for(var group : groups.entrySet())
			{
				publishGroup(group.getKey(), group.getValue());
			}
		}
		finally
		{
			publishing.set(false);
		}
	}

	/**
	 * 경로별로 방문자 상태를 일괄 조회해 변경 사항을 연결에 전송한다.
	 *
	 * @param connection 공통 경로와 토큰
	 * @param group      해당 경로의 연결 목록
	 */
	private void publishGroup(WaitingConnection connection, List<Peer> group)
	{
		var previousTenant = TenantContext.currentTenantId();
		try
		{
			if(!signer.verify(connection.routeToken()).equals(connection.route()))
			{
				closeAll(group);
				return;
			}
			TenantContext.set(connection.route().tenantId());
			if(!routes.active(connection.route()))
			{
				closeAll(group);
				return;
			}
			List<String> visitors = group.stream().map(peer -> peer.connection.visitorId()).distinct().toList();
			Map<String, QueueStatus> statuses = new java.util.HashMap<>();
			for(int i = 0; i < visitors.size(); i += 200)
			{
				statuses.putAll(queue.statuses(connection.route().targetId(),
											   visitors.subList(i, Math.min(i + 200, visitors.size()))));
			}
			if(waitingLeasesEnabled)
			{
				renewLeases(connection.route(), group, statuses);
			}
			for(Peer peer : group)
			{
				QueueStatus status = statuses.get(peer.connection.visitorId());
				if(status == null || status.status() == EQueueStatus.ACTIVE)
				{
					remove(peer.session.getId(), CloseStatus.POLICY_VIOLATION);
					continue;
				}
				if(!status.equals(peer.lastStatus))
				{
					try
					{
						send(peer, new TextMessage(json.writeValueAsString(new Event("QUEUE_STATUS", status))));
						peer.lastStatus = status;
						peer.unavailableSent = false;
					}
					catch(IOException |
						  IllegalStateException exception)
					{
						remove(peer.session.getId(), CloseStatus.SERVER_ERROR, "status_send_failed");
					}
				}
			}
		}
		catch(IllegalArgumentException exception)
		{
			closeAll(group);
		}
		catch(Exception exception)
		{
			warnUpdateFailure(exception);
			for(Peer peer : group)
			{
				peer.lastStatus = null;
				if(peer.unavailableSent)
				{
					continue;
				}
				try
				{
					send(peer, new TextMessage("{\"type\":\"UNAVAILABLE\",\"data\":null}"));
					peer.unavailableSent = true;
				}
				catch(IOException |
					  IllegalStateException ignored)
				{
					remove(peer.session.getId(), CloseStatus.SERVER_ERROR, "unavailable_send_failed");
				}
			}
		}
		finally
		{
			TenantContext.clear();
			previousTenant.ifPresent(TenantContext::set);
		}
	}

	/**
	 * 상태 갱신 실패 종류에 따라 제한된 경고를 기록한다.
	 *
	 * @param exception 상태 갱신 실패 원인
	 */
	private void warnUpdateFailure(Exception exception)
	{
		if(exception instanceof QueueProjectionUnavailableException)
		{
			redisWarning.record("redis_unavailable");
			return;
		}
		if(exception instanceof TargetHealthUnavailableException)
		{
			healthWarning.record("target_health_unavailable");
			return;
		}
		LOG.warn("Waiting websocket update failed: eventId={}, failureType={}", UUID.randomUUID(),
				 exception.getClass().getSimpleName());
	}

	/**
	 * 대기 상태 조회 실패 경고의 빈도와 횟수 집계.
	 *
	 * @author changyeob lee(surisuri)
	 * @version 1.0 2026-11-03
	 */
	private static final class RetryWarning
	{
		/**
		 * 마지막 상태 조회 실패 경고의 단조 시각.
		 */
		private final AtomicLong lastWarning = new AtomicLong();
		/**
		 * 경고 사이에 누적된 상태 조회 실패 수.
		 */
		private final AtomicLong failures = new AtomicLong();

		/**
		 * 일시적 실패 횟수를 누적하고 경고 간격을 제한한다.
		 *
		 * @param reason 기록할 실패 유형
		 */
		private void record(String reason)
		{
			failures.incrementAndGet();
			long now = System.nanoTime(), previous = lastWarning.get();
			if((previous == 0 || now - previous >= TimeUnit.SECONDS.toNanos(30)) && lastWarning.compareAndSet(previous,
																											  now))
			{
				LOG.warn("Waiting websocket update temporarily unavailable: eventId={}, reason={}, observedFailures={}",
						 UUID.randomUUID(), reason, failures.getAndSet(0));
			}
		}
	}

	/**
	 * 갱신 시점이 된 대기 연결 리스를 세대별로 일괄 갱신한다.
	 *
	 * @param route    대상 경로
	 * @param group    경로에 연결된 방문자 목록
	 * @param statuses 방문자별 최신 대기 상태
	 */
	private void renewLeases(GateRoute route, List<Peer> group, Map<String, QueueStatus> statuses)
	{
		long now = System.nanoTime();
		Map<Long, List<Peer>> epochs = new HashMap<>();
		for(Peer peer : group)
		{
			QueueStatus status = statuses.get(peer.connection.visitorId());
			WaitingConnectionLease lease = peer.lease;
			if(lease != null && status != null && status.status() == EQueueStatus.WAITING
					&& now - peer.lastLeaseRenew >= leaseRenewNanos)
			{
				if(!lease.entryId().equals(status.entryId()))
				{
					remove(peer.session.getId(), CloseStatus.SERVER_ERROR, "lease_entry_changed");
					continue;
				}
				epochs.computeIfAbsent(lease.epoch(), ignored -> new ArrayList<>()).add(peer);
			}
		}
		for(var epoch : epochs.entrySet())
		{
			List<Peer> candidates = epoch.getValue();
			for(int i = 0; i < candidates.size(); i += 200)
			{
				List<Peer> batch = candidates.subList(i, Math.min(i + 200, candidates.size()));
				List<UUID> renewed;
				try
				{
					renewed = leases.renew(route, epoch.getKey(), batch.stream().map(peer -> peer.lease).toList(),
										   LEASE_SECONDS);
				}
				catch(RuntimeException exception)
				{
					batch.forEach(peer -> remove(peer.session.getId(), CloseStatus.SERVER_ERROR, "lease_renew_failed"));
					throw exception;
				}
				var renewedIds = new HashSet<>(renewed);
				List<Peer> missing = new ArrayList<>();
				for(Peer peer : batch)
				{
					if(renewedIds.contains(peer.lease.connectionId()))
					{
						peer.lastLeaseRenew = now;
					}
					else
					{
						if(peers.containsKey(peer.session.getId()))
						{
							missing.add(peer);
						}
					}
				}
				if(!missing.isEmpty())
				{
					List<String> visitors = missing.stream().map(peer -> peer.connection.visitorId()).distinct()
							.toList();
					Map<String, QueueStatus> latest = queue.statuses(route.targetId(), visitors);
					for(Peer peer : missing)
					{
						QueueStatus current = latest.get(peer.connection.visitorId());
						if(current != null && current.status() == EQueueStatus.RESERVED && current.entryId().equals(
								peer.lease.entryId()))
						{
							statuses.put(peer.connection.visitorId(), current);
						}
						else
						{
							remove(peer.session.getId(), CloseStatus.SERVER_ERROR, "lease_not_renewed");
						}
					}
				}
			}
		}
	}

	/**
	 * 아직 열린 연결에 메시지를 전송한다.
	 *
	 * @param peer    대상 연결
	 * @param message 전송할 WebSocket 메시지
	 * @throws IOException 메시지 전송에 실패했을 때
	 */
	private void send(Peer peer, org.springframework.web.socket.WebSocketMessage<?> message) throws IOException
	{
		if(peers.containsKey(peer.session.getId()) && peer.session.isOpen())
		{
			peer.session.sendMessage(message);
		}
	}

	/**
	 * 경로 검증에 실패한 연결 그룹을 닫는다.
	 *
	 * @param group 종료할 연결 목록
	 */
	private void closeAll(List<Peer> group)
	{
		group.forEach(peer -> remove(peer.session.getId(), CloseStatus.POLICY_VIOLATION));
	}

	/**
	 * 연결을 제거하고 지정된 종료 상태가 있으면 세션을 닫는다.
	 *
	 * @param id     세션 식별자
	 * @param reason 종료 상태, null이면 세션을 다시 닫지 않음
	 */
	private void remove(String id, CloseStatus reason)
	{
		remove(id, reason, null);
	}

	/**
	 * 연결과 리스를 정리하고 지정된 경우 세션을 닫는다.
	 *
	 * @param id     세션 식별자
	 * @param reason 종료 상태, null이면 세션을 다시 닫지 않음
	 * @param cause  기록할 종료 유형, 없으면 null
	 */
	private void remove(String id, CloseStatus reason, String cause)
	{
		Peer peer = peers.remove(id);
		if(peer == null)
		{
			return;
		}
		if(cause != null)
		{
			LOG.debug("Waiting websocket closed: eventId={}, cause={}", UUID.randomUUID(), cause);
		}
		slots.release();
		synchronized(peer)
		{
			if(peer.lease != null)
			{
				try
				{
					withTenant(peer.connection.route(), () -> leases.close(peer.connection.route(), peer.lease));
				}
				catch(RuntimeException exception)
				{
					LOG.warn("Waiting websocket lease close failed: eventId={}, failureType={}", UUID.randomUUID(),
							 exception.getClass().getSimpleName());
				}
			}
		}
		if(reason != null && peer.session.isOpen())
		{
			try
			{
				peer.session.close(reason);
			}
			catch(IOException |
				  IllegalStateException exception)
			{
				LOG.debug("WebSocket close failed");
			}
		}
	}

	/**
	 * 경로의 테넌트에서 작업을 실행하고 이전 문맥을 복원한다.
	 *
	 * @param <T>    작업 반환 타입
	 * @param route  테넌트가 포함된 경로
	 * @param action 실행할 작업
	 * @return 작업 결과
	 */
	private static <T> T withTenant(GateRoute route, Supplier<T> action)
	{
		var previous = TenantContext.currentTenantId();
		try
		{
			TenantContext.set(route.tenantId());
			return action.get();
		}
		finally
		{
			if(previous.isPresent())
			{
				TenantContext.set(previous.get());
			}
			else
			{
				TenantContext.clear();
			}
		}
	}

	/**
	 * 방문자에게 전달할 대기 상태 이벤트.
	 *
	 * @param type 이벤트 유형
	 * @param data 전달할 대기 상태
	 * @author changyeob lee(surisuri)
	 * @version 1.0 2026-11-03
	 */
	private record Event(String type, QueueStatus data)
	{
	}

	/**
	 * 한 대기 WebSocket 연결의 처리 상태.
	 *
	 * @author changyeob lee(surisuri)
	 * @version 1.0 2026-11-03
	 */
	private static final class Peer
	{
		/**
		 * 핸드셰이크에서 확인한 대기 연결 정보.
		 */
		final WaitingConnection connection;
		/**
		 * 대기 WebSocket 세션.
		 */
		final WebSocketSession session;
		/**
		 * 마지막으로 전송한 대기 상태.
		 */
		volatile QueueStatus lastStatus;
		/**
		 * 현재 장애 알림을 이미 전송했는지 여부.
		 */
		volatile boolean unavailableSent;
		/**
		 * 이 연결의 대기 리스, 없으면 null.
		 */
		volatile WaitingConnectionLease lease;
		/**
		 * 대기 연결의 초기화 완료 여부.
		 */
		volatile boolean ready;
		/**
		 * 마지막 대기 리스 갱신 단조 시각.
		 */
		volatile long lastLeaseRenew;
		/**
		 * 마지막 pong 수신 단조 시각.
		 */
		volatile long lastPong = System.nanoTime();
		/**
		 * 마지막 ping 전송 단조 시각.
		 */
		long lastPing = System.nanoTime();

		/**
		 * 대기 연결의 처리 상태를 만든다.
		 *
		 * @param connection 대기 연결 정보
		 * @param session    WebSocket 세션
		 */
		Peer(WaitingConnection connection, WebSocketSession session)
		{
			this.connection = connection;
			this.session = session;
		}
	}
}
