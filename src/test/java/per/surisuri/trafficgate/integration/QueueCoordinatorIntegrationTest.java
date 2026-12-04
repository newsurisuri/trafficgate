/*
 * @(#)QueueCoordinatorIntegrationTest.java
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
package per.surisuri.trafficgate.integration;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.support.TransactionTemplate;
import per.surisuri.trafficgate.TrafficGateApplication;
import per.surisuri.trafficgate.application.queue.QueueCoordinator;
import per.surisuri.trafficgate.application.queue.QueueFullException;
import per.surisuri.trafficgate.application.queue.QueueRegistrationService;
import per.surisuri.trafficgate.application.queue.WaitingStatusService;
import per.surisuri.trafficgate.common.tenant.TenantContext;
import per.surisuri.trafficgate.domain.queue.EQueueOperationType;
import per.surisuri.trafficgate.domain.queue.EQueueStatus;
import per.surisuri.trafficgate.domain.queue.QueueItem;
import per.surisuri.trafficgate.domain.queue.QueueOperation;
import per.surisuri.trafficgate.domain.queue.QueueProjectionPort;
import per.surisuri.trafficgate.domain.queue.QueueStatePort;
import per.surisuri.trafficgate.external.redis.QueueRedisKeys;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.HexFormat;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * PostgreSQL과 Redis를 사용해 대기 등록·승격·투영 및 복구 경계를 검증한다.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-03
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.NONE)
@EnabledIfEnvironmentVariable(named = "TRAFFICGATE_INTEGRATION_TESTS", matches = "true")
class QueueCoordinatorIntegrationTest
{
	/**
	 * 대기열 등록·조회·승격 조정자.
	 */
	@Autowired
	private QueueCoordinator coordinator;
	/**
	 * 대기 등록 및 동기화 재시도 서비스.
	 */
	@Autowired
	private QueueRegistrationService registrations;
	/**
	 * 대기 상태 조회 및 동기화 조정 서비스.
	 */
	@Autowired
	private WaitingStatusService waitingStatuses;
	/**
	 * 시험에 사용할 DB 조회·수정 템플릿.
	 */
	@Autowired
	private JdbcTemplate jdbc;
	/**
	 * 시험에 사용할 Redis 접근 템플릿.
	 */
	@Autowired
	private StringRedisTemplate redis;
	/**
	 * 시험의 DB 트랜잭션 실행기.
	 */
	@Autowired
	private TransactionTemplate transactions;
	/**
	 * Redis 대기열 투영 계약.
	 */
	@Autowired
	private QueueProjectionPort projection;
	/**
	 * 대기열과 대상 상태 저장소 계약.
	 */
	@Autowired
	private QueueStatePort state;
	/**
	 * 시험 대상이 속한 테넌트 식별자.
	 */
	private String tenantId;
	/**
	 * 시험 대상 식별자.
	 */
	private String targetId;
	/**
	 * 시험 대상과 세대에 결합된 Redis 키.
	 */
	private QueueRedisKeys keys;

	/**
	 * 테스트 대상과 Redis 초기 메타데이터를 준비한다.
	 */
	@BeforeEach
	void setUp()
	{
		tenantId = UUID.randomUUID().toString();
		targetId = UUID.randomUUID().toString();
		keys = QueueRedisKeys.of(tenantId, targetId, 1);
		jdbc.update("INSERT INTO target_guard (tenant_id, target_id, capacity, health_valid_until) "
							+ "VALUES (?, ?, 1, clock_timestamp() + interval '10 minutes')", tenantId, targetId);
		redis.opsForHash().put(keys.metadata(), "epoch", "1");
		redis.opsForHash().put(keys.metadata(), "applied_sequence", "0");
		redis.opsForHash().put(keys.metadata(), "initialized", "1");
		TenantContext.set(tenantId);
	}

	/**
	 * 테스트 테넌트 문맥과 저장된 자료를 정리한다.
	 */
	@AfterEach
	void cleanUp()
	{
		TenantContext.clear();
		redis.delete(java.util.List.of(keys.metadata(), keys.waiting()));
		jdbc.update("DELETE FROM queue_outbox WHERE tenant_id = ? AND target_id = ?", "other-tenant", targetId);
		jdbc.update("DELETE FROM queue_entry WHERE tenant_id = ? AND target_id = ?", "other-tenant", targetId);
		jdbc.update("DELETE FROM target_guard WHERE tenant_id = ? AND target_id = ?", "other-tenant", targetId);
		jdbc.update("DELETE FROM queue_outbox WHERE tenant_id = ? AND target_id = ?", tenantId, targetId);
		jdbc.update("DELETE FROM queue_entry WHERE tenant_id = ? AND target_id = ?", tenantId, targetId);
		jdbc.update("DELETE FROM target_guard WHERE tenant_id = ? AND target_id = ?", tenantId, targetId);
	}

	/**
	 * 만료 투영이 지정된 대기 항목만 제거하고 재적용에도 안전한지 검증한다.
	 */
	@Test
	void expirationProjectionRemovesOnlyTheSpecifiedWaitingEntryAndReplaysSafely()
	{
		UUID first = coordinator.register(targetId, "visitor-a");
		coordinator.dispatchNext(targetId);
		UUID middle = coordinator.register(targetId, "visitor-b");
		coordinator.dispatchNext(targetId);
		UUID last = coordinator.register(targetId, "visitor-c");
		coordinator.dispatchNext(targetId);
		QueueOperation expire = new QueueOperation(UUID.randomUUID().toString(), middle.toString(), 2, 4, 1,
												   EQueueOperationType.EXPIRE, "test-digest");

		projection.apply(tenantId, targetId, expire);
		projection.apply(tenantId, targetId, expire);
		QueueOperation conflictingReplay = new QueueOperation(UUID.randomUUID().toString(), last.toString(), 3, 4, 1,
															  EQueueOperationType.EXPIRE, "different-digest");
		assertThatThrownBy(() -> projection.apply(tenantId, targetId, conflictingReplay)).isInstanceOf(
				IllegalStateException.class);

		assertThat(redis.opsForZSet().range(keys.waiting(), 0, -1)).containsExactly(first.toString(), last.toString());
		assertThat(redis.opsForHash().get(keys.metadata(), "applied_sequence")).isEqualTo("4");
	}

	/**
	 * 만료 투영에서 항목 누락이나 순서 오류가 있으면 반영 순번이 증가하지 않는지 검증한다.
	 */
	@Test
	void expirationProjectionRejectsMissingOrWrongSequenceWithoutAdvancing()
	{
		UUID first = coordinator.register(targetId, "visitor-a");
		coordinator.dispatchNext(targetId);
		UUID second = coordinator.register(targetId, "visitor-b");
		coordinator.dispatchNext(targetId);
		QueueOperation wrongScore = new QueueOperation(UUID.randomUUID().toString(), second.toString(), 3, 3, 1,
													   EQueueOperationType.EXPIRE, "test-digest");
		assertThatThrownBy(() -> projection.apply(tenantId, targetId, wrongScore)).isInstanceOf(
				IllegalStateException.class);
		redis.opsForZSet().remove(keys.waiting(), second.toString());
		QueueOperation missing = new QueueOperation(UUID.randomUUID().toString(), second.toString(), 2, 3, 1,
													EQueueOperationType.EXPIRE, "test-digest");
		assertThatThrownBy(() -> projection.apply(tenantId, targetId, missing)).isInstanceOf(
				IllegalStateException.class);
		assertThat(redis.opsForZSet().range(keys.waiting(), 0, -1)).containsExactly(first.toString());
		assertThat(redis.opsForHash().get(keys.metadata(), "applied_sequence")).isEqualTo("2");
	}

	/**
	 * 후순위 Redis 항목이 유실돼도 해당 방문자를 앞질러 승격하지 않는지 확인한다.
	 */
	@Test
	void missingMiddleRedisEntryBlocksBeforeLaterVisitorCanBePromoted()
	{
		jdbc.update("UPDATE target_guard SET capacity=2 WHERE tenant_id=? AND target_id=?", tenantId, targetId);
		UUID first = coordinator.register(targetId, "visitor-a");
		coordinator.dispatchNext(targetId);
		UUID middle = coordinator.register(targetId, "visitor-b");
		coordinator.dispatchNext(targetId);
		UUID last = coordinator.register(targetId, "visitor-c");
		coordinator.dispatchNext(targetId);
		redis.opsForZSet().remove(keys.waiting(), middle.toString());

		// 후순위 유실은 즉시 감지되지 않지만 선두가 바뀌면 DB와 Redis의 순서가 달라진다.
		assertThat(coordinator.promoteNext(targetId)).contains(first);
		assertThat(coordinator.dispatchNext(targetId)).isTrue();
		assertThatThrownBy(() -> coordinator.promoteNext(targetId)).isInstanceOf(
				per.surisuri.trafficgate.domain.queue.QueueProjectionInconsistentException.class);
		assertThat(jdbc.queryForObject("SELECT state FROM target_guard WHERE tenant_id=? AND target_id=?", String.class,
									   tenantId, targetId)).isEqualTo("REDIS_BLOCKED");
		assertThat(jdbc.queryForObject("SELECT status FROM queue_entry WHERE tenant_id=? AND target_id=? AND id=?",
									   String.class, tenantId, targetId, middle)).isEqualTo("WAITING");
		assertThat(jdbc.queryForObject("SELECT status FROM queue_entry WHERE tenant_id=? AND target_id=? AND id=?",
									   String.class, tenantId, targetId, last)).isEqualTo("WAITING");
		assertThat(redis.opsForZSet().range(keys.waiting(), 0, -1)).containsExactly(last.toString());
	}

	/**
	 * 만료 상태와 outbox가 함께 저장되고 롤백 후 재적용되는지 검증한다.
	 */
	@Test
	void expirationPersistsStatusAndOutboxTogetherAndCanReplayAfterRollback()
	{
		UUID first = coordinator.register(targetId, "visitor-a");
		coordinator.dispatchNext(targetId);
		UUID middle = coordinator.register(targetId, "visitor-b");
		coordinator.dispatchNext(targetId);
		UUID last = coordinator.register(targetId, "visitor-c");
		coordinator.dispatchNext(targetId);

		transactions.executeWithoutResult(status ->
										  {
											  var guard = state.lock(tenantId, targetId).orElseThrow();
											  var item = state.findLive(tenantId, targetId, "visitor-b", guard.epoch())
													  .orElseThrow();
											  state.expireWaiting(tenantId, targetId, item, guard);
											  status.setRollbackOnly();
										  });
		assertThat(
				jdbc.queryForObject("SELECT status FROM queue_entry WHERE tenant_id = ? AND target_id = ? AND id = ?",
									String.class, tenantId, targetId, middle)).isEqualTo("WAITING");
		assertThat(jdbc.queryForObject(
				"SELECT next_operation_sequence FROM target_guard WHERE tenant_id = ? AND target_id = ?", Long.class,
				tenantId, targetId)).isEqualTo(3L);
		assertThat(jdbc.queryForObject(
				"SELECT count(*) FROM queue_outbox WHERE tenant_id = ? AND target_id = ? AND operation = 'EXPIRE'",
				Integer.class, tenantId, targetId)).isZero();

		transactions.executeWithoutResult(status ->
										  {
											  var guard = state.lock(tenantId, targetId).orElseThrow();
											  var item = state.findLive(tenantId, targetId, "visitor-b", guard.epoch())
													  .orElseThrow();
											  state.expireWaiting(tenantId, targetId, item, guard);
										  });
		assertThat(
				jdbc.queryForObject("SELECT status FROM queue_entry WHERE tenant_id = ? AND target_id = ? AND id = ?",
									String.class, tenantId, targetId, middle)).isEqualTo("EXPIRED");
		assertThatThrownBy(() -> coordinator.promoteNext(targetId)).isInstanceOf(IllegalStateException.class);
		transactions.executeWithoutResult(status ->
										  {
											  assertThat(coordinator.dispatchNext(targetId)).isTrue();
											  status.setRollbackOnly();
										  });
		assertThat(coordinator.dispatchNext(targetId)).isTrue();
		assertThat(redis.opsForZSet().range(keys.waiting(), 0, -1)).containsExactly(first.toString(), last.toString());
		assertThat(coordinator.promoteNext(targetId)).contains(first);
	}

	/**
	 * 오래된 항목·잘못된 순번·다른 테넌트의 만료가 outbox 없이 거부되는지 검증한다.
	 */
	@Test
	void expirationRejectsStaleEntriesWrongSequenceAndTenantWithoutOutbox()
	{
		UUID entry = coordinator.register(targetId, "visitor-a");
		coordinator.dispatchNext(targetId);
		for(QueueItem invalid : java.util.List.of(new QueueItem(entry.toString(), 2, EQueueStatus.WAITING),
												  new QueueItem(UUID.randomUUID().toString(), 1, EQueueStatus.WAITING)))
		{
			transactions.executeWithoutResult(status ->
											  {
												  var guard = state.lock(tenantId, targetId).orElseThrow();
												  assertThatThrownBy(
														  () -> state.expireWaiting(tenantId, targetId, invalid,
																					guard)).isInstanceOf(
																  org.springframework.dao.DataAccessException.class)
														  .hasRootCauseInstanceOf(IllegalStateException.class);
											  });
		}
		assertThatThrownBy(() -> transactions.executeWithoutResult(status ->
																   {
																	   var guard = state.lock(tenantId, targetId)
																			   .orElseThrow();
																	   var item = state.findLive(tenantId, targetId,
																								 "visitor-a",
																								 guard.epoch())
																			   .orElseThrow();
																	   state.expireWaiting(UUID.randomUUID().toString(),
																						   targetId, item, guard);
																   })).isInstanceOf(
				org.springframework.dao.DataAccessException.class).hasRootCauseInstanceOf(
				IllegalArgumentException.class);
		assertThat(
				jdbc.queryForObject("SELECT status FROM queue_entry WHERE tenant_id = ? AND target_id = ? AND id = ?",
									String.class, tenantId, targetId, entry)).isEqualTo("WAITING");
		assertThat(jdbc.queryForObject(
				"SELECT next_operation_sequence FROM target_guard WHERE tenant_id = ? AND target_id = ?", Long.class,
				tenantId, targetId)).isEqualTo(1L);
		assertThat(jdbc.queryForObject(
				"SELECT count(*) FROM queue_outbox WHERE tenant_id = ? AND target_id = ? AND operation = 'EXPIRE'",
				Integer.class, tenantId, targetId)).isZero();
	}

	/**
	 * 동시 만료 요청이 하나의 outbox 작업만 만드는지 검증한다.
	 *
	 * @throws Exception 테스트 준비 또는 실행에 실패했을 때
	 */
	@Test
	void concurrentExpirationCreatesOnlyOneOutboxOperation() throws Exception
	{
		UUID entry = coordinator.register(targetId, "visitor-a");
		coordinator.dispatchNext(targetId);
		CountDownLatch start = new CountDownLatch(1);
		var executor = Executors.newFixedThreadPool(2);
		try
		{
			java.util.concurrent.Callable<Boolean> attempt = () ->
			{
				start.await();
				TenantContext.set(tenantId);
				try
				{
					return transactions.execute(status ->
												{
													var guard = state.lock(tenantId, targetId).orElseThrow();
													var item = state.findLive(tenantId, targetId, "visitor-a",
																			  guard.epoch());
													if(item.isEmpty())
													{
														return false;
													}
													state.expireWaiting(tenantId, targetId, item.orElseThrow(), guard);
													return true;
												});
				}
				finally
				{
					TenantContext.clear();
				}
			};
			Future<Boolean> first = executor.submit(attempt);
			Future<Boolean> second = executor.submit(attempt);
			start.countDown();
			assertThat(java.util.List.of(first.get(10, TimeUnit.SECONDS),
										 second.get(10, TimeUnit.SECONDS))).containsExactlyInAnyOrder(true, false);
		}
		finally
		{
			executor.shutdownNow();
			executor.awaitTermination(5, TimeUnit.SECONDS);
		}
		assertThat(
				jdbc.queryForObject("SELECT status FROM queue_entry WHERE tenant_id = ? AND target_id = ? AND id = ?",
									String.class, tenantId, targetId, entry)).isEqualTo("EXPIRED");
		assertThat(jdbc.queryForObject(
				"SELECT count(*) FROM queue_outbox WHERE tenant_id = ? AND target_id = ? AND operation = 'EXPIRE'",
				Integer.class, tenantId, targetId)).isEqualTo(1);
		assertThat(coordinator.dispatchNext(targetId)).isTrue();
		assertThat(redis.opsForZSet().size(keys.waiting())).isZero();
	}

	/**
	 * 예약 항목과 동기화되지 않은 대상에 만료를 적용하지 않는지 검증한다.
	 */
	@Test
	void expirationDoesNotTouchReservedEntriesOrUnsynchronizedTargets()
	{
		UUID entry = coordinator.register(targetId, "visitor-a");
		transactions.executeWithoutResult(status ->
										  {
											  var guard = state.lock(tenantId, targetId).orElseThrow();
											  var item = state.findLive(tenantId, targetId, "visitor-a", guard.epoch())
													  .orElseThrow();
											  assertThatThrownBy(() -> state.expireWaiting(tenantId, targetId, item,
																						   guard)).isInstanceOf(
													  org.springframework.dao.DataAccessException.class);
										  });
		coordinator.dispatchNext(targetId);
		assertThat(coordinator.promoteNext(targetId)).contains(entry);
		coordinator.dispatchNext(targetId);
		transactions.executeWithoutResult(status ->
										  {
											  var guard = state.lock(tenantId, targetId).orElseThrow();
											  QueueItem forgedWaiting = new QueueItem(entry.toString(), 1,
																					  EQueueStatus.WAITING);
											  assertThatThrownBy(
													  () -> state.expireWaiting(tenantId, targetId, forgedWaiting,
																				guard)).isInstanceOf(
													  org.springframework.dao.DataAccessException.class);
										  });
		assertThat(
				jdbc.queryForObject("SELECT status FROM queue_entry WHERE tenant_id = ? AND target_id = ? AND id = ?",
									String.class, tenantId, targetId, entry)).isEqualTo("RESERVED");
		assertThat(jdbc.queryForObject(
				"SELECT count(*) FROM queue_outbox WHERE tenant_id = ? AND target_id = ? AND operation = 'EXPIRE'",
				Integer.class, tenantId, targetId)).isZero();
	}

	/**
	 * outbox 삽입에 실패하면 만료 변경이 롤백되는지 검증한다.
	 */
	@Test
	void expirationStatementRollsBackWhenOutboxInsertFails()
	{
		UUID entry = coordinator.register(targetId, "visitor-a");
		coordinator.dispatchNext(targetId);
		UUID conflictingOperation = UUID.randomUUID();
		jdbc.update(
				"INSERT INTO queue_outbox (id, tenant_id, target_id, epoch, operation_sequence, entry_id, operation, payload_digest) "
						+ "VALUES (?, ?, ?, 1, 2, ?, 'EXPIRE', 'conflicting-digest')", conflictingOperation, tenantId,
				targetId, entry);

		assertThatThrownBy(() -> transactions.executeWithoutResult(status ->
																   {
																	   var guard = state.lock(tenantId, targetId)
																			   .orElseThrow();
																	   var item = state.findLive(tenantId, targetId,
																								 "visitor-a",
																								 guard.epoch())
																			   .orElseThrow();
																	   state.expireWaiting(tenantId, targetId, item,
																						   guard);
																   })).isInstanceOf(
				org.springframework.dao.DataAccessException.class);
		assertThat(
				jdbc.queryForObject("SELECT status FROM queue_entry WHERE tenant_id = ? AND target_id = ? AND id = ?",
									String.class, tenantId, targetId, entry)).isEqualTo("WAITING");
		assertThat(jdbc.queryForObject(
				"SELECT next_operation_sequence FROM target_guard WHERE tenant_id = ? AND target_id = ?", Long.class,
				tenantId, targetId)).isEqualTo(1L);
		assertThat(redis.opsForZSet().range(keys.waiting(), 0, -1)).containsExactly(entry.toString());
	}

	/**
	 * Redis 항목이 없으면 만료 반영이 대기하고 승격이 차단되는지 검증한다.
	 */
	@Test
	void missingRedisEntryKeepsExpirationPendingAndBlocksPromotion()
	{
		UUID first = coordinator.register(targetId, "visitor-a");
		coordinator.dispatchNext(targetId);
		UUID missing = coordinator.register(targetId, "visitor-b");
		coordinator.dispatchNext(targetId);
		transactions.executeWithoutResult(status ->
										  {
											  var guard = state.lock(tenantId, targetId).orElseThrow();
											  var item = state.findLive(tenantId, targetId, "visitor-b", guard.epoch())
													  .orElseThrow();
											  state.expireWaiting(tenantId, targetId, item, guard);
										  });
		redis.opsForZSet().remove(keys.waiting(), missing.toString());

		assertThatThrownBy(() -> coordinator.dispatchNext(targetId)).isInstanceOf(IllegalStateException.class);
		assertThatThrownBy(() -> coordinator.promoteNext(targetId)).isInstanceOf(IllegalStateException.class);
		assertThat(jdbc.queryForObject(
				"SELECT state FROM queue_outbox WHERE tenant_id = ? AND target_id = ? AND operation = 'EXPIRE'",
				String.class, tenantId, targetId)).isEqualTo("PENDING");
		assertThat(
				jdbc.queryForObject("SELECT applied_sequence FROM target_guard WHERE tenant_id = ? AND target_id = ?",
									Long.class, tenantId, targetId)).isEqualTo(2L);
		assertThat(redis.opsForZSet().range(keys.waiting(), 0, -1)).containsExactly(first.toString());
	}

	/**
	 * 등록 순서와 입장 정원이 유지되는지 검증한다.
	 */
	@Test
	void registersInOrderAndRespectsCapacity()
	{
		UUID first = coordinator.register(targetId, "visitor-a");
		assertThatThrownBy(() -> coordinator.register(targetId, "visitor-b")).isInstanceOf(IllegalStateException.class);
		coordinator.dispatchNext(targetId);
		assertThat(coordinator.register(targetId, "visitor-a")).isEqualTo(first);
		UUID second = coordinator.register(targetId, "visitor-b");
		coordinator.dispatchNext(targetId);

		assertThat(coordinator.promoteNext(targetId)).contains(first);
		coordinator.dispatchNext(targetId);
		assertThat(coordinator.promoteNext(targetId)).isEmpty();
		assertThat(redis.opsForZSet().range(keys.waiting(), 0, -1)).containsExactly(second.toString());
	}

	/**
	 * Redis 선두 누락을 감지하고 다음 방문자를 예약하지 않는지 검증한다.
	 */
	@Test
	void detectsMissingRedisHeadAndDoesNotReserveTheNextVisitor()
	{
		UUID first = coordinator.register(targetId, "visitor-a");
		coordinator.dispatchNext(targetId);
		coordinator.register(targetId, "visitor-b");
		coordinator.dispatchNext(targetId);
		redis.opsForZSet().remove(keys.waiting(), first.toString());

		assertThatThrownBy(() -> coordinator.promoteNext(targetId)).isInstanceOf(IllegalStateException.class);
		assertThat(jdbc.queryForObject(
				"SELECT count(*) FROM queue_entry WHERE tenant_id = ? AND target_id = ? " + "AND status = 'RESERVED'",
				Integer.class, tenantId, targetId)).isZero();
	}

	/**
	 * DB 롤백 후 투영을 재시도해도 Redis 항목이 중복되지 않는지 검증한다.
	 */
	@Test
	void retriesProjectionAfterDatabaseRollbackWithoutDuplicatingTheRedisEntry()
	{
		UUID entry = coordinator.register(targetId, "visitor-a");
		transactions.executeWithoutResult(status ->
										  {
											  coordinator.dispatchNext(targetId);
											  status.setRollbackOnly();
										  });
		coordinator.dispatchNext(targetId);
		assertThat(redis.opsForZSet().range(keys.waiting(), 0, -1)).containsExactly(entry.toString());
		assertThat(
				jdbc.queryForObject("SELECT applied_sequence FROM target_guard WHERE tenant_id = ? AND target_id = ?",
									Long.class, tenantId, targetId)).isEqualTo(1L);
	}

	/**
	 * 대기 추가와 제거 작업의 이름 및 검증값이 재적용 시 호환되는지 검증한다.
	 *
	 * @throws Exception 테스트 준비 또는 실행에 실패했을 때
	 */
	@Test
	void operationNamesAndDigestsRemainCompatibleAcrossEnqueueAndDequeueReplay() throws Exception
	{
		UUID entry = coordinator.register(targetId, "visitor-a");
		assertStoredOperation(entry, 1, "ENQUEUE");
		coordinator.dispatchNext(targetId);

		assertThat(coordinator.promoteNext(targetId)).contains(entry);
		assertStoredOperation(entry, 2, "DEQUEUE");
		transactions.executeWithoutResult(status ->
										  {
											  coordinator.dispatchNext(targetId);
											  status.setRollbackOnly();
										  });
		assertThat(coordinator.dispatchNext(targetId)).isTrue();
		assertThat(redis.opsForZSet().size(keys.waiting())).isZero();
		assertThat(
				jdbc.queryForObject("SELECT applied_sequence FROM target_guard WHERE tenant_id = ? AND target_id = ?",
									Long.class, tenantId, targetId)).isEqualTo(2L);
	}

	/**
	 * 알 수 없는 outbox 작업이 Redis를 변경하거나 완료 처리되지 않는지 검증한다.
	 */
	@Test
	void unknownOutboxOperationDoesNotChangeRedisOrCompleteTheOperation()
	{
		coordinator.register(targetId, "visitor-a");
		jdbc.update("UPDATE queue_outbox SET operation = 'UNKNOWN' WHERE tenant_id = ? AND target_id = ?", tenantId,
					targetId);
		assertThatThrownBy(() -> coordinator.dispatchNext(targetId)).isInstanceOf(
				org.springframework.dao.DataAccessException.class).hasMessageContaining("outbox operation is invalid");
		assertThat(redis.opsForZSet().size(keys.waiting())).isZero();
		assertThat(
				jdbc.queryForObject("SELECT applied_sequence FROM target_guard WHERE tenant_id = ? AND target_id = ?",
									Long.class, tenantId, targetId)).isZero();
		assertThat(jdbc.queryForObject("SELECT state FROM queue_outbox WHERE tenant_id = ? AND target_id = ?",
									   String.class, tenantId, targetId)).isEqualTo("PENDING");
	}

	/**
	 * Redis 반영 후 DB 롤백된 등록 작업을 다시 반영하는지 검증한다.
	 */
	@Test
	void registrationRetriesACommittedOperationAfterRedisSuccessAndDatabaseRollback()
	{
		UUID first = coordinator.register(targetId, "visitor-a");
		transactions.executeWithoutResult(status ->
										  {
											  coordinator.dispatchNext(targetId);
											  status.setRollbackOnly();
										  });
		UUID second = registrations.register(targetId, "visitor-b");
		coordinator.dispatchNext(targetId);
		assertThat(redis.opsForZSet().range(keys.waiting(), 0, -1)).containsExactly(first.toString(),
																					second.toString());
		assertThat(jdbc.queryForObject(
				"SELECT count(*) FROM queue_entry WHERE tenant_id = ? AND target_id = ? AND status = 'WAITING'",
				Integer.class, tenantId, targetId)).isEqualTo(2);
	}

	/**
	 * 등록 조정이 이미 존재하는 트랜잭션에 참여하지 않는지 검증한다.
	 */
	@Test
	void registrationOrchestrationCannotJoinAnExistingTransaction()
	{
		assertThatThrownBy(() -> transactions.executeWithoutResult(
				status -> registrations.register(targetId, "visitor-a"))).isInstanceOf(
				org.springframework.transaction.IllegalTransactionStateException.class);
	}

	/**
	 * Redis 메타데이터 유실 시 등록 조정이 안전하게 거부되는지 검증한다.
	 */
	@Test
	void registrationReconciliationFailsClosedWhenRedisMetadataIsLost()
	{
		coordinator.register(targetId, "visitor-a");
		redis.delete(keys.metadata());
		assertThatThrownBy(() -> registrations.register(targetId, "visitor-b")).isInstanceOf(
				IllegalStateException.class);
		assertThat(jdbc.queryForObject("SELECT count(*) FROM queue_entry WHERE tenant_id = ? AND target_id = ?",
									   Integer.class, tenantId, targetId)).isEqualTo(1);
		assertThat(jdbc.queryForObject(
				"SELECT count(*) FROM queue_outbox WHERE tenant_id = ? AND target_id = ? AND state = 'PENDING'",
				Integer.class, tenantId, targetId)).isEqualTo(1);
	}

	/**
	 * 대기 상태 조회가 커밋된 작업만 조정하고 롤백 후 재시도하는지 검증한다.
	 */
	@Test
	void waitingStatusesReconcileOnlyCommittedWorkAndRetryAfterRollback()
	{
		UUID first = coordinator.register(targetId, "visitor-a");
		transactions.executeWithoutResult(status ->
										  {
											  coordinator.dispatchNext(targetId);
											  status.setRollbackOnly();
										  });
		var result = waitingStatuses.statuses(targetId, java.util.List.of("visitor-a"));
		assertThat(result.get("visitor-a").entryId()).isEqualTo(first);
		assertThat(result.get("visitor-a").position()).isEqualTo(1);
		assertThat(redis.opsForZSet().range(keys.waiting(), 0, -1)).containsExactly(first.toString());
		assertThat(jdbc.queryForObject(
				"SELECT count(*) FROM queue_outbox WHERE tenant_id = ? AND target_id = ? AND state = 'PENDING'",
				Integer.class, tenantId, targetId)).isZero();
	}

	/**
	 * ETA 스냅샷이 한 번의 테넌트 범위 조회로 대상 정원과 ACTIVE 절대 기한을 반환하는지 검증한다.
	 */
	@Test
	void etaSnapshotTracksCapacityAndActiveDeadlineDistributionWithoutCrossTenantRows()
	{
		var now = java.time.Instant.now();
		jdbc.update(
				"INSERT INTO queue_entry (id, tenant_id, target_id, visitor_id, status, queue_sequence, epoch, active_until) "
						+ "VALUES (?, ?, ?, ?, 'ACTIVE', ?, 1, clock_timestamp() + interval '90 seconds'), "
						+ "(?, ?, ?, ?, 'ACTIVE', ?, 1, clock_timestamp() + interval '180 seconds')", UUID.randomUUID(),
				tenantId, targetId, "eta-a", 1L, UUID.randomUUID(), tenantId, targetId, "eta-b", 2L);
		var snapshot = readEta(tenantId, targetId, 1);
		assertThat(snapshot.capacity()).isEqualTo(1);
		assertThat(snapshot.activeCount()).isEqualTo(2);
		assertThat(snapshot.activeUntil()).hasSize(2).isSorted();
		assertThat(snapshot.activeUntil().get(0)).isAfter(now.plusSeconds(60)).isBefore(now.plusSeconds(120));
		assertThat(snapshot.reservedCount()).isZero();
		jdbc.update("INSERT INTO target_guard (tenant_id, target_id, capacity) VALUES (?, ?, 5)", "other-tenant",
					targetId);
		var otherTenant = readEta("other-tenant", targetId, 1);
		assertThat(otherTenant.capacity()).isEqualTo(5);
		assertThat(otherTenant.activeCount()).isZero();
		jdbc.update("UPDATE target_guard SET capacity = 3 WHERE tenant_id = ? AND target_id = ?", tenantId, targetId);
		assertThat(readEta(tenantId, targetId, 1).capacity()).isEqualTo(3);
	}

	/**
	 * 저장소 계약에서 요구하는 트랜잭션 경계 안에서 스냅샷을 조회한다.
	 *
	 * @param tenant   조회할 테넌트
	 * @param target   조회할 대상
	 * @param capacity 저장소 계약에 전달할 정원
	 * @return 대상 ETA 스냅샷
	 */
	private per.surisuri.trafficgate.domain.queue.QueueEtaSnapshot readEta(String tenant, String target, int capacity)
	{
		var previous = TenantContext.currentTenantId();
		TenantContext.set(tenant);
		try
		{
			return transactions.execute(status -> state.etaSnapshot(tenant, target, 1, capacity));
		}
		finally
		{
			TenantContext.clear();
			previous.ifPresent(TenantContext::set);
		}
	}

	/**
	 * Redis 유실 또는 외부 트랜잭션이 있으면 대기 상태 조회를 거부하는지 검증한다.
	 */
	@Test
	void waitingStatusesNeverReturnWhenRedisIsLostOrAnOuterTransactionIsPresent()
	{
		coordinator.register(targetId, "visitor-a");
		assertThatThrownBy(() -> transactions.executeWithoutResult(
				status -> waitingStatuses.statuses(targetId, java.util.List.of("visitor-a")))).isInstanceOf(
				org.springframework.transaction.IllegalTransactionStateException.class);
		redis.delete(keys.metadata());
		assertThatThrownBy(() -> waitingStatuses.statuses(targetId, java.util.List.of("visitor-a"))).isInstanceOf(
				IllegalStateException.class);
	}

	/**
	 * 건강 기한이 만료됐거나 다른 테넌트의 대상에는 등록할 수 없는지 검증한다.
	 */
	@Test
	void expiredHealthOrOtherTenantCannotRegister()
	{
		jdbc.update("UPDATE target_guard SET health_valid_until = clock_timestamp() - interval '1 second' "
							+ "WHERE tenant_id = ? AND target_id = ?", tenantId, targetId);
		assertThatThrownBy(() -> coordinator.register(targetId, "visitor-a")).isInstanceOf(IllegalStateException.class);
		TenantContext.set(UUID.randomUUID().toString());
		assertThatThrownBy(() -> coordinator.register(targetId, "visitor-a")).isInstanceOf(IllegalStateException.class);
	}

	/**
	 * Redis 메타데이터가 없으면 대기 등록을 거부하는지 검증한다.
	 */
	@Test
	void missingRedisMetadataRejectsRegistration()
	{
		redis.delete(keys.metadata());
		assertThatThrownBy(() -> coordinator.register(targetId, "visitor-a")).isInstanceOf(IllegalStateException.class);
		assertThat(jdbc.queryForObject("SELECT count(*) FROM queue_entry WHERE tenant_id = ? AND target_id = ?",
									   Integer.class, tenantId, targetId)).isZero();
	}

	/**
	 * 기본 설정에서 100명을 초과해도 FIFO 순서로 대기할 수 있는지 검증한다.
	 */
	@Test
	void byDefaultMoreThanOneHundredVisitorsCanJoinInFifoOrder()
	{
		var visitors = new java.util.ArrayList<UUID>();
		for(int index = 0; index < 105; index++)
		{
			visitors.add(coordinator.register(targetId, "visitor-" + index));
			coordinator.dispatchNext(targetId);
		}
		assertThat(coordinator.status(targetId, "visitor-104").orElseThrow().position()).isEqualTo(105);
		assertThat(redis.opsForZSet().size(keys.waiting())).isEqualTo(105);
		assertThat(coordinator.promoteNext(targetId)).contains(visitors.get(0));
	}

	/**
	 * 대기 한도를 켜거나 꺼도 기존 대기 항목이 유지되는지 검증한다.
	 */
	@Test
	void enablingAndDisablingWaitingLimitPreservesExistingEntries()
	{
		jdbc.update("UPDATE target_guard SET max_waiting = 1 WHERE tenant_id = ? AND target_id = ?", tenantId,
					targetId);
		UUID first = coordinator.register(targetId, "visitor-a");
		coordinator.dispatchNext(targetId);
		UUID second = coordinator.register(targetId, "visitor-b");
		coordinator.dispatchNext(targetId);
		jdbc.update("UPDATE target_guard SET waiting_limit_enabled = true WHERE tenant_id = ? AND target_id = ?",
					tenantId, targetId);
		assertThat(coordinator.register(targetId, "visitor-a")).isEqualTo(first);
		assertThat(coordinator.register(targetId, "visitor-b")).isEqualTo(second);
		assertThatThrownBy(() -> coordinator.register(targetId, "visitor-c")).isInstanceOf(QueueFullException.class);
		jdbc.update("UPDATE target_guard SET waiting_limit_enabled = false WHERE tenant_id = ? AND target_id = ?",
					tenantId, targetId);
		assertThat(coordinator.register(targetId, "visitor-c")).isNotNull();
		coordinator.dispatchNext(targetId);
		assertThat(redis.opsForZSet().size(keys.waiting())).isEqualTo(3);
	}

	/**
	 * 정원 10명에서 방문자 100명의 FIFO 순서가 유지되는지 검증한다.
	 */
	@Test
	void oneHundredRegisteredVisitorsPreserveFifoWithCapacityTen()
	{
		jdbc.update(
				"UPDATE target_guard SET capacity = 10, waiting_limit_enabled = true WHERE tenant_id = ? AND target_id = ?",
				tenantId, targetId);
		var visitors = new java.util.ArrayList<UUID>();
		for(int index = 0; index < 100; index++)
		{
			visitors.add(coordinator.register(targetId, "visitor-" + index));
			coordinator.dispatchNext(targetId);
		}
		assertThatThrownBy(() -> coordinator.register(targetId, "overflow")).isInstanceOf(QueueFullException.class);
		assertThat(coordinator.register(targetId, "visitor-0")).isEqualTo(visitors.get(0));
		for(int index = 0; index < 10; index++)
		{
			assertThat(coordinator.promoteNext(targetId)).contains(visitors.get(index));
			coordinator.dispatchNext(targetId);
		}
		assertThat(coordinator.promoteNext(targetId)).isEmpty();
		assertThat(jdbc.queryForObject(
				"SELECT count(*) FROM queue_entry WHERE tenant_id = ? AND target_id = ? " + "AND status = 'RESERVED'",
				Integer.class, tenantId, targetId)).isEqualTo(10);
		assertThat(redis.opsForZSet().size(keys.waiting())).isEqualTo(90);
		coordinator.register(targetId, "overflow");
		coordinator.dispatchNext(targetId);
	}

	/**
	 * 두 Gate가 동시에 등록해도 대기 한도를 초과하지 않는지 검증한다.
	 *
	 * @throws Exception 테스트 준비 또는 실행에 실패했을 때
	 */
	@Test
	void twoGateInstancesCannotExceedTheWaitingLimit() throws Exception
	{
		jdbc.update(
				"UPDATE target_guard SET max_waiting = 1, waiting_limit_enabled = true WHERE tenant_id = ? AND target_id = ?",
				tenantId, targetId);
		try(ConfigurableApplicationContext secondContext = new SpringApplicationBuilder(
				TrafficGateApplication.class).web(WebApplicationType.NONE).run())
		{
			QueueCoordinator second = secondContext.getBean(QueueCoordinator.class);
			CountDownLatch start = new CountDownLatch(1);
			var executor = Executors.newFixedThreadPool(2);
			try
			{
				Future<UUID> first = executor.submit(() -> registerDistinctAfter(start, coordinator, "visitor-a"));
				Future<UUID> other = executor.submit(() -> registerDistinctAfter(start, second, "visitor-b"));
				start.countDown();
				int successes = 0;
				for(Future<UUID> result : java.util.List.of(first, other))
				{
					try
					{
						result.get(10, TimeUnit.SECONDS);
						successes++;
					}
					catch(ExecutionException exception)
					{
						assertThat(exception.getCause()).isInstanceOf(IllegalStateException.class);
					}
				}
				assertThat(successes).isEqualTo(1);
				coordinator.dispatchNext(targetId);
				assertThatThrownBy(() -> coordinator.register(targetId, "visitor-c")).isInstanceOf(
						QueueFullException.class);
				assertThat(jdbc.queryForObject(
						"SELECT count(*) FROM queue_entry WHERE tenant_id = ? AND target_id = ? AND status = 'WAITING'",
						Integer.class, tenantId, targetId)).isEqualTo(1);
			}
			finally
			{
				executor.shutdownNow();
				executor.awaitTermination(5, TimeUnit.SECONDS);
			}
		}
	}

	/**
	 * 대기 한도를 낮춰도 기존 방문자를 내보내지 않는지 검증한다.
	 */
	@Test
	void loweringWaitingLimitDoesNotEvictExistingVisitors()
	{
		jdbc.update(
				"UPDATE target_guard SET max_waiting = 2, waiting_limit_enabled = true WHERE tenant_id = ? AND target_id = ?",
				tenantId, targetId);
		UUID first = coordinator.register(targetId, "visitor-a");
		coordinator.dispatchNext(targetId);
		UUID second = coordinator.register(targetId, "visitor-b");
		coordinator.dispatchNext(targetId);
		jdbc.update(
				"UPDATE target_guard SET max_waiting = 1, waiting_limit_enabled = true WHERE tenant_id = ? AND target_id = ?",
				tenantId, targetId);
		assertThat(coordinator.register(targetId, "visitor-a")).isEqualTo(first);
		assertThat(coordinator.register(targetId, "visitor-b")).isEqualTo(second);
		assertThatThrownBy(() -> coordinator.register(targetId, "visitor-c")).isInstanceOf(QueueFullException.class);
		assertThat(coordinator.promoteNext(targetId)).contains(first);
		coordinator.dispatchNext(targetId);
		assertThatThrownBy(() -> coordinator.register(targetId, "visitor-c")).isInstanceOf(QueueFullException.class);
		jdbc.update("UPDATE target_guard SET max_waiting = 2 WHERE tenant_id = ? AND target_id = ?", tenantId,
					targetId);
		assertThat(coordinator.register(targetId, "visitor-c")).isNotNull();
		coordinator.dispatchNext(targetId);
	}

	/**
	 * 대기 한도가 테넌트·대상·세대별로 격리되는지 검증한다.
	 */
	@Test
	void waitingLimitsAreIsolatedByTenantTargetAndEpoch()
	{
		String otherTenant = UUID.randomUUID().toString();
		String otherTarget = UUID.randomUUID().toString();
		jdbc.update(
				"UPDATE target_guard SET max_waiting = 1, waiting_limit_enabled = true WHERE tenant_id = ? AND target_id = ?",
				tenantId, targetId);
		jdbc.update("INSERT INTO target_guard (tenant_id, target_id, capacity) VALUES (?, ?, 1), (?, ?, 1)", tenantId,
					otherTarget, otherTenant, targetId);
		try
		{
			jdbc.update(
					"INSERT INTO queue_entry (id, tenant_id, target_id, visitor_id, status, queue_sequence, epoch) VALUES "
							+ "(?, ?, ?, 'other-target', 'WAITING', 1, 1), (?, ?, ?, 'other-tenant', 'WAITING', 1, 1), "
							+ "(?, ?, ?, 'other-epoch', 'WAITING', 1, 2)", UUID.randomUUID(), tenantId, otherTarget,
					UUID.randomUUID(), otherTenant, targetId, UUID.randomUUID(), tenantId, targetId);
			assertThat(coordinator.register(targetId, "current-visitor")).isNotNull();
			coordinator.dispatchNext(targetId);
			assertThatThrownBy(() -> coordinator.register(targetId, "overflow")).isInstanceOf(QueueFullException.class);
		}
		finally
		{
			jdbc.update("DELETE FROM queue_entry WHERE tenant_id = ? AND target_id = ?", tenantId, otherTarget);
			jdbc.update("DELETE FROM queue_entry WHERE tenant_id = ? AND target_id = ?", otherTenant, targetId);
			jdbc.update("DELETE FROM target_guard WHERE tenant_id = ? AND target_id = ?", tenantId, otherTarget);
			jdbc.update("DELETE FROM target_guard WHERE tenant_id = ? AND target_id = ?", otherTenant, targetId);
		}
	}

	/**
	 * 두 애플리케이션 인스턴스가 동시에 예약해도 정원을 초과하지 않는지 검증한다.
	 *
	 * @throws Exception 테스트 준비 또는 실행에 실패했을 때
	 */
	@Test
	void twoApplicationInstancesCannotReserveBeyondCapacity() throws Exception
	{
		UUID first = coordinator.register(targetId, "visitor-a");
		coordinator.dispatchNext(targetId);
		coordinator.register(targetId, "visitor-b");
		coordinator.dispatchNext(targetId);

		try(ConfigurableApplicationContext secondContext = new SpringApplicationBuilder(
				TrafficGateApplication.class).web(WebApplicationType.NONE).run())
		{
			QueueCoordinator second = secondContext.getBean(QueueCoordinator.class);
			CountDownLatch start = new CountDownLatch(1);
			var executor = Executors.newFixedThreadPool(2);
			try
			{
				Future<Optional<UUID>> firstResult = executor.submit(() -> promoteAfter(start, coordinator));
				Future<Optional<UUID>> secondResult = executor.submit(() -> promoteAfter(start, second));
				start.countDown();
				Optional<UUID> firstValue = resultOrPending(firstResult);
				Optional<UUID> secondValue = resultOrPending(secondResult);
				assertThat(java.util.stream.Stream.of(firstValue, secondValue).flatMap(Optional::stream)
								   .toList()).containsExactly(first);
				assertThat(jdbc.queryForObject("SELECT count(*) FROM queue_entry WHERE tenant_id = ? AND target_id = ? "
													   + "AND status = 'RESERVED'", Integer.class, tenantId,
											   targetId)).isEqualTo(1);
				coordinator.dispatchNext(targetId);
				assertThat(coordinator.promoteNext(targetId)).isEmpty();
			}
			finally
			{
				executor.shutdownNow();
				executor.awaitTermination(5, TimeUnit.SECONDS);
			}
		}
	}

	/**
	 * 같은 방문자의 동시 등록이 대기 항목 하나만 생성하는지 검증한다.
	 *
	 * @throws Exception 테스트 준비 또는 실행에 실패했을 때
	 */
	@Test
	void concurrentRegistrationOfSameVisitorCreatesOnlyOneEntry() throws Exception
	{
		CountDownLatch start = new CountDownLatch(1);
		var executor = Executors.newFixedThreadPool(2);
		try
		{
			Future<UUID> first = executor.submit(() -> registerAfter(start));
			Future<UUID> second = executor.submit(() -> registerAfter(start));
			start.countDown();
			java.util.List<UUID> successful = new java.util.ArrayList<>();
			for(Future<UUID> result : java.util.List.of(first, second))
			{
				try
				{
					successful.add(result.get(10, TimeUnit.SECONDS));
				}
				catch(ExecutionException exception)
				{
					assertThat(exception.getCause()).isInstanceOf(IllegalStateException.class).hasMessage(
							"queue synchronization is pending");
				}
			}
			assertThat(successful).hasSize(1);
			coordinator.dispatchNext(targetId);
			assertThat(coordinator.register(targetId, "same-visitor")).isEqualTo(successful.get(0));
			assertThat(jdbc.queryForObject("SELECT count(*) FROM queue_entry WHERE tenant_id = ? AND target_id = ? "
												   + "AND visitor_id = 'same-visitor' AND status = 'WAITING'",
										   Integer.class, tenantId, targetId)).isEqualTo(1);
		}
		finally
		{
			executor.shutdownNow();
			executor.awaitTermination(5, TimeUnit.SECONDS);
		}
	}

	/**
	 * 저장된 outbox 작업 유형과 payload 검증값을 확인한다.
	 *
	 * @param entry             대기 항목 식별자
	 * @param operationSequence outbox 작업 순번
	 * @param type              예상 작업 유형
	 * @throws Exception 조회 또는 검증값 계산에 실패했을 때
	 */
	private void assertStoredOperation(UUID entry, long operationSequence, String type) throws Exception
	{
		var row = jdbc.queryForMap("SELECT id::text AS id, operation, payload_digest FROM queue_outbox "
										   + "WHERE tenant_id = ? AND target_id = ? AND operation_sequence = ?",
								   tenantId, targetId, operationSequence);
		assertThat(row.get("operation")).isEqualTo(type);
		String payload = row.get("id") + ":" + entry + ":1:" + operationSequence + ":1:" + type;
		String expected = HexFormat.of().formatHex(
				MessageDigest.getInstance("SHA-256").digest(payload.getBytes(StandardCharsets.UTF_8)));
		assertThat(row.get("payload_digest")).isEqualTo(expected);
	}

	/**
	 * 시작 신호 후 같은 방문자를 등록한다.
	 *
	 * @param start 동시 실행 시작 신호
	 * @return 등록된 대기 항목 식별자
	 * @throws InterruptedException 신호를 기다리다 중단됐을 때
	 */
	private UUID registerAfter(CountDownLatch start) throws InterruptedException
	{
		try
		{
			TenantContext.set(tenantId);
			if(!start.await(5, TimeUnit.SECONDS))
			{
				throw new IllegalStateException("test start timed out");
			}
			return coordinator.register(targetId, "same-visitor");
		}
		finally
		{
			TenantContext.clear();
		}
	}

	/**
	 * 시작 신호 후 지정한 방문자를 등록한다.
	 *
	 * @param start    동시 실행 시작 신호
	 * @param instance 등록을 수행할 조정자
	 * @param visitor  방문자 식별자
	 * @return 등록된 대기 항목 식별자
	 * @throws InterruptedException 신호를 기다리다 중단됐을 때
	 */
	private UUID registerDistinctAfter(CountDownLatch start, QueueCoordinator instance, String visitor)
			throws InterruptedException
	{
		try
		{
			TenantContext.set(tenantId);
			if(!start.await(5, TimeUnit.SECONDS))
			{
				throw new IllegalStateException("test start timed out");
			}
			return instance.register(targetId, visitor);
		}
		finally
		{
			TenantContext.clear();
		}
	}

	/**
	 * 시작 신호 후 방문자 승격을 시도한다.
	 *
	 * @param start    동시 실행 시작 신호
	 * @param instance 승격을 수행할 조정자
	 * @return 승격된 항목 식별자 또는 빈 결과
	 * @throws InterruptedException 신호를 기다리다 중단됐을 때
	 */
	private Optional<UUID> promoteAfter(CountDownLatch start, QueueCoordinator instance) throws InterruptedException
	{
		try
		{
			TenantContext.set(tenantId);
			if(!start.await(5, TimeUnit.SECONDS))
			{
				throw new IllegalStateException("test start timed out");
			}
			return instance.promoteNext(targetId);
		}
		finally
		{
			TenantContext.clear();
		}
	}

	/**
	 * 동시 승격 결과를 얻거나 동기화 대기를 확인한다.
	 *
	 * @param result 승격 작업의 결과
	 * @return 승격된 항목 식별자 또는 빈 결과
	 * @throws Exception 결과 대기 또는 검증에 실패했을 때
	 */
	private static Optional<UUID> resultOrPending(Future<Optional<UUID>> result) throws Exception
	{
		try
		{
			return result.get(10, TimeUnit.SECONDS);
		}
		catch(ExecutionException exception)
		{
			assertThat(exception.getCause()).isInstanceOf(IllegalStateException.class).hasMessage(
					"queue synchronization is pending");
			return Optional.empty();
		}
	}
}
