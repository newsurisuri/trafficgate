/*
 * @(#)TenantRecoveryBarrierIntegrationTest.java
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
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.support.TransactionTemplate;

import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * 실제 DB 트랜잭션으로 활성화와 이전 Gate의 직접 복구 경합을 검증한다.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-08
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.NONE)
@EnabledIfEnvironmentVariable(named = "TRAFFICGATE_INTEGRATION_TESTS", matches = "true")
class TenantRecoveryBarrierIntegrationTest
{
	/**
	 * 시험에 사용할 DB 조회·수정 템플릿.
	 */
	@Autowired
	JdbcTemplate jdbc;
	/**
	 * 시험의 DB 트랜잭션 실행기.
	 */
	@Autowired
	TransactionTemplate transactions;
	/**
	 * 시험 대상이 속한 테넌트 식별자.
	 */
	String tenant;
	/**
	 * 시험 대상 식별자.
	 */
	String target;

	/**
	 * 테넌트 보호 시험 자료를 준비한다.
	 */
	@BeforeEach
	void setup()
	{
		tenant = UUID.randomUUID().toString();
		target = UUID.randomUUID().toString();
		jdbc.update("INSERT INTO target_guard (tenant_id,target_id,capacity) VALUES (?,?,1)", tenant, target);
	}

	/**
	 * 시험용 정책과 대상 자료를 정리한다.
	 */
	@AfterEach
	void cleanup()
	{
		jdbc.update("DELETE FROM tenant_recovery_policy_audit WHERE tenant_id=?", tenant);
		jdbc.update("DELETE FROM tenant_recovery_policy WHERE tenant_id=?", tenant);
		jdbc.update("DELETE FROM target_guard WHERE tenant_id=?", tenant);
	}

	/**
	 * 시험 테넌트의 복구 보호 정책 활성화를 요청한다.
	 *
	 * @return DB 활성화 결과
	 */
	private String activate()
	{
		return jdbc.queryForObject("SELECT activate_tenant_recovery_policy(?, CAST(? AS uuid))", String.class, tenant,
								   UUID.randomUUID().toString());
	}

	/**
	 * 구버전 작업자의 직접 복구 전환을 시도한다.
	 */
	private void legacyReset()
	{
		jdbc.update("UPDATE target_guard SET state='RECOVERING',epoch=epoch+1 WHERE tenant_id=? AND target_id=?",
					tenant, target);
	}

	/**
	 * 개별 보호 표시가 없는 대상과 향후 대상을 보호하고 감사 이벤트를 멱등하게 한 번 기록하는지 검증한다.
	 */
	@Test
	void protectsUnarmedAndFutureTargetsAndRecordsOneIdempotentAuditEvent()
	{
		assertThat(activate()).isEqualTo("ACTIVATED");
		assertThat(activate()).isEqualTo("ALREADY_ACTIVE");
		assertThat(jdbc.queryForObject(
				"SELECT count(*) FROM tenant_recovery_policy_audit WHERE tenant_id=? AND actor='LOCAL_ADMIN'",
				Integer.class, tenant)).isEqualTo(1);
		assertThatThrownBy(this::legacyReset).isInstanceOf(DataIntegrityViolationException.class);
		String later = UUID.randomUUID().toString();
		jdbc.update("INSERT INTO target_guard (tenant_id,target_id,capacity) VALUES (?,?,1)", tenant, later);
		try
		{
			assertThatThrownBy(
					() -> jdbc.update("UPDATE target_guard SET state='RECOVERING' WHERE tenant_id=? AND target_id=?",
									  tenant, later)).isInstanceOf(DataIntegrityViolationException.class);
		}
		finally
		{
			jdbc.update("DELETE FROM target_guard WHERE tenant_id=? AND target_id=?", tenant, later);
		}
	}

	/**
	 * 이미 진행 중인 복구가 정책 활성화를 막는지 검증한다.
	 */
	@Test
	void alreadyRunningRecoveryPreventsActivation()
	{
		legacyReset();
		assertThat(activate()).isEqualTo("RECOVERY_IN_PROGRESS");
		assertThat(jdbc.queryForObject("SELECT count(*) FROM tenant_recovery_policy_audit WHERE tenant_id=?",
									   Integer.class, tenant)).isZero();
	}

	/**
	 * 시각 차단 중인 복구가 정책 활성화를 막는지 검증한다.
	 */
	@Test
	void clockBlockedRecoveryPreventsActivation()
	{
		jdbc.update(
				"UPDATE target_guard SET state='TIME_BLOCKED', clock_previous_state='RECOVERING', clock_blocked_at=clock_timestamp(), clock_incident_id=? WHERE tenant_id=? AND target_id=?",
				UUID.randomUUID(), tenant, target);
		assertThat(activate()).isEqualTo("RECOVERY_IN_PROGRESS");
	}

	/**
	 * 더 강한 격리 수준에서 오래된 스냅샷을 신뢰하지 않고 안전하게 거부하는지 검증한다.
	 */
	@Test
	void strongerIsolationFailsClosedInsteadOfTrustingAStaleSnapshot()
	{
		assertThatThrownBy(() -> transactions.execute(status ->
													  {
														  jdbc.execute(
																  "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ");
														  return activate();
													  })).isInstanceOf(DataIntegrityViolationException.class);
		assertThatThrownBy(() -> transactions.execute(status ->
													  {
														  jdbc.execute(
																  "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ");
														  legacyReset();
														  return null;
													  })).isInstanceOf(DataIntegrityViolationException.class);
	}

	/**
	 * 정책과 감사 기록이 함께 롤백되는지 검증한다.
	 */
	@Test
	void policyAndAuditRollBackTogether()
	{
		transactions.executeWithoutResult(status ->
										  {
											  assertThat(activate()).isEqualTo("ACTIVATED");
											  status.setRollbackOnly();
										  });
		assertThat(jdbc.queryForObject("SELECT count(*) FROM tenant_recovery_policy WHERE tenant_id=?", Integer.class,
									   tenant)).isZero();
		assertThat(jdbc.queryForObject("SELECT count(*) FROM tenant_recovery_policy_audit WHERE tenant_id=?",
									   Integer.class, tenant)).isZero();
		legacyReset();
	}

	/**
	 * 활성 보호 정책에서 확인된 차단 상태의 복구를 허용하는지 검증한다.
	 */
	@Test
	void activatedBarrierAllowsAConfirmedBlockedStateRecovery()
	{
		assertThat(activate()).isEqualTo("ACTIVATED");
		jdbc.update("UPDATE target_guard SET state='REDIS_BLOCKED' WHERE tenant_id=? AND target_id=?", tenant, target);
		assertThat(jdbc.update("UPDATE target_guard SET state='RECOVERING' WHERE tenant_id=? AND target_id=?", tenant,
							   target)).isEqualTo(1);
	}

	/**
	 * 정책 활성화와 구버전 초기화가 경합할 때 교착 없이 활성화가 우선하는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void activationWinsAgainstConcurrentLegacyResetWithoutDeadlock() throws Exception
	{
		var active = new CountDownLatch(1);
		var commit = new CountDownLatch(1);
		var executor = Executors.newFixedThreadPool(2);
		try
		{
			var activation = executor.submit(() -> transactions.execute(status ->
																		{
																			String result = activate();
																			active.countDown();
																			try
																			{
																				if(!commit.await(5, TimeUnit.SECONDS))
																				{
																					throw new IllegalStateException(
																							"timed out");
																				}
																			}
																			catch(InterruptedException e)
																			{
																				Thread.currentThread().interrupt();
																				throw new IllegalStateException(e);
																			}
																			return result;
																		}));
			assertThat(active.await(5, TimeUnit.SECONDS)).isTrue();
			var reset = executor.submit(() ->
										{
											legacyReset();
											return true;
										});
			assertThatThrownBy(() -> reset.get(200, TimeUnit.MILLISECONDS)).isInstanceOf(TimeoutException.class);
			commit.countDown();
			assertThat(activation.get(5, TimeUnit.SECONDS)).isEqualTo("ACTIVATED");
			assertThatThrownBy(() -> reset.get(5, TimeUnit.SECONDS)).hasCauseInstanceOf(
					DataIntegrityViolationException.class);
			assertThat(
					jdbc.queryForObject("SELECT epoch FROM target_guard WHERE tenant_id=? AND target_id=?", Long.class,
										tenant, target)).isEqualTo(1L);
		}
		finally
		{
			commit.countDown();
			executor.shutdownNow();
		}
	}

	/**
	 * 정책 활성화가 앞선 구버전 트랜잭션을 기다리고 해당 복구를 감지하는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void activationWaitsForEarlierLegacyTransactionAndDetectsItsRecovery() throws Exception
	{
		var changed = new CountDownLatch(1);
		var commit = new CountDownLatch(1);
		var executor = Executors.newFixedThreadPool(2);
		try
		{
			var reset = executor.submit(() -> transactions.execute(status ->
																   {
																	   legacyReset();
																	   changed.countDown();
																	   try
																	   {
																		   if(!commit.await(5, TimeUnit.SECONDS))
																		   {
																			   throw new IllegalStateException(
																					   "timed out");
																		   }
																	   }
																	   catch(InterruptedException e)
																	   {
																		   Thread.currentThread().interrupt();
																		   throw new IllegalStateException(e);
																	   }
																	   return true;
																   }));
			assertThat(changed.await(5, TimeUnit.SECONDS)).isTrue();
			var activation = executor.submit(this::activate);
			assertThatThrownBy(() -> activation.get(200, TimeUnit.MILLISECONDS)).isInstanceOf(TimeoutException.class);
			commit.countDown();
			assertThat(reset.get(5, TimeUnit.SECONDS)).isTrue();
			assertThat(activation.get(5, TimeUnit.SECONDS)).isEqualTo("RECOVERY_IN_PROGRESS");
		}
		finally
		{
			commit.countDown();
			executor.shutdownNow();
		}
	}

	/**
	 * 정책 활성화가 이미 확인된 복구 트랜잭션을 기다리는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void activationWaitsForConfirmedRecoveryInProgress() throws Exception
	{
		jdbc.update("UPDATE target_guard SET state='REDIS_BLOCKED' WHERE tenant_id=? AND target_id=?", tenant, target);
		var changed = new CountDownLatch(1);
		var commit = new CountDownLatch(1);
		var executor = Executors.newFixedThreadPool(2);
		try
		{
			var recovery = executor.submit(() -> transactions.execute(status ->
																	  {
																		  jdbc.update(
																				  "UPDATE target_guard SET state='RECOVERING' WHERE tenant_id=? AND target_id=?",
																				  tenant, target);
																		  changed.countDown();
																		  try
																		  {
																			  if(!commit.await(5, TimeUnit.SECONDS))
																			  {
																				  throw new IllegalStateException(
																						  "timed out");
																			  }
																		  }
																		  catch(InterruptedException e)
																		  {
																			  Thread.currentThread().interrupt();
																			  throw new IllegalStateException(e);
																		  }
																		  return true;
																	  }));
			assertThat(changed.await(5, TimeUnit.SECONDS)).isTrue();
			var activation = executor.submit(this::activate);
			assertThatThrownBy(() -> activation.get(200, TimeUnit.MILLISECONDS)).isInstanceOf(TimeoutException.class);
			commit.countDown();
			assertThat(recovery.get(5, TimeUnit.SECONDS)).isTrue();
			assertThat(activation.get(5, TimeUnit.SECONDS)).isEqualTo("RECOVERY_IN_PROGRESS");
		}
		finally
		{
			commit.countDown();
			executor.shutdownNow();
		}
	}
}
