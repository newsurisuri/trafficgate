/*
 * @(#)QueueWorkerSnapshotRaceIntegrationTest.java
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

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.jdbc.core.JdbcTemplate;
import per.surisuri.trafficgate.common.tenant.TenantContext;
import per.surisuri.trafficgate.external.redis.QueueRedisKeys;

import java.util.List;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.AdditionalAnswers.delegatesTo;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;

/**
 * 시각 검사 직후 다른 Gate가 상태를 바꾼 경합을 실제 저장소에서 검증한다.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-14
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.NONE, properties = {"trafficgate.worker.tenants=",
																				   "trafficgate.health-monitor.enabled=false",
																				   "trafficgate.worker.auto-promote=false",
																				   "trafficgate.waiting-cleanup.enabled=false"})
@EnabledIfEnvironmentVariable(named = "TRAFFICGATE_INTEGRATION_TESTS", matches = "true")
class QueueWorkerSnapshotRaceIntegrationTest
{
	/**
	 * 실제 복구 서비스.
	 */
	@Autowired
	QueueRecoveryService recovery;
	/**
	 * 실제 대기열 조정자.
	 */
	@Autowired
	QueueCoordinator coordinator;
	/**
	 * 실제 입장 서비스.
	 */
	@Autowired
	AdmissionService admissions;
	/**
	 * 시험 데이터베이스.
	 */
	@Autowired
	JdbcTemplate jdbc;
	/**
	 * 시험 Redis.
	 */
	@Autowired
	StringRedisTemplate redis;

	/**
	 * 다른 Gate가 먼저 차단한 상태를 오래된 실행 관측값이 바꾸지 않는다.
	 */
	@Test
	void staleRunningSnapshotCannotResumeOrAlterNewlyBlockedState()
	{
		String tenant = UUID.randomUUID().toString(), target = "same-target";
		String other = UUID.randomUUID().toString();
		var keys = QueueRedisKeys.of(tenant, target, 1);
		jdbc.update("INSERT INTO target_guard (tenant_id,target_id,capacity) VALUES (?,?,1),(?,?,1)", tenant, target,
					other, target);
		jdbc.update(
				"UPDATE target_guard SET clock_checked_at=clock_timestamp(),health_valid_until=clock_timestamp()-interval '1 second' WHERE tenant_id IN (?,?)",
				tenant, other);
		var delegated = mock(QueueRecoveryService.class, delegatesTo(recovery));
		var blocked = new AtomicBoolean();
		doAnswer(call ->
				 {
					 List<String> targets = call.getArgument(0);
					 var snapshots = recovery.checkClockSnapshots(targets, true);
					 if(targets.contains(target) && blocked.compareAndSet(false, true))
					 {
						 var snapshot = snapshots.stream().filter(value -> value.targetId().equals(target)).findFirst()
								 .orElseThrow();
						 assertThat(snapshot.recovery().state().name()).isEqualTo("RUNNING");
						 assertThat(recovery.blockRedis(target, snapshot.recovery().epoch())).isTrue();
					 }
					 return snapshots;
				 }).when(delegated).checkClockSnapshots(anyList(), eq(true));
		var worker = new QueueWorker(delegated, coordinator, admissions, "", false, 1, true);
		try
		{
			worker.runTenantOnce(tenant);
			assertThat(jdbc.queryForObject("SELECT state FROM target_guard WHERE tenant_id=? AND target_id=?",
										   String.class, tenant, target)).isEqualTo("REDIS_BLOCKED");
			assertThat(
					jdbc.queryForObject("SELECT epoch FROM target_guard WHERE tenant_id=? AND target_id=?", Long.class,
										tenant, target)).isEqualTo(1L);
			assertThat(jdbc.queryForObject("SELECT state FROM target_guard WHERE tenant_id=? AND target_id=?",
										   String.class, other, target)).isEqualTo("RUNNING");
			assertThat(jdbc.queryForObject("SELECT count(*) FROM queue_recovery_event WHERE tenant_id IN (?,?)",
										   Integer.class, tenant, other)).isZero();
		}
		finally
		{
			worker.stop();
			TenantContext.clear();
			redis.delete(java.util.List.of(keys.metadata(), keys.waiting()));
			jdbc.update("DELETE FROM queue_recovery_event WHERE tenant_id IN (?,?)", tenant, other);
			jdbc.update("DELETE FROM target_guard WHERE tenant_id IN (?,?)", tenant, other);
		}
	}

	/**
	 * 잠긴 대상은 건너뛰고 다른 대상의 기한을 갱신한다.
	 *
	 * @throws Exception 연결이나 잠금에 실패한 경우
	 */
	@Test
	void skippedLockedTargetWaitsForNextPassWhileOtherTargetIsRefreshed() throws Exception
	{
		String tenant = UUID.randomUUID().toString(), locked = "a-locked", other = "z-other";
		var lockedKeys = QueueRedisKeys.of(tenant, locked, 1);
		var otherKeys = QueueRedisKeys.of(tenant, other, 1);
		jdbc.update("INSERT INTO target_guard (tenant_id,target_id,capacity) VALUES (?,?,1),(?,?,1)", tenant, locked,
					tenant, other);
		for(var keys : java.util.List.of(lockedKeys, otherKeys))
		{
			redis.opsForHash().putAll(keys.metadata(),
									  java.util.Map.of("initialized", "1", "epoch", "1", "applied_sequence", "0"));
		}
		jdbc.update(
				"UPDATE target_guard SET clock_checked_at=clock_timestamp(), health_valid_until=clock_timestamp()-interval '1 second' WHERE tenant_id=?",
				tenant);
		var worker = new QueueWorker(recovery, coordinator, admissions, "", false, 1, false);
		try(var connection = jdbc.getDataSource().getConnection())
		{
			connection.setAutoCommit(false);
			try(var statement = connection.prepareStatement(
					"SELECT target_id FROM target_guard WHERE tenant_id=? AND target_id=? FOR UPDATE"))
			{
				statement.setString(1, tenant);
				statement.setString(2, locked);
				statement.executeQuery().close();
			}
			worker.runTenantOnce(tenant);
			assertThat(jdbc.queryForObject(
					"SELECT health_valid_until > clock_timestamp() FROM target_guard WHERE tenant_id=? AND target_id=?",
					Boolean.class, tenant, other)).isTrue();
			connection.rollback();
			assertThat(jdbc.queryForObject(
					"SELECT health_valid_until > clock_timestamp() FROM target_guard WHERE tenant_id=? AND target_id=?",
					Boolean.class, tenant, locked)).isFalse();
			worker.runTenantOnce(tenant);
			assertThat(jdbc.queryForObject(
					"SELECT count(*) FROM target_guard WHERE tenant_id=? AND health_valid_until > clock_timestamp()",
					Integer.class, tenant)).isEqualTo(2);
		}
		finally
		{
			worker.stop();
			TenantContext.clear();
			redis.delete(java.util.List.of(lockedKeys.metadata(), lockedKeys.waiting(), otherKeys.metadata(),
										   otherKeys.waiting()));
			jdbc.update("DELETE FROM target_guard WHERE tenant_id=?", tenant);
		}
	}
}
