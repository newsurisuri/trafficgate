/*
 * @(#)StorageIntegrationTest.java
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

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.support.TransactionTemplate;
import per.surisuri.trafficgate.common.tenant.TenantContext;
import per.surisuri.trafficgate.domain.queue.ETargetGuardState;
import per.surisuri.trafficgate.domain.queue.TargetGuard;
import per.surisuri.trafficgate.domain.queue.TargetGuardRepository;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Savepoint;
import java.time.Duration;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * DB 및 Redis 저장소의 통합 동작을 검증한다.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-03
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.NONE)
@EnabledIfEnvironmentVariable(named = "TRAFFICGATE_INTEGRATION_TESTS", matches = "true")
class StorageIntegrationTest
{
	/**
	 * 시험용 DB 연결 공급자.
	 */
	@Autowired
	private DataSource dataSource;

	/**
	 * 시험에 사용할 Redis 접근 템플릿.
	 */
	@Autowired
	private StringRedisTemplate redis;

	/**
	 * 대상 상태 저장소 계약.
	 */
	@Autowired
	private TargetGuardRepository guardRepository;

	/**
	 * 시험의 DB 트랜잭션 실행기.
	 */
	@Autowired
	private TransactionTemplate transactions;

	/**
	 * 시험에 사용할 DB 조회·수정 템플릿.
	 */
	@Autowired
	private JdbcTemplate jdbc;

	/**
	 * 시각 안전 마이그레이션이 기존 대상을 유지하고 완전한 사고 상태를 요구하는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void clockGuardMigrationPreservesExistingTargetsAndRequiresCompleteIncidentState() throws Exception
	{
		String schema = "clock_test_" + UUID.randomUUID().toString().replace("-", "");
		try(Connection connection = dataSource.getConnection())
		{
			connection.setAutoCommit(false);
			try(var statement = connection.createStatement())
			{
				statement.execute("CREATE SCHEMA " + schema);
				statement.execute("SET LOCAL search_path TO " + schema);
				statement.execute(
						"CREATE TABLE target_guard (tenant_id varchar(128), target_id varchar(128), state varchar(16) NOT NULL, PRIMARY KEY (tenant_id,target_id), CONSTRAINT target_guard_state_check CHECK (state IN ('RUNNING','RECOVERING')))");
				statement.execute(
						"INSERT INTO target_guard VALUES ('tenant','running','RUNNING'), ('tenant','recovering','RECOVERING')");
				for(String migration : List.of("/db/migration/V14__clock_safety_guard.sql",
											   "/db/migration/V15__clock_block_constraints.sql"))
				{
					try(var resource = getClass().getResourceAsStream(migration))
					{
						assertThat(resource).isNotNull();
						statement.execute(new String(resource.readAllBytes(), java.nio.charset.StandardCharsets.UTF_8));
					}
				}
				try(var rows = statement.executeQuery(
						"SELECT count(*) FROM target_guard WHERE state IN ('RUNNING','RECOVERING') AND clock_checked_at IS NOT NULL AND clock_blocked_at IS NULL AND clock_incident_id IS NULL"))
				{
					assertThat(rows.next()).isTrue();
					assertThat(rows.getInt(1)).isEqualTo(2);
				}
				var savepoint = connection.setSavepoint();
				assertThatThrownBy(() -> statement.execute(
						"UPDATE target_guard SET state='TIME_BLOCKED', clock_blocked_at=clock_timestamp(), clock_incident_id='00000000-0000-4000-8000-000000000001' WHERE target_id='running'")).isInstanceOf(
						java.sql.SQLException.class);
				connection.rollback(savepoint);
			}
			finally
			{
				connection.rollback();
			}
		}
	}

	/**
	 * 입장 연결 마이그레이션이 기존 대상·입장·감사 기록을 보존하는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void presenceMigrationPreservesExistingTargetsAdmissionsAndAudit() throws Exception
	{
		String schema = "presence_test_" + UUID.randomUUID().toString().replace("-", "");
		try(Connection connection = dataSource.getConnection())
		{
			connection.setAutoCommit(false);
			try(var statement = connection.createStatement())
			{
				statement.execute("CREATE SCHEMA " + schema);
				statement.execute("SET LOCAL search_path TO " + schema);
				statement.execute(
						"CREATE TABLE target_guard (tenant_id varchar(128), target_id varchar(128), PRIMARY KEY (tenant_id,target_id))");
				statement.execute(
						"CREATE TABLE queue_entry (id uuid PRIMARY KEY, tenant_id varchar(128), target_id varchar(128), UNIQUE (tenant_id,target_id,id))");
				statement.execute("CREATE TABLE admin_config_audit (action varchar(16))");
				statement.execute("INSERT INTO target_guard VALUES ('tenant','target')");
				statement.execute(
						"INSERT INTO queue_entry VALUES ('00000000-0000-4000-8000-000000000001','tenant','target')");
				statement.execute("INSERT INTO admin_config_audit VALUES ('CREATE')");
				try(var resource = getClass().getResourceAsStream("/db/migration/V13__presence_disconnect_grace.sql"))
				{
					assertThat(resource).isNotNull();
					statement.execute(new String(resource.readAllBytes(), java.nio.charset.StandardCharsets.UTF_8));
				}
				try(var rows = statement.executeQuery(
						"SELECT presence_disconnect_enabled,presence_grace_seconds FROM target_guard"))
				{
					assertThat(rows.next()).isTrue();
					assertThat(rows.getBoolean(1)).isFalse();
					assertThat(rows.getInt(2)).isEqualTo(30);
				}
				try(var rows = statement.executeQuery(
						"SELECT presence_grace_seconds,presence_seen_at FROM queue_entry"))
				{
					assertThat(rows.next()).isTrue();
					assertThat(rows.getObject(1)).isNull();
					assertThat(rows.getObject(2)).isNull();
				}
				try(var rows = statement.executeQuery(
						"SELECT action,presence_disconnect_enabled,presence_grace_seconds FROM admin_config_audit"))
				{
					assertThat(rows.next()).isTrue();
					assertThat(rows.getString(1)).isEqualTo("CREATE");
					assertThat(rows.getObject(2)).isNull();
					assertThat(rows.getObject(3)).isNull();
				}
			}
			finally
			{
				connection.rollback();
			}
		}
	}

	/**
	 * 선택적 대기 한도 마이그레이션이 기존 값과 감사 이력을 보존하는지 검증한다.
	 *
	 * @throws Exception 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void optionalWaitingLimitMigrationPreservesStoredValuesAndHistoricalAudit() throws Exception
	{
		try(Connection connection = dataSource.getConnection())
		{
			connection.setAutoCommit(false);
			try(var statement = connection.createStatement())
			{
				statement.execute("CREATE TEMP TABLE target_guard (max_waiting integer NOT NULL) ON COMMIT DROP");
				statement.execute("CREATE TEMP TABLE admin_config_audit (max_waiting integer) ON COMMIT DROP");
				statement.execute("INSERT INTO target_guard (max_waiting) VALUES (37)");
				statement.execute("INSERT INTO admin_config_audit (max_waiting) VALUES (37)");
				try(var resource = getClass().getResourceAsStream("/db/migration/V12__optional_waiting_limit.sql"))
				{
					assertThat(resource).isNotNull();
					statement.execute(new String(resource.readAllBytes(), java.nio.charset.StandardCharsets.UTF_8));
				}
				try(var rows = statement.executeQuery("SELECT max_waiting, waiting_limit_enabled FROM target_guard"))
				{
					assertThat(rows.next()).isTrue();
					assertThat(rows.getInt(1)).isEqualTo(37);
					assertThat(rows.getBoolean(2)).isFalse();
				}
				try(var rows = statement.executeQuery(
						"SELECT max_waiting, waiting_limit_enabled FROM admin_config_audit"))
				{
					assertThat(rows.next()).isTrue();
					assertThat(rows.getInt(1)).isEqualTo(37);
					assertThat(rows.getObject(2)).isNull();
				}
			}
			finally
			{
				connection.rollback();
			}
		}
	}

	/**
	 * 대상 저장소의 JPA 생성과 테넌트별 MyBatis 잠금 조회를 검증한다.
	 */
	@Test
	void guardRepositoryUsesJpaForInsertAndTenantScopedMyBatisForLockingReads()
	{
		String tenantId = UUID.randomUUID().toString();
		String otherTenantId = UUID.randomUUID().toString();
		String targetId = UUID.randomUUID().toString();

		transactions.executeWithoutResult(transaction ->
										  {
											  try
											  {
												  TenantContext.set(tenantId);
												  guardRepository.create(
														  new TargetGuard(tenantId, targetId, ETargetGuardState.RUNNING,
																		  1, 10));
												  assertThat(guardRepository.findForUpdate(targetId)).contains(
														  new TargetGuard(tenantId, targetId, ETargetGuardState.RUNNING,
																		  1, 10));
												  String recoveringTarget = UUID.randomUUID().toString();
												  guardRepository.create(new TargetGuard(tenantId, recoveringTarget,
																						 ETargetGuardState.RECOVERING,
																						 1, 10));
												  assertThat(guardRepository.findForUpdate(recoveringTarget)).contains(
														  new TargetGuard(tenantId, recoveringTarget,
																		  ETargetGuardState.RECOVERING, 1, 10));
												  assertThat(jdbc.queryForObject(
														  "SELECT state FROM target_guard WHERE tenant_id = ? AND target_id = ?",
														  String.class, tenantId, targetId)).isEqualTo("RUNNING");
												  assertThat(jdbc.queryForObject(
														  "SELECT state FROM target_guard WHERE tenant_id = ? AND target_id = ?",
														  String.class, tenantId, recoveringTarget)).isEqualTo(
														  "RECOVERING");

												  TenantContext.set(otherTenantId);
												  assertThat(guardRepository.findForUpdate(targetId)).isEmpty();
												  assertThatThrownBy(() -> guardRepository.create(
														  new TargetGuard(tenantId, UUID.randomUUID().toString(),
																		  ETargetGuardState.RUNNING, 1,
																		  10))).hasRootCauseInstanceOf(
														  IllegalArgumentException.class);
												  TenantContext.clear();
												  assertThatThrownBy(() -> guardRepository.findForUpdate(
														  targetId)).hasRootCauseInstanceOf(
														  IllegalStateException.class);
											  }
											  finally
											  {
												  TenantContext.clear();
												  transaction.setRollbackOnly();
											  }
										  });
	}

	/**
	 * 같은 방문자와 대상의 활성 대기 항목 중복을 DB가 거부하는지 검증한다.
	 *
	 * @throws SQLException 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void schemaRejectsTwoLiveEntriesForTheSameVisitorAndTarget() throws SQLException
	{
		String tenantId = UUID.randomUUID().toString();
		String targetId = UUID.randomUUID().toString();
		String visitorId = UUID.randomUUID().toString();
		try(Connection connection = dataSource.getConnection())
		{
			connection.setAutoCommit(false);
			try
			{
				try(PreparedStatement statement = connection.prepareStatement(
						"INSERT INTO target_guard (tenant_id, target_id, capacity) VALUES (?, ?, ?)"))
				{
					statement.setString(1, tenantId);
					statement.setString(2, targetId);
					statement.setInt(3, 10);
					statement.executeUpdate();
				}
				insertEntry(connection, tenantId, targetId, visitorId, "WAITING", 1);
				Savepoint savepoint = connection.setSavepoint();
				assertThatThrownBy(
						() -> insertEntry(connection, tenantId, targetId, visitorId, "RESERVED", 2)).isInstanceOf(
						SQLException.class).satisfies(
						error -> assertThat(((SQLException) error).getSQLState()).isEqualTo("23505"));
				connection.rollback(savepoint);
				insertEntry(connection, tenantId, targetId, visitorId, "EXPIRED", 3);
			}
			finally
			{
				connection.rollback();
			}
		}
	}

	/**
	 * Redis에 격리된 만료 값을 저장하고 조회하는지 검증한다.
	 */
	@Test
	void redisStoresAndRetrievesAnIsolatedExpiringValue()
	{
		String key = "trafficgate:integration:" + UUID.randomUUID();
		try
		{
			redis.opsForValue().set(key, "ready", Duration.ofSeconds(30));
			assertThat(redis.opsForValue().get(key)).isEqualTo("ready");
			assertThat(redis.getExpire(key)).isPositive();
		}
		finally
		{
			redis.delete(key);
		}
	}

	/**
	 * outbox가 다른 테넌트의 대기 항목을 참조하지 못하는지 검증한다.
	 *
	 * @throws SQLException 시험 준비 또는 실행에 실패했을 때
	 */
	@Test
	void outboxCannotReferenceAnotherTenantsEntry() throws SQLException
	{
		String firstTenant = UUID.randomUUID().toString();
		String secondTenant = UUID.randomUUID().toString();
		String targetId = UUID.randomUUID().toString();
		try(Connection connection = dataSource.getConnection())
		{
			connection.setAutoCommit(false);
			try
			{
				try(PreparedStatement statement = connection.prepareStatement(
						"INSERT INTO target_guard (tenant_id, target_id, capacity) VALUES (?, ?, 10), (?, ?, 10)"))
				{
					statement.setString(1, firstTenant);
					statement.setString(2, targetId);
					statement.setString(3, secondTenant);
					statement.setString(4, targetId);
					statement.executeUpdate();
				}
				UUID entryId = insertEntry(connection, firstTenant, targetId, UUID.randomUUID().toString(), "WAITING",
										   1);
				Savepoint savepoint = connection.setSavepoint();
				assertThatThrownBy(() ->
								   {
									   try(PreparedStatement statement = connection.prepareStatement(
											   "INSERT INTO queue_outbox (id, tenant_id, target_id, epoch, operation_sequence, "
													   + "entry_id, operation, payload_digest) VALUES (?, ?, ?, 1, 1, ?, 'ADD', 'test')"))
									   {
										   statement.setObject(1, UUID.randomUUID());
										   statement.setString(2, secondTenant);
										   statement.setString(3, targetId);
										   statement.setObject(4, entryId);
										   statement.executeUpdate();
									   }
								   }).isInstanceOf(SQLException.class).satisfies(
						error -> assertThat(((SQLException) error).getSQLState()).isEqualTo("23503"));
				connection.rollback(savepoint);
			}
			finally
			{
				connection.rollback();
			}
		}
	}

	/**
	 * MyBatis 대상 잠금이 같은 대상의 다른 트랜잭션을 차단하는지 검증한다.
	 */
	@Test
	void myBatisGuardLockBlocksAnotherTransactionForTheSameTarget()
	{
		String tenantId = UUID.randomUUID().toString();
		String targetId = UUID.randomUUID().toString();
		try
		{
			transactions.executeWithoutResult(transaction ->
											  {
												  try
												  {
													  TenantContext.set(tenantId);
													  guardRepository.create(new TargetGuard(tenantId, targetId,
																							 ETargetGuardState.RUNNING,
																							 1, 10));
												  }
												  finally
												  {
													  TenantContext.clear();
												  }
											  });
			transactions.executeWithoutResult(transaction ->
											  {
												  try
												  {
													  TenantContext.set(tenantId);
													  assertThat(guardRepository.findForUpdate(targetId)).isPresent();
													  try(Connection otherConnection = dataSource.getConnection())
													  {
														  otherConnection.setAutoCommit(false);
														  try
														  {
															  try(var statement = otherConnection.createStatement())
															  {
																  statement.execute("SET LOCAL lock_timeout = '200ms'");
															  }
															  assertThatThrownBy(() ->
																				 {
																					 try(PreparedStatement statement = otherConnection.prepareStatement(
																							 "SELECT target_id FROM target_guard WHERE tenant_id = ? AND target_id = ? FOR UPDATE"))
																					 {
																						 statement.setString(1,
																											 tenantId);
																						 statement.setString(2,
																											 targetId);
																						 statement.executeQuery();
																					 }
																				 }).isInstanceOf(SQLException.class)
																	  .satisfies(error -> assertThat(
																			  ((SQLException) error).getSQLState()).isEqualTo(
																			  "55P03"));
														  }
														  finally
														  {
															  otherConnection.rollback();
														  }
													  }
													  catch(SQLException exception)
													  {
														  throw new IllegalStateException(exception);
													  }
												  }
												  finally
												  {
													  TenantContext.clear();
												  }
											  });
		}
		finally
		{
			try(Connection cleanup = dataSource.getConnection();
				PreparedStatement statement = cleanup.prepareStatement(
						"DELETE FROM target_guard WHERE tenant_id = ? AND target_id = ?"))
			{
				statement.setString(1, tenantId);
				statement.setString(2, targetId);
				statement.executeUpdate();
			}
			catch(SQLException exception)
			{
				throw new IllegalStateException("test data cleanup failed", exception);
			}
		}
	}

	/**
	 * 지정된 상태의 대기 항목을 직접 삽입한다.
	 *
	 * @param connection 시험용 DB 연결
	 * @param tenantId   테넌트 식별자
	 * @param targetId   대상 식별자
	 * @param visitorId  방문자 식별자
	 * @param status     삽입할 상태 이름
	 * @param sequence   대기 순번
	 * @return 삽입된 대기 항목 식별자
	 * @throws SQLException DB 삽입에 실패했을 때
	 */
	private static UUID insertEntry(Connection connection, String tenantId, String targetId, String visitorId,
									String status, long sequence) throws SQLException
	{
		UUID entryId = UUID.randomUUID();
		try(PreparedStatement statement = connection.prepareStatement(
				"INSERT INTO queue_entry (id, tenant_id, target_id, visitor_id, status, queue_sequence, epoch) "
						+ "VALUES (?, ?, ?, ?, ?, ?, ?)"))
		{
			statement.setObject(1, entryId);
			statement.setString(2, tenantId);
			statement.setString(3, targetId);
			statement.setString(4, visitorId);
			statement.setString(5, status);
			statement.setLong(6, sequence);
			statement.setLong(7, 1);
			statement.executeUpdate();
		}
		return entryId;
	}
}
