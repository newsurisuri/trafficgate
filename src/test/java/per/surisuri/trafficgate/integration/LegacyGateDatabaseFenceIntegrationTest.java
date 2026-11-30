/*
 * @(#)LegacyGateDatabaseFenceIntegrationTest.java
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
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * 실제 PostgreSQL 역할 권한으로 구형 Gate의 대상 상태 변경을 차단한다.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-14
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.NONE)
@EnabledIfEnvironmentVariable(named = "TRAFFICGATE_INTEGRATION_TESTS", matches = "true")
class LegacyGateDatabaseFenceIntegrationTest
{
	/**
	 * 권한 설정과 감사 기록 확인용 소유자 연결.
	 */
	@Autowired
	JdbcTemplate jdbc;
	/**
	 * SET ROLE로 구형 역할을 재현할 연결 원본.
	 */
	@Autowired
	DataSource dataSource;
	/**
	 * 각 실행에만 사용하는 구형 역할.
	 */
	private final String legacyRole = "tg_legacy_" + UUID.randomUUID().toString().replace("-", "").substring(0, 12);
	/**
	 * 상속 우회 시험용 그룹 역할.
	 */
	private final String writerRole = "tg_writer_" + UUID.randomUUID().toString().replace("-", "").substring(0, 12);
	/**
	 * 신버전 런타임의 실제 로그인 역할.
	 */
	private final String runtimeRole = "tg_runtime_" + UUID.randomUUID().toString().replace("-", "").substring(0, 12);
	/**
	 * 시험에서만 사용하는 로그인 비밀번호.
	 */
	private final String rolePassword = UUID.randomUUID().toString();
	/**
	 * 역할 권한에 의한 FIFO 순번 갱신 거부를 검증하는 행.
	 */
	private final String tenant = "fence-" + UUID.randomUUID();
	/**
	 * 전용 격리 DB가 확인되어 정리 작업을 시작할 수 있는지 나타낸다.
	 */
	private boolean isolatedDatabaseReady;

	/**
	 * 전용 fencing DB가 아닌 일반 시험 DB에서는 권한을 변경하지 않도록 시험을 건너뛴다.
	 */
	@BeforeEach
	void requireIsolatedFenceDatabase()
	{
		Assumptions.assumeTrue(currentDatabase().startsWith("trafficgate_v35_fence_"), "fencing 시험은 trafficgate_v35_fence_* 전용 DB에서만 실행한다.");
		isolatedDatabaseReady = true;
	}

	/**
	 * 시험 역할과 그 권한을 제거한다.
	 */
	@AfterEach
	void cleanRoles()
	{
		if(!isolatedDatabaseReady)
		{
			return;
		}
		jdbc.update("DELETE FROM queue_outbox WHERE tenant_id=?", tenant);
		jdbc.update("DELETE FROM queue_entry WHERE tenant_id=?", tenant);
		jdbc.update("DELETE FROM clock_recovery_event WHERE tenant_id=?", tenant);
		jdbc.update("DELETE FROM target_guard WHERE tenant_id=?", tenant);
		jdbc.execute("REVOKE INSERT (state), REFERENCES (state) ON target_guard FROM PUBLIC");
		revokeIfPresent(runtimeRole, "REVOKE ALL PRIVILEGES ON target_guard, queue_entry, queue_outbox, clock_recovery_event FROM ");
		revokeIfPresent(runtimeRole, "REVOKE ALL PRIVILEGES ON ALL SEQUENCES IN SCHEMA public FROM ");
		revokeIfPresent(legacyRole, "REVOKE ALL PRIVILEGES ON ALL TABLES IN SCHEMA public FROM ");
		revokeIfPresent(writerRole, "REVOKE ALL PRIVILEGES (state) ON target_guard FROM ");
		if(roleExists(legacyRole) && roleExists(writerRole))
		{
			jdbc.execute("REVOKE " + writerRole + " FROM " + legacyRole);
		}
		revokeIfPresent(legacyRole, "REVOKE ALL PRIVILEGES ON DATABASE " + currentDatabase() + " FROM ");
		revokeIfPresent(runtimeRole, "REVOKE ALL PRIVILEGES ON DATABASE " + currentDatabase() + " FROM ");
		dropRole(legacyRole);
		dropRole(runtimeRole);
		dropRole(writerRole);
	}

	/**
	 * 직접 쓰기는 제거하고 조회와 감사 기록은 유지한다.
	 *
	 * @throws Exception DB 권한 검증이 실패한 경우
	 */
	@Test
	void fenceRevokesAllTargetGuardWritesButKeepsReadAccess() throws Exception
	{
		jdbc.execute("CREATE ROLE " + legacyRole);
		grantOwnerMembership(legacyRole);
		jdbc.execute("GRANT SELECT, INSERT, UPDATE, DELETE, REFERENCES ON target_guard TO " + legacyRole);
		jdbc.update("INSERT INTO target_guard (tenant_id,target_id,capacity,next_queue_sequence) VALUES (?, 'fifo', 1, 4)", tenant);
		assertThat(runAs(legacyRole, "UPDATE target_guard SET health_valid_until=health_valid_until WHERE false")).isZero();

		jdbc.queryForObject("SELECT fence_legacy_gate_role(?)", Object.class, legacyRole);

		assertThat(runAs(legacyRole, "SELECT count(*) FROM target_guard")).isGreaterThanOrEqualTo(0);
		assertPermissionDenied(legacyRole, "UPDATE target_guard SET state='RUNNING' WHERE false");
		assertPermissionDenied(legacyRole, "UPDATE target_guard SET health_valid_until=NULL WHERE false");
		assertPermissionDenied(legacyRole,
		                       "UPDATE target_guard SET next_queue_sequence=0 WHERE tenant_id='" + tenant + "'");
		assertPermissionDenied(legacyRole, "DELETE FROM target_guard WHERE false");
		assertPermissionDenied(legacyRole, "INSERT INTO target_guard (tenant_id,target_id,capacity) VALUES ('x','y',1)");
		assertThat(jdbc.queryForObject("SELECT has_table_privilege(?, 'target_guard', 'REFERENCES')", Boolean.class, legacyRole)).isFalse();
		assertPermissionDenied(legacyRole, "SELECT fence_legacy_gate_role('" + legacyRole + "')");
		assertThat(jdbc.queryForObject("SELECT count(*) FROM gate_database_fence_audit WHERE legacy_role=?::name", Integer.class, legacyRole)).isEqualTo(1);
		assertThat(jdbc.queryForObject("SELECT state FROM target_guard WHERE tenant_id=? AND target_id='fifo'", String.class, tenant)).isEqualTo("RUNNING");
		assertThat(jdbc.queryForObject("SELECT next_queue_sequence FROM target_guard WHERE tenant_id=? AND target_id='fifo'", Long.class, tenant)).isEqualTo(4L);
	}

	/**
	 * 분리된 LOGIN 역할로 fencing 이후 구버전 차단과 신버전 업무 권한을 확인한다.
	 *
	 * @throws Exception 실제 역할 연결 또는 DB 검증에 실패한 경우
	 */
	@Test
	void loginRolesEnforceMixedVersionFenceAndKeepRuntimeOperations() throws Exception
	{
		jdbc.execute("CREATE ROLE " + legacyRole + " LOGIN PASSWORD '" + rolePassword + "'");
		jdbc.execute("CREATE ROLE " + runtimeRole + " LOGIN PASSWORD '" + rolePassword + "'");
		jdbc.execute("GRANT CONNECT ON DATABASE " + currentDatabase() + " TO " + legacyRole + ", " + runtimeRole);
		jdbc.execute("GRANT SELECT, UPDATE ON target_guard TO " + legacyRole);
		jdbc.execute("GRANT SELECT, INSERT, UPDATE ON target_guard, queue_entry, queue_outbox, clock_recovery_event TO "
				             + runtimeRole);
		jdbc.execute("GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA public TO " + runtimeRole);
		jdbc.update("INSERT INTO target_guard (tenant_id,target_id,capacity,next_queue_sequence) VALUES (?, 'login', 1, 4)", tenant);
		jdbc.queryForObject("SELECT fence_legacy_gate_role(?)", Object.class, legacyRole);

		String url;
		try(Connection connection = dataSource.getConnection())
		{
			url = connection.getMetaData().getURL();
		}
		assertThat(runAsLogin(url, legacyRole,
		                      "UPDATE target_guard SET next_queue_sequence=0 WHERE tenant_id='" + tenant
				                      + "' AND target_id='login'")).isEqualTo("42501");
		assertThat(runAsLogin(url, legacyRole,
		                      "SELECT fence_legacy_gate_role('" + legacyRole + "')")).isEqualTo("42501");

		assertThat(runAsLogin(url, runtimeRole,
		                      "UPDATE target_guard SET next_queue_sequence=5 WHERE tenant_id='" + tenant
				                      + "' AND target_id='login'")).isNull();
		String entryId = UUID.randomUUID().toString();
		assertThat(runAsLogin(url, runtimeRole,
		                      "INSERT INTO queue_entry (id,tenant_id,target_id,visitor_id,status,queue_sequence,epoch) VALUES ('"
				                      + entryId + "','" + tenant + "','login','visitor','WAITING',1,1)")).isNull();
		assertThat(runAsLogin(url, runtimeRole,
		                      "INSERT INTO queue_outbox (id,tenant_id,target_id,epoch,operation_sequence,entry_id,operation,payload_digest) SELECT '"
				                      + UUID.randomUUID() + "',tenant_id,target_id,1,1,'" + entryId
				                      + "','REGISTER','digest' FROM target_guard WHERE tenant_id='" + tenant
				                      + "' AND target_id='login'")).isNull();
		String incidentId = UUID.randomUUID().toString();
		assertThat(runAsLogin(url, runtimeRole,
		                      "INSERT INTO clock_recovery_event (id,tenant_id,target_id,incident_id,checked_at,blocked_at,resumed_at,previous_state,shifted_millis) SELECT '"
				                      + UUID.randomUUID() + "',tenant_id,target_id,'" + incidentId
				                      + "',clock_timestamp(),clock_timestamp(),clock_timestamp(),'RUNNING',0 FROM target_guard WHERE tenant_id='"
				                      + tenant + "' AND target_id='login'")).isNull();
		assertThat(jdbc.queryForObject("SELECT next_queue_sequence FROM target_guard WHERE tenant_id=? AND target_id='login'", Long.class, tenant)).isEqualTo(5L);
	}

	/**
	 * 상위 역할을 통한 쓰기 우회가 있으면 권한 변경과 감사를 모두 롤백한다.
	 */
	@Test
	void fenceRejectsInheritedWritePrivilegeWithoutPartialAudit()
	{
		jdbc.execute("CREATE ROLE " + writerRole);
		grantOwnerMembership(writerRole);
		jdbc.execute("CREATE ROLE " + legacyRole);
		grantOwnerMembership(legacyRole);
		jdbc.execute("GRANT UPDATE (state) ON target_guard TO " + writerRole);
		jdbc.execute("GRANT " + writerRole + " TO " + legacyRole);

		assertThatThrownBy(() -> jdbc.queryForObject("SELECT fence_legacy_gate_role(?)", Object.class, legacyRole)).hasRootCauseInstanceOf(SQLException.class).rootCause().extracting(error -> ((SQLException) error).getSQLState()).isEqualTo("42501");
		assertThat(jdbc.queryForObject("SELECT count(*) FROM gate_database_fence_audit WHERE legacy_role=?::name", Integer.class, legacyRole)).isZero();
		assertThat(jdbc.queryForObject("SELECT has_column_privilege(?, 'target_guard', 'state', 'UPDATE')", Boolean.class, legacyRole)).isTrue();
	}

	/**
	 * 열 단위 쓰기와 PUBLIC 쓰기를 회수하고 일반 조회를 유지한다.
	 *
	 * @throws Exception DB 권한 검증이 실패한 경우
	 */
	@Test
	void fenceRevokesColumnAndPublicWriteGrants() throws Exception
	{
		jdbc.execute("CREATE ROLE " + legacyRole);
		grantOwnerMembership(legacyRole);
		jdbc.execute("GRANT UPDATE (state) ON target_guard TO " + legacyRole);
		jdbc.execute("GRANT INSERT (state), REFERENCES (state) ON target_guard TO PUBLIC");

		jdbc.queryForObject("SELECT fence_legacy_gate_role(?)", Object.class, legacyRole);

		assertThat(runAs(legacyRole, "SELECT count(*) FROM target_guard")).isGreaterThanOrEqualTo(0);
		assertPermissionDenied(legacyRole, "UPDATE target_guard SET state='RUNNING' WHERE false");
		assertThat(jdbc.queryForObject("SELECT has_column_privilege(?, 'target_guard', 'state', 'UPDATE')", Boolean.class, legacyRole)).isFalse();
		assertThat(jdbc.queryForObject("SELECT has_table_privilege(?, 'target_guard', 'INSERT')", Boolean.class, legacyRole)).isFalse();
		assertThat(jdbc.queryForObject("SELECT has_column_privilege(?, 'target_guard', 'state', 'REFERENCES')", Boolean.class, legacyRole)).isFalse();
	}

	/**
	 * 지정한 역할로 한 문장을 실행하고 갱신 수를 반환한다.
	 *
	 * @param role 실행할 DB 역할
	 * @param sql  실행할 SQL 문장
	 * @return 갱신된 행 수 또는 첫 정수 열의 값
	 * @throws SQLException DB 연결 또는 문장 실행이 실패한 경우
	 */
	private int runAs(String role, String sql) throws SQLException
	{
		try(Connection connection = dataSource.getConnection();
		    Statement statement = connection.createStatement())
		{
			connection.setAutoCommit(false);
			statement.execute("SET LOCAL ROLE " + role);
			boolean resultSet = statement.execute(sql);
			int result = resultSet ? readFirstInt(statement) : statement.getUpdateCount();
			connection.rollback();
			return result;
		}
	}

	/**
	 * 현재 결과 집합의 첫 정수 값을 읽는다.
	 *
	 * @param statement 결과 집합이 연결된 SQL 문장
	 * @return 첫 행의 첫 정수 열
	 * @throws SQLException 결과 집합 읽기가 실패한 경우
	 */
	private int readFirstInt(Statement statement) throws SQLException
	{
		try(var result = statement.getResultSet())
		{
			assertThat(result.next()).isTrue();
			return result.getInt(1);
		}
	}

	/**
	 * 진짜 LOGIN 자격 증명으로 한 문장을 실행하고 SQLSTATE를 반환한다.
	 *
	 * @param url  JDBC URL
	 * @param role 로그인 역할
	 * @param sql  실행 문장
	 * @return 실패 시 SQLSTATE, 성공 시 null
	 */
	private String runAsLogin(String url, String role, String sql)
	{
		try(Connection connection = DriverManager.getConnection(url, role, rolePassword);
		    Statement statement = connection.createStatement())
		{
			statement.execute(sql);
			return null;
		}
		catch(SQLException error)
		{
			return error.getSQLState();
		}
	}

	/**
	 * 현재 DB 이름을 읽는다.
	 *
	 * @return 현재 데이터베이스 식별자
	 */
	private String currentDatabase()
	{
		return jdbc.queryForObject("SELECT current_database()", String.class);
	}

	/**
	 * 생성한 시험 역할의 소유자가 종료 시 시험 ACL을 회수하도록 멤버십을 부여한다.
	 *
	 * @param role 시험 역할
	 */
	private void grantOwnerMembership(String role)
	{
		String owner = jdbc.queryForObject("SELECT current_user", String.class);
		jdbc.execute("GRANT " + role + " TO " + owner);
	}

	/**
	 * 지정 역할의 문장이 권한 오류로 실패하는지 확인한다.
	 *
	 * @param role 검사할 DB 역할
	 * @param sql  실행할 SQL 문장
	 */
	private void assertPermissionDenied(String role, String sql)
	{
		assertThatThrownBy(() -> runAs(role, sql)).isInstanceOf(SQLException.class).extracting(error -> ((SQLException) error).getSQLState()).isEqualTo("42501");
	}

	/**
	 * 존재하는 시험 역할의 소유 권한과 역할을 제거한다.
	 *
	 * @param role 제거할 DB 역할
	 */
	private void dropRole(String role)
	{
		if(roleExists(role))
		{
			jdbc.execute("REVOKE " + role + " FROM " + jdbc.queryForObject("SELECT current_user", String.class));
			jdbc.execute("DROP ROLE " + role);
		}
	}

	/**
	 * 역할이 있으면 해당 역할의 테이블 권한을 회수한다.
	 *
	 * @param role      역할 이름
	 * @param revokeSql REVOKE 접두부
	 */
	private void revokeIfPresent(String role, String revokeSql)
	{
		if(roleExists(role))
		{
			jdbc.execute(revokeSql + role);
		}
	}

	/**
	 * 역할 존재 여부를 확인한다.
	 *
	 * @param role 역할 이름
	 * @return 역할 존재 여부
	 */
	private boolean roleExists(String role)
	{
		return Boolean.TRUE.equals(jdbc.queryForObject("SELECT EXISTS (SELECT 1 FROM pg_roles WHERE rolname=?)", Boolean.class, role));
	}
}
