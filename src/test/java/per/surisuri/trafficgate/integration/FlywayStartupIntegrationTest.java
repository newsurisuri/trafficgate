/*
 * @(#)FlywayStartupIntegrationTest.java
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

import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.data.redis.core.RedisCallback;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.jdbc.core.JdbcTemplate;

import java.util.stream.IntStream;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 실제 PostgreSQL과 Redis를 사용하여 시작 시 마이그레이션을 확인한다.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-13
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.NONE, properties = {"trafficgate.security.code-encryption-key=AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA="})
@EnabledIfEnvironmentVariable(named = "TRAFFICGATE_INTEGRATION_TESTS", matches = "true")
class FlywayStartupIntegrationTest
{
	/**
	 * 자동 구성된 Flyway 마이그레이션 실행기.
	 */
	@Autowired
	Flyway flyway;
	/**
	 * 마이그레이션 이력을 조회하는 데이터베이스 접근기.
	 */
	@Autowired
	JdbcTemplate jdbc;
	/**
	 * 격리된 Redis 연결.
	 */
	@Autowired
	StringRedisTemplate redis;

	/**
	 * V1부터 V35까지 성공 이력과 체크섬을 확인하고 Redis 연결을 검증한다.
	 */
	@Test
	void appliesAndValidatesMigrationsBeforeApplicationStartup()
	{
		assertThat(jdbc.queryForList("SELECT version FROM flyway_schema_history WHERE success = true AND type = 'SQL'", String.class)).containsAll(IntStream.rangeClosed(1, 35)
				                                                                                                                                           .mapToObj(Integer::toString)
				                                                                                                                                           .toList());
		assertThat(jdbc.queryForObject("SELECT count(*) FROM flyway_schema_history WHERE success = true AND type = 'SQL' AND checksum IS NULL", Integer.class)).isZero();
		assertThat(jdbc.queryForObject("SELECT count(*) FROM information_schema.columns WHERE table_schema = current_schema() AND table_name = 'gate_instance_report' AND column_name = 'waiting_leases_enabled'", Integer.class)).isEqualTo(1);
		assertThat(jdbc.queryForObject("SELECT to_regprocedure('public.fence_legacy_gate_role(text)') IS NOT NULL", Boolean.class)).isTrue();
		flyway.validate();
		assertThat(redis.execute((RedisCallback<String>) connection -> connection.ping())).isEqualTo("PONG");
	}
}
