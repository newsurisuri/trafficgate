/*
 * @(#)GateRouteMapper.java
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
package per.surisuri.trafficgate.external.repository;

import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;

import java.util.List;
import java.util.Map;

/**
 * 검증된 테넌트의 공개 경로 조회.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-03
 */
@Mapper
public interface GateRouteMapper
{
	/**
	 * 대상에 연결된 활성 경로의 존재 여부를 조회한다.
	 *
	 * @param tenant  테넌트 식별자
	 * @param target  대상 식별자
	 * @param routeId 경로 UUID 문자열
	 * @return 해당 활성 경로가 있으면 true
	 */
	boolean active(@Param("tenant") String tenant, @Param("target") String target, @Param("routeId") String routeId);

	/**
	 * 활성 경로의 입장 주소를 조회한다.
	 *
	 * @param tenant  테넌트 식별자
	 * @param target  대상 식별자
	 * @param routeId 경로 UUID 문자열
	 * @return 입장 주소, 일치하는 활성 경로가 없으면 null
	 */
	String landingUrl(@Param("tenant") String tenant, @Param("target") String target, @Param("routeId") String routeId);

	/**
	 * 공개 주소 이름으로 현재 유효한 경로 후보를 조회한다.
	 *
	 * @param target 공개 주소 이름이자 대상 식별자
	 * @return 활성 경로 후보. 중복 여부 확인을 위해 최대 두 건까지 반환
	 */
	List<Map<String, Object>> publicAliases(@Param("target") String target);
}
