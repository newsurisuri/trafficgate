/*
 * @(#)WebSecurityConfiguration.java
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
package per.surisuri.trafficgate.interfaces.security;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnWebApplication;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.security.config.Customizer;
import org.springframework.security.config.annotation.web.builders.HttpSecurity;
import org.springframework.security.config.http.SessionCreationPolicy;
import org.springframework.security.web.SecurityFilterChain;
import org.springframework.security.web.csrf.CookieCsrfTokenRepository;
import org.springframework.security.web.csrf.CsrfFilter;
import org.springframework.security.web.csrf.CsrfTokenRequestAttributeHandler;
import per.surisuri.trafficgate.application.queue.GateRouteService;
import per.surisuri.trafficgate.application.queue.TargetAuthenticationService;
import per.surisuri.trafficgate.external.redis.AdminRateLimiter;
import per.surisuri.trafficgate.external.redis.PublicRateLimiter;
import per.surisuri.trafficgate.external.redis.TargetRateLimiter;
import per.surisuri.trafficgate.external.security.GateRouteSigner;

/**
 * 외부 엔드포인트는 기본 거부하고 방문자 경로에 CSRF 방어를 적용한다.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-03
 */
@Configuration
@ConditionalOnWebApplication(type = ConditionalOnWebApplication.Type.SERVLET)
public class WebSecurityConfiguration
{
	/**
	 * 공개·대상·관리자 요청의 보안 필터 체인을 구성한다.
	 *
	 * @param http               HTTP 보안 구성
	 * @param signer             공개 경로 서명 검증기
	 * @param routes             공개 경로 서비스
	 * @param limiter            공개 요청 제한기
	 * @param targetLimiter      대상 서버 요청 제한기
	 * @param authentication     대상 서버 인증 서비스
	 * @param adminLimiter       관리자 요청 제한기
	 * @param adminEnabled       로컬 관리자 사용 여부
	 * @param adminTenant        로컬 관리자 테넌트
	 * @param adminTokenHash     관리자 토큰 해시
	 * @param failures           실패 응답 작성기
	 * @param ingress            대기 진입 검증기
	 * @param ingressObservation 대기 진입 관찰기
	 * @param origin             공개 origin
	 * @param allowLocalHttp     로컬 HTTP 대상 허용 여부
	 * @param targetRequireHttps 대상 요청에 HTTPS 필수 여부
	 * @return 구성된 보안 필터 체인
	 * @throws Exception 필터 체인 구성에 실패했을 때
	 */
	@Bean
	SecurityFilterChain securityFilterChain(HttpSecurity http, GateRouteSigner signer, GateRouteService routes,
											PublicRateLimiter limiter, TargetRateLimiter targetLimiter,
											TargetAuthenticationService authentication, AdminRateLimiter adminLimiter,
											@Value("${trafficgate.admin.enabled:false}") boolean adminEnabled,
											@Value("${trafficgate.admin.tenant:}") String adminTenant,
											@Value("${trafficgate.admin.token-hash:}") String adminTokenHash,
											ApiFailureWriter failures, WaitingIngressGuard ingress,
											WaitingIngressObservation ingressObservation,
											@Value("${trafficgate.public.origin:}") String origin,
											@Value("${trafficgate.public.allow-local-destination:false}") boolean allowLocalHttp,
											@Value("${trafficgate.target.require-https:true}") boolean targetRequireHttps)
			throws Exception
	{
		CookieCsrfTokenRepository csrf = CookieCsrfTokenRepository.withHttpOnlyFalse();
		csrf.setCookieName("__Host-trafficgate-csrf");
		csrf.setCookieCustomizer(cookie -> cookie.secure(true).sameSite("Strict").path("/"));
		CsrfTokenRequestAttributeHandler handler = new CsrfTokenRequestAttributeHandler();
		http.sessionManagement(session -> session.sessionCreationPolicy(SessionCreationPolicy.STATELESS)).csrf(
						config -> config.csrfTokenRepository(csrf).csrfTokenRequestHandler(handler)
								.ignoringRequestMatchers(TargetApiPaths::matches, request -> request.getRequestURI()
										.startsWith(request.getContextPath() + "/api/v1/admin/"))).authorizeHttpRequests(
						auth -> auth.requestMatchers(TargetApiPaths::matches).hasAuthority("TARGET_SERVICE").requestMatchers(
										"/api/v1/admin/**").hasAuthority("LOCAL_ADMIN").requestMatchers("/api/v1/public-routes/**",
																										"/{targetId}").permitAll()
								.requestMatchers("/admin/index.html", "/admin/admin.mjs", "/admin/admin.css").permitAll()
								.requestMatchers("/api/v1/gates/**", "/waiting/", "/waiting/index.html", "/waiting/waiting.css",
												 "/waiting/main.mjs", "/waiting/waiting-app.mjs", "/waiting/waiting-socket.mjs",
												 "/waiting/auto-claim.mjs").permitAll().anyRequest().denyAll())
				.exceptionHandling(errors -> errors.authenticationEntryPoint(
								(request, response, exception) -> failures.write(response, 401, "인증이 필요합니다."))
						.accessDeniedHandler(
								(request, response, exception) -> failures.write(response, 403, "요청을 허용할 수 없습니다.")))
				.headers(Customizer.withDefaults()).addFilterAfter(
						new GateRouteFilter(signer, routes, limiter, targetLimiter, failures, origin, allowLocalHttp,
											targetRequireHttps, ingress, ingressObservation), CsrfFilter.class).addFilterAfter(
						new TargetServiceAuthenticationFilter(authentication, failures), GateRouteFilter.class).addFilterAfter(
						new LocalAdminAuthenticationFilter(adminEnabled, adminTenant, adminTokenHash, origin, adminLimiter,
														   failures), TargetServiceAuthenticationFilter.class);
		return http.build();
	}
}
