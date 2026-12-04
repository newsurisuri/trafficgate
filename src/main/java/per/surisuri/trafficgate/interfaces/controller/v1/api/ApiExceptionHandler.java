/*
 * @(#)ApiExceptionHandler.java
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
package per.surisuri.trafficgate.interfaces.controller.v1.api;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.http.converter.HttpMessageNotReadableException;
import org.springframework.web.HttpRequestMethodNotSupportedException;
import org.springframework.web.bind.MethodArgumentNotValidException;
import org.springframework.web.bind.MissingRequestHeaderException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;
import org.springframework.web.server.ResponseStatusException;
import org.springframework.web.servlet.resource.NoResourceFoundException;
import per.surisuri.trafficgate.application.queue.AdmissionConflictException;
import per.surisuri.trafficgate.application.queue.AdmissionDeniedException;
import per.surisuri.trafficgate.application.queue.QueueFullException;
import per.surisuri.trafficgate.application.queue.TargetAuthenticationException;
import per.surisuri.trafficgate.common.api.ApiResult;

import java.util.UUID;

/**
 * 외부에 내부 오류를 노출하지 않는 공통 오류 처리.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-03
 */
@RestControllerAdvice
public class ApiExceptionHandler
{
	/**
	 * 운영 이벤트와 실패 유형을 기록하는 로거.
	 */
	private static final Logger LOG = LoggerFactory.getLogger(ApiExceptionHandler.class);

	/**
	 * 명시된 HTTP 상태를 유지하며 외부용 오류 메시지로 변환한다.
	 *
	 * @param exception 처리할 상태 예외
	 * @return 상태에 맞는 실패 응답
	 */
	@ExceptionHandler(ResponseStatusException.class)
	public ResponseEntity<ApiResult<Void>> status(ResponseStatusException exception)
	{
		int status = exception.getStatusCode().value();
		String message = switch(status)
		{
			case 400 -> "요청이 올바르지 않습니다.";
			case 401 -> "인증이 필요합니다.";
			case 409 -> "현재 입장을 수락할 수 없습니다.";
			default -> "요청한 항목을 찾을 수 없습니다.";
		};
		return ResponseEntity.status(status).body(ApiResult.failure(message));
	}

	/**
	 * 내부 상태 또는 저장소 오류를 일시적 서비스 불가로 처리한다.
	 *
	 * @param exception 내부 상태 또는 저장소 오류
	 * @return HTTP 503 실패 응답
	 */
	@ExceptionHandler({IllegalStateException.class, org.springframework.dao.DataAccessException.class})
	public ResponseEntity<ApiResult<Void>> unavailable(RuntimeException exception)
	{
		LOG.warn("Public gate request failed: eventId={}, failureType={}", UUID.randomUUID(), exception.getClass()
				.getSimpleName());
		return ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE).body(ApiResult.failure("서비스를 사용할 수 없습니다."));
	}

	/**
	 * 입장 요청의 멱등성 충돌을 처리한다.
	 *
	 * @param exception 입장 요청 충돌
	 * @return HTTP 409 실패 응답
	 */
	@ExceptionHandler(AdmissionConflictException.class)
	public ResponseEntity<ApiResult<Void>> claimConflict(AdmissionConflictException exception)
	{
		return ResponseEntity.status(HttpStatus.CONFLICT).body(ApiResult.failure("이전 입장 요청과 일치하지 않습니다."));
	}

	/**
	 * 대기 인원 상한 도달을 클라이언트가 구분할 수 있게 처리한다.
	 *
	 * @param exception 대기열 상한 오류
	 * @return 상세 코드 {@code QUEUE_FULL}이 포함된 HTTP 409 실패 응답
	 */
	@ExceptionHandler(QueueFullException.class)
	public ResponseEntity<ApiResult<Void>> queueFull(QueueFullException exception)
	{
		return ResponseEntity.status(HttpStatus.CONFLICT).body(ApiResult.failure("대기 인원이 가득 찼습니다.", "QUEUE_FULL"));
	}

	/**
	 * 허용되지 않은 입장 요청을 처리한다.
	 *
	 * @param exception 입장 거부 오류
	 * @return HTTP 403 실패 응답
	 */
	@ExceptionHandler(AdmissionDeniedException.class)
	public ResponseEntity<ApiResult<Void>> denied(AdmissionDeniedException exception)
	{
		LOG.warn("Admission denied: eventId={}", UUID.randomUUID());
		return ResponseEntity.status(HttpStatus.FORBIDDEN).body(ApiResult.failure("입장이 허용되지 않습니다."));
	}

	/**
	 * 대상 서버의 인증 실패를 처리한다.
	 *
	 * @param exception 대상 서버 인증 오류
	 * @return HTTP 401 실패 응답
	 */
	@ExceptionHandler(TargetAuthenticationException.class)
	public ResponseEntity<ApiResult<Void>> targetAuthentication(TargetAuthenticationException exception)
	{
		LOG.warn("Target authentication rejected: eventId={}, reason=invalid_credentials", UUID.randomUUID());
		return ResponseEntity.status(HttpStatus.UNAUTHORIZED).body(ApiResult.failure("인증이 필요합니다."));
	}

	/**
	 * 읽을 수 없는 요청 본문을 처리한다.
	 *
	 * @param exception 요청 본문 변환 오류
	 * @return HTTP 400 실패 응답
	 */
	@ExceptionHandler(HttpMessageNotReadableException.class)
	public ResponseEntity<ApiResult<Void>> invalidBody(HttpMessageNotReadableException exception)
	{
		return ResponseEntity.badRequest().body(ApiResult.failure("요청이 올바르지 않습니다."));
	}

	/**
	 * 요청 필드 검증 오류를 처리한다.
	 *
	 * @param exception 요청 필드 검증 오류
	 * @return HTTP 400 실패 응답
	 */
	@ExceptionHandler(MethodArgumentNotValidException.class)
	public ResponseEntity<ApiResult<Void>> invalidFields(MethodArgumentNotValidException exception)
	{
		return ResponseEntity.badRequest().body(ApiResult.failure("요청이 올바르지 않습니다."));
	}

	/**
	 * 지원하지 않는 HTTP 메서드 요청을 처리한다.
	 *
	 * @param exception HTTP 메서드 오류
	 * @return HTTP 405 실패 응답
	 */
	@ExceptionHandler(HttpRequestMethodNotSupportedException.class)
	public ResponseEntity<ApiResult<Void>> unsupportedMethod(HttpRequestMethodNotSupportedException exception)
	{
		return ResponseEntity.status(HttpStatus.METHOD_NOT_ALLOWED).body(ApiResult.failure("지원하지 않는 요청입니다."));
	}

	/**
	 * 매핑되지 않은 정적 리소스 요청을 찾을 수 없음으로 처리한다.
	 *
	 * @param exception 요청한 리소스가 존재하지 않는 오류
	 * @return HTTP 404 실패 응답
	 */
	@ExceptionHandler(NoResourceFoundException.class)
	public ResponseEntity<ApiResult<Void>> missingResource(NoResourceFoundException exception)
	{
		return ResponseEntity.status(HttpStatus.NOT_FOUND).body(ApiResult.failure("요청한 항목을 찾을 수 없습니다."));
	}

	/**
	 * 필수 요청 헤더가 누락된 경우를 처리한다.
	 *
	 * @param exception 누락된 요청 헤더 오류
	 * @return HTTP 400 실패 응답
	 */
	@ExceptionHandler(MissingRequestHeaderException.class)
	public ResponseEntity<ApiResult<Void>> missingHeader(MissingRequestHeaderException exception)
	{
		return ResponseEntity.badRequest().body(ApiResult.failure("요청이 올바르지 않습니다."));
	}

	/**
	 * 분류되지 않은 예외를 내부 내용 없이 처리한다.
	 *
	 * @param exception 처리되지 않은 오류
	 * @return HTTP 500 실패 응답
	 */
	@ExceptionHandler(Exception.class)
	public ResponseEntity<ApiResult<Void>> unexpected(Exception exception)
	{
		LOG.warn("Unexpected public gate failure: eventId={}, failureType={}", UUID.randomUUID(), exception.getClass()
				.getSimpleName());
		return ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR).body(ApiResult.failure("요청을 처리할 수 없습니다."));
	}
}
