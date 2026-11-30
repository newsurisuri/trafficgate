# freetour 인스턴스 설정 진단

로컬 freetour 실험 사본의 인스턴스별 현재 경로 토큰, 대체 경로 토큰, 세션 서명 키와 Gate origin이 운영자가 기대하는 설정과 일치하는지 확인한다. [단계적 경로 전환](freetour-route-transition.md)의 준비·전환·정리 단계에서 사용할 수 있다. Gate와 임의 대상 서버 전체에 자동으로 적용되는 기능은 아니다.

## 설정과 실행

1. 확인할 각 Worker에 별도의 `TRAFFICGATE_INSTANCE_ID`를 설정한다. 영문·숫자·`.`·`_`·`-`만 사용하고 1~64자로 제한한다. 식별자에 비밀정보를 넣지 않는다.
2. 각 Worker의 서버 측 비밀 저장소에 서로 다른 `TRAFFICGATE_DIAGNOSTIC_SECRET`을 임시로 설정한다. 각각 32바이트 이상의 안전한 난수를 Base64URL로 인코딩한 별도 비밀을 사용한다. 세션 서명 키나 Gate 서비스 키를 재사용하면 안 된다. 미설정이면 진단 경로는 404다.
3. 진단을 실행할 신뢰된 환경에 예상 `TRAFFICGATE_ROUTE_TOKEN`, 선택적 `TRAFFICGATE_ALTERNATE_ROUTE_TOKEN`, `TRAFFICGATE_SESSION_KEY`, `TRAFFICGATE_GATE_ORIGIN`을 환경 변수로 공급한다. 기존 대체 토큰 설정명 `TRAFFICGATE_PREVIOUS_ROUTE_TOKEN`도 사용할 수 있으며 두 설정이 충돌하면 실패한다. `TRAFFICGATE_DIAGNOSTIC_URLS`에 쉼표로 구분된 각 인스턴스의 직접 접근 origin을, **같은 순서**로 `TRAFFICGATE_EXPECTED_INSTANCE_IDS`와 `TRAFFICGATE_DIAGNOSTIC_SECRETS`에 각각 예상 ID와 해당 인스턴스의 진단 비밀을 쉼표로 구분해 지정한다. 세 목록의 길이는 같아야 한다.
4. 실험 사본 디렉터리에서 `node scripts/check-route-rollout.mjs`를 실행한다. URL은 중복 없이 1~16개를 지정한다. HTTPS가 기본이며 HTTP는 `TRAFFICGATE_ALLOW_INSECURE_LOCAL=true`인 `localhost`, `127.0.0.1`, `[::1]` 시험에서만 허용한다. URL의 사용자 정보·경로·쿼리·fragment는 허용하지 않고 리다이렉트를 따라가지 않는다. 값과 비밀은 명령 인자로 전달하거나 로그에 남기지 않는다.
5. 확인을 마치면 인스턴스에서 진단 비밀을 제거하거나 회전한다. 액세스 로그와 프록시 로그에도 Authorization 헤더가 기록되지 않게 한다.

이전 버전의 공통 비밀 방식도 사용할 수 있다. 이 경우 `TRAFFICGATE_DIAGNOSTIC_SECRETS`는 비우고 `TRAFFICGATE_DIAGNOSTIC_SECRET` 하나를 지정한다. 공통 비밀과 개별 비밀 목록은 동시에 설정할 수 없다. 개별 비밀 목록에는 중복을 허용하지 않는다. **예상 ID 목록은 어느 방식에서나 필수**이므로 기존 명령을 사용하던 경우에도 추가해야 한다. 예상 ID의 누락·중복, 주소와 ID 또는 비밀의 개수 불일치는 네트워크 요청 전 설정 오류로 처리한다.

비밀은 각 지정 URL로 Authorization 헤더에 전송되므로 반드시 운영자가 관리하는 신뢰된 인스턴스 주소만 지정한다. HTTPS에서는 인증서 검증이 적용된다. 이 실험용 경로에는 자체적인 호출 제한이나 인스턴스 접근 제어 목록이 없으므로 외부 공개 환경에 사용하기 전에 별도의 네트워크 접근 제한과 호출 제한이 필요하다.

## 결과의 의미

JSON의 `configurationMatches`는 **지정된 URL에서 응답한 인스턴스의 검사 항목이 모두 일치한다는 뜻**이다. `credentialMode`는 개별 비밀 `per_instance` 또는 공통 비밀 `shared`다. 각 결과에는 URL 입력 순서인 `index`, 운영자가 지정한 `expectedInstanceId`, 유효하게 응답한 `instanceId`, `status`, 그리고 일치 여부인 `checks.identity`, `checks.current`, `checks.alternate`, `checks.sessionKey`, `checks.gateOrigin`이 나타난다. 실제 토큰·키·진단 비밀과 비교용 확인값은 출력하지 않는다.

`status`는 `match`, `mismatch`, `duplicate`, `unavailable`, `invalid_response` 중 하나다. 주소별 예상 ID 불일치, 중복 인스턴스 ID, 타임아웃, 인증 오류, 응답 변조·재사용 또는 설정 불일치가 있으면 전체 결과가 false다. 종료 코드는 일치 0, 일치하지 않거나 확인할 수 없음 1, 잘못된 실행 설정 2다. 인스턴스별 요청은 최대 3초로 제한하고 응답은 최대 4 KiB만 읽는다.

예상 ID 목록과 URL 목록을 모두 잘못 작성해 실제 인스턴스를 함께 빠뜨리면 이 도구만으로 누락을 알 수 없다. URL 뒤에 로드밸런서나 숨겨진 인스턴스가 없는지, Gate가 실제로 해당 토큰이나 서비스 키를 수용하는지도 확인하지 않는다. 인스턴스 ID는 Worker 설정이 보고하는 값으로 독립적인 호스트 인증이나 하드웨어 증명이 아니다. 개별 비밀은 다른 인스턴스 간 비밀 공유를 줄이지만 신뢰할 수 없는 주소 또는 손상된 인스턴스의 응답을 안전하게 만들어 주지는 않는다. 기존 설정의 요청·응답 소진, WebSocket 연결 종료, 기준 범위의 입장 종료, 이전 설정 제거 가능 여부도 확인하거나 자동으로 막지 않는다. 진단 결과와 별도로 배포 상태, 진행 중인 요청과 [입장 확인 기준](freetour-route-transition.md)을 확인해야 한다.

## 보안 영향과 검증

진단 API는 활성화한 경우에도 별도 bearer 비밀로 인증한다. 응답에는 토큰이나 키 원문 대신 진단 비밀을 키로 사용하는 도메인별 HMAC 확인값을 담는다. 각 요청의 임의 nonce와 인스턴스 ID, 확인값을 다시 HMAC으로 묶어 도구가 검증하므로 다른 요청의 응답 재사용과 수정이 실패한다. `Cache-Control: no-store`와 `Vary`를 사용하며, 쿼리 문자열과 리다이렉트는 거부한다. 인증 비밀이 유출되거나 신뢰하지 않는 Worker에 제공된 경우 이 검증으로 해당 Worker를 신뢰할 수 없다.

| 항목 | 판정과 근거 |
| --- | --- |
| SC-INPUT / SC-API | PASS (로컬 시험): 비밀·인스턴스 ID·URL·nonce 길이와 문자, URL 형식, HTTPS 또는 명시적 루프백 HTTP를 검증한다. 알려진 토큰·키나 진단 비밀을 포함한 ID는 거부한다. 응답 크기와 시간을 제한하고 리다이렉트를 거부한다. 외부 노출 시 별도 네트워크·호출 제한이 필요하다. |
| SC-AUTH / SC-CRYPTO | PASS (구현 범위): 진단은 기본 비활성이고 별도 bearer와 nonce를 포함한 HMAC 검증을 사용한다. 주소별 예상 ID를 비교하고 선택적으로 인스턴스마다 다른 비밀을 사용한다. 서비스 키·세션 키와 같은 진단 비밀을 거부한다. 서버 설정에 담긴 암호학적으로 충분한 난수와 비밀 저장소 관리가 전제다. |
| SC-LOG / SC-OPS | PASS (애플리케이션 범위): 진단 도구와 Worker에 비밀·토큰 원문 로그를 추가하지 않았다. 운영자의 로그·비밀 저장소와 접근 제한 설정은 도구가 강제하지 않는다. |
| SC-TEST | PASS (로컬 시험): 미설정·잘못된 인증·키 재사용, 예상 ID와 주소의 불일치, 개별 비밀 뒤바뀜·중복, 설정 불일치·장애·리다이렉트·큰 응답·재생·변조를 단위 시험했다. 실제 로컬 Worker 두 개와 개별 비밀을 사용하는 CLI로 불일치 및 수정 후 일치를 확인하고 기존 입장 흐름도 시험했다. |
| SC-DB / SC-FILE / SC-SER | N/A: DB 변경, 사용자 파일 업로드 또는 Java 역직렬화를 추가하지 않았다. |
