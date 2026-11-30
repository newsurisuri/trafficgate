-- 키 감사 이력은 테넌트·대상 범위에서 시간과 ID를 기준으로 최신순 페이지를 읽는다.
CREATE INDEX admin_service_key_audit_page ON admin_config_audit (tenant_id, target_id, created_at DESC, id DESC) WHERE action IN ('CREATE', 'KEY_ISSUE', 'KEY_REVOKE');
