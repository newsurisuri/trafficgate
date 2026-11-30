-- 저장된 상한 숫자는 보존하되 기존 대상과 신규 대상 모두 제한을 기본적으로 사용하지 않는다.
ALTER TABLE target_guard
    ADD COLUMN waiting_limit_enabled boolean NOT NULL DEFAULT false;
-- 과거 감사 기록은 당시 활성화 여부가 없으므로 NULL로 보존한다.
ALTER TABLE admin_config_audit
    ADD COLUMN waiting_limit_enabled boolean;
