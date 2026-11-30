ALTER TABLE target_guard
    ADD COLUMN max_waiting integer NOT NULL DEFAULT 100 CHECK (max_waiting BETWEEN 1 AND 100000);
-- 이전 감사 기록에는 당시 이 설정이 없었으므로 NULL로 보존한다.
ALTER TABLE admin_config_audit
    ADD COLUMN max_waiting integer CHECK (max_waiting BETWEEN 1 AND 100000);
