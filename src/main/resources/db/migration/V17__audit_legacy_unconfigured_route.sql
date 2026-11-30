-- 기존 공개 경로에는 landing URL이 설정되지 않았을 수 있다. 이때도 키 폐기 감사가 가능해야 한다.
ALTER TABLE admin_config_audit
    ALTER COLUMN landing_url DROP NOT NULL;
