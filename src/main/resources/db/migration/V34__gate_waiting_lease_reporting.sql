-- 구형 Gate 보고는 설정을 알 수 없으므로 기존 행과 기본값은 NULL이다.
ALTER TABLE gate_instance_report
    ADD COLUMN waiting_leases_enabled boolean;
