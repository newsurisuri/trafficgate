-- 식별자는 영문 대소문자를 구분하며 DB 로케일과 무관하게 일치시킨다.
CREATE INDEX gate_instance_report_tenant_slot_c_seen_idx
    ON gate_instance_report (tenant_id, deployment_slot COLLATE "C", last_seen_at DESC);
DROP INDEX gate_instance_report_tenant_slot_seen_idx;
