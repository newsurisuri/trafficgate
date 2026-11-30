ALTER TABLE gate_instance_report
    ADD COLUMN deployment_slot varchar(64);
CREATE INDEX gate_instance_report_tenant_slot_seen_idx
    ON gate_instance_report (tenant_id, deployment_slot, last_seen_at DESC);
