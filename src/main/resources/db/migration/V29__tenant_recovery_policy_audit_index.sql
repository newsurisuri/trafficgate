CREATE INDEX tenant_recovery_policy_audit_tenant_time_idx
    ON tenant_recovery_policy_audit (tenant_id, occurred_at DESC, id DESC);
