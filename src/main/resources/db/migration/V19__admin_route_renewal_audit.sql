ALTER TABLE admin_config_audit DROP CONSTRAINT admin_config_audit_action_check;
ALTER TABLE admin_config_audit
    ADD CONSTRAINT admin_config_audit_action_check
        CHECK (action IN ('CREATE', 'UPDATE', 'KEY_ISSUE', 'KEY_REVOKE', 'ROUTE_RENEW'));
ALTER TABLE admin_config_audit
    ADD COLUMN route_id uuid,
    ADD COLUMN route_old_expires_at timestamptz,
    ADD COLUMN route_new_expires_at timestamptz;
ALTER TABLE admin_config_audit
    ADD CONSTRAINT admin_route_renewal_audit_check
        CHECK (action <> 'ROUTE_RENEW' OR (route_id IS NOT NULL AND route_new_expires_at IS NOT NULL
    AND (route_old_expires_at IS NULL OR route_new_expires_at > route_old_expires_at)));
