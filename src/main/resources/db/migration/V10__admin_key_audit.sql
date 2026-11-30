ALTER TABLE admin_config_audit DROP CONSTRAINT admin_config_audit_action_check;
ALTER TABLE admin_config_audit
    ADD CONSTRAINT admin_config_audit_action_check CHECK (action IN ('CREATE', 'UPDATE', 'KEY_ISSUE'));
