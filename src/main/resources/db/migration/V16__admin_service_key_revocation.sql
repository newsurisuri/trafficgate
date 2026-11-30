ALTER TABLE admin_config_audit DROP CONSTRAINT admin_config_audit_action_check;
ALTER TABLE admin_config_audit
    ADD CONSTRAINT admin_config_audit_action_check CHECK (action IN ('CREATE', 'UPDATE', 'KEY_ISSUE', 'KEY_REVOKE'));
ALTER TABLE admin_config_audit
    ADD COLUMN service_id varchar(128), ADD COLUMN key_id varchar(128);
