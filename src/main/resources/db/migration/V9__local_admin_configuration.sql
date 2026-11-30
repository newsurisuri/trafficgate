ALTER TABLE target_guard
    ADD COLUMN config_version bigint NOT NULL DEFAULT 1 CHECK (config_version > 0);
ALTER TABLE public_gate_route
    ADD COLUMN expires_at timestamptz;
CREATE TABLE admin_config_audit
(
    id        uuid PRIMARY KEY,
    tenant_id varchar(128) NOT NULL,
    target_id varchar(128) NOT NULL,
    action    varchar(16)  NOT NULL CHECK (action IN ('CREATE', 'UPDATE')
) ,
    config_version bigint NOT NULL,
    capacity integer NOT NULL,
    use_seconds integer NOT NULL,
    landing_url varchar(2048) NOT NULL,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    FOREIGN KEY (tenant_id, target_id) REFERENCES target_guard (tenant_id, target_id)
);
CREATE INDEX admin_config_audit_target ON admin_config_audit (tenant_id, target_id, created_at DESC);
