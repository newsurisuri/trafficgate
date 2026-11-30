CREATE TABLE gate_instance_report
(
    tenant_id           varchar(128) NOT NULL,
    instance_id         uuid         NOT NULL,
    application_version varchar(128) NOT NULL,
    recovery_protocol   varchar(32)  NOT NULL,
    preserve_enabled    boolean      NOT NULL,
    worker_configured   boolean      NOT NULL,
    worker_started_at   timestamptz,
    worker_finished_at  timestamptz,
    first_seen_at       timestamptz  NOT NULL DEFAULT clock_timestamp(),
    last_seen_at        timestamptz  NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (tenant_id, instance_id)
);
CREATE INDEX gate_instance_report_tenant_seen_idx ON gate_instance_report (tenant_id, last_seen_at DESC, instance_id DESC);
