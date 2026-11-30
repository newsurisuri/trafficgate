ALTER TABLE target_guard
    ADD COLUMN recovery_id uuid, ADD COLUMN initialization_started boolean NOT NULL DEFAULT false;
CREATE TABLE queue_recovery_event
(
    tenant_id      varchar(128) NOT NULL,
    target_id      varchar(128) NOT NULL,
    observed_epoch bigint       NOT NULL,
    event_id       uuid         NOT NULL,
    observed_at    timestamptz  NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (tenant_id, target_id, observed_epoch, event_id),
    FOREIGN KEY (tenant_id, target_id) REFERENCES target_guard (tenant_id, target_id)
);
