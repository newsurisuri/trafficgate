ALTER TABLE target_guard DROP CONSTRAINT target_guard_state_check;
ALTER TABLE target_guard
    ADD CONSTRAINT target_guard_state_check CHECK (state IN ('RUNNING', 'RECOVERING', 'TIME_BLOCKED'));
ALTER TABLE target_guard
    ADD COLUMN clock_checked_at timestamptz NOT NULL DEFAULT clock_timestamp();
ALTER TABLE target_guard
    ADD COLUMN clock_blocked_at timestamptz;
ALTER TABLE target_guard
    ADD COLUMN clock_previous_state varchar(16);
ALTER TABLE target_guard
    ADD COLUMN clock_incident_id uuid;
ALTER TABLE target_guard
    ADD CONSTRAINT target_guard_clock_block_check CHECK (
        (state = 'TIME_BLOCKED' AND clock_blocked_at IS NOT NULL AND
         clock_previous_state IN ('RUNNING', 'RECOVERING') AND clock_incident_id IS NOT NULL)
            OR
        (state != 'TIME_BLOCKED' AND clock_blocked_at IS NULL AND clock_previous_state IS NULL AND clock_incident_id IS NULL)
        );
CREATE TABLE clock_recovery_event
(
    id             uuid PRIMARY KEY,
    tenant_id      varchar(128) NOT NULL,
    target_id      varchar(128) NOT NULL,
    incident_id    uuid         NOT NULL,
    checked_at     timestamptz  NOT NULL,
    blocked_at     timestamptz  NOT NULL,
    resumed_at     timestamptz  NOT NULL,
    previous_state varchar(16)  NOT NULL,
    shifted_millis bigint       NOT NULL CHECK (shifted_millis >= 0),
    FOREIGN KEY (tenant_id, target_id) REFERENCES target_guard (tenant_id, target_id),
    UNIQUE (tenant_id, target_id, incident_id)
);
