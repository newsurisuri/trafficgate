ALTER TABLE target_guard DROP CONSTRAINT target_guard_state_check;
ALTER TABLE target_guard
    ADD CONSTRAINT target_guard_state_check
        CHECK (state IN ('RUNNING', 'RECOVERING', 'REDIS_BLOCKED', 'TIME_BLOCKED'));

ALTER TABLE target_guard DROP CONSTRAINT target_guard_clock_block_check;
ALTER TABLE target_guard
    ADD CONSTRAINT target_guard_clock_block_check CHECK (
        (state = 'TIME_BLOCKED' AND clock_blocked_at IS NOT NULL AND clock_previous_state IS NOT NULL
            AND clock_previous_state IN ('RUNNING', 'RECOVERING', 'REDIS_BLOCKED') AND clock_incident_id IS NOT NULL)
            OR
        (state != 'TIME_BLOCKED' AND clock_blocked_at IS NULL AND clock_previous_state IS NULL AND clock_incident_id IS NULL)
        );
