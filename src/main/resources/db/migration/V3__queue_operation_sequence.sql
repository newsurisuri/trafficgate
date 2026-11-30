ALTER TABLE target_guard
    ADD COLUMN next_operation_sequence bigint NOT NULL DEFAULT 0,
    ADD CONSTRAINT target_guard_operation_sequence_check CHECK (next_operation_sequence BETWEEN 0 AND 9007199254740992);
