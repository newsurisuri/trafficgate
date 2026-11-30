CREATE TABLE waiting_connection_checkpoint
(
    tenant_id     varchar(128) NOT NULL,
    target_id     varchar(128) NOT NULL,
    entry_id      uuid         NOT NULL,
    epoch         bigint       NOT NULL CHECK (epoch > 0),
    last_ended_at timestamptz  NOT NULL,
    PRIMARY KEY (tenant_id, target_id, entry_id, epoch),
    FOREIGN KEY (tenant_id, target_id, entry_id)
        REFERENCES queue_entry (tenant_id, target_id, id) ON DELETE CASCADE
);
