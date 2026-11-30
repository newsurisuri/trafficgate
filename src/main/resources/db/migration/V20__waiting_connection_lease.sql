CREATE TABLE waiting_connection
(
    tenant_id     varchar(128) NOT NULL,
    target_id     varchar(128) NOT NULL,
    entry_id      uuid         NOT NULL,
    epoch         bigint       NOT NULL CHECK (epoch > 0),
    connection_id uuid         NOT NULL,
    lease_until   timestamptz  NOT NULL,
    closed_at     timestamptz,
    PRIMARY KEY (tenant_id, target_id, entry_id, connection_id),
    FOREIGN KEY (tenant_id, target_id, entry_id)
        REFERENCES queue_entry (tenant_id, target_id, id) ON DELETE CASCADE
);

CREATE INDEX waiting_connection_entry_leases
    ON waiting_connection (tenant_id, target_id, entry_id, epoch, lease_until);
