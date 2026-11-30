ALTER TABLE target_guard
    ADD COLUMN presence_disconnect_enabled boolean NOT NULL DEFAULT false,
    ADD COLUMN presence_grace_seconds integer NOT NULL DEFAULT 30
        CHECK (presence_grace_seconds BETWEEN 5 AND 3600);

ALTER TABLE admin_config_audit
    ADD COLUMN presence_disconnect_enabled boolean,
    ADD COLUMN presence_grace_seconds integer CHECK (presence_grace_seconds BETWEEN 5 AND 3600);

ALTER TABLE queue_entry
    ADD COLUMN presence_grace_seconds integer CHECK (presence_grace_seconds BETWEEN 5 AND 3600),
    ADD COLUMN presence_seen_at timestamptz,
    ADD CONSTRAINT queue_entry_presence_grace_pair CHECK (
        (presence_grace_seconds IS NULL AND presence_seen_at IS NULL)
        OR (presence_grace_seconds IS NOT NULL AND presence_seen_at IS NOT NULL)
    );

CREATE TABLE presence_connection
(
    tenant_id     varchar(128) NOT NULL,
    target_id     varchar(128) NOT NULL,
    entry_id      uuid         NOT NULL,
    epoch         bigint       NOT NULL CHECK (epoch > 0),
    connection_id uuid         NOT NULL,
    lease_until   timestamptz  NOT NULL,
    PRIMARY KEY (tenant_id, target_id, entry_id, connection_id),
    FOREIGN KEY (tenant_id, target_id, entry_id)
        REFERENCES queue_entry (tenant_id, target_id, id) ON DELETE CASCADE
);

CREATE INDEX presence_connection_admission_leases
    ON presence_connection (tenant_id, target_id, entry_id, epoch, lease_until);
