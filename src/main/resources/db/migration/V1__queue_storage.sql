CREATE TABLE target_guard
(
    tenant_id           varchar(128) NOT NULL,
    target_id           varchar(128) NOT NULL,
    state               varchar(16)  NOT NULL DEFAULT 'RUNNING',
    epoch               bigint       NOT NULL DEFAULT 1,
    next_queue_sequence bigint       NOT NULL DEFAULT 0,
    capacity            integer      NOT NULL,
    health_valid_until  timestamptz,
    applied_sequence    bigint       NOT NULL DEFAULT 0,
    PRIMARY KEY (tenant_id, target_id),
    CONSTRAINT target_guard_state_check CHECK (state IN ('RUNNING', 'RECOVERING')),
    CONSTRAINT target_guard_capacity_check CHECK (capacity > 0),
    CONSTRAINT target_guard_epoch_check CHECK (epoch > 0),
    CONSTRAINT target_guard_sequence_check CHECK (next_queue_sequence BETWEEN 0 AND 9007199254740992),
    CONSTRAINT target_guard_applied_sequence_check CHECK (applied_sequence >= 0)
);

CREATE TABLE queue_entry
(
    id             uuid PRIMARY KEY,
    tenant_id      varchar(128) NOT NULL,
    target_id      varchar(128) NOT NULL,
    visitor_id     varchar(128) NOT NULL,
    status         varchar(16)  NOT NULL,
    queue_sequence bigint       NOT NULL,
    epoch          bigint       NOT NULL,
    claim_until    timestamptz,
    claimed_at     timestamptz,
    exchange_until timestamptz,
    active_until   timestamptz,
    CONSTRAINT queue_entry_target_fk FOREIGN KEY (tenant_id, target_id)
        REFERENCES target_guard (tenant_id, target_id),
    CONSTRAINT queue_entry_status_check CHECK (status IN ('WAITING', 'RESERVED', 'ACTIVE', 'RELEASED', 'EXPIRED')),
    CONSTRAINT queue_entry_sequence_check CHECK (queue_sequence BETWEEN 1 AND 9007199254740992),
    CONSTRAINT queue_entry_epoch_check CHECK (epoch > 0),
    CONSTRAINT queue_entry_sequence_unique UNIQUE (tenant_id, target_id, epoch, queue_sequence)
);

CREATE UNIQUE INDEX queue_entry_one_live_visitor
    ON queue_entry (tenant_id, target_id, visitor_id) WHERE status IN ('WAITING', 'RESERVED', 'ACTIVE');

CREATE INDEX queue_entry_waiting_order
    ON queue_entry (tenant_id, target_id, epoch, queue_sequence) WHERE status = 'WAITING';

CREATE TABLE queue_outbox
(
    id                 uuid PRIMARY KEY,
    tenant_id          varchar(128) NOT NULL,
    target_id          varchar(128) NOT NULL,
    epoch              bigint       NOT NULL,
    operation_sequence bigint       NOT NULL,
    entry_id           uuid         NOT NULL,
    operation          varchar(32)  NOT NULL,
    payload_digest     varchar(128) NOT NULL,
    state              varchar(16)  NOT NULL DEFAULT 'PENDING',
    created_at         timestamptz  NOT NULL DEFAULT clock_timestamp(),
    completed_at       timestamptz,
    CONSTRAINT queue_outbox_target_fk FOREIGN KEY (tenant_id, target_id)
        REFERENCES target_guard (tenant_id, target_id),
    CONSTRAINT queue_outbox_epoch_check CHECK (epoch > 0),
    CONSTRAINT queue_outbox_sequence_check CHECK (operation_sequence > 0),
    CONSTRAINT queue_outbox_state_check CHECK (state IN ('PENDING', 'COMPLETED', 'DISCARDED')),
    CONSTRAINT queue_outbox_sequence_unique UNIQUE (tenant_id, target_id, epoch, operation_sequence)
);
