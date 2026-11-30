CREATE TABLE gate_inventory_config
(
    tenant_id  varchar(128) PRIMARY KEY,
    version    bigint      NOT NULL CHECK (version BETWEEN 1 AND 9007199254740991),
    slots      jsonb       NOT NULL CHECK (jsonb_typeof(slots) = 'array' AND jsonb_array_length(slots) <= 50),
    updated_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE TABLE gate_inventory_config_audit
(
    id          uuid PRIMARY KEY,
    tenant_id   varchar(128) NOT NULL REFERENCES gate_inventory_config (tenant_id),
    version     bigint       NOT NULL CHECK (version BETWEEN 1 AND 9007199254740991),
    slots       jsonb        NOT NULL CHECK (jsonb_typeof(slots) = 'array' AND jsonb_array_length(slots) <= 50),
    actor       varchar(16)  NOT NULL CHECK (actor = 'LOCAL_ADMIN'),
    occurred_at timestamptz  NOT NULL,
    UNIQUE (tenant_id, version)
);
