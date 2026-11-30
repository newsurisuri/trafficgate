ALTER TABLE target_guard
    ADD COLUMN use_seconds integer NOT NULL DEFAULT 1800 CHECK (use_seconds BETWEEN 1 AND 86400);
ALTER TABLE queue_entry
    ADD COLUMN code_hash varchar(64), ADD COLUMN code_ciphertext text,
    ADD COLUMN claim_key_hash varchar(64), ADD COLUMN exchange_key_hash varchar(64),
    ADD COLUMN exchange_service_id varchar(128), ADD COLUMN exchange_result_until timestamptz;
CREATE UNIQUE INDEX queue_entry_code_hash_unique ON queue_entry (tenant_id, target_id, code_hash) WHERE code_hash IS NOT NULL;
CREATE INDEX queue_entry_deadline ON queue_entry (tenant_id, target_id, epoch, status) WHERE status IN ('RESERVED', 'ACTIVE');
CREATE TABLE target_service_key
(
    tenant_id   varchar(128) NOT NULL,
    target_id   varchar(128) NOT NULL,
    service_id  varchar(128) NOT NULL,
    key_id      varchar(128) NOT NULL,
    secret_hash varchar(64)  NOT NULL,
    active      boolean      NOT NULL DEFAULT true,
    PRIMARY KEY (tenant_id, target_id, key_id),
    FOREIGN KEY (tenant_id, target_id) REFERENCES target_guard (tenant_id, target_id)
);
