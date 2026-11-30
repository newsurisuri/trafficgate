ALTER TABLE queue_entry
    ADD CONSTRAINT queue_entry_tenant_target_id_unique UNIQUE (tenant_id, target_id, id);

ALTER TABLE queue_outbox
    ADD CONSTRAINT queue_outbox_entry_tenant_fk
        FOREIGN KEY (tenant_id, target_id, entry_id)
            REFERENCES queue_entry (tenant_id, target_id, id);
