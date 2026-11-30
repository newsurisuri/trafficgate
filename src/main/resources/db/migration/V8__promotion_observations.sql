ALTER TABLE queue_entry
    ADD COLUMN reserved_at timestamptz;
CREATE INDEX queue_entry_recent_promotions ON queue_entry (tenant_id, target_id, epoch, reserved_at DESC) WHERE reserved_at IS NOT NULL;
