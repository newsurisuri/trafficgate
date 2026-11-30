CREATE INDEX waiting_checkpoint_cleanup_scan
    ON waiting_connection_checkpoint (tenant_id, target_id, last_ended_at, entry_id, epoch);
