CREATE INDEX waiting_connection_cleanup_scan
    ON waiting_connection (tenant_id, target_id, lease_until, entry_id, connection_id);
