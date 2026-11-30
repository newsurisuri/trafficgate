CREATE TABLE queue_integrity_scan_cursor
(
    tenant_id    varchar(128) PRIMARY KEY,
    after_target varchar(128) NOT NULL DEFAULT '',
    lease_owner  uuid,
    lease_until  timestamptz,
    updated_at   timestamptz  NOT NULL DEFAULT clock_timestamp(),
    CONSTRAINT queue_integrity_scan_cursor_lease_check CHECK
        ((lease_owner IS NULL AND lease_until IS NULL) OR (lease_owner IS NOT NULL AND lease_until IS NOT NULL))
);

COMMENT
ON TABLE queue_integrity_scan_cursor IS
    'Durable per-tenant cursor and lease for bounded Redis queue integrity scans.';
