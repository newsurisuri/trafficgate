CREATE TABLE public_gate_route
(
    tenant_id varchar(128) NOT NULL,
    target_id varchar(128) NOT NULL,
    route_id  uuid         NOT NULL,
    active    boolean      NOT NULL DEFAULT true,
    PRIMARY KEY (tenant_id, target_id, route_id),
    FOREIGN KEY (tenant_id, target_id) REFERENCES target_guard (tenant_id, target_id)
);
