-- 잠금은 대상 행 잠금 뒤에 취득될 수 있다. 활성화는 대상 행을 잠그지 않아야 한다.
CREATE TABLE tenant_recovery_policy
(
    tenant_id    varchar(128) PRIMARY KEY,
    activated_at timestamptz NOT NULL
);
CREATE TABLE tenant_recovery_policy_audit
(
    id        uuid PRIMARY KEY,
    tenant_id varchar(128) NOT NULL REFERENCES tenant_recovery_policy (tenant_id),
    action    varchar(16)  NOT NULL CHECK (action = 'ACTIVATED'
) ,
    actor varchar(16) NOT NULL CHECK (actor = 'LOCAL_ADMIN'),
    occurred_at timestamptz NOT NULL
);

CREATE FUNCTION activate_tenant_recovery_policy(p_tenant varchar, p_event uuid) RETURNS text
    LANGUAGE plpgsql AS $$
DECLARE
activated timestamptz;
BEGIN
    PERFORM
pg_advisory_xact_lock(hashtextextended('trafficgate:recovery-policy:' || p_tenant, 0));
    IF
EXISTS (SELECT 1 FROM tenant_recovery_policy WHERE tenant_id = p_tenant) THEN
        RETURN 'ALREADY_ACTIVE';
END IF;
    -- MVCC 조회만 사용한다. 이 함수에서 target_guard 행 잠금을 얻으면 역순 잠금이 된다.
    IF
EXISTS (SELECT 1 FROM target_guard WHERE tenant_id = p_tenant AND
        (state = 'RECOVERING' OR (state = 'TIME_BLOCKED' AND clock_previous_state = 'RECOVERING'))) THEN
        RETURN 'RECOVERY_IN_PROGRESS';
END IF;
    activated
:= clock_timestamp();
INSERT INTO tenant_recovery_policy (tenant_id, activated_at)
VALUES (p_tenant, activated);
INSERT INTO tenant_recovery_policy_audit (id, tenant_id, action, actor, occurred_at)
VALUES (p_event, p_tenant, 'ACTIVATED', 'LOCAL_ADMIN', activated);
RETURN 'ACTIVATED';
END;
$$;

CREATE FUNCTION protect_tenant_recovery_transition() RETURNS trigger
    LANGUAGE plpgsql AS $$
BEGIN
    IF
OLD.state = 'RUNNING' AND NEW.state = 'RECOVERING' THEN
        PERFORM pg_advisory_xact_lock(hashtextextended('trafficgate:recovery-policy:' || OLD.tenant_id, 0));
        IF
EXISTS (SELECT 1 FROM tenant_recovery_policy WHERE tenant_id = OLD.tenant_id) THEN
            RAISE EXCEPTION 'tenant recovery requires a blocked-state recheck' USING ERRCODE = '23514';
END IF;
END IF;
RETURN NEW;
END;
$$;
CREATE TRIGGER protect_tenant_recovery_transition
    BEFORE UPDATE OF state
    ON target_guard
    FOR EACH ROW EXECUTE FUNCTION protect_tenant_recovery_transition();
