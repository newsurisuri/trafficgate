CREATE
OR REPLACE FUNCTION activate_tenant_recovery_policy(p_tenant varchar, p_event uuid) RETURNS text
LANGUAGE plpgsql AS $$
DECLARE
activated timestamptz;
BEGIN
    -- 잠금 대기 이후의 최신 커밋을 읽을 수 없는 스냅샷은 허용하지 않는다.
    IF
current_setting('transaction_isolation') <> 'read committed' THEN
        RAISE EXCEPTION 'recovery barrier requires read committed isolation' USING ERRCODE = '23514';
END IF;
    PERFORM
pg_advisory_xact_lock(hashtextextended('trafficgate:recovery-policy:' || p_tenant, 0));
    IF
EXISTS (SELECT 1 FROM tenant_recovery_policy WHERE tenant_id = p_tenant) THEN
        RETURN 'ALREADY_ACTIVE';
END IF;
    -- 대상 행 잠금은 취득하지 않는다. 복구 트랜잭션은 행 잠금을 먼저 얻을 수 있다.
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

CREATE
OR REPLACE FUNCTION protect_tenant_recovery_transition() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    -- 검증된 REDIS_BLOCKED 복구도 활성화 이전에 시작됐다면 활성화가 종료를 기다린다.
    IF
OLD.state <> 'RECOVERING' AND NEW.state = 'RECOVERING' THEN
        IF OLD.state = 'RUNNING' AND current_setting('transaction_isolation') <> 'read committed' THEN
            RAISE EXCEPTION 'direct recovery requires read committed isolation' USING ERRCODE = '23514';
END IF;
        PERFORM
pg_advisory_xact_lock(hashtextextended('trafficgate:recovery-policy:' || OLD.tenant_id, 0));
        IF
OLD.state = 'RUNNING' AND EXISTS (SELECT 1 FROM tenant_recovery_policy WHERE tenant_id = OLD.tenant_id) THEN
            RAISE EXCEPTION 'tenant recovery requires a blocked-state recheck' USING ERRCODE = '23514';
END IF;
END IF;
RETURN NEW;
END;
$$;
