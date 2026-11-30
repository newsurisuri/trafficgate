ALTER TABLE target_guard
    ADD COLUMN recovery_requires_recheck boolean NOT NULL DEFAULT false;

CREATE FUNCTION protect_queue_recovery_transition() RETURNS trigger
    LANGUAGE plpgsql AS $$
BEGIN
    IF
OLD.recovery_requires_recheck AND OLD.state = 'RUNNING' AND NEW.state = 'RECOVERING' THEN
        RAISE EXCEPTION 'protected recovery requires a blocked-state recheck' USING ERRCODE = '23514';
END IF;
RETURN NEW;
END;
$$;

CREATE TRIGGER protect_queue_recovery_transition
    BEFORE UPDATE OF state
    ON target_guard
    FOR EACH ROW EXECUTE FUNCTION protect_queue_recovery_transition();
