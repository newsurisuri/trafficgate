CREATE TABLE gate_database_fence_audit
(
    id          bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    legacy_role name        NOT NULL,
    fenced_at   timestamptz NOT NULL,
    fenced_by   name        NOT NULL
);

CREATE INDEX gate_database_fence_audit_role_time_idx
    ON gate_database_fence_audit (legacy_role, fenced_at DESC);

/*
 * 구형 Gate 자격 증명에서 target_guard 쓰기를 제거한다. 이 함수는 테이블
 * 소유자(마이그레이션 역할)가 명시적으로 호출하는 배포 작업이며 애플리케이션
 * 런타임에는 실행 권한을 주지 않는다.
 */
CREATE FUNCTION fence_legacy_gate_role(p_legacy_role text) RETURNS timestamptz
    LANGUAGE plpgsql
SET search_path = pg_catalog, public
AS $$
DECLARE
legacy_oid oid;
    legacy_name
name;
    guard_oid
oid := 'public.target_guard'::regclass;
    guard_owner
oid;
    fenced_time
timestamptz;
    inherited_role
name;
    guard_columns
text;
BEGIN
SELECT oid, rolname
INTO legacy_oid, legacy_name
FROM pg_roles
WHERE rolname = p_legacy_role;
IF
legacy_oid IS NULL THEN
        RAISE EXCEPTION 'legacy Gate role does not exist' USING ERRCODE = '42704';
END IF;

SELECT relowner
INTO guard_owner
FROM pg_class
WHERE oid = guard_oid;
IF
legacy_name = current_user
       OR (SELECT rolsuper FROM pg_roles WHERE oid = legacy_oid)
       OR pg_has_role(legacy_oid, guard_owner, 'MEMBER') THEN
        RAISE EXCEPTION 'legacy Gate role is privileged or owns target_guard'
            USING ERRCODE = '42501';
END IF;

SELECT string_agg(format('%I', attname), ', ' ORDER BY attnum)
INTO guard_columns
FROM pg_attribute
WHERE attrelid = guard_oid
  AND attnum > 0
  AND NOT attisdropped;

/* PUBLIC column ACLs apply to every role and survive a table-level REVOKE. */
EXECUTE 'REVOKE INSERT, UPDATE, DELETE, TRUNCATE, REFERENCES, TRIGGER '
    || 'ON TABLE public.target_guard FROM PUBLIC';
IF
guard_columns IS NOT NULL THEN
        EXECUTE format('REVOKE INSERT (%1$s), UPDATE (%1$s), REFERENCES (%1$s) '
                    || 'ON TABLE public.target_guard FROM PUBLIC', guard_columns);
EXECUTE format('REVOKE ALL PRIVILEGES (%1$s) '
                   || 'ON TABLE public.target_guard FROM %2$I', guard_columns, legacy_name);
END IF;

EXECUTE format('REVOKE ALL PRIVILEGES ON TABLE public.target_guard FROM %I', legacy_name);
EXECUTE format('GRANT SELECT ON TABLE public.target_guard TO %I', legacy_name);

/* NOINHERIT 멤버십도 SET ROLE로 우회할 수 있으므로 권한을 가진 상위 역할을 거부한다. */
SELECT candidate.rolname
INTO inherited_role
FROM pg_roles candidate
WHERE candidate.oid <> legacy_oid
  AND pg_has_role(legacy_oid, candidate.oid, 'MEMBER')
  AND (candidate.rolsuper
    OR has_table_privilege(candidate.oid, guard_oid, 'INSERT')
    OR has_table_privilege(candidate.oid, guard_oid, 'UPDATE')
    OR has_table_privilege(candidate.oid, guard_oid, 'DELETE')
    OR has_table_privilege(candidate.oid, guard_oid, 'TRUNCATE')
    OR has_table_privilege(candidate.oid, guard_oid, 'REFERENCES')
    OR has_table_privilege(candidate.oid, guard_oid, 'TRIGGER')
    OR EXISTS (SELECT 1
               FROM pg_attribute a
               WHERE a.attrelid = guard_oid
                 AND a.attnum > 0
                 AND NOT a.attisdropped
                 AND (has_column_privilege(candidate.oid, guard_oid, a.attname, 'INSERT')
                   OR has_column_privilege(candidate.oid, guard_oid, a.attname, 'UPDATE')
                   OR has_column_privilege(candidate.oid, guard_oid, a.attname, 'REFERENCES'))))
    LIMIT 1;

IF
inherited_role IS NOT NULL
       OR has_table_privilege(legacy_oid, guard_oid, 'INSERT')
       OR has_table_privilege(legacy_oid, guard_oid, 'UPDATE')
       OR has_table_privilege(legacy_oid, guard_oid, 'DELETE')
       OR has_table_privilege(legacy_oid, guard_oid, 'TRUNCATE')
       OR has_table_privilege(legacy_oid, guard_oid, 'REFERENCES')
       OR has_table_privilege(legacy_oid, guard_oid, 'TRIGGER')
       OR EXISTS (
            SELECT 1 FROM pg_attribute a
             WHERE a.attrelid = guard_oid AND a.attnum > 0 AND NOT a.attisdropped
               AND (has_column_privilege(legacy_oid, guard_oid, a.attname, 'INSERT')
                 OR has_column_privilege(legacy_oid, guard_oid, a.attname, 'UPDATE')
                 OR has_column_privilege(legacy_oid, guard_oid, a.attname, 'REFERENCES'))
       ) THEN
        RAISE EXCEPTION 'legacy Gate role still has a target_guard write path through role %',
            COALESCE(inherited_role::text, legacy_name::text) USING ERRCODE = '42501';
END IF;

    fenced_time
:= clock_timestamp();
INSERT INTO public.gate_database_fence_audit (legacy_role, fenced_at, fenced_by)
VALUES (legacy_name, fenced_time, session_user);
RETURN fenced_time;
END;
$$;

REVOKE ALL ON FUNCTION fence_legacy_gate_role(text) FROM PUBLIC;

COMMENT
ON FUNCTION fence_legacy_gate_role(text) IS
    'Revokes target_guard table and column writes from PUBLIC and a retired Gate role, then rejects inherited table or column writes.';
