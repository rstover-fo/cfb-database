-- public.run_analyst_query runs as a dedicated, bounded owner role.
--
-- Defect addressed: the previous definition did not keep caller-supplied SQL
-- confined to the analyst role's privileges.
--
-- Apply through the managed manifests only (warehouse-manifest.json and
-- production-manifest.json), never with an ad hoc file run. The signature,
-- result shape, 200-row cap and API-role EXECUTE grants are unchanged. Inside
-- a query, current_user is analyst_query_owner, which reads what analyst_ro
-- reads. Do not grant analyst_query_owner to any other role.
--
-- The migration role needs ownership rights only while this file runs. It gets
-- them through a membership that is granted and revoked in this transaction.

DO $owner_role$
BEGIN
    IF NOT EXISTS (
        SELECT FROM pg_catalog.pg_roles WHERE rolname = 'analyst_query_owner'
    ) THEN
        CREATE ROLE analyst_query_owner NOLOGIN;
    END IF;
    IF EXISTS (
        SELECT FROM pg_catalog.pg_roles
        WHERE rolname = 'analyst_query_owner'
          AND (rolsuper OR rolcanlogin OR rolcreaterole OR rolcreatedb
               OR rolreplication OR rolbypassrls)
    ) THEN
        RAISE EXCEPTION 'analyst_query_owner must be a bounded NOLOGIN role';
    END IF;
END
$owner_role$;

-- Reads exactly what analyst_ro reads, including future api views.
GRANT analyst_ro TO analyst_query_owner WITH INHERIT TRUE, SET FALSE;

-- Transaction-local bridge; revoked below and asserted gone.
GRANT analyst_query_owner TO service_role WITH INHERIT TRUE, SET TRUE;
GRANT CREATE ON SCHEMA public TO analyst_query_owner;

CREATE OR REPLACE FUNCTION public.run_analyst_query(query_sql text)
RETURNS jsonb
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = pg_catalog, api, public, pg_temp
AS $function$
DECLARE
    cleaned text := btrim(query_sql);
    result jsonb;
BEGIN
    -- Clear errors only; function ownership is the boundary.
    IF cleaned IS NULL OR cleaned !~* '^(select|with)\M' THEN
        RAISE EXCEPTION 'only SELECT/WITH statements are allowed';
    END IF;
    cleaned := regexp_replace(cleaned, ';\s*$', '');
    IF position(';' IN cleaned) > 0 THEN
        RAISE EXCEPTION 'multiple statements are not allowed';
    END IF;

    SET LOCAL transaction_read_only = on;

    -- Always roll the subtransaction back, so settings changed by the query
    -- cannot outlive it. PL/pgSQL variables survive the rollback.
    BEGIN
        -- The row cap sits on an outer wrapper, so an inner LIMIT/OFFSET
        -- still parses. It bounds response size; it is not a security control.
        EXECUTE format(
            'SELECT COALESCE(jsonb_agg(q), ''[]''::jsonb) '
            'FROM (SELECT * FROM (%s) analyst_q LIMIT 200) q',
            cleaned
        ) INTO result;
        RAISE EXCEPTION USING ERRCODE = 'AQ001', MESSAGE = 'analyst query complete';
    EXCEPTION WHEN SQLSTATE 'AQ001' THEN
        NULL;
    END;

    RETURN result;
END;
$function$;

ALTER FUNCTION public.run_analyst_query(text) OWNER TO analyst_query_owner;

-- After the ownership change: the former owner's ACL entry is now the new
-- owner's, and default privileges may have added entries to a new function.
REVOKE ALL ON FUNCTION public.run_analyst_query(text)
    FROM PUBLIC, analyst_ro, analyst_query_owner;
GRANT EXECUTE ON FUNCTION public.run_analyst_query(text)
    TO anon, authenticated, service_role;

REVOKE CREATE ON SCHEMA public FROM analyst_query_owner;
REVOKE analyst_query_owner FROM service_role;

DO $postconditions$
DECLARE
    owner_id oid;
    rpc pg_catalog.pg_proc%ROWTYPE;
BEGIN
    SELECT oid INTO STRICT owner_id
    FROM pg_catalog.pg_roles WHERE rolname = 'analyst_query_owner';
    SELECT * INTO STRICT rpc
    FROM pg_catalog.pg_proc
    WHERE oid = 'public.run_analyst_query(text)'::pg_catalog.regprocedure;

    IF NOT rpc.prosecdef
       OR rpc.proowner <> owner_id
       OR rpc.proconfig IS DISTINCT FROM
            ARRAY['search_path=pg_catalog, api, public, pg_temp']
    THEN
        RAISE EXCEPTION 'run_analyst_query definer, owner or search_path is wrong';
    END IF;

    IF rpc.proacl IS NULL
       OR EXISTS (
            SELECT FROM pg_catalog.aclexplode(rpc.proacl) a
            LEFT JOIN pg_catalog.pg_roles r ON r.oid = a.grantee
            WHERE r.rolname IS NULL
               OR r.rolname NOT IN ('anon', 'authenticated', 'service_role')
               OR a.privilege_type <> 'EXECUTE'
               OR a.is_grantable
       )
       OR (SELECT count(DISTINCT a.grantee)
           FROM pg_catalog.aclexplode(rpc.proacl) a) <> 3
    THEN
        RAISE EXCEPTION 'run_analyst_query EXECUTE grants are wrong';
    END IF;

    -- Only the automatic admin-only edge of the role's creator may remain.
    IF EXISTS (
        SELECT FROM pg_catalog.pg_auth_members m
        JOIN pg_catalog.pg_roles member ON member.oid = m.member
        WHERE m.roleid = owner_id
          AND NOT (member.rolname = current_user AND m.admin_option
                   AND NOT m.inherit_option AND NOT m.set_option)
    ) THEN
        RAISE EXCEPTION 'analyst_query_owner must have no members';
    END IF;

    IF NOT EXISTS (
        SELECT FROM pg_catalog.pg_auth_members m
        JOIN pg_catalog.pg_roles parent ON parent.oid = m.roleid
        WHERE m.member = owner_id AND parent.rolname = 'analyst_ro'
          AND m.inherit_option
    ) OR EXISTS (
        SELECT FROM pg_catalog.pg_auth_members m
        JOIN pg_catalog.pg_roles parent ON parent.oid = m.roleid
        WHERE m.member = owner_id
          AND (parent.rolname <> 'analyst_ro' OR m.set_option OR m.admin_option)
    ) THEN
        RAISE EXCEPTION 'analyst_query_owner must inherit analyst_ro and nothing else';
    END IF;

    IF pg_catalog.has_schema_privilege('analyst_query_owner', 'public', 'CREATE') THEN
        RAISE EXCEPTION 'analyst_query_owner must not have CREATE on public';
    END IF;
END
$postconditions$;

NOTIFY pgrst, 'reload schema';
