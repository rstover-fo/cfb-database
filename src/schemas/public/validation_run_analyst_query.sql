-- Post-deploy health check for public.run_analyst_query (migration 086).
--
-- Run as the migration role. It changes no data or catalog state and is safe to
-- re-run. The RPC leaves the enclosing transaction read-only, so run this file
-- on its own.

DO $health$
DECLARE
    r jsonb;
    rpc pg_catalog.pg_proc%ROWTYPE;
    grantees text[];
BEGIN
    SELECT * INTO STRICT rpc
    FROM pg_catalog.pg_proc
    WHERE oid = 'public.run_analyst_query(text)'::pg_catalog.regprocedure;

    -- Ownership and definer settings.
    IF NOT rpc.prosecdef
       OR pg_catalog.pg_get_userbyid(rpc.proowner) <> 'analyst_query_owner'
       OR rpc.proconfig IS DISTINCT FROM
            ARRAY['search_path=pg_catalog, api, public, pg_temp']
    THEN
        RAISE EXCEPTION 'run_analyst_query definer, owner or search_path is wrong';
    END IF;

    -- Exact ACL: the three API roles, without grant option.
    SELECT array_agg(
               COALESCE(role.rolname::text, 'PUBLIC') || ':' || a.privilege_type
               || CASE WHEN a.is_grantable THEN '*' ELSE '' END
               ORDER BY role.rolname::text COLLATE "C")
    INTO grantees
    FROM pg_catalog.aclexplode(rpc.proacl) a
    LEFT JOIN pg_catalog.pg_roles role ON role.oid = a.grantee;
    IF grantees IS DISTINCT FROM
        ARRAY['anon:EXECUTE', 'authenticated:EXECUTE', 'service_role:EXECUTE']
    THEN
        RAISE EXCEPTION 'unexpected run_analyst_query grants: %', grantees;
    END IF;

    -- Role boundary.
    IF EXISTS (
        SELECT FROM pg_catalog.pg_auth_members m
        JOIN pg_catalog.pg_roles owner ON owner.oid = m.roleid
        WHERE owner.rolname = 'analyst_query_owner'
          AND (m.inherit_option OR m.set_option)
    ) THEN
        RAISE EXCEPTION 'a role can use or assume analyst_query_owner';
    END IF;
    IF pg_catalog.has_schema_privilege('analyst_query_owner', 'public', 'CREATE') THEN
        RAISE EXCEPTION 'analyst_query_owner has CREATE on public';
    END IF;

    -- API grants consumers depend on.
    IF NOT pg_catalog.pg_has_role('anon', 'analyst_ro', 'MEMBER')
       OR NOT pg_catalog.pg_has_role('authenticated', 'analyst_ro', 'MEMBER')
       OR NOT pg_catalog.pg_has_role('service_role', 'analyst_ro', 'MEMBER') THEN
        RAISE EXCEPTION 'PostgREST roles are not analyst_ro members';
    END IF;
    IF NOT pg_catalog.has_schema_privilege('analyst_ro', 'api', 'USAGE')
       OR NOT pg_catalog.has_table_privilege('analyst_ro', 'api.team_elo', 'SELECT') THEN
        RAISE EXCEPTION 'analyst_ro is missing api read grants';
    END IF;
    IF pg_catalog.has_table_privilege('analyst_ro', 'core.games', 'SELECT')
       OR pg_catalog.has_schema_privilege('analyst_ro', 'marts', 'USAGE') THEN
        RAISE EXCEPTION 'analyst_ro can reach beyond the api schema';
    END IF;

    -- Textual rejections.
    BEGIN
        PERFORM public.run_analyst_query('DELETE FROM api.team_elo');
        RAISE EXCEPTION 'DELETE was not rejected';
    EXCEPTION WHEN raise_exception THEN
        IF SQLERRM NOT LIKE '%only SELECT/WITH%' THEN RAISE; END IF;
    END;

    BEGIN
        PERFORM public.run_analyst_query('SELECT 1; SELECT 2');
        RAISE EXCEPTION 'multi-statement was not rejected';
    EXCEPTION WHEN raise_exception THEN
        IF SQLERRM NOT LIKE '%multiple statements%' THEN RAISE; END IF;
    END;

    r := public.run_analyst_query('SELECT current_user AS u');
    IF r <> '[{"u": "analyst_query_owner"}]'::jsonb THEN
        RAISE EXCEPTION 'query did not run as analyst_query_owner: %', r;
    END IF;

    -- A role change is refused.
    BEGIN
        PERFORM public.run_analyst_query('SELECT set_config(''role'', ''anon'', true)');
        RAISE EXCEPTION 'role change was not refused';
    EXCEPTION WHEN insufficient_privilege THEN
        IF SQLERRM NOT LIKE '%security-definer%' THEN RAISE; END IF;
    END;

    -- api-view read, row cap and inner LIMIT.
    r := public.run_analyst_query('SELECT team FROM api.team_elo;');
    IF jsonb_array_length(r) > 200 THEN
        RAISE EXCEPTION 'api.team_elo read returned % rows', jsonb_array_length(r);
    END IF;
    r := public.run_analyst_query('SELECT n FROM generate_series(1, 500) AS s(n)');
    IF jsonb_array_length(r) <> 200 THEN
        RAISE EXCEPTION 'row cap returned % rows', jsonb_array_length(r);
    END IF;
    r := public.run_analyst_query('SELECT n FROM generate_series(1, 500) AS s(n) LIMIT 3');
    IF jsonb_array_length(r) <> 3 THEN
        RAISE EXCEPTION 'inner LIMIT handling returned % rows', jsonb_array_length(r);
    END IF;

    -- Outside the api schema: refused.
    BEGIN
        PERFORM public.run_analyst_query('SELECT id FROM core.games LIMIT 1');
        RAISE EXCEPTION 'core.games read was not blocked';
    EXCEPTION WHEN insufficient_privilege THEN
        NULL;
    END;

    -- Write CTEs cannot nest inside the row-cap wrapper (0A000). View
    -- updatability, permissions and read-only stand behind that.
    BEGIN
        PERFORM public.run_analyst_query(
            'WITH w AS (DELETE FROM api.team_elo RETURNING *) SELECT * FROM w');
        RAISE EXCEPTION 'write CTE (api view) was not blocked';
    EXCEPTION WHEN feature_not_supported OR insufficient_privilege
              OR read_only_sql_transaction OR object_not_in_prerequisite_state THEN
        NULL;
    END;
    BEGIN
        PERFORM public.run_analyst_query(
            'WITH w AS (DELETE FROM core.games RETURNING id) SELECT * FROM w');
        RAISE EXCEPTION 'write CTE (core table) was not blocked';
    EXCEPTION WHEN feature_not_supported OR insufficient_privilege
              OR read_only_sql_transaction THEN
        NULL;
    END;

    RAISE NOTICE 'run_analyst_query health check passed';
END
$health$;
