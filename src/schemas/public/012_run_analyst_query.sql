-- public.run_analyst_query is no longer defined by this file.
--
-- It is owned by src/schemas/migrations/086_analyst_query_definer.sql and is
-- changed only through the managed manifests. This stub always raises, so
-- replaying it cannot restore an earlier definition or earlier privileges.

DO $superseded$
BEGIN
    RAISE EXCEPTION '012_run_analyst_query.sql is superseded by migration 086';
END
$superseded$;
