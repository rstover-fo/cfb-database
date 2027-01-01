-- 087: append-only history of the transfer portal.
--
-- recruiting.transfer_portal keeps only the latest value of each row and never
-- drops a row that leaves the feed. These tables keep what CFBD returned, and
-- when. Writer: src/pipelines/utils/portal_history.py.
--
-- Applied path: BOTH src/schemas/production-manifest.json (managed_upgrade) and
-- src/schemas/warehouse-manifest.json. Do not apply with run_migrations.py --file.
-- Private: no API role can read these tables.

CREATE TABLE IF NOT EXISTS recruiting.transfer_portal_checks (
    check_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    season BIGINT NOT NULL,
    fetched_at TIMESTAMPTZ NOT NULL,
    recorded_at TIMESTAMPTZ NOT NULL DEFAULT statement_timestamp(),
    absence_rule TEXT NOT NULL
        CHECK (absence_rule IN ('standard', 'mass', 'not_counted')),
    response_rows INTEGER NOT NULL CHECK (response_rows >= 0),
    invalid_rows INTEGER NOT NULL CHECK (invalid_rows >= 0),
    distinct_entries INTEGER NOT NULL CHECK (distinct_entries >= 0),
    known_entries INTEGER NOT NULL CHECK (known_entries >= 0),
    absent_entries INTEGER NOT NULL CHECK (absent_entries >= 0),
    baseline_count INTEGER NOT NULL CHECK (baseline_count >= 0),
    entered_count INTEGER NOT NULL CHECK (entered_count >= 0),
    changed_count INTEGER NOT NULL CHECK (changed_count >= 0),
    returned_count INTEGER NOT NULL CHECK (returned_count >= 0),
    removed_count INTEGER NOT NULL CHECK (removed_count >= 0),
    pending_absences JSONB NOT NULL DEFAULT '{}'::jsonb
        CHECK (jsonb_typeof(pending_absences) = 'object'),
    CONSTRAINT transfer_portal_checks_season_fetched_key UNIQUE (season, fetched_at),
    CONSTRAINT transfer_portal_checks_rows_check
        CHECK (distinct_entries + invalid_rows <= response_rows),
    CONSTRAINT transfer_portal_checks_removal_check
        CHECK (absence_rule <> 'not_counted' OR removed_count = 0)
);

CREATE TABLE IF NOT EXISTS recruiting.transfer_portal_changes (
    change_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    check_id BIGINT NOT NULL
        REFERENCES recruiting.transfer_portal_checks (check_id),
    season BIGINT NOT NULL,
    entry_key TEXT NOT NULL CHECK (entry_key ~ '^[0-9a-f]{64}$'),
    entry_version INTEGER NOT NULL CHECK (entry_version >= 1),
    change_type TEXT NOT NULL
        CHECK (change_type IN ('baseline', 'entered', 'changed', 'removed', 'returned')),
    changed_fields TEXT[] NOT NULL DEFAULT '{}'::text[],
    observed_at TIMESTAMPTZ NOT NULL,
    absent_since TIMESTAMPTZ,
    first_name TEXT NOT NULL,
    last_name TEXT NOT NULL,
    origin TEXT,
    "position" TEXT,
    destination TEXT,
    transfer_date TIMESTAMPTZ,
    rating NUMERIC,
    stars BIGINT,
    eligibility TEXT,
    entry_hash TEXT NOT NULL CHECK (entry_hash ~ '^[0-9a-f]{64}$'),
    colliding_entries JSONB,
    CONSTRAINT transfer_portal_changes_version_key
        UNIQUE (season, entry_key, entry_version),
    CONSTRAINT transfer_portal_changes_first_version_check
        CHECK ((entry_version = 1) = (change_type IN ('baseline', 'entered'))),
    CONSTRAINT transfer_portal_changes_fields_check
        CHECK (CASE change_type
            WHEN 'changed' THEN cardinality(changed_fields) > 0
            WHEN 'returned' THEN true
            ELSE cardinality(changed_fields) = 0
        END),
    CONSTRAINT transfer_portal_changes_absence_check
        CHECK ((change_type = 'removed') = (absent_since IS NOT NULL)
               AND (absent_since IS NULL OR absent_since < observed_at)),
    CONSTRAINT transfer_portal_changes_collision_check
        CHECK (colliding_entries IS NULL OR (
            CASE WHEN jsonb_typeof(colliding_entries) = 'array'
                THEN jsonb_array_length(colliding_entries) >= 2 ELSE false END))
);

CREATE INDEX IF NOT EXISTS transfer_portal_changes_check_idx
    ON recruiting.transfer_portal_changes (check_id);
CREATE INDEX IF NOT EXISTS transfer_portal_changes_season_observed_idx
    ON recruiting.transfer_portal_changes (season, observed_at);

CREATE OR REPLACE FUNCTION recruiting.reject_portal_history_mutation()
RETURNS trigger
LANGUAGE plpgsql
SET search_path = ''
AS $function$
BEGIN
    RAISE EXCEPTION 'Transfer portal history is append-only; record a new check instead';
END
$function$;

DROP TRIGGER IF EXISTS reject_portal_check_update ON recruiting.transfer_portal_checks;
CREATE TRIGGER reject_portal_check_update
    BEFORE UPDATE OR DELETE ON recruiting.transfer_portal_checks
    FOR EACH ROW EXECUTE FUNCTION recruiting.reject_portal_history_mutation();
DROP TRIGGER IF EXISTS reject_portal_check_truncate ON recruiting.transfer_portal_checks;
CREATE TRIGGER reject_portal_check_truncate
    BEFORE TRUNCATE ON recruiting.transfer_portal_checks
    FOR EACH STATEMENT EXECUTE FUNCTION recruiting.reject_portal_history_mutation();
DROP TRIGGER IF EXISTS reject_portal_change_update ON recruiting.transfer_portal_changes;
CREATE TRIGGER reject_portal_change_update
    BEFORE UPDATE OR DELETE ON recruiting.transfer_portal_changes
    FOR EACH ROW EXECUTE FUNCTION recruiting.reject_portal_history_mutation();
DROP TRIGGER IF EXISTS reject_portal_change_truncate ON recruiting.transfer_portal_changes;
CREATE TRIGGER reject_portal_change_truncate
    BEFORE TRUNCATE ON recruiting.transfer_portal_changes
    FOR EACH STATEMENT EXECUTE FUNCTION recruiting.reject_portal_history_mutation();

COMMENT ON TABLE recruiting.transfer_portal_checks IS
    'Append-only. One row per recorded /player/portal response for a season, including responses with no changes. No row means no check was recorded.';
COMMENT ON COLUMN recruiting.transfer_portal_checks.fetched_at IS
    'When the loader received the CFBD response.';
COMMENT ON COLUMN recruiting.transfer_portal_checks.absence_rule IS
    'How absences were treated: standard, mass (many absences, longer confirmation), or not_counted (empty, invalid or badly incomplete response).';
COMMENT ON COLUMN recruiting.transfer_portal_checks.pending_absences IS
    'Entries absent but not yet confirmed removed: {entry_key: {"since": timestamp, "checks": counted absences}}.';
COMMENT ON TABLE recruiting.transfer_portal_changes IS
    'Append-only. One row per change to a portal entry, holding the full tracked values after the change. Latest state = highest entry_version per (season, entry_key).';
COMMENT ON COLUMN recruiting.transfer_portal_changes.entry_key IS
    'SHA-256 of normalized first name, last name and origin. Not a player ID: a corrected name or origin creates a new key.';
COMMENT ON COLUMN recruiting.transfer_portal_changes.change_type IS
    'baseline = already listed when recording began; entered = first seen later; changed; removed = CFBD stopped listing it, usually a withdrawal; returned = listed again after removal.';
COMMENT ON COLUMN recruiting.transfer_portal_changes.observed_at IS
    'fetched_at of the check that recorded the change. Use this for as-of queries.';
COMMENT ON COLUMN recruiting.transfer_portal_changes.absent_since IS
    'For removed rows, the first counted check that did not list the entry. Values on the row are the last ones seen.';
COMMENT ON COLUMN recruiting.transfer_portal_changes.colliding_entries IS
    'Set when one response held different rows with the same key: all of them. The typed columns then show only one, so treat the entry as ambiguous.';

-- Private objects: remove every ACL entry except the owner's, including PUBLIC
-- and anything inherited from the host's default privileges.
DO $portal_acl$
DECLARE entry record; recipient text;
BEGIN
    FOR entry IN
        SELECT DISTINCT CASE WHEN c.relkind = 'S' THEN 'SEQUENCE' ELSE 'TABLE' END AS object_kind,
            pg_catalog.format('%I.%I', n.nspname, c.relname) AS object_name, acl.grantee
        FROM pg_catalog.pg_class c
        JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
        CROSS JOIN LATERAL pg_catalog.aclexplode(c.relacl) acl
        WHERE n.nspname = 'recruiting'
          AND c.relname IN (
              'transfer_portal_checks', 'transfer_portal_changes',
              'transfer_portal_checks_check_id_seq', 'transfer_portal_changes_change_id_seq'
          )
          AND c.relkind IN ('r', 'S') AND acl.grantee <> c.relowner
        UNION
        SELECT DISTINCT 'FUNCTION',
            pg_catalog.format('%I.%I(%s)', n.nspname, p.proname,
                pg_catalog.pg_get_function_identity_arguments(p.oid)),
            acl.grantee
        FROM pg_catalog.pg_proc p
        JOIN pg_catalog.pg_namespace n ON n.oid = p.pronamespace
        CROSS JOIN LATERAL pg_catalog.aclexplode(
            COALESCE(p.proacl, pg_catalog.acldefault('f', p.proowner))
        ) acl
        WHERE n.nspname = 'recruiting' AND p.proname = 'reject_portal_history_mutation'
          AND acl.grantee <> p.proowner
    LOOP
        recipient := CASE WHEN entry.grantee = 0 THEN 'PUBLIC'
            ELSE pg_catalog.format('%I', pg_catalog.pg_get_userbyid(entry.grantee)) END;
        EXECUTE pg_catalog.format('REVOKE ALL ON %s %s FROM %s',
            entry.object_kind, entry.object_name, recipient);
    END LOOP;
END
$portal_acl$;
