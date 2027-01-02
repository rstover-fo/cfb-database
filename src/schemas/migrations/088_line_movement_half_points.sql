-- 088: api.line_movement shows half-point spreads.
--
-- dlt stores whole-point spreads in betting.line_snapshots.spread (bigint) and
-- half-point spreads in spread__v_double. The view read only the first, so most
-- lines had a NULL spread. Its spread column changes from bigint to double
-- precision. Column names, column order, grain and readers are unchanged.
--
-- Applied path: BOTH src/schemas/production-manifest.json (managed_upgrade) and
-- src/schemas/warehouse-manifest.json. Do not apply with run_migrations.py --file.
-- Owner-rights view: do not set security_invoker.
-- Immutable once applied. Keep the statements the same as
-- src/schemas/api/024_line_movement.sql until a later migration replaces this view.

-- CREATE OR REPLACE cannot change a column's type. No CASCADE: an unknown
-- dependent should stop the change.
DROP VIEW IF EXISTS api.line_movement;

CREATE VIEW api.line_movement AS
SELECT
    captured_at,
    game_id,
    season,
    week,
    home_team,
    away_team,
    provider,
    COALESCE(spread__v_double, CAST(spread AS double precision)) AS spread,
    formatted_spread,
    over_under,
    home_moneyline,
    away_moneyline,
    line_hash
FROM betting.line_snapshots
ORDER BY game_id, provider, captured_at;

COMMENT ON VIEW api.line_movement IS
'Betting line movement history from append-only daily snapshots of pending games. '
'spread is the home team''s line in points, including half points; negative means the home team is favored. '
'line_hash lets consumers detect no-movement streaks between captures.';

-- DROP removes the grants, so they are part of the definition.
GRANT SELECT ON api.line_movement TO anon, authenticated;

DO $grants$
BEGIN
    IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'analyst_ro') THEN
        GRANT SELECT ON api.line_movement TO analyst_ro;
    END IF;
END
$grants$;

NOTIFY pgrst, 'reload schema';
