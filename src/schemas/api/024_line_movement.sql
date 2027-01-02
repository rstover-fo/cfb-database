-- api.line_movement
-- Thin view over betting.line_snapshots for line-movement history.
-- One row per (game, provider, captured_at) snapshot; pending games only.
--
-- spread combines two columns. dlt stores whole-point spreads in spread (bigint)
-- and half-point spreads in spread__v_double. If both are ever set, the twin
-- wins, because the bigint column cannot hold a half point.
--
-- Production gets this view from migrations/088_line_movement_half_points.sql.
-- Keep the statements in both files the same (tests/test_half_point_spreads.py).
--
-- PostgREST usage:
--   GET /api/line_movement?game_id=eq.401628455&order=provider,captured_at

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
