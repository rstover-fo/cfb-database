-- Forecast arena 1 of 3: playoff games, and which forecasts exist for them.
-- Read-only, one SELECT. Shows no scores. Steps: docs/arena/README.md
-- The counts include only forecasts published before kickoff.
WITH settings AS (
    SELECT CAST(2026 AS bigint) AS season, CAST(60 AS integer) AS lock_minutes
),
matchups AS (
    SELECT
        c.round_order,
        c.matchup_order,
        c.round_name,
        c.bowl_name,
        g.id AS game_id,
        g.season,
        g.season_type,
        g.week,
        g.home_team,
        g.away_team,
        g.neutral_site,
        g.start_date,
        COALESCE(g.start_time_tbd, true) AS kickoff_tbd,
        g.start_date - make_interval(mins => s.lock_minutes) AS lock_at,
        CASE
            WHEN g.id IS NULL THEN 'no game yet'
            WHEN g.completed THEN 'finished'
            -- The arena refuses these, and one refused row stops the whole import.
            WHEN COALESCE(g.home_team, '') !~ '\S'
                OR COALESCE(g.away_team, '') !~ '\S'
                OR g.home_team = g.away_team
                THEN 'teams not set'
            WHEN g.week IS NULL
                OR g.season IS DISTINCT FROM s.season
                OR COALESCE(g.season_type, '') NOT IN ('regular', 'postseason')
                THEN 'season or week not set'
            WHEN g.start_date IS NULL THEN 'no kickoff time'
            WHEN COALESCE(g.start_time_tbd, true) THEN 'kickoff not confirmed'
            WHEN statement_timestamp() >= g.start_date - make_interval(mins => s.lock_minutes)
                THEN 'locked'
            ELSE 'open'
        END AS status
    FROM settings s
    JOIN core.cfp_games c ON c.season = s.season
    LEFT JOIN core.games g ON g.id = c.game__id
),
house AS (
    SELECT
        p.game_id,
        COUNT(*) FILTER (WHERE p.model_version = 'elo_v1') AS elo_v1,
        COUNT(*) FILTER (WHERE p.model_version = 'elo_epa_blend_v1') AS elo_epa_blend_v1,
        COUNT(*) FILTER (WHERE p.model_version = 'fitted_v1') AS fitted_v1,
        MAX(p.published_at) AS latest
    FROM predictions.game_predictions p
    JOIN matchups m ON m.game_id = p.game_id
    WHERE p.evaluation_mode = 'published_forecast'
      AND p.published_at < m.start_date
    GROUP BY p.game_id
),
lines AS (
    SELECT
        l.game_id,
        COUNT(DISTINCT l.captured_at) AS captures,
        MAX(l.captured_at) AS latest
    FROM betting.line_snapshots l
    JOIN matchups m ON m.game_id = l.game_id
    WHERE l.captured_at < m.start_date
    GROUP BY l.game_id
)
SELECT
    m.round_name,
    m.bowl_name,
    m.game_id,
    m.away_team,
    m.home_team,
    m.status,
    to_char(m.start_date AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS"Z"') AS kickoff_utc,
    to_char(m.lock_at AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS"Z"') AS lock_utc,
    COALESCE(h.elo_v1, 0) AS elo_v1_forecasts,
    COALESCE(h.elo_epa_blend_v1, 0) AS elo_epa_blend_v1_forecasts,
    COALESCE(h.fitted_v1, 0) AS fitted_v1_forecasts,
    h.latest AS latest_house_forecast,
    COALESCE(b.captures, 0) AS line_captures,
    b.latest AS latest_line_capture,
    EXISTS (
        SELECT 1
        FROM metrics.pregame_win_probability w
        WHERE w.game_id = m.game_id AND w.home_win_probability IS NOT NULL
    ) AS has_cfbd_probability,
    CASE
        WHEN m.status IN ('open', 'kickoff not confirmed') THEN CAST(
            jsonb_build_object(
                'type', 'game',
                'body', jsonb_build_object(
                    'game_id', m.game_id,
                    'season', m.season,
                    'season_type', m.season_type,
                    'week', m.week,
                    'round', m.round_name,
                    'home_team', m.home_team,
                    'away_team', m.away_team,
                    'neutral_site', m.neutral_site,
                    'kickoff',
                    to_char(m.start_date AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS"Z"'),
                    'kickoff_tbd', m.kickoff_tbd
                )
            ) AS text
        )
    END AS import_json
FROM matchups m
LEFT JOIN house h ON h.game_id = m.game_id
LEFT JOIN lines b ON b.game_id = m.game_id
ORDER BY m.round_order, m.matchup_order;
