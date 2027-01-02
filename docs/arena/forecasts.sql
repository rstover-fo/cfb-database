-- Forecast arena 2 of 3: current house, CFBD and market forecasts for open playoff games.
-- Read-only, one SELECT. Steps: docs/arena/README.md
-- No rows means no playoff game is open, or nothing has been forecast.
WITH settings AS (
    SELECT CAST(2026 AS bigint) AS season, CAST(60 AS integer) AS lock_minutes
),
open_games AS (
    SELECT DISTINCT g.id AS game_id, g.start_date
    FROM settings s
    JOIN core.cfp_games c ON c.season = s.season
    JOIN core.games g ON g.id = c.game__id
    WHERE NOT COALESCE(g.completed, false)
      AND g.start_time_tbd IS FALSE
      AND g.start_date > statement_timestamp() + make_interval(mins => s.lock_minutes)
      -- The same team, season and week guards as games.sql.
      AND g.home_team ~ '\S'
      AND g.away_team ~ '\S'
      AND g.home_team <> g.away_team
      AND g.week IS NOT NULL
      AND g.season = s.season
      AND g.season_type IN ('regular', 'postseason')
),
house AS (
    SELECT DISTINCT ON (p.game_id, p.model_version)
        p.game_id,
        'house_' || p.model_version AS entrant,
        p.home_team,
        p.home_win_prob,
        p.expected_home_margin AS home_margin,
        jsonb_build_object(
            'prediction_id', p.prediction_id,
            'fit_id', p.fit_id,
            'input_hash', p.input_hash,
            'published_at', p.published_at
        ) AS source
    FROM predictions.game_predictions p
    JOIN open_games o ON o.game_id = p.game_id
    WHERE p.evaluation_mode = 'published_forecast'
      AND p.model_version IN ('elo_v1', 'elo_epa_blend_v1', 'fitted_v1')
    ORDER BY p.game_id, p.model_version, p.published_at DESC, p.prediction_id DESC
),
cfbd AS (
    -- game_id is not unique here: take the row from the newest load.
    SELECT DISTINCT ON (w.game_id)
        w.game_id,
        'cfbd' AS entrant,
        w.home_team,
        ROUND(CAST(w.home_win_probability AS numeric), 6) AS home_win_prob,
        CAST(NULL AS numeric) AS home_margin,
        jsonb_build_object('load_id', w._dlt_load_id) AS source
    FROM metrics.pregame_win_probability w
    JOIN open_games o ON o.game_id = w.game_id
    WHERE w.home_win_probability IS NOT NULL
    ORDER BY w.game_id, w._dlt_load_id DESC, w._dlt_id DESC
),
quotes AS (
    -- Half-point spreads are stored in spread__v_double, whole ones in spread.
    SELECT
        l.game_id,
        l.home_team,
        l.provider,
        l.captured_at,
        l._dlt_id AS row_id,
        COALESCE(l.spread__v_double, CAST(l.spread AS double precision)) AS spread,
        l.home_moneyline,
        l.away_moneyline,
        CASE
            WHEN l.home_moneyline <= -100
                THEN -l.home_moneyline / CAST(100 - l.home_moneyline AS numeric)
            WHEN l.home_moneyline >= 100 THEN 100 / CAST(100 + l.home_moneyline AS numeric)
        END AS home_implied,
        CASE
            WHEN l.away_moneyline <= -100
                THEN -l.away_moneyline / CAST(100 - l.away_moneyline AS numeric)
            WHEN l.away_moneyline >= 100 THEN 100 / CAST(100 + l.away_moneyline AS numeric)
        END AS away_implied
    FROM betting.line_snapshots l
    JOIN open_games o ON o.game_id = l.game_id
    -- DESC would sort a missing capture time first.
    WHERE l.captured_at IS NOT NULL
),
market AS (
    -- All lines from one run share captured_at, so this is the newest run. Within it:
    -- both moneylines and a spread, then both moneylines, then a spread; ties go to
    -- consensus, then the provider name.
    SELECT DISTINCT ON (q.game_id)
        q.game_id,
        'market' AS entrant,
        q.home_team,
        ROUND(q.home_implied / (q.home_implied + q.away_implied), 6) AS home_win_prob,
        ROUND(CAST(-q.spread AS numeric), 2) AS home_margin,
        jsonb_build_object(
            'provider', q.provider,
            'captured_at', q.captured_at,
            'spread', q.spread,
            'home_moneyline', q.home_moneyline,
            'away_moneyline', q.away_moneyline
        ) AS source
    FROM quotes q
    WHERE q.spread IS NOT NULL
       OR (q.home_implied IS NOT NULL AND q.away_implied IS NOT NULL)
    ORDER BY
        q.game_id,
        q.captured_at DESC,
        CASE
            WHEN q.home_implied IS NULL OR q.away_implied IS NULL THEN 2
            WHEN q.spread IS NULL THEN 1
            ELSE 0
        END,
        CASE WHEN q.provider = 'consensus' THEN 0 ELSE 1 END,
        q.provider,
        q.row_id
),
combined AS (
    SELECT * FROM house
    UNION ALL
    SELECT * FROM cfbd
    UNION ALL
    SELECT * FROM market
)
SELECT
    f.game_id,
    f.entrant,
    f.home_team,
    f.home_win_prob,
    f.home_margin,
    f.source,
    CAST(
        jsonb_build_object(
            'type', 'forecast',
            'body', jsonb_build_object(
                'game_id', f.game_id,
                'entrant', f.entrant,
                'home_team', f.home_team,
                'home_win_prob', f.home_win_prob,
                'home_margin', f.home_margin,
                'source', f.source,
                'usage', CAST(NULL AS text),
                'note', CAST(NULL AS text)
            )
        ) AS text
    ) AS import_json
FROM combined f
WHERE f.home_win_prob IS NOT NULL OR f.home_margin IS NOT NULL
ORDER BY f.game_id, f.entrant;
