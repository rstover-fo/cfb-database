-- Forecast arena 3 of 3: final scores of playoff games.
-- Read-only, one SELECT. Steps: docs/arena/README.md
-- This shows 2026 results. Do not use them to choose or adjust a model or a prompt.
WITH settings AS (
    SELECT CAST(2026 AS bigint) AS season
)
SELECT DISTINCT
    g.id AS game_id,
    g.away_team,
    g.home_team,
    g.away_points,
    g.home_points,
    CAST(
        jsonb_build_object(
            'type', 'result',
            'body', jsonb_build_object(
                'game_id', g.id,
                'home_team', g.home_team,
                'away_team', g.away_team,
                'home_points', g.home_points,
                'away_points', g.away_points,
                'kickoff',
                to_char(g.start_date AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS"Z"')
            )
        ) AS text
    ) AS import_json
FROM settings s
JOIN core.cfp_games c ON c.season = s.season
JOIN core.games g ON g.id = c.game__id
WHERE g.completed
  AND g.home_points IS NOT NULL
  AND g.away_points IS NOT NULL
  AND g.start_date IS NOT NULL
ORDER BY g.id;
