-- Reproduce the player-game-epa-window mart release in the MANAGED BUILD ONLY.
-- =============================================================================
-- Applied path: src/schemas/warehouse-manifest.json (disposable builds, and so
-- the expected side of the catalog drift check).
--
-- Do NOT add this to production-manifest.json or run it against production.
-- Production gets the same definitions from
-- deploys/mart-releases/player-game-epa-window.json, which checks the dependency
-- closure and preserves owners and grants.
--
-- The SELECT text below is the one in marts/011_player_game_epa.sql and
-- marts/012_player_season_epa.sql, without their release-time guard. See 011 for
-- the semantics. The grants restore what the baseline gives these two views,
-- which DROP ... CASCADE removes.
-- =============================================================================

DROP MATERIALIZED VIEW marts.player_game_epa CASCADE;

CREATE MATERIALIZED VIEW marts.player_game_epa AS
SELECT
    game_id, season, team, player_name, athlete_id, play_category,
    plays, total_epa, epa_per_play, success_rate, explosive_plays, total_yards
FROM analytics.player_game_epa_build
WHERE season <= 2025

UNION ALL

SELECT
    game_id, season, team, player_name, athlete_id, play_category,
    plays, total_epa, epa_per_play, success_rate, explosive_plays, total_yards
FROM (
WITH stat_type_roles (stat_type, play_category) AS (
    VALUES
        ('Completion',           'passing'),
        ('Incompletion',         'passing'),
        ('Interception Thrown',  'passing'),
        ('Sack Taken',           'passing'),
        ('Rush',                 'rushing'),
        ('Reception',            'receiving'),
        ('Target',               'receiving')
),
current_play_stats AS (
    SELECT
        game_id,
        play_id,
        athlete_id,
        team,
        stat_type,
        CASE
            WHEN athlete_id IS NOT NULL
                THEN MAX(athlete_name) OVER (PARTITION BY game_id, athlete_id)
        END AS player_name
    FROM stats.play_stats
    WHERE season >= 2026
),
role_athletes AS (
    SELECT DISTINCT
        ps.game_id,
        ps.play_id,
        ps.athlete_id,
        ps.team,
        r.play_category,
        ps.player_name
    FROM current_play_stats ps
    JOIN stat_type_roles r ON r.stat_type = ps.stat_type
),
role_plays AS (
    SELECT
        pe.game_id,
        pe.season,
        pe.offense AS team,
        ra.athlete_id,
        ra.play_category,
        ra.player_name,
        ra.play_id,
        pe.epa,
        pe.success,
        pe.explosive,
        pe.yards_gained
    FROM role_athletes ra
    JOIN marts.play_epa pe
        ON pe.game_id = ra.game_id
       AND pe.play_id = ra.play_id
    WHERE ra.team = pe.offense
      AND NOT pe.is_garbage_time
      AND pe.season >= 2026
)
SELECT
    rp.game_id,
    rp.season,
    rp.team,
    MAX(rp.player_name) AS player_name,
    rp.athlete_id,
    rp.play_category,
    COUNT(*) AS plays,
    SUM(rp.epa)::NUMERIC(8, 2) AS total_epa,
    AVG(rp.epa)::NUMERIC(6, 4) AS epa_per_play,
    AVG(rp.success)::NUMERIC(5, 3) AS success_rate,
    SUM(rp.explosive) AS explosive_plays,
    SUM(rp.yards_gained) AS total_yards
FROM role_plays rp
GROUP BY rp.game_id, rp.season, rp.team, rp.athlete_id, rp.play_category
HAVING COUNT(*) >= 3
) AS live_current_season;

CREATE UNIQUE INDEX ON marts.player_game_epa (game_id, team, athlete_id, play_category);
CREATE INDEX ON marts.player_game_epa (player_name, season);
CREATE INDEX ON marts.player_game_epa (team, season);
CREATE INDEX ON marts.player_game_epa (total_epa DESC);

CREATE MATERIALIZED VIEW marts.player_season_epa AS
SELECT
    season,
    team,
    MAX(player_name) AS player_name,
    athlete_id,
    play_category,
    COUNT(DISTINCT game_id) AS games,
    SUM(plays) AS total_plays,
    SUM(total_epa)::NUMERIC(8, 2) AS total_epa,
    (SUM(total_epa) / NULLIF(SUM(plays), 0))::NUMERIC(6, 4) AS epa_per_play,
    (SUM(plays * success_rate) / NULLIF(SUM(plays), 0))::NUMERIC(5, 3) AS success_rate,
    SUM(explosive_plays) AS explosive_plays,
    SUM(total_yards) AS total_yards,
    (SUM(plays)::NUMERIC / COUNT(DISTINCT game_id))::NUMERIC(5, 1) AS plays_per_game,
    RANK() OVER (
        PARTITION BY season, play_category
        ORDER BY SUM(total_epa) DESC
    ) AS epa_rank
FROM marts.player_game_epa
GROUP BY season, team, athlete_id, play_category
HAVING SUM(plays) >= 20;

CREATE UNIQUE INDEX ON marts.player_season_epa (season, team, athlete_id, play_category);
CREATE INDEX ON marts.player_season_epa (season, play_category, epa_rank);
CREATE INDEX ON marts.player_season_epa (player_name);
CREATE INDEX ON marts.player_season_epa (total_epa DESC);

GRANT SELECT ON marts.player_game_epa TO anon, authenticated;
GRANT SELECT ON marts.player_season_epa TO anon, authenticated;
