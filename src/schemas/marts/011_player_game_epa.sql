-- Player EPA attribution per game (rebuilt on stats.play_stats athlete_id)
-- =============================================================================
-- Replaces the previous play_text regex attribution
-- (TRIM(SPLIT_PART(play_text, ' rush '/' pass ', 1))) with CFBD's authoritative
-- athlete-per-play link table stats.play_stats. Each play's EPA (from
-- marts.play_epa) is credited to the athletes CFBD associates with that play,
-- bucketed into a role (passing / rushing / receiving) by stat_type. The
-- attribution itself is computed by src/pipelines/player_game_epa_build.py
-- (current season) and migrations/022 (2014-2025) into
-- analytics.player_game_epa_build; this file only publishes that table.
--
-- OUTPUT GRAIN: (game_id, team, athlete_id, play_category)
-- OUTPUT COLUMNS (all previous columns preserved; ADDS athlete_id):
--   game_id, season, team, player_name, athlete_id, play_category,
--   plays, total_epa, epa_per_play, success_rate, explosive_plays, total_yards
--
-- CATEGORY NAMING (backward compatible): the PREVIOUS mart already emitted the
-- gerund values 'passing' and 'rushing' as play_category (see git history /
-- the platform-wide convention in api.player_season_leaders which uses
-- passing/rushing/receiving). Those literals -- NOT 'pass'/'rush', which are
-- marts.play_epa's *input* play_category -- are what downstream (012,
-- get_player_game_log, cfb-app) reads. We therefore KEEP 'passing'/'rushing'
-- and ADD 'receiving' for the new receiver role.
--
-- =============================================================================
-- stats.play_stats COLUMNS. The stat_type VALUE DOMAIN used in the mapping
-- (in the maintainer) is LIVE-VERIFIED (2026-07-20 presence check against production
-- information_schema: ref.play_stat_types has exactly 26 names). The
-- remaining structural columns are still coded to the loader's yielded shape
-- (src/pipelines/sources/stats.py::play_stats_resource, PK
-- [game_id, play_id, athlete_id, stat_type]); dlt snake_cases the CFBD
-- /plays/stats (PlayStat) fields. If a CREATE fails with "column does not
-- exist", this list is the diff to check against information_schema.columns:
--   game_id      bigint            -> joins marts.play_epa.game_id
--   play_id      varchar           -> joins marts.play_epa.play_id (= core.plays.id)
--   athlete_id   varchar           -> CFBD athleteId (matched to core.roster.id::text)
--   athlete_name varchar           -> CFBD athleteName (surfaced as player_name)
--   stat_type    varchar           -> CFBD statType NAME (matches ref.play_stat_types.name;
--                                      live-verified 26-name domain, 2026-07-20)
--   team         varchar           -> CFBD team/school name (= marts.play_epa.offense
--                                      for offensive players)
--   (unused: season, week, conference, opponent, team_score, opponent_score,
--    drive_id, period, clock__*, yards_to_goal, down, distance, stat)
--
-- DATA DEPTH: stats.play_stats loads ~2014+ (loader year range), while
-- core.plays goes back to 2004. This mart therefore has NO rows before ~2014.
-- The previous regex version covered 2004+; losing pre-2014 player-EPA is the
-- accepted tradeoff (per the Tier 1 analytics-unlock plan) for authoritative,
-- non-fragile attribution.
--
-- =============================================================================
-- STAT_TYPE -> ROLE MAPPING (applied by the maintainer's STAT_TYPE_ROLES and
-- by 022): LIVE-VERIFIED 2026-07-20 via a presence check against production
-- information_schema. ref.play_stat_types has EXACTLY 26 names. The mapping is
-- drawn from that live 26-name catalog:
--   passing (credit the passer):  'Completion', 'Incompletion',
--                                  'Interception Thrown', 'Sack Taken'
--   rushing:                      'Rush'
--   receiving:                    'Reception', 'Target'
-- 'Interception' and 'Sack' (no qualifier) ARE live stat_type names, but the
-- presence check confirms they name the DEFENDER's event (the tackler/
-- intercepting player), not the passer's -- they are deliberately EXCLUDED
-- from this passing mapping rather than included and relied on the guard to
-- filter out.
-- There is no 'Passing Touchdown' / 'Rushing Touchdown' / 'Receiving
-- Touchdown' stat_type in the live catalog. The generic 'Touchdown' stat_type
-- IS live but is deliberately NOT mapped here: scoring plays already carry a
-- Completion/Rush/Reception row (crediting the score via that role), and
-- 'Touchdown' itself is role-ambiguous (it also fires on defensive/special-
-- teams returns), so mapping it risks crediting a return TD to an offensive
-- player.
-- The `ps.team = pe.offense` guard remains as defense-in-depth: only
-- offensive players (passer/rusher/receiver, whose play_stats.team = the
-- play's offense) are ever credited, so a defender-side Sack/Interception row
-- could never leak into an offense's passing EPA even if it were mistakenly
-- added to STAT_TYPE_ROLES.
-- =============================================================================

-- =============================================================================
-- HORIZON POLICY (2026-11-29, Daily run #138): every season lives in
-- analytics.player_game_epa_build and this matview is a plain read of it.
--   * Seasons 2014-2025 were built once by migrations/022_player_epa_staged_build.sql.
--   * The current season is maintained daily, a batch of games per statement,
--     by src/pipelines/player_game_epa_build.py. scripts/refresh_marts.py runs
--     it after marts.play_epa and before refreshing this matview.
--   * There is no season literal to bump each year.
-- Until run #138 this matview also computed the current season live (season
-- >= 2026) at every REFRESH. That one statement grew with the season and hit
-- the 2700 s mart-refresh timeout on 2026-11-29. The attribution rules in the
-- header above are unchanged; they now live in the maintainer, whose
-- STAT_TYPE_ROLES is the single source of the role mapping (equal to 022's).
--
-- Column names, types and order are unchanged. total_yards keeps the numeric
-- type the old UNION ALL resolved to (bigint staging column UNION ALL
-- SUM(bigint)), so consumers see the same row type.
--
-- No SET statement here: mart releases reject file-level GUC changes and run
-- under their own bounded timeouts. The view reads one table, so it no longer
-- needs a long statement_timeout.
-- =============================================================================

-- Prerequisite: the staging table this matview reads. DDL is intentionally
-- duplicated from migrations/022_player_epa_staged_build.sql so this file
-- stands alone in any provisioning order; keep the two definitions in sync.
CREATE TABLE IF NOT EXISTS analytics.player_game_epa_build (
    game_id BIGINT NOT NULL,
    season BIGINT,
    team VARCHAR NOT NULL,
    player_name VARCHAR,
    athlete_id VARCHAR NOT NULL,
    play_category TEXT NOT NULL,
    plays BIGINT,
    total_epa NUMERIC(8, 2),
    epa_per_play NUMERIC(6, 4),
    success_rate NUMERIC(5, 3),
    explosive_plays BIGINT,
    total_yards BIGINT
);
CREATE UNIQUE INDEX IF NOT EXISTS player_game_epa_build_key
    ON analytics.player_game_epa_build (game_id, team, athlete_id, play_category);

-- Maintenance receipts, one row per season the maintainer has run. DDL is
-- intentionally duplicated from RECEIPT_DDL in
-- src/pipelines/player_game_epa_build.py, which creates the table at its first
-- run; tests/test_player_game_epa_build.py keeps the two equal.
CREATE TABLE IF NOT EXISTS analytics.player_game_epa_build_seasons (
    season BIGINT PRIMARY KEY,
    started_at TIMESTAMPTZ NOT NULL,
    completed_at TIMESTAMPTZ,
    games INTEGER,
    batches INTEGER,
    rows_inserted BIGINT
);

-- Release guard: refuse to replace the two-arm definition unless every season
-- that stats.play_stats holds is completely staged. A season is complete when
--   * it has staged rows, and
--   * the maintainer's receipt for it is completed, or it has no receipt and
--     lies in 2014-2025, the fixed range migrations/022 built atomically (one
--     DO block, so it never commits a partial season).
-- Staged rows alone are not enough: the maintainer commits each batch of games
-- separately, so an interrupted first build leaves a season with rows for
-- only its first batches. The maintainer resets the receipt before its first
-- batch and completes it only after the whole season succeeded, so an
-- interrupted run (first or later) leaves completed_at NULL.
-- An empty fixture (both tables empty) builds. The season list walks
-- idx_play_stats_season one value at a time instead of scanning the table.
DO $$
DECLARE
    missing BIGINT[];
    incomplete BIGINT[];
BEGIN
    WITH RECURSIVE play_stat_seasons AS (
        (SELECT season FROM stats.play_stats WHERE season IS NOT NULL
         ORDER BY season LIMIT 1)
        UNION ALL
        SELECT (SELECT ps.season FROM stats.play_stats ps
                WHERE ps.season > s.season ORDER BY ps.season LIMIT 1)
        FROM play_stat_seasons s
        WHERE s.season IS NOT NULL
    )
    SELECT array_agg(s.season ORDER BY s.season) INTO missing
    FROM play_stat_seasons s
    WHERE s.season IS NOT NULL
      AND NOT EXISTS (
          SELECT 1 FROM analytics.player_game_epa_build b WHERE b.season = s.season
      );
    IF missing IS NOT NULL THEN
        RAISE EXCEPTION 'analytics.player_game_epa_build has no rows for season(s) % that stats.play_stats holds: fold them in first (python -m src.pipelines.player_game_epa_build --season <year>), then rerun this release. See docs/warehouse-operations.md.', missing;
    END IF;

    WITH RECURSIVE play_stat_seasons AS (
        (SELECT season FROM stats.play_stats WHERE season IS NOT NULL
         ORDER BY season LIMIT 1)
        UNION ALL
        SELECT (SELECT ps.season FROM stats.play_stats ps
                WHERE ps.season > s.season ORDER BY ps.season LIMIT 1)
        FROM play_stat_seasons s
        WHERE s.season IS NOT NULL
    )
    SELECT array_agg(s.season ORDER BY s.season) INTO incomplete
    FROM play_stat_seasons s
    LEFT JOIN analytics.player_game_epa_build_seasons r ON r.season = s.season
    WHERE s.season IS NOT NULL
      AND CASE
              WHEN r.season IS NOT NULL THEN r.completed_at IS NULL
              ELSE s.season NOT BETWEEN 2014 AND 2025
          END;
    IF incomplete IS NOT NULL THEN
        RAISE EXCEPTION 'analytics.player_game_epa_build has no completed maintenance for season(s) %: a run that stopped after some batches leaves only part of the season staged. Run python -m src.pipelines.player_game_epa_build --season <year> to completion, then rerun this release. See docs/warehouse-operations.md.', incomplete;
    END IF;
END $$;

DROP MATERIALIZED VIEW IF EXISTS marts.player_game_epa CASCADE;

CREATE MATERIALIZED VIEW marts.player_game_epa AS
SELECT
    game_id, season, team, player_name, athlete_id, play_category,
    plays, total_epa, epa_per_play, success_rate, explosive_plays,
    total_yards::NUMERIC AS total_yards
FROM analytics.player_game_epa_build;

-- Unique index: rekeyed on athlete_id (required for REFRESH CONCURRENTLY).
CREATE UNIQUE INDEX ON marts.player_game_epa (game_id, team, athlete_id, play_category);
-- Non-unique name-path index retained for backward-compatible name lookups.
CREATE INDEX ON marts.player_game_epa (player_name, season);
CREATE INDEX ON marts.player_game_epa (team, season);
CREATE INDEX ON marts.player_game_epa (total_epa DESC);

-- Empty-guard: fail loudly at deploy time rather than silently serving an
-- empty player-EPA surface while stats.play_stats has data.
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM marts.player_game_epa)
       AND EXISTS (SELECT 1 FROM stats.play_stats) THEN
        RAISE EXCEPTION 'marts.player_game_epa is empty while stats.play_stats is not: run migrations/022_player_epa_staged_build.sql for 2014-2025 and python -m src.pipelines.player_game_epa_build --season <year> for later seasons, then rerun this release. If staging is populated, the stat_type/team assumptions in the maintainer no longer match the live table (see header comment).';
    END IF;
END $$;
