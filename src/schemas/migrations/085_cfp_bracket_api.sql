-- 085: College Football Playoff views for consumers.
-- Numbered above 075-084 on purpose: sibling branches add 075/076 in parallel.
-- =============================================================================
-- Applied path: BOTH src/schemas/production-manifest.json (managed_upgrade) and
-- src/schemas/warehouse-manifest.json (disposable builds, and so the expected
-- side of the catalog drift check). Do not apply with run_migrations.py --file:
-- that bypasses the ledger.
--
-- Owner-rights views, like every other api view. Do not set security_invoker.
-- This file is immutable once applied; change the views in a later migration.
-- =============================================================================

-- Grain: one row per (season, matchup_id).
CREATE OR REPLACE VIEW api.cfp_bracket AS
WITH brackets AS (
    -- season is not unique in the table; the latest load wins.
    SELECT DISTINCT ON (season) season, team_count, format
    FROM core.cfp_bracket
    ORDER BY season, _dlt_load_id DESC, _dlt_id DESC
),
slot_rows AS (
    -- One whole row per slot, so a repeated position cannot mix two teams'
    -- columns. The first in provider order wins.
    SELECT DISTINCT ON (_dlt_parent_id, "position") *
    FROM core.cfp_games__slots
    ORDER BY _dlt_parent_id, "position", _dlt_list_idx, _dlt_id
),
slots AS (
    -- One row per matchup, so a missing slot can never drop a matchup. Each
    -- filtered MAX sees at most one row.
    SELECT
        s._dlt_parent_id,
        MAX(s.seed) FILTER (WHERE s."position" = 1) AS team1_seed,
        MAX(s.participant__id) FILTER (WHERE s."position" = 1) AS team1_id,
        MAX(s.participant__school) FILTER (WHERE s."position" = 1) AS team1,
        MAX(s.participant__conference) FILTER (WHERE s."position" = 1) AS team1_conference,
        MAX(s.source__matchup_id) FILTER (WHERE s."position" = 1) AS team1_from_matchup_id,
        MAX(s.source__bracket_slot) FILTER (WHERE s."position" = 1) AS team1_from_slot,
        MAX(s.seed) FILTER (WHERE s."position" = 2) AS team2_seed,
        MAX(s.participant__id) FILTER (WHERE s."position" = 2) AS team2_id,
        MAX(s.participant__school) FILTER (WHERE s."position" = 2) AS team2,
        MAX(s.participant__conference) FILTER (WHERE s."position" = 2) AS team2_conference,
        MAX(s.source__matchup_id) FILTER (WHERE s."position" = 2) AS team2_from_matchup_id,
        MAX(s.source__bracket_slot) FILTER (WHERE s."position" = 2) AS team2_from_slot
    FROM slot_rows s
    GROUP BY s._dlt_parent_id
),
matchups AS (
    SELECT
        g.season,
        b.team_count,
        b.format AS provider_format,
        g.id AS matchup_id,
        g.bracket_slot,
        g.round,
        g.round_name,
        g.round_order,
        g.matchup_order,
        g.bowl_name,
        COALESCE(g.game__start_date, g.start_date) AS start_date,
        g.game__venue AS venue,
        g.game__id AS game_id,
        g.game__home_team__id AS home_team_id,
        g.game__completed AS completed,
        s.team1_seed,
        s.team1_id,
        s.team1,
        s.team1_conference,
        s.team1_from_matchup_id,
        s.team1_from_slot,
        s.team2_seed,
        s.team2_id,
        s.team2,
        s.team2_conference,
        s.team2_from_matchup_id,
        s.team2_from_slot,
        -- Slot position is bracket order, not home/away: match on team id.
        CASE s.team1_id
            WHEN g.game__home_team__id THEN g.game__home_points
            WHEN g.game__away_team__id THEN g.game__away_points
        END AS team1_points,
        CASE s.team2_id
            WHEN g.game__home_team__id THEN g.game__home_points
            WHEN g.game__away_team__id THEN g.game__away_points
        END AS team2_points,
        g.advances_to__matchup_id AS advances_to_matchup_id,
        g.advances_to__bracket_slot AS advances_to_slot,
        g.advances_to__position AS advances_to_position
    FROM core.cfp_games g
    LEFT JOIN brackets b ON b.season = g.season
    LEFT JOIN slots s ON s._dlt_parent_id = g._dlt_id
)
SELECT
    m.season,
    m.team_count::text || '-team' AS bracket_format,
    m.team_count,
    m.provider_format,
    m.matchup_id,
    m.bracket_slot,
    m.round,
    m.round_name,
    m.round_order,
    m.matchup_order,
    m.bowl_name,
    m.start_date,
    m.venue,
    m.game_id,
    m.home_team_id,
    m.completed,
    m.team1_seed,
    m.team1_id,
    m.team1,
    m.team1_conference,
    m.team1_points,
    m.team1_from_matchup_id,
    m.team1_from_slot,
    m.team2_seed,
    m.team2_id,
    m.team2,
    m.team2_conference,
    m.team2_points,
    m.team2_from_matchup_id,
    m.team2_from_slot,
    CASE
        WHEN m.completed AND m.team1_points > m.team2_points THEN m.team1_id
        WHEN m.completed AND m.team2_points > m.team1_points THEN m.team2_id
    END AS winner_team_id,
    CASE
        WHEN m.completed AND m.team1_points > m.team2_points THEN m.team1
        WHEN m.completed AND m.team2_points > m.team1_points THEN m.team2
    END AS winner,
    m.advances_to_matchup_id,
    m.advances_to_slot,
    m.advances_to_position
FROM matchups m;

COMMENT ON VIEW api.cfp_bracket IS 'College Football Playoff bracket, 2014+. One row per (season, matchup_id). bracket_format is ''4-team'' or ''12-team'', from the provider team count; NULL if the season''s bracket document is not loaded. team1/team2 are bracket positions, NOT home/away: see home_team_id. An undecided slot has NULL team columns; team1_from_slot/team2_from_slot name the matchup that fills it. winner is NULL unless completed is true and the scores differ; completed is NULL when no game is linked yet. advances_to_* is NULL for the championship. First-round byes have no matchup row: see api.cfp_participants.first_round_bye.';

-- Grain: one row per (season, team_id).
CREATE OR REPLACE VIEW api.cfp_participants AS
SELECT
    p.season,
    b.team_count::text || '-team' AS bracket_format,
    b.team_count,
    b.format AS provider_format,
    p.team__id AS team_id,
    p.team__school AS team,
    p.team__conference AS conference,
    p.seed,
    p.committee_rank,
    p.bid_type,
    p.qualification_reason,
    p.conference_champion,
    p.qualifying_conference,
    p.first_round_bye,
    p.outcome,
    p.eliminated_round,
    p.team__id = b.champion__id AS is_champion
FROM core.cfp_participants p
LEFT JOIN (
    -- Same one-row-per-season rule as api.cfp_bracket.
    SELECT DISTINCT ON (season) season, team_count, format, champion__id
    FROM core.cfp_bracket
    ORDER BY season, _dlt_load_id DESC, _dlt_id DESC
) b ON b.season = p.season;

COMMENT ON VIEW api.cfp_participants IS 'College Football Playoff field, 2014+. One row per (season, team_id). seed is the bracket seed; committee_rank is the selection committee ranking, and the two can differ. outcome, eliminated_round and bid_type are provider values passed through. eliminated_round is NULL for a team not eliminated. is_champion is NULL until a champion is recorded.';

GRANT SELECT ON api.cfp_bracket TO anon, authenticated, analyst_ro;
GRANT SELECT ON api.cfp_participants TO anon, authenticated, analyst_ro;
