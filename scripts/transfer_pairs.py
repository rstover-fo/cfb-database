#!/usr/bin/env python3
"""Count players who changed schools and produced at both (read-only).

First slice of the "what travels" study; definitions, limits and the decision
rule are in docs/plans/2027-01-01-what-travels-study.md.

    python scripts/transfer_pairs.py readiness --print-sql   # no database needed
    WAREHOUSE_DB_URL=... python scripts/transfer_pairs.py readiness

Actions: readiness (counts and verdicts), checks (can the inputs be trusted),
pairs (the dataset, one row per player, role and pair of consecutive seasons).
Results go to stdout as CSV.

Only WAREHOUSE_DB_URL is read. The usual fallbacks to SUPABASE_DB_URL and
.dlt/secrets.toml are left out so this never reaches production by default.

The readiness output holds counts only. Production before and after a move must
not be looked at until the study's model is registered.
"""

from __future__ import annotations

import argparse
import csv
import json
import os
import sys
from pathlib import Path
from typing import NamedTuple

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from scripts.bootstrap_warehouse import _redact_error, connect_database  # noqa: E402

DATABASE_ENV = "WAREHOUSE_DB_URL"
STATEMENT_TIMEOUT = "120s"

FIRST_SEASON = 2014  # stats.play_stats, and so player EPA, starts here
DEFAULT_THROUGH_SEASON = 2026


class RoleRule(NamedTuple):
    """Plays needed in each of the two seasons. Only QB and RB decide the verdict."""

    position_group: str
    play_category: str
    low_plays: int
    min_plays: int
    high_plays: int
    decides: bool


ROLE_RULES = (
    RoleRule("QB", "passing", 100, 150, 250, True),
    RoleRule("RB", "rushing", 50, 75, 125, True),
    RoleRule("WR_TE", "receiving", 30, 50, 80, False),
)

# ref.positions is defined in src/schemas/014_positions.sql but is not in the
# production catalog, so the codes are listed here.
POSITION_CODES = (
    ("QB", "QB"),
    ("RB", "RB"),
    ("FB", "RB"),
    ("APB", "RB"),
    ("WR", "WR_TE"),
    ("TE", "WR_TE"),
    ("H", "WR_TE"),
)
UNKNOWN_POSITION_CODES = ("", "?", "ATH")

POWER_CONFERENCES = ("ACC", "Big 12", "Big Ten", "SEC")
PAC12_LAST_POWER_SEASON = 2023
POWER_INDEPENDENTS = ("Notre Dame",)
UPWARD_MOVES = (("G5", "P4"), ("FCS", "P4"), ("FCS", "G5"))

# Readiness limits, fixed before any production count was seen.
MIN_POSITION_TRANSFERS = 150
MIN_MOVE_TRANSFERS = 60
MIN_RECENT_TRANSFERS = 40
RECENT_SEASONS = 2
MIN_TEAM_MOVES = 10
MIN_PROGRAM_TEAMS = 60

# Limits for the checks query.
FIRST_PORTAL_SEASON = 2021
MIN_SAME_ID_SHARE = 0.95
MIN_ROSTER_SHARE = 0.90
MAX_NAME_MISMATCH_SHARE = 0.05
MAX_UNKNOWN_SHARE = 0.10
# Distinct players on one route, all roles. A renamed school normally exceeds this;
# so can a coaching staff that brings players, so "review" means look, not reject.
MAX_SAME_ROUTE = 5
MIN_FCS_COVERAGE = 0.50
P4_TEAM_RANGE = (65, 69)


def _literal(value: str | int | bool) -> str:
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, int):
        return str(value)
    return "'" + value.replace("'", "''") + "'"


def _list(values) -> str:
    return ", ".join(_literal(value) for value in values)


def _rows(rows) -> str:
    return ",\n        ".join(f"({_list(row)})" for row in rows)


def _position_group(column: str) -> str:
    """Group for a raw code: NULL when unknown, OTHER when it is not a listed role."""
    return (
        f"CASE WHEN COALESCE({column}, '') IN ({_list(UNKNOWN_POSITION_CODES)}) THEN NULL "
        "ELSE COALESCE(c.position_group, 'OTHER') END"
    )


def _duplicate_safe_position(column: str) -> str:
    """One group for duplicate rows; CONFLICT when their known groups differ."""
    group = _position_group(column)
    return f"CASE WHEN COUNT(DISTINCT {group}) > 1 THEN 'CONFLICT' ELSE MIN({group}) END"


def _pairs_cte(through_season: int) -> str:
    """WITH clause ending in the ``pairs`` CTE, shared by all three queries."""
    seasons = f"BETWEEN {FIRST_SEASON} AND {through_season}"
    return f"""WITH role_rules (
    position_group, play_category, low_plays, min_plays, high_plays, decides
) AS (
    VALUES
        {_rows(ROLE_RULES)}
),
position_codes (code, position_group) AS (
    VALUES
        {_rows(POSITION_CODES)}
),
roster_rows AS (
    -- Grouped because (id, team, year) is a dlt merge key, not a constraint.
    SELECT
        r.id AS athlete_id,
        r.team,
        r.year AS season,
        {_duplicate_safe_position('r."position"')} AS position_group
    FROM core.roster r
    LEFT JOIN position_codes c ON c.code = r."position"
    WHERE r.year {seasons}
    GROUP BY r.id, r.team, r.year
),
stat_rows AS (
    SELECT
        s.id AS athlete_id,
        s.team,
        s.season,
        {_duplicate_safe_position('s."position"')} AS position_group
    FROM stats.player_success_season s
    LEFT JOIN position_codes c ON c.code = s."position"
    WHERE s.season {seasons}
    GROUP BY s.id, s.team, s.season
),
player_seasons AS (
    SELECT
        e.athlete_id,
        e.season,
        e.play_category,
        e.team,
        e.player_name,
        e.games,
        e.total_plays AS plays,
        e.epa_per_play,
        e.success_rate,
        w.wepa,
        r.athlete_id IS NOT NULL AS on_roster,
        -- Roster first; stats fills an unknown. Known sources that differ conflict.
        CASE
            WHEN r.position_group = 'CONFLICT'
                OR s.position_group = 'CONFLICT'
                OR r.position_group <> s.position_group THEN 'CONFLICT'
            ELSE COALESCE(r.position_group, s.position_group)
        END AS position_group,
        COUNT(*) OVER (
            PARTITION BY e.season, e.athlete_id, e.play_category
        ) AS team_count
    FROM marts.player_season_epa e
    LEFT JOIN roster_rows r
        ON r.athlete_id = e.athlete_id AND r.team = e.team AND r.season = e.season
    LEFT JOIN stat_rows s
        ON s.athlete_id = e.athlete_id AND s.team = e.team AND s.season = e.season
    LEFT JOIN marts.player_wepa_season w
        ON w.athlete_id = e.athlete_id
       AND w.team = e.team
       AND w.season = e.season
       AND w.category = e.play_category
    WHERE e.athlete_id IS NOT NULL
      AND e.season {seasons}
),
team_games AS (
    SELECT g.season, g.home_team AS team, g.home_classification AS classification,
           g.home_conference AS conference
    FROM core.games g
    WHERE g.season {seasons}
    UNION ALL
    SELECT g.season, g.away_team, g.away_classification, g.away_conference
    FROM core.games g
    WHERE g.season {seasons}
),
team_levels AS (
    -- Level in that season. ref.teams holds only current membership.
    SELECT
        t.season,
        t.team,
        t.conference,
        CASE
            WHEN t.classification = 'fbs' AND (
                t.conference IN ({_list(POWER_CONFERENCES)})
                OR (t.conference = 'Pac-12' AND t.season <= {PAC12_LAST_POWER_SEASON})
                OR t.team IN ({_list(POWER_INDEPENDENTS)})
            ) THEN 'P4'
            WHEN t.classification = 'fbs' AND t.conference IS NOT NULL THEN 'G5'
            WHEN t.classification = 'fcs' THEN 'FCS'
            WHEN t.classification IN ('ii', 'iii') THEN 'DII_DIII'
            ELSE 'UNKNOWN'
        END AS level
    FROM (
        SELECT
            season,
            team,
            mode() WITHIN GROUP (ORDER BY classification) AS classification,
            mode() WITHIN GROUP (ORDER BY conference) AS conference
        FROM team_games
        WHERE team IS NOT NULL
        GROUP BY season, team
    ) t
),
candidate_pairs AS (
    -- Consecutive seasons in one role, each played for a single team.
    SELECT
        a.athlete_id,
        rr.position_group,
        rr.play_category,
        rr.low_plays,
        rr.min_plays,
        rr.high_plays,
        rr.decides,
        CASE WHEN a.team = b.team THEN 'stay' ELSE 'transfer' END AS pair_type,
        a.season AS from_season,
        b.season AS to_season,
        a.team AS from_team,
        b.team AS to_team,
        fl.conference AS from_conference,
        tl.conference AS to_conference,
        COALESCE(fl.level, 'UNKNOWN') AS from_level,
        COALESCE(tl.level, 'UNKNOWN') AS to_level,
        a.player_name AS from_name,
        b.player_name AS to_name,
        a.on_roster AND b.on_roster AS on_both_rosters,
        a.plays AS from_plays,
        b.plays AS to_plays,
        LEAST(a.plays, b.plays) AS fewest_plays,
        a.games AS from_games,
        b.games AS to_games,
        a.epa_per_play AS from_epa_per_play,
        b.epa_per_play AS to_epa_per_play,
        a.success_rate AS from_success_rate,
        b.success_rate AS to_success_rate,
        a.wepa AS from_wepa,
        b.wepa AS to_wepa,
        CASE
            WHEN a.position_group IS NULL AND b.position_group IS NULL THEN 'unknown'
            WHEN 'CONFLICT' IN (a.position_group, b.position_group)
                OR a.position_group <> b.position_group THEN 'conflict'
            WHEN COALESCE(b.position_group, a.position_group) = rr.position_group THEN 'match'
            WHEN COALESCE(b.position_group, a.position_group) = 'OTHER' THEN 'unlisted'
            ELSE 'other_role'
        END AS position_status
    FROM player_seasons a
    JOIN player_seasons b
        ON b.athlete_id = a.athlete_id
       AND b.play_category = a.play_category
       AND b.season = a.season + 1
    JOIN role_rules rr ON rr.play_category = a.play_category
    LEFT JOIN team_levels fl ON fl.team = a.team AND fl.season = a.season
    LEFT JOIN team_levels tl ON tl.team = b.team AND tl.season = b.season
    WHERE a.team_count = 1
      AND b.team_count = 1
),
pairs AS (
    SELECT
        cp.*,
        -- NULL when either name is missing or blank.
        NULLIF(LOWER(REGEXP_REPLACE(cp.from_name, '[^A-Za-z]', '', 'g')), '')
            = NULLIF(LOWER(REGEXP_REPLACE(cp.to_name, '[^A-Za-z]', '', 'g')), '') AS names_match,
        cp.fewest_plays >= cp.low_plays
            AND cp.from_level <> 'UNKNOWN' AND cp.to_level <> 'UNKNOWN' AS usable_low,
        cp.fewest_plays >= cp.min_plays
            AND cp.from_level <> 'UNKNOWN' AND cp.to_level <> 'UNKNOWN' AS usable,
        cp.fewest_plays >= cp.high_plays
            AND cp.from_level <> 'UNKNOWN' AND cp.to_level <> 'UNKNOWN' AS usable_high
    FROM candidate_pairs cp
    WHERE cp.position_status = 'match'
)"""


def pairs_sql(through_season: int) -> str:
    """The dataset: movers and stayers, one row per player, role and season pair."""
    return f"""{_pairs_cte(through_season)}
SELECT
    athlete_id, position_group, play_category, pair_type,
    from_season, to_season, from_team, to_team,
    from_conference, to_conference, from_level, to_level,
    from_name, to_name, names_match, on_both_rosters,
    from_plays, to_plays, from_games, to_games,
    from_epa_per_play, to_epa_per_play, from_success_rate, to_success_rate,
    from_wepa, to_wepa, usable_low, usable, usable_high
FROM pairs
ORDER BY position_group, from_season, athlete_id
"""


def readiness_sql(through_season: int) -> str:
    """Counts and verdicts. Never add a production column here."""
    first_recent = through_season - RECENT_SEASONS + 1
    upward = ", ".join(f"({_list(move)})" for move in UPWARD_MOVES)
    return f"""{_pairs_cte(through_season)},
move_counts AS (
    SELECT
        position_group,
        from_level || ' to ' || to_level AS detail,
        (from_level, to_level) IN ({upward}) AS upward,
        COUNT(*) FILTER (WHERE usable_low) AS transfers_low,
        COUNT(*) FILTER (WHERE usable) AS usable_transfers,
        COUNT(*) FILTER (WHERE usable_high) AS transfers_high,
        COUNT(DISTINCT athlete_id) FILTER (WHERE usable) AS distinct_players,
        COUNT(*) FILTER (
            WHERE usable AND from_wepa IS NOT NULL AND to_wepa IS NOT NULL
        ) AS usable_with_wepa,
        COUNT(*) FILTER (WHERE usable AND to_season >= {first_recent}) AS recent_transfers
    FROM pairs
    WHERE pair_type = 'transfer'
    GROUP BY position_group, from_level, to_level
),
position_counts AS (
    -- From role_rules, so a position with no pairs still gets a row.
    SELECT
        rr.position_group,
        rr.decides,
        COUNT(p.athlete_id) AS all_pairs,
        COUNT(*) FILTER (WHERE p.pair_type = 'transfer' AND p.usable_low) AS transfers_low,
        COUNT(*) FILTER (WHERE p.pair_type = 'transfer' AND p.usable) AS usable_transfers,
        COUNT(*) FILTER (WHERE p.pair_type = 'transfer' AND p.usable_high) AS transfers_high,
        COUNT(DISTINCT p.athlete_id) FILTER (
            WHERE p.pair_type = 'transfer' AND p.usable
        ) AS distinct_players,
        COUNT(*) FILTER (
            WHERE p.pair_type = 'transfer' AND p.usable
              AND p.from_wepa IS NOT NULL AND p.to_wepa IS NOT NULL
        ) AS usable_with_wepa,
        COUNT(*) FILTER (WHERE p.pair_type = 'stay' AND p.usable) AS usable_stayers,
        COUNT(*) FILTER (
            WHERE p.pair_type = 'transfer' AND p.usable AND p.to_season >= {first_recent}
        ) AS recent_transfers
    FROM role_rules rr
    LEFT JOIN pairs p ON p.position_group = rr.position_group
    GROUP BY rr.position_group, rr.decides
),
best_upward AS (
    SELECT position_group, MAX(usable_transfers) AS usable_transfers
    FROM move_counts
    WHERE upward
    GROUP BY position_group
),
season_counts AS (
    SELECT
        position_group,
        CAST(to_season AS text) AS detail,
        COUNT(*) FILTER (WHERE usable_low) AS transfers_low,
        COUNT(*) FILTER (WHERE usable) AS usable_transfers,
        COUNT(*) FILTER (WHERE usable_high) AS transfers_high,
        COUNT(DISTINCT athlete_id) FILTER (WHERE usable) AS distinct_players
    FROM pairs
    WHERE pair_type = 'transfer'
    GROUP BY position_group, to_season
),
deciding AS (
    SELECT * FROM pairs WHERE pair_type = 'transfer' AND usable AND decides
),
team_moves AS (
    SELECT team, COUNT(*) AS moves
    FROM (
        SELECT from_team AS team FROM deciding WHERE from_level IN ('P4', 'G5')
        UNION ALL
        SELECT to_team FROM deciding WHERE to_level IN ('P4', 'G5')
    ) m
    GROUP BY team
),
program AS (
    SELECT
        (SELECT COUNT(*) FROM pairs WHERE decides) AS all_pairs,
        (SELECT COUNT(*) FROM deciding) AS usable_transfers,
        (SELECT COUNT(DISTINCT athlete_id) FROM deciding) AS distinct_players,
        (SELECT COUNT(*) FROM team_moves WHERE moves >= {MIN_TEAM_MOVES}) AS teams_ready
),
report AS (
    SELECT
        '1 position' AS section,
        pc.position_group,
        'all moves' AS detail,
        pc.transfers_low,
        pc.usable_transfers,
        pc.transfers_high,
        pc.distinct_players,
        pc.usable_with_wepa,
        pc.usable_stayers,
        pc.recent_transfers,
        CAST(NULL AS bigint) AS teams_ready,
        CASE WHEN pc.decides THEN
            '{MIN_POSITION_TRANSFERS} usable, {MIN_MOVE_TRANSFERS} in one upward move, '
            || '{MIN_RECENT_TRANSFERS} recent'
        END AS required,
        CASE
            WHEN pc.all_pairs = 0 THEN 'UNTESTABLE'
            WHEN NOT pc.decides THEN 'CONTEXT'
            WHEN pc.usable_transfers >= {MIN_POSITION_TRANSFERS}
             AND COALESCE(bu.usable_transfers, 0) >= {MIN_MOVE_TRANSFERS}
             AND pc.recent_transfers >= {MIN_RECENT_TRANSFERS} THEN 'GO'
            ELSE 'STOP'
        END AS verdict
    FROM position_counts pc
    LEFT JOIN best_upward bu ON bu.position_group = pc.position_group
    UNION ALL
    SELECT
        '2 level move', mc.position_group, mc.detail, mc.transfers_low, mc.usable_transfers,
        mc.transfers_high, mc.distinct_players, mc.usable_with_wepa, NULL,
        mc.recent_transfers, NULL, '{MIN_MOVE_TRANSFERS} usable',
        CASE WHEN mc.usable_transfers >= {MIN_MOVE_TRANSFERS} THEN 'ENOUGH' ELSE 'THIN' END
    FROM move_counts mc
    UNION ALL
    SELECT
        '3 arrival season', sc.position_group, sc.detail, sc.transfers_low, sc.usable_transfers,
        sc.transfers_high, sc.distinct_players, NULL, NULL, NULL, NULL, NULL, NULL
    FROM season_counts sc
    UNION ALL
    SELECT
        '4 program', 'QB+RB', 'FBS teams with {MIN_TEAM_MOVES}+ moves', NULL,
        p.usable_transfers, NULL, p.distinct_players, NULL, NULL, NULL, p.teams_ready,
        '{MIN_PROGRAM_TEAMS} teams',
        CASE
            WHEN p.all_pairs = 0 THEN 'UNTESTABLE'
            WHEN p.teams_ready >= {MIN_PROGRAM_TEAMS} THEN 'GO'
            ELSE 'STOP'
        END
    FROM program p
)
SELECT
    section, position_group, detail, transfers_low, usable_transfers, transfers_high,
    distinct_players, usable_with_wepa, usable_stayers, recent_transfers, teams_ready,
    required, verdict
FROM report
ORDER BY section, position_group, detail
"""


def checks_sql(through_season: int) -> str:
    """Whether IDs, rosters, positions, levels and team names can be trusted."""
    p4_low, p4_high = P4_TEAM_RANGE
    return f"""{_pairs_cte(through_season)},
deciding AS (
    SELECT * FROM pairs WHERE pair_type = 'transfer' AND usable AND decides
),
enough_plays AS (
    -- Movers with enough plays, before the position and level tests.
    SELECT * FROM candidate_pairs
    WHERE pair_type = 'transfer' AND decides AND fewest_plays >= min_plays
),
role_seasons AS (
    SELECT ps.*, rr.position_group AS role_group, rr.min_plays
    FROM player_seasons ps
    JOIN role_rules rr ON rr.play_category = ps.play_category
    WHERE rr.decides
),
gap_moves AS (
    -- Left one school, missed a season, then played for another.
    SELECT a.athlete_id
    FROM role_seasons a
    JOIN role_seasons b
        ON b.athlete_id = a.athlete_id
       AND b.play_category = a.play_category
       AND b.season = a.season + 2
    WHERE a.team <> b.team
      AND a.team_count = 1
      AND b.team_count = 1
      AND LEAST(a.plays, b.plays) >= a.min_plays
      -- Both tests together reject a switch of position, as candidate_pairs does.
      AND COALESCE(a.position_group, b.position_group) = a.role_group
      AND COALESCE(b.position_group, a.position_group) = a.role_group
      AND NOT EXISTS (
          SELECT 1
          FROM role_seasons m
          WHERE m.athlete_id = a.athlete_id
            AND m.play_category = a.play_category
            AND m.season = a.season + 1
            AND m.plays >= m.min_plays
      )
),
roster_names AS (
    -- Names that belong to one player on that roster.
    SELECT LOWER(first_name) AS first_name, LOWER(last_name) AS last_name, team, year,
           MIN(id) AS athlete_id
    FROM core.roster
    WHERE year BETWEEN {FIRST_PORTAL_SEASON - 1} AND {through_season}
    GROUP BY LOWER(first_name), LOWER(last_name), team, year
    HAVING COUNT(DISTINCT id) = 1
),
portal_moves AS (
    SELECT DISTINCT LOWER(first_name) AS first_name, LOWER(last_name) AS last_name,
           origin, destination, season
    FROM recruiting.transfer_portal
    WHERE season BETWEEN {FIRST_PORTAL_SEASON} AND {through_season}
      AND origin <> destination
),
portal_ids AS (
    SELECT o.athlete_id = d.athlete_id AS same_id
    FROM portal_moves p
    JOIN roster_names o
        ON o.first_name = p.first_name AND o.last_name = p.last_name
       AND o.team = p.origin AND o.year = p.season - 1
    JOIN roster_names d
        ON d.first_name = p.first_name AND d.last_name = p.last_name
       AND d.team = p.destination AND d.year = p.season
),
p4_counts AS (
    -- Every season, so one with no games counts zero. No rows when no games at all.
    SELECT s.season, COUNT(tl.team) AS teams
    FROM generate_series({FIRST_SEASON}, {through_season}) AS s (season)
    LEFT JOIN team_levels tl ON tl.season = s.season AND tl.level = 'P4'
    WHERE EXISTS (SELECT 1 FROM team_levels)
    GROUP BY s.season
),
fcs_teams AS (
    -- Covered only if someone reaches a role's minimum, which one game rarely allows.
    SELECT
        EXISTS (
            SELECT 1
            FROM player_seasons ps
            JOIN role_rules rr ON rr.play_category = ps.play_category
            WHERE ps.team = tl.team AND ps.season = tl.season AND ps.plays >= rr.min_plays
        ) AS has_epa
    FROM team_levels tl
    WHERE tl.level = 'FCS'
),
routes AS (
    -- Every role and the mart's play floor: a renamed school moves its whole roster.
    SELECT COUNT(DISTINCT athlete_id) AS movers
    FROM candidate_pairs
    WHERE pair_type = 'transfer'
    GROUP BY from_team, to_team, to_season
),
raw (sort, check_name, observed, out_of, use_share, low, high, expected) AS (
    SELECT 1, 'same_id_after_transfer', COUNT(*) FILTER (WHERE same_id), COUNT(*), true,
           CAST({MIN_SAME_ID_SHARE} AS numeric), CAST(NULL AS numeric),
           'share at least {MIN_SAME_ID_SHARE}'
    FROM portal_ids
    UNION ALL
    SELECT 2, 'on_both_rosters', COUNT(*) FILTER (WHERE on_both_rosters), COUNT(*), true,
           {MIN_ROSTER_SHARE}, NULL, 'share at least {MIN_ROSTER_SHARE}'
    FROM deciding
    UNION ALL
    SELECT 3, 'name_changed', COUNT(*) FILTER (WHERE names_match IS NOT TRUE), COUNT(*), true,
           NULL, {MAX_NAME_MISMATCH_SHARE},
           'share at most {MAX_NAME_MISMATCH_SHARE}; a missing name counts'
    FROM deciding
    UNION ALL
    SELECT 4, 'same_route_max', MAX(movers), CAST(NULL AS bigint), false,
           NULL, {MAX_SAME_ROUTE},
           'at most {MAX_SAME_ROUTE}; more suggests a renamed school or a staff move'
    FROM routes
    UNION ALL
    SELECT 5, 'unknown_position', COUNT(*) FILTER (WHERE position_status = 'unknown'),
           COUNT(*) FILTER (WHERE position_status IN ('unknown', 'match')), true,
           NULL, {MAX_UNKNOWN_SHARE}, 'share at most {MAX_UNKNOWN_SHARE}'
    FROM enough_plays
    UNION ALL
    SELECT 6, 'dropped_for_position',
           COUNT(*) FILTER (WHERE position_status IN ('conflict', 'unlisted')), COUNT(*), true,
           NULL, NULL, 'conflicting or unlisted position; left out of the pairs'
    FROM enough_plays
    UNION ALL
    SELECT 7, 'unknown_level',
           COUNT(*) FILTER (WHERE from_level = 'UNKNOWN' OR to_level = 'UNKNOWN'), COUNT(*), true,
           NULL, {MAX_UNKNOWN_SHARE}, 'share at most {MAX_UNKNOWN_SHARE}'
    FROM enough_plays
    WHERE position_status = 'match'
    UNION ALL
    SELECT 8, 'fewest_p4_teams', MIN(teams), NULL, false, {p4_low}, {p4_high},
           '{p4_low} to {p4_high} in every season'
    FROM p4_counts
    UNION ALL
    SELECT 9, 'most_p4_teams', MAX(teams), NULL, false, {p4_low}, {p4_high},
           '{p4_low} to {p4_high} in every season'
    FROM p4_counts
    UNION ALL
    SELECT 10, 'fcs_team_seasons_with_epa', COUNT(*) FILTER (WHERE has_epa), COUNT(*), true,
           {MIN_FCS_COVERAGE}, NULL, 'share at least {MIN_FCS_COVERAGE}, or ignore FCS counts'
    FROM fcs_teams
    UNION ALL
    SELECT 11, 'two_teams_in_one_season',
           COUNT(DISTINCT (athlete_id, season, play_category)) FILTER (WHERE team_count > 1),
           COUNT(DISTINCT (athlete_id, season, play_category)), true, NULL, NULL,
           'left out of the pairs'
    FROM role_seasons
    UNION ALL
    SELECT 12, 'moves_with_a_missed_season', COUNT(*), NULL, false, NULL, NULL,
           'not counted as usable'
    FROM gap_moves
    UNION ALL
    SELECT 13, 'last_season_in_mart', MAX(season), NULL, false,
           {through_season}, {through_season}, 'should be {through_season}'
    FROM player_seasons
),
measured AS (
    SELECT
        raw.*,
        CASE
            WHEN use_share THEN CAST(observed AS numeric) / NULLIF(out_of, 0)
            ELSE observed
        END AS measure
    FROM raw
)
SELECT
    check_name,
    observed,
    out_of,
    CASE WHEN use_share THEN ROUND(measure, 4) END AS share,
    expected,
    CASE
        WHEN measure IS NULL THEN 'untestable'
        WHEN low IS NULL AND high IS NULL THEN 'info'
        WHEN measure < low OR measure > high THEN 'review'
        ELSE 'ok'
    END AS status
FROM measured
ORDER BY sort
"""


QUERIES = {"readiness": readiness_sql, "checks": checks_sql, "pairs": pairs_sql}


def render(action: str, through_season: int = DEFAULT_THROUGH_SEASON) -> str:
    """One complete, pasteable SELECT statement with a header comment."""
    return (
        f"-- what travels: {action}, seasons {FIRST_SEASON}-{through_season}. "
        "Read-only, one SELECT.\n"
        f"-- Generated by: python scripts/transfer_pairs.py {action} --print-sql "
        f"--through-season {through_season}\n"
        "-- Definitions: docs/plans/2027-01-01-what-travels-study.md\n"
        f"{QUERIES[action](through_season).rstrip()};\n"
    )


def fetch(conn, sql: str) -> tuple[list[str], list[tuple]]:
    """Run one query in a read-only transaction."""
    conn.set_session(readonly=True, isolation_level="REPEATABLE READ")
    with conn.cursor() as cur:
        cur.execute(f"SET LOCAL statement_timeout = '{STATEMENT_TIMEOUT}'")
        cur.execute(sql)
        columns = [column[0] for column in cur.description]
        rows = cur.fetchall()
    conn.rollback()
    return columns, rows


def _season(value: str) -> int:
    season = int(value)
    if not FIRST_SEASON < season < 2100:
        raise argparse.ArgumentTypeError(f"must be after {FIRST_SEASON} and before 2100")
    return season


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Count players who changed schools (read-only)")
    parser.add_argument("action", choices=tuple(QUERIES))
    parser.add_argument(
        "--through-season",
        type=_season,
        default=DEFAULT_THROUGH_SEASON,
        help=f"last arrival season (default {DEFAULT_THROUGH_SEASON})",
    )
    parser.add_argument(
        "--print-sql", action="store_true", help="print the query without connecting"
    )
    return parser


def _fail(message: str) -> int:
    print(json.dumps({"error": message}), file=sys.stderr)
    return 1


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    sql = render(args.action, args.through_season)
    if args.print_sql:
        sys.stdout.write(sql)
        return 0

    database_url = os.environ.get(DATABASE_ENV)
    if not database_url:
        return _fail(f"{DATABASE_ENV} is required; no other credential source is used")

    conn = None
    try:
        conn = connect_database(database_url)
        columns, rows = fetch(conn, sql)
    except Exception as exc:
        return _fail(_redact_error(exc, database_url))
    finally:
        if conn is not None:
            conn.close()

    writer = csv.writer(sys.stdout, lineterminator="\n")
    writer.writerow(columns)
    writer.writerows(rows)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
