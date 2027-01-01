#!/usr/bin/env python3
"""List games in which a team's regular quarterback did not appear (read-only).

"Did not appear" means no recorded play or box-score entry. It says nothing about
why. Definitions and limits are in docs/plans/2027-01-01-did-not-appear-study.md.

    python scripts/did_not_appear.py flags --season 2023 --print-sql   # no database needed
    WAREHOUSE_DB_URL=... python scripts/did_not_appear.py flags --season 2023

Actions: checks (can the inputs be trusted), flags (one row per player and missed
game), reports (which official PDFs are archived), agreement and agreement-detail
(flags against a transcribed report CSV). Results go to stdout as CSV.

Only WAREHOUSE_DB_URL is read. The usual fallbacks to SUPABASE_DB_URL and
.dlt/secrets.toml are left out so this never reaches production by default.

A flag is known only after the game. Columns named later_* and full_season_* use
later games and must never feed a pregame model.
"""

from __future__ import annotations

import argparse
import csv
import json
import os
import sys
from datetime import date
from pathlib import Path
from typing import NamedTuple

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from scripts.bootstrap_warehouse import _redact_error, connect_database  # noqa: E402

DATABASE_ENV = "WAREHOUSE_DB_URL"
STATEMENT_TIMEOUT = "120s"
LABEL = "did not appear"

FIRST_SEASON = 2014  # stats.play_stats starts here
DEFAULT_SEASON = 2023  # the only season with a proven official report

DROPBACK_STATS = ("Completion", "Incompletion", "Interception Thrown", "Sack Taken")
RUSH_STATS = ("Rush",)
ESPN_ROLES = (
    "passer",
    "rusher",
    "receiver",
    "fumbler",
    "scorer",
    "pat_passer",
    "punter",
    "tackler",
    "recoverer",
    "penalized",
)

# Was the team's game loaded?
MIN_TEAM_PLAYS = 30  # dropbacks plus rushes in play_stats; a full game has about 65
MIN_BOX_PLAYERS = 5

# Who is a regular?
LOOKBACK_APPEARANCES = 4
MIN_LED_GAMES = 2
MIN_ROLE_SHARE = 0.50
MIN_WINDOW_DROPBACKS = 10  # low enough for option offenses

# Confidence: one point each for a strong role, a longer record, and both sources.
STRONG_ROLE_SHARE = 0.65  # three full games and an early exit still pass
STRONG_LED_GAMES = 3
BLOWOUT_WIN_MARGIN = 28

# Limits for the checks and agreement queries, fixed before any result was seen.
MIN_COVERAGE = 0.95
MIN_LEADERS_IN_BOX = 0.99
MIN_HIGH_AGREEMENT = 0.80
MIN_REVIEWED_FLAGS = 20
MAX_OUT_BUT_APPEARED = 0.05

REPORT_COLUMNS = ("game_date", "team", "player_name", "status")
NONE_LISTED = "none_listed"  # the report was read and names no quarterback for this team
REPORT_STATUSES = ("out", "doubtful", "questionable", "probable", NONE_LISTED)


class ReportRow(NamedTuple):
    game_date: date
    team: str
    player_name: str | None
    status: str


def _literal(value: str | date | None) -> str:
    if value is None:
        return "CAST(NULL AS text)"
    if isinstance(value, date):
        return f"CAST('{value.isoformat()}' AS date)"
    return "'" + value.replace("'", "''") + "'"


def _list(values) -> str:
    return ", ".join(_literal(value) for value in values)


def _name_words(expression: str) -> str:
    """Lower-case words without punctuation, one space apart."""
    return (
        f"BTRIM(REGEXP_REPLACE(REGEXP_REPLACE(LOWER(COALESCE({expression}, '')), "
        "'[^a-z[:space:]]', '', 'g'), '[[:space:]]+', ' ', 'g'))"
    )


def _without_suffix(words: str) -> str:
    """Drop a generational suffix, only at the end of a full or last name."""
    return f"REGEXP_REPLACE({words}, ' (jr|sr|ii|iii|iv)$', '')"


def _joined(words: str) -> str:
    return f"REPLACE({words}, ' ', '')"


def _base_cte(season: int) -> str:
    """WITH clause ending in the ``flags`` CTE, shared by every detection query."""
    espn_ids = ", ".join(f"(p.{role}_player_id)" for role in ESPN_ROLES)
    return f"""WITH season_games AS (
    SELECT
        g.id AS game_id,
        g.season,
        g.season_type,
        g.week,
        CASE WHEN g.season_type = 'postseason' THEN 100 + g.week ELSE g.week END AS week_index,
        g.start_date,
        CAST(g.start_date AT TIME ZONE 'America/New_York' AS date) AS game_date,
        g.home_team, g.home_conference, g.home_classification, g.home_points,
        g.away_team, g.away_conference, g.away_classification, g.away_points
    FROM core.games g
    WHERE g.season = {season}
      AND g.season_type IN ('regular', 'postseason')
      AND g.completed
      AND g.home_points IS NOT NULL
      AND g.away_points IS NOT NULL
      AND g.start_date IS NOT NULL
),
team_games AS (
    -- FBS sides only: lower-division play data is not reliably published.
    SELECT game_id, season, season_type, week, week_index, start_date, game_date,
           home_team AS team, home_conference AS conference, away_team AS opponent,
           home_points - away_points AS margin
    FROM season_games
    WHERE home_classification = 'fbs'
    UNION ALL
    SELECT game_id, season, season_type, week, week_index, start_date, game_date,
           away_team, away_conference, home_team,
           away_points - home_points
    FROM season_games
    WHERE away_classification = 'fbs'
),
play_roles AS (
    -- A negative athlete_id is a team, not a person.
    SELECT
        s.game_id,
        s.team,
        s.athlete_id,
        MAX(s.athlete_name) AS player_name,
        COUNT(DISTINCT s.play_id) FILTER (
            WHERE s.stat_type IN ({_list(DROPBACK_STATS)})
        ) AS dropbacks,
        COUNT(DISTINCT s.play_id) FILTER (
            WHERE s.stat_type IN ({_list(RUSH_STATS)})
        ) AS rushes
    FROM stats.play_stats s
    JOIN season_games g ON g.game_id = s.game_id
    WHERE s.season = {season}
      AND s.athlete_id ~ '^[0-9]+$'
    GROUP BY s.game_id, s.team, s.athlete_id
),
box_roles AS (
    SELECT
        b.game_id,
        b.team,
        b.player_id AS athlete_id,
        MAX(b.player_name) AS player_name,
        COALESCE(MAX(
            CASE
                WHEN b.category = 'passing' AND b.stat_type = 'C/ATT'
                    AND b.stat ~ '^[0-9]+/[0-9]+$'
                THEN CAST(SPLIT_PART(b.stat, '/', 2) AS bigint)
            END
        ), 0) AS dropbacks
    FROM api.game_player_leaders b
    JOIN season_games g ON g.game_id = b.game_id
    WHERE b.season = {season}
      AND b.player_id ~ '^[0-9]+$'
    GROUP BY b.game_id, b.team, b.player_id
),
espn_people AS (
    SELECT DISTINCT p.game_id, CAST(v.athlete_id AS text) AS athlete_id
    FROM stats.espn_play_participants p
    CROSS JOIN LATERAL (
        VALUES {espn_ids}
    ) AS v (athlete_id)
    WHERE p.season = {season}
      AND v.athlete_id IS NOT NULL
),
success_people AS (
    SELECT DISTINCT s.game_id, s.id AS athlete_id
    FROM stats.player_success_game s
    WHERE s.season = {season}
      AND COALESCE(s.passing__plays, 0) + COALESCE(s.rushing__plays, 0) > 0
),
appearances AS (
    -- Any source can show that a player was in the game.
    SELECT game_id, athlete_id FROM play_roles
    UNION
    SELECT game_id, athlete_id FROM box_roles
    UNION
    SELECT game_id, athlete_id FROM espn_people
    UNION
    SELECT game_id, athlete_id FROM success_people
),
coverage AS (
    SELECT
        tg.*,
        COALESCE(p.plays, 0) >= {MIN_TEAM_PLAYS} AS play_stats_cover,
        COALESCE(b.players, 0) >= {MIN_BOX_PLAYERS} AS box_covers,
        COALESCE(b.attempts, 0) AS box_attempts
    FROM team_games tg
    LEFT JOIN (
        SELECT game_id, team, SUM(dropbacks + rushes) AS plays
        FROM play_roles
        GROUP BY game_id, team
    ) p ON p.game_id = tg.game_id AND p.team = tg.team
    LEFT JOIN (
        SELECT game_id, team, COUNT(*) AS players, SUM(dropbacks) AS attempts
        FROM box_roles
        GROUP BY game_id, team
    ) b ON b.game_id = tg.game_id AND b.team = tg.team
),
assessable_games AS (
    -- seq is the team's game order. A game without loaded data is left out, not flagged.
    SELECT
        c.*,
        CASE WHEN c.play_stats_cover THEN 'play_stats' ELSE 'box_score' END AS role_source,
        ROW_NUMBER() OVER (
            PARTITION BY c.team
            ORDER BY
                CASE WHEN c.season_type = 'postseason' THEN 1 ELSE 0 END,
                c.start_date, c.week, c.game_id
        ) AS seq
    FROM coverage c
    WHERE c.play_stats_cover OR c.box_covers
),
roles AS (
    -- One source per team and game, so shares never mix dropbacks with attempts.
    SELECT
        ag.team,
        ag.seq,
        r.athlete_id,
        r.player_name,
        r.dropbacks,
        SUM(r.dropbacks) OVER (PARTITION BY ag.team, ag.seq) AS team_dropbacks,
        RANK() OVER (
            PARTITION BY ag.team, ag.seq ORDER BY r.dropbacks DESC
        ) AS dropback_rank
    FROM assessable_games ag
    JOIN (
        SELECT 'play_stats' AS role_source, game_id, team, athlete_id, player_name, dropbacks
        FROM play_roles
        UNION ALL
        SELECT 'box_score', game_id, team, athlete_id, player_name, dropbacks
        FROM box_roles
    ) r ON r.game_id = ag.game_id AND r.team = ag.team AND r.role_source = ag.role_source
    WHERE r.dropbacks > 0
),
game_totals AS (
    SELECT team, seq, MAX(team_dropbacks) AS team_dropbacks
    FROM roles
    GROUP BY team, seq
),
game_leaders AS (
    SELECT DISTINCT ON (team, seq) team, seq, athlete_id, player_name
    FROM roles
    WHERE dropback_rank = 1
    ORDER BY team, seq, athlete_id
),
candidates AS (
    SELECT team, athlete_id, MIN(seq) AS first_led
    FROM roles
    WHERE dropback_rank = 1
    GROUP BY team, athlete_id
    HAVING COUNT(*) >= {MIN_LED_GAMES}
),
player_games AS (
    -- Every candidate in every one of his team's assessable games.
    SELECT
        c.team,
        c.athlete_id,
        c.first_led,
        ag.seq,
        ag.game_id,
        a.athlete_id IS NOT NULL AS appeared,
        COALESCE(r.dropback_rank = 1, false) AS led,
        COALESCE(r.dropbacks, 0) AS dropbacks,
        COALESCE(t.team_dropbacks, 0) AS team_dropbacks
    FROM candidates c
    JOIN assessable_games ag ON ag.team = c.team
    LEFT JOIN appearances a ON a.game_id = ag.game_id AND a.athlete_id = c.athlete_id
    LEFT JOIN roles r
        ON r.team = c.team AND r.seq = ag.seq AND r.athlete_id = c.athlete_id
    LEFT JOIN game_totals t ON t.team = c.team AND t.seq = ag.seq
),
neighbors AS (
    SELECT
        pg.*,
        MAX(seq) FILTER (WHERE appeared) OVER (
            PARTITION BY team, athlete_id ORDER BY seq
            ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING
        ) AS last_seq,
        MIN(seq) FILTER (WHERE appeared) OVER (
            PARTITION BY team, athlete_id ORDER BY seq
            ROWS BETWEEN 1 FOLLOWING AND UNBOUNDED FOLLOWING
        ) AS later_seq
    FROM player_games pg
),
role_windows AS (
    -- His role over his last appearances, as of each one.
    SELECT
        team,
        athlete_id,
        seq,
        game_id,
        COUNT(*) OVER w AS window_games,
        COUNT(*) FILTER (WHERE led) OVER w AS window_led,
        SUM(dropbacks) OVER w AS window_dropbacks,
        SUM(team_dropbacks) OVER w AS window_team_dropbacks
    FROM player_games
    WHERE appeared
    WINDOW w AS (
        PARTITION BY team, athlete_id ORDER BY seq
        ROWS BETWEEN {LOOKBACK_APPEARANCES - 1} PRECEDING AND CURRENT ROW
    )
),
standing AS (
    -- Players who were regulars going into each game, whether or not they then appeared.
    SELECT
        n.team,
        n.athlete_id,
        n.first_led,
        n.seq,
        n.game_id,
        n.appeared,
        n.last_seq,
        n.later_seq,
        w.game_id AS last_game_id,
        w.window_games,
        w.window_led,
        w.window_dropbacks / NULLIF(w.window_team_dropbacks, 0) AS window_share
    FROM neighbors n
    JOIN role_windows w
        ON w.team = n.team AND w.athlete_id = n.athlete_id AND w.seq = n.last_seq
    WHERE w.window_led >= {MIN_LED_GAMES}
      AND w.window_team_dropbacks >= {MIN_WINDOW_DROPBACKS}
      AND w.window_dropbacks >= {MIN_ROLE_SHARE} * w.window_team_dropbacks
),
returned_starters AS (
    -- The game's leader had already led this team before the missing player first did.
    SELECT DISTINCT s.team, s.athlete_id, s.seq
    FROM standing s
    JOIN roles cur
        ON cur.team = s.team AND cur.seq = s.seq
       AND cur.dropback_rank = 1 AND cur.athlete_id <> s.athlete_id
    JOIN roles prev
        ON prev.team = s.team AND prev.athlete_id = cur.athlete_id
       AND prev.dropback_rank = 1 AND prev.seq < s.first_led
),
departures AS (
    -- Played for another team since the last appearance here, in a game without this team.
    SELECT DISTINCT s.team, s.athlete_id, s.seq
    FROM standing s
    JOIN assessable_games ag ON ag.team = s.team AND ag.seq = s.seq
    JOIN assessable_games last_ag ON last_ag.team = s.team AND last_ag.seq = s.last_seq
    JOIN (
        SELECT game_id, team, athlete_id FROM play_roles
        UNION ALL
        SELECT game_id, team, athlete_id FROM box_roles
    ) o ON o.athlete_id = s.athlete_id AND o.team <> s.team
    JOIN season_games og ON og.game_id = o.game_id
    WHERE og.start_date > last_ag.start_date
      AND og.start_date <= ag.start_date
      AND s.team NOT IN (og.home_team, og.away_team)
),
roster_positions AS (
    SELECT r.team, r.id AS athlete_id,
           STRING_AGG(
               DISTINCT CAST(r."position" AS text), '/' ORDER BY CAST(r."position" AS text)
           ) AS listed_position
    FROM core.roster r
    WHERE r.year = {season}
    GROUP BY r.team, r.id
),
scored AS (
    SELECT
        s.*,
        nm.player_name,
        ag.season, ag.season_type, ag.week, ag.week_index, ag.game_date,
        ag.conference, ag.opponent, ag.margin, ag.play_stats_cover, ag.box_covers,
        rs.athlete_id IS NOT NULL AS starter_returned,
        ag.margin >= {BLOWOUT_WIN_MARGIN} AS blowout_win,
        CASE WHEN s.window_share >= {STRONG_ROLE_SHARE} THEN 1 ELSE 0 END
            + CASE WHEN s.window_led >= {STRONG_LED_GAMES} THEN 1 ELSE 0 END
            + CASE WHEN ag.play_stats_cover AND ag.box_covers THEN 1 ELSE 0 END
            AS confidence_points
    FROM standing s
    JOIN assessable_games ag ON ag.team = s.team AND ag.seq = s.seq
    LEFT JOIN LATERAL (
        -- The latest name recorded before this game, so a later game cannot change it.
        SELECT r.player_name
        FROM roles r
        WHERE r.team = s.team AND r.athlete_id = s.athlete_id
          AND r.seq <= s.last_seq AND r.player_name IS NOT NULL
        ORDER BY r.seq DESC
        LIMIT 1
    ) nm ON true
    LEFT JOIN returned_starters rs
        ON rs.team = s.team AND rs.athlete_id = s.athlete_id AND rs.seq = s.seq
    LEFT JOIN departures d
        ON d.team = s.team AND d.athlete_id = s.athlete_id AND d.seq = s.seq
    WHERE NOT s.appeared
      AND d.athlete_id IS NULL
),
flags AS (
    SELECT
        sc.*,
        CASE
            WHEN sc.starter_returned THEN 'low'
            WHEN sc.confidence_points = 3 AND NOT sc.blowout_win THEN 'high'
            WHEN sc.confidence_points >= 2 THEN 'medium'
            ELSE 'low'
        END AS confidence
    FROM scored sc
)"""


def flags_sql(season: int) -> str:
    """One row per regular quarterback and game in which he did not appear."""
    return f"""{_base_cte(season)}
SELECT
    f.season,
    f.season_type,
    f.week,
    f.week_index,
    f.game_id,
    f.game_date,
    f.team,
    f.conference,
    f.opponent,
    f.athlete_id,
    f.player_name,
    rp.listed_position,
    '{LABEL}' AS finding,
    f.confidence,
    f.confidence_points,
    f.seq - f.last_seq AS games_missed_in_a_row,
    f.last_game_id,
    f.window_games,
    f.window_led,
    ROUND(f.window_share, 3) AS window_share,
    f.play_stats_cover,
    f.box_covers,
    f.margin AS team_margin,
    f.blowout_win,
    f.starter_returned,
    gl.athlete_id AS led_by_athlete_id,
    gl.player_name AS led_by_name,
    u.usage_pass AS full_season_usage_pass,
    lg.game_id AS later_return_game_id,
    lg.led AS later_return_led
FROM flags f
LEFT JOIN roster_positions rp ON rp.team = f.team AND rp.athlete_id = f.athlete_id
LEFT JOIN game_leaders gl ON gl.team = f.team AND gl.seq = f.seq
LEFT JOIN marts.player_usage u ON u.season = f.season AND u.athlete_id = f.athlete_id
LEFT JOIN player_games lg
    ON lg.team = f.team AND lg.athlete_id = f.athlete_id AND lg.seq = f.later_seq
ORDER BY f.team, f.seq, f.athlete_id
"""


def _report_table(raw_cte: str) -> str:
    """Shared tail: turn (sort, name, observed, ...) rows into shares and statuses."""
    return f"""{raw_cte},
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
        WHEN out_of < min_count THEN 'too few'
        WHEN measure < low OR measure > high THEN 'review'
        ELSE 'ok'
    END AS status
FROM measured
ORDER BY sort
"""


def checks_sql(season: int) -> str:
    """Whether the season's games, sources and roles can be trusted."""
    levels = "\n".join(
        f"""    UNION ALL
    SELECT {sort}, '{level}_confidence_flags', COUNT(*) FILTER (WHERE confidence = '{level}'),
           (SELECT COUNT(*) FROM assessable_games), true, NULL, NULL, NULL,
           'flags per assessable team game'
    FROM flags"""
        for sort, level in ((20, "high"), (21, "medium"), (22, "low"))
    )
    raw = f"""{_base_cte(season)},
leads AS (
    SELECT r.team, r.seq, r.athlete_id, ag.game_id, ag.play_stats_cover, ag.box_covers
    FROM roles r
    JOIN assessable_games ag ON ag.team = r.team AND ag.seq = r.seq
    WHERE r.dropback_rank = 1
),
regulars AS (
    SELECT DISTINCT team, athlete_id FROM standing
),
raw (sort, check_name, observed, out_of, use_share, low, high, min_count, expected) AS (
    SELECT 1, 'fbs_games_without_kickoff', COUNT(*), CAST(NULL AS bigint), false,
           CAST(NULL AS numeric), CAST(0 AS numeric), CAST(NULL AS bigint),
           'completed games that had to be skipped; should be 0'
    FROM core.games g
    WHERE g.season = {season}
      AND g.season_type IN ('regular', 'postseason')
      AND g.completed
      AND g.home_points IS NOT NULL
      AND g.away_points IS NOT NULL
      AND g.start_date IS NULL
      AND (g.home_classification = 'fbs' OR g.away_classification = 'fbs')
    UNION ALL
    SELECT 2, 'fbs_teams', COUNT(DISTINCT team), NULL, false, NULL, NULL, NULL,
           'about 128 to 138'
    FROM team_games
    UNION ALL
    SELECT 3, 'team_games_assessable', COUNT(*) FILTER (WHERE play_stats_cover OR box_covers),
           COUNT(*), true, {MIN_COVERAGE}, NULL, NULL, 'share at least {MIN_COVERAGE}'
    FROM coverage
    UNION ALL
    SELECT 4, 'play_stats_cover', COUNT(*) FILTER (WHERE play_stats_cover),
           COUNT(*), true, {MIN_COVERAGE}, NULL, NULL, 'share at least {MIN_COVERAGE}'
    FROM coverage
    UNION ALL
    SELECT 5, 'box_scores_cover', COUNT(*) FILTER (WHERE box_covers),
           COUNT(*), true, {MIN_COVERAGE}, NULL, NULL, 'share at least {MIN_COVERAGE}'
    FROM coverage
    UNION ALL
    SELECT 6, 'box_attempts_parsed', COUNT(*) FILTER (WHERE box_attempts > 0),
           COUNT(*), true, {MIN_COVERAGE}, NULL, NULL,
           'share at least {MIN_COVERAGE}; near 0 means C/ATT is the wrong type name'
    FROM coverage
    WHERE box_covers
    UNION ALL
    SELECT 7, 'leaders_in_box_score', COUNT(b.athlete_id), COUNT(*), true,
           {MIN_LEADERS_IN_BOX}, NULL, NULL,
           'share at least {MIN_LEADERS_IN_BOX}; lower means players go missing from a source'
    FROM leads l
    LEFT JOIN box_roles b
        ON b.game_id = l.game_id AND b.team = l.team AND b.athlete_id = l.athlete_id
    WHERE l.play_stats_cover AND l.box_covers
    UNION ALL
    SELECT 8, 'leaders_listed_as_qb', COUNT(*) FILTER (WHERE rp.listed_position = 'QB'),
           COUNT(*), true, {MIN_COVERAGE}, NULL, NULL, 'share at least {MIN_COVERAGE}'
    FROM leads l
    LEFT JOIN roster_positions rp ON rp.team = l.team AND rp.athlete_id = l.athlete_id
    UNION ALL
    SELECT 9, 'regulars_in_player_usage', COUNT(u.usage_pass), COUNT(*), true,
           {MIN_COVERAGE}, NULL, NULL, 'share at least {MIN_COVERAGE}'
    FROM regulars r
    LEFT JOIN marts.player_usage u ON u.season = {season} AND u.athlete_id = r.athlete_id
    UNION ALL
    SELECT 10, 'games_with_success_rows',
           (SELECT COUNT(DISTINCT s.game_id) FROM success_people s
            JOIN team_games tg ON tg.game_id = s.game_id),
           COUNT(DISTINCT game_id), true, NULL, NULL, NULL,
           'extra evidence that a player appeared'
    FROM team_games
    UNION ALL
    SELECT 11, 'games_with_espn_rows',
           (SELECT COUNT(DISTINCT e.game_id) FROM espn_people e
            JOIN team_games tg ON tg.game_id = e.game_id),
           COUNT(DISTINCT game_id), true, NULL, NULL, NULL,
           'extra evidence that a player appeared'
    FROM team_games
{levels}
)"""
    return _report_table(raw)


_REPORT_SEASON = "CAST(EXTRACT(YEAR FROM report_date - INTERVAL '2 months') AS bigint)"


def reports_sql(season: int) -> str:
    """Every archived report PDF. The table has no player or status columns."""
    return f"""SELECT
    conference,
    {_REPORT_SEASON} AS season,
    COALESCE({_REPORT_SEASON} = {season}, false) AS is_requested_season,
    report_date,
    report_hint,
    OCTET_LENGTH(pdf) AS pdf_bytes,
    fetched_at,
    source_url
FROM raw.availability_reports
ORDER BY report_date NULLS LAST, report_hint, source_url
"""


def _agreement_cte(season: int, reports: tuple[ReportRow, ...]) -> str:
    """Base CTEs plus the transcribed reports, matched to games and players."""
    values = ",\n        ".join(f"({_list(row)})" for row in reports)
    return f"""{_base_cte(season)},
reported (game_date, team, player_name, status) AS (
    VALUES
        {values}
),
report_games AS (
    SELECT
        r.*,
        {_joined("r.player_words")} AS player_key,
        tg.game_id,
        ag.seq
    FROM (
        SELECT
            ROW_NUMBER() OVER (ORDER BY game_date, team, player_name, status) AS report_row,
            reported.*,
            {_without_suffix(_name_words("reported.player_name"))} AS player_words
        FROM reported
    ) r
    LEFT JOIN team_games tg ON tg.team = r.team AND tg.game_date = r.game_date
    LEFT JOIN assessable_games ag ON ag.team = tg.team AND ag.game_id = tg.game_id
),
roster_names AS (
    SELECT DISTINCT
        r.team,
        r.id AS athlete_id,
        {_joined(_name_words("r.first_name"))} AS first_key,
        {_joined(_without_suffix(_name_words("r.last_name")))} AS last_key,
        COALESCE(r."position" = 'QB', false) AS is_qb
    FROM core.roster r
    WHERE r.year = {season}
      AND r.team IN (SELECT team FROM reported)
),
name_matches AS (
    -- Tier 1 is the full name. Tier 2 is a quarterback with that initial and last name:
    -- the first word gives the initial and all the other words must be the last name.
    SELECT
        rg.report_row,
        n.athlete_id,
        CASE WHEN n.first_key || n.last_key = rg.player_key THEN 1 ELSE 2 END AS tier
    FROM report_games rg
    JOIN roster_names n
        ON n.team = rg.team
       AND (
            n.first_key || n.last_key = rg.player_key
            OR (
                n.is_qb
                AND n.first_key <> ''
                AND n.last_key <> ''
                AND POSITION(' ' IN rg.player_words) > 0
                AND LEFT(rg.player_words, 1) = LEFT(n.first_key, 1)
                AND REPLACE(
                    SUBSTRING(rg.player_words FROM POSITION(' ' IN rg.player_words) + 1), ' ', ''
                ) = n.last_key
            )
       )
    WHERE rg.status <> '{NONE_LISTED}'
),
resolved_names AS (
    SELECT
        report_row,
        CASE WHEN COUNT(DISTINCT athlete_id) = 1 THEN MIN(athlete_id) END AS athlete_id,
        COUNT(DISTINCT athlete_id) AS matches
    FROM (
        SELECT nm.*, MIN(tier) OVER (PARTITION BY report_row) AS best_tier
        FROM name_matches nm
    ) m
    WHERE tier = best_tier
    GROUP BY report_row
),
report_outcomes AS (
    SELECT
        rg.report_row,
        rg.game_date,
        rg.team,
        rg.game_id,
        rg.player_name,
        rg.status,
        rn.athlete_id,
        f.confidence,
        CASE
            WHEN rg.game_id IS NULL THEN 'game_not_found'
            WHEN rg.status = '{NONE_LISTED}' THEN 'reviewed'
            WHEN rn.matches IS NULL THEN 'name_not_found'
            WHEN rn.matches > 1 THEN 'name_ambiguous'
            WHEN rg.seq IS NULL THEN 'game_not_assessable'
            WHEN f.athlete_id IS NOT NULL THEN 'flagged'
            WHEN s.appeared THEN 'regular_but_appeared'
            ELSE 'not_a_regular'
        END AS outcome
    FROM report_games rg
    LEFT JOIN resolved_names rn ON rn.report_row = rg.report_row
    LEFT JOIN standing s
        ON s.team = rg.team AND s.seq = rg.seq AND s.athlete_id = rn.athlete_id
    LEFT JOIN flags f
        ON f.team = rg.team AND f.seq = rg.seq AND f.athlete_id = rn.athlete_id
),
reviewed_games AS (
    SELECT DISTINCT team, game_id FROM report_outcomes WHERE game_id IS NOT NULL
),
flag_outcomes AS (
    -- Flags in games whose report was read.
    SELECT
        f.game_date,
        f.team,
        f.game_id,
        f.player_name,
        f.athlete_id,
        f.confidence,
        CASE
            WHEN l.listed_out THEN 'listed_out'
            WHEN l.athlete_id IS NOT NULL THEN 'listed_other'
            ELSE 'not_listed'
        END AS outcome
    FROM flags f
    JOIN reviewed_games rg ON rg.team = f.team AND rg.game_id = f.game_id
    LEFT JOIN (
        SELECT team, game_id, athlete_id, BOOL_OR(status = 'out') AS listed_out
        FROM report_outcomes
        WHERE athlete_id IS NOT NULL
        GROUP BY team, game_id, athlete_id
    ) l ON l.team = f.team AND l.game_id = f.game_id AND l.athlete_id = f.athlete_id
)"""


def agreement_detail_sql(season: int, reports: tuple[ReportRow, ...]) -> str:
    """Every transcribed row and every flag in a reviewed game, with its outcome."""
    return f"""{_agreement_cte(season, reports)}
SELECT 'report' AS side, game_date, team, game_id, player_name, athlete_id,
       status AS report_status, confidence, outcome
FROM report_outcomes
UNION ALL
SELECT 'flag', game_date, team, game_id, player_name, athlete_id,
       NULL, confidence, outcome
FROM flag_outcomes
ORDER BY game_date, team, side, player_name
"""


def agreement_sql(season: int, reports: tuple[ReportRow, ...]) -> str:
    """How often flags match the official reports."""
    raw = f"""{_agreement_cte(season, reports)},
archived_dates AS (
    SELECT DISTINCT report_date
    FROM raw.availability_reports
    WHERE report_date IS NOT NULL
),
raw (sort, check_name, observed, out_of, use_share, low, high, min_count, expected) AS (
    SELECT 1, 'report_rows_to_fix',
           COUNT(*) FILTER (
               WHERE outcome IN ('game_not_found', 'name_not_found', 'name_ambiguous')
           ),
           CAST(NULL AS bigint), false,
           CAST(NULL AS numeric), CAST(0 AS numeric), CAST(NULL AS bigint),
           'fix these in the CSV before reading anything below'
    FROM report_outcomes
    UNION ALL
    SELECT 2, 'team_games_reviewed', COUNT(*), NULL, false, NULL, NULL, NULL,
           'team games with a transcribed report'
    FROM reviewed_games
    UNION ALL
    SELECT 3, 'review_dates_archived', COUNT(a.report_date), COUNT(*), true, NULL, NULL, NULL,
           'dates with an archived PDF; newer PDFs have no date and do not count'
    FROM (SELECT DISTINCT game_date FROM reported) d
    LEFT JOIN archived_dates a ON a.report_date = d.game_date
    UNION ALL
    SELECT 4, 'high_listed_out', COUNT(*) FILTER (WHERE outcome = 'listed_out'), COUNT(*), true,
           {MIN_HIGH_AGREEMENT}, NULL, {MIN_REVIEWED_FLAGS},
           'share at least {MIN_HIGH_AGREEMENT} from at least {MIN_REVIEWED_FLAGS} flags'
    FROM flag_outcomes
    WHERE confidence = 'high'
    UNION ALL
    SELECT 5, 'high_listed_at_all', COUNT(*) FILTER (WHERE outcome <> 'not_listed'), COUNT(*),
           true, NULL, NULL, NULL, 'out, doubtful, questionable or probable'
    FROM flag_outcomes
    WHERE confidence = 'high'
    UNION ALL
    SELECT 6, 'medium_listed_out', COUNT(*) FILTER (WHERE outcome = 'listed_out'), COUNT(*),
           true, NULL, NULL, NULL, 'should be lower than high'
    FROM flag_outcomes
    WHERE confidence = 'medium'
    UNION ALL
    SELECT 7, 'low_listed_out', COUNT(*) FILTER (WHERE outcome = 'listed_out'), COUNT(*),
           true, NULL, NULL, NULL, 'should be lowest'
    FROM flag_outcomes
    WHERE confidence = 'low'
    UNION ALL
    SELECT 8, 'out_but_appeared', COUNT(*) FILTER (WHERE outcome = 'regular_but_appeared'),
           COUNT(*) FILTER (WHERE outcome IN ('regular_but_appeared', 'flagged')), true,
           NULL, {MAX_OUT_BUT_APPEARED}, NULL,
           'share at most {MAX_OUT_BUT_APPEARED}; more means wrong names, dates or data'
    FROM report_outcomes
    WHERE status = 'out'
    UNION ALL
    SELECT 9, 'out_not_a_regular', COUNT(*) FILTER (WHERE outcome = 'not_a_regular'), COUNT(*),
           true, NULL, NULL, NULL, 'backups, and starters lost before a third game'
    FROM report_outcomes
    WHERE status = 'out'
    UNION ALL
    SELECT 10, 'out_not_assessable', COUNT(*) FILTER (WHERE outcome = 'game_not_assessable'),
           COUNT(*), true, NULL, NULL, NULL, 'no play or box-score data for that game'
    FROM report_outcomes
    WHERE status = 'out'
)"""
    return _report_table(raw)


QUERIES = {"checks": checks_sql, "flags": flags_sql, "reports": reports_sql}
REPORT_QUERIES = {"agreement": agreement_sql, "agreement-detail": agreement_detail_sql}


def load_reports(path: Path, season: int) -> tuple[ReportRow, ...]:
    """Read and validate a transcribed report CSV. Errors name the line."""
    first, last = date(season, 8, 1), date(season + 1, 1, 31)
    rows: list[ReportRow] = []
    with path.open(newline="", encoding="utf-8-sig") as handle:
        reader = csv.DictReader(handle, strict=True)
        if tuple(reader.fieldnames or ()) != REPORT_COLUMNS:
            raise ValueError(f"header must be exactly: {','.join(REPORT_COLUMNS)}")
        for record in reader:
            line = reader.line_num
            if None in record or None in record.values():
                raise ValueError(f"line {line}: expected {len(REPORT_COLUMNS)} values")
            cells = {name: value.strip() for name, value in record.items()}
            if not all(value.isprintable() for value in cells.values()):
                raise ValueError(f"line {line}: contains a control character")
            try:
                game_date = date.fromisoformat(cells["game_date"])
            except ValueError as exc:
                raise ValueError(f"line {line}: game_date must be YYYY-MM-DD") from exc
            if not first <= game_date <= last:
                raise ValueError(f"line {line}: game_date is outside the {season} season")
            if not cells["team"]:
                raise ValueError(f"line {line}: team is required")
            status = cells["status"].lower()
            if status not in REPORT_STATUSES:
                raise ValueError(f"line {line}: status must be one of {', '.join(REPORT_STATUSES)}")
            if (status == NONE_LISTED) == bool(cells["player_name"]):
                raise ValueError(
                    f"line {line}: give a player_name, or leave it blank with {NONE_LISTED}"
                )
            rows.append(ReportRow(game_date, cells["team"], cells["player_name"] or None, status))
    if not rows:
        raise ValueError("the report file has no rows")
    players = [(row.game_date, row.team, row.player_name) for row in rows]
    if len(set(players)) != len(players):
        raise ValueError("the same game, team and player is listed more than once")
    empty = {(row.game_date, row.team) for row in rows if row.status == NONE_LISTED}
    named = {(row.game_date, row.team) for row in rows if row.status != NONE_LISTED}
    if empty & named:
        raise ValueError(f"a team has both a player and {NONE_LISTED} for the same game")
    return tuple(rows)


def render(
    action: str, season: int = DEFAULT_SEASON, reports: tuple[ReportRow, ...] | None = None
) -> str:
    """One complete, pasteable SELECT statement with a header comment."""
    if action in REPORT_QUERIES:
        if not reports:
            raise ValueError(f"{action} needs transcribed reports")
        sql = REPORT_QUERIES[action](season, reports)
        report_option = " --report-file <csv>"
    else:
        sql = QUERIES[action](season)
        report_option = ""
    return (
        f"-- did not appear: {action}, season {season}. Read-only, one SELECT.\n"
        f"-- Generated by: python scripts/did_not_appear.py {action} --season {season}"
        f"{report_option} --print-sql\n"
        "-- Definitions: docs/plans/2027-01-01-did-not-appear-study.md\n"
        f"{sql.rstrip()};\n"
    )


def fetch(conn, sql: str) -> tuple[list[str], list[tuple]]:
    """Run one query in a read-only transaction."""
    conn.set_session(readonly=True, isolation_level="REPEATABLE READ", autocommit=False)
    try:
        with conn.cursor() as cur:
            cur.execute(f"SET LOCAL statement_timeout = '{STATEMENT_TIMEOUT}'")
            cur.execute(sql)
            columns = [column[0] for column in cur.description]
            rows = cur.fetchall()
    finally:
        if not conn.closed:
            conn.rollback()
    return columns, rows


def _season(value: str) -> int:
    season = int(value)
    if not FIRST_SEASON <= season < 2100:
        raise argparse.ArgumentTypeError(f"must be {FIRST_SEASON} or later and before 2100")
    return season


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="List games in which a regular quarterback did not appear (read-only)"
    )
    parser.add_argument("action", choices=(*QUERIES, *REPORT_QUERIES))
    parser.add_argument(
        "--season", type=_season, default=DEFAULT_SEASON, help=f"default {DEFAULT_SEASON}"
    )
    parser.add_argument(
        "--report-file",
        type=Path,
        help=f"CSV with {','.join(REPORT_COLUMNS)}; required for the agreement actions",
    )
    parser.add_argument(
        "--print-sql", action="store_true", help="print the query without connecting"
    )
    return parser


def _fail(message: str) -> int:
    print(json.dumps({"error": message}), file=sys.stderr)
    return 1


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    if (args.action in REPORT_QUERIES) != (args.report_file is not None):
        parser.error("--report-file is required for, and only used by, the agreement actions")

    try:
        reports = load_reports(args.report_file, args.season) if args.report_file else None
    except (OSError, ValueError, csv.Error) as exc:
        return _fail(str(exc))
    sql = render(args.action, args.season, reports)
    if args.print_sql:
        sys.stdout.write(sql)
        return 0

    database_url = os.environ.get(DATABASE_ENV)
    if not database_url:
        return _fail(f"{DATABASE_ENV} is required; no other credential source is used")

    try:
        conn = connect_database(database_url)
        try:
            columns, rows = fetch(conn, sql)
        finally:
            conn.close()
    except Exception as exc:
        return _fail(_redact_error(exc, database_url))

    writer = csv.writer(sys.stdout, lineterminator="\n")
    writer.writerow(columns)
    writer.writerows(rows)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
