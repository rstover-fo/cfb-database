#!/usr/bin/env python3
"""Find past games whose win-probability curve had the same shape (read-only).

Steps, definitions and limits: docs/stories/README.md.

    python scripts/game_twins.py coverage --print-sql   # no database needed
    WAREHOUSE_DB_URL=... python scripts/game_twins.py curves > .stories/curves.csv
    python scripts/game_twins.py eye-check .stories/curves.csv
    python scripts/game_twins.py twins .stories/curves.csv --game-id 401628455

coverage and curves read the warehouse. twins and eye-check read only CSV files.

Only WAREHOUSE_DB_URL is read. The usual fallbacks to SUPABASE_DB_URL and
.dlt/secrets.toml are left out so this never reaches production by default.

2026 is the holdout. coverage counts its games but shows no team, score or curve, and
every other action refuses it.
"""

from __future__ import annotations

import argparse
import csv
import json
import os
import sys
from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import TextIO

import numpy as np

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from scripts.bootstrap_warehouse import _redact_error, connect_database  # noqa: E402
from scripts.research_registry import (  # noqa: E402
    HOLDOUT_SEASON,
    LAST_DEVELOPMENT_SEASON,
    NotAuthorized,
    require_development_season,
)
from src.pipelines.game_identity import eligible_game_sql  # noqa: E402

DATABASE_ENV = "WAREHOUSE_DB_URL"
STATEMENT_TIMEOUT = "120s"
FIRST_SEASON = 2014  # win-probability curves start here

# The matching rules. Change them using seasons through 2025 only, and raise the version.
RULES_VERSION = 1
POINTS = 50
TWINS = 3
CLOSE_GAP = 0.10

# When is a curve usable?
MIN_PLAYS = 80  # about half a normal game
MIN_NUMBERED_SHARE = 0.90
MAX_POINTS_PER_PLAY = 8

OK = "ok"
PROBLEMS = (
    "no_curve",
    "no_winner",
    "wrong_home",
    "no_order",
    "too_short",
    "bad_probability",
    "gaps",
    "cut_off",
)
CURVE_COLUMNS = (
    "game_id",
    "season",
    "game_date",
    "home_team",
    "away_team",
    "home_points",
    "away_points",
    "status",
    "curve",
)
BLOCKS = "▁▂▃▄▅▆▇█"


@dataclass(frozen=True)
class Game:
    """One finished game. curve is the home team's chance, play by play."""

    game_id: int
    season: int
    game_date: str
    home_team: str
    away_team: str
    home_points: int
    away_points: int
    status: str
    curve: tuple[float, ...] | None

    @property
    def home_won(self) -> bool:
        return self.home_points > self.away_points

    @property
    def result(self) -> tuple[str, int, str, int]:
        """Winner, winner's points, loser, loser's points."""
        home, away = (self.home_team, self.home_points), (self.away_team, self.away_points)
        return (*home, *away) if self.home_won else (*away, *home)


@dataclass(frozen=True)
class Famous:
    """A game for the eye check, and what its curve should look like."""

    season: int
    result: tuple[str, int, str, int]
    expect: str


# Chosen, with the expected shape, before any curve was compared. Do not swap a game out
# because its twins look wrong.
FAMOUS = (
    Famous(2017, ("UCLA", 45, "Texas A&M", 44), "Nearly lost by halftime, then a long climb"),
    Famous(2015, ("TCU", 47, "Oregon", 41), "Nearly lost by halftime, then overtime"),
    Famous(2014, ("Michigan State", 42, "Baylor", 41), "Falls far behind, wins at the end"),
    Famous(2014, ("Ohio State", 42, "Alabama", 35), "Early deficit, in front after halftime"),
    Famous(2015, ("Michigan State", 27, "Michigan", 23), "Almost no chance until the last play"),
    Famous(2016, ("Tennessee", 34, "Georgia", 31), "Two late swings, decided on the last play"),
    Famous(2023, ("Alabama", 27, "Auburn", 24), "Close, then nearly lost, then saved late"),
    Famous(2016, ("Clemson", 35, "Alabama", 31), "Behind for most of it, several late swings"),
    Famous(2022, ("Tennessee", 52, "Alabama", 49), "Ahead early, then back and forth to the end"),
    Famous(2019, ("LSU", 63, "Oklahoma", 28), "Control: in front early and never in doubt"),
)


# --- SQL --------------------------------------------------------------------


def _base_cte(first: int, last: int) -> str:
    """WITH clause shared by both queries, so the counts describe the exported curves."""
    return f"""WITH games AS (
    SELECT
        g.id AS game_id, g.season,
        to_char(g.start_date AT TIME ZONE 'America/New_York', 'YYYY-MM-DD') AS game_date,
        g.home_id, g.home_team, g.home_points, g.away_team, g.away_points
    FROM core.games g
    WHERE g.season BETWEEN {first} AND {last}
      AND g.completed
      AND g.home_classification = 'fbs'
      AND g.away_classification = 'fbs'
      AND g.home_points IS NOT NULL
      AND g.away_points IS NOT NULL
      AND {eligible_game_sql()}
),
plays AS (
    -- play_id is text, so it does not sort into playing order. play_number does.
    SELECT
        w.game_id, w.play_number, w.home_win_probability, w.home_score, w.away_score,
        COALESCE(w.home_id <> g.home_id, true) AS wrong_home,
        w.home_score < LAG(w.home_score) OVER playing_order
            OR w.away_score < LAG(w.away_score) OVER playing_order AS score_drop
    FROM games g
    JOIN metrics.win_probability w ON w.game_id = g.game_id
    WINDOW playing_order AS (PARTITION BY w.game_id ORDER BY w.play_number)
),
curves AS (
    SELECT
        game_id,
        COUNT(*) AS play_rows,
        COUNT(DISTINCT play_number) AS play_numbers,
        MAX(play_number) AS last_number,
        COUNT(home_win_probability) AS probabilities,
        MIN(home_win_probability) AS lowest,
        MAX(home_win_probability) AS highest,
        -- Both scores come from the last play with a probability, so a correction counts.
        COALESCE((ARRAY_AGG(home_score ORDER BY play_number DESC NULLS LAST)
            FILTER (WHERE home_win_probability IS NOT NULL))[1], 0) AS home_seen,
        COALESCE((ARRAY_AGG(away_score ORDER BY play_number DESC NULLS LAST)
            FILTER (WHERE home_win_probability IS NOT NULL))[1], 0) AS away_seen,
        COALESCE(BOOL_OR(wrong_home), false) AS wrong_home,
        COALESCE(BOOL_OR(score_drop), false) AS score_drop,
        STRING_AGG(
            CAST(ROUND(CAST(home_win_probability AS numeric), 4) AS text), ' '
            ORDER BY play_number
        ) AS curve
    FROM plays
    GROUP BY game_id
),
checked AS (
    SELECT
        g.*, c.curve, c.score_drop,
        CASE
            WHEN c.game_id IS NULL THEN 'no_curve'
            WHEN g.home_points = g.away_points THEN 'no_winner'
            WHEN c.wrong_home THEN 'wrong_home'
            WHEN c.play_numbers <> c.play_rows THEN 'no_order'
            WHEN c.probabilities < {MIN_PLAYS} THEN 'too_short'
            WHEN c.lowest < 0 OR c.highest > 1 THEN 'bad_probability'
            WHEN c.probabilities < {MIN_NUMBERED_SHARE} * c.last_number THEN 'gaps'
            -- Rows show the score before each play, so the last play may be missing.
            WHEN GREATEST(g.home_points - c.home_seen, 0)
                + GREATEST(g.away_points - c.away_seen, 0) > {MAX_POINTS_PER_PLAY}
                THEN 'cut_off'
            ELSE '{OK}'
        END AS status
    FROM games g
    LEFT JOIN curves c ON c.game_id = g.game_id
)
"""


def coverage_sql(first: int, last: int) -> str:
    """Counts by season. No team, score or curve, so it may include the holdout."""
    counts = ",\n".join(
        f"    COUNT(*) FILTER (WHERE k.status = '{status}') AS {status}"
        for status in (OK, *PROBLEMS)
    )
    return f"""{_base_cte(first, last)}SELECT
    s.season,
    COUNT(k.game_id) AS games,
{counts},
    COUNT(*) FILTER (WHERE k.status = '{OK}' AND k.score_drop) AS ok_with_score_drop
FROM generate_series({first}, {last}) AS s(season)
LEFT JOIN checked k ON k.season = s.season
GROUP BY s.season
ORDER BY s.season"""


def curves_sql(first: int, last: int) -> str:
    """One row per game. The curve is the home team's chance, in playing order."""
    return f"""{_base_cte(first, last)}SELECT
    game_id, season, game_date, home_team, away_team, home_points, away_points, status,
    CASE WHEN status = '{OK}' THEN curve END AS curve
FROM checked
ORDER BY season, game_id"""


QUERIES = {"coverage": coverage_sql, "curves": curves_sql}
LAST_SEASONS = {"coverage": HOLDOUT_SEASON, "curves": LAST_DEVELOPMENT_SEASON}


def render(action: str, first: int = FIRST_SEASON, last: int | None = None) -> str:
    """One complete, pasteable SELECT statement with a header comment."""
    last = LAST_SEASONS[action] if last is None else last
    return (
        f"-- game twins: {action}, seasons {first}-{last}. Read-only, one SELECT.\n"
        f"-- Generated by: python scripts/game_twins.py {action} "
        f"--from {first} --to {last} --print-sql\n"
        "-- Definitions: docs/stories/README.md\n"
        f"{QUERIES[action](first, last)};\n"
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


# --- Curve files ------------------------------------------------------------


def _curve(text: str) -> tuple[float, ...]:
    values = tuple(float(value) for value in text.split())
    if len(values) < MIN_PLAYS:
        raise ValueError(f"the curve has {len(values)} values, fewer than {MIN_PLAYS}")
    if not all(0 <= value <= 1 for value in values):
        raise ValueError("the curve has a value outside 0 to 1")
    return values


def parse_curves(handle: TextIO, name: str) -> list[Game]:
    """Read one export. Errors name the file and line. The holdout is refused."""
    reader = csv.DictReader(handle, strict=True)
    if tuple(reader.fieldnames or ()) != CURVE_COLUMNS:
        raise ValueError(f"{name}: the header must be exactly {','.join(CURVE_COLUMNS)}")
    games = []
    for row in reader:
        try:
            if None in row or None in row.values():
                raise ValueError(f"expected {len(CURVE_COLUMNS)} values")
            season, status = int(row["season"]), row["status"]
            require_development_season(season)
            if season < FIRST_SEASON:
                raise ValueError(f"season {season} is before {FIRST_SEASON}")
            if status != OK and status not in PROBLEMS:
                raise ValueError(f"unknown status {status!r}")
            games.append(
                Game(
                    game_id=int(row["game_id"]),
                    season=season,
                    game_date=row["game_date"],
                    home_team=row["home_team"],
                    away_team=row["away_team"],
                    home_points=int(row["home_points"]),
                    away_points=int(row["away_points"]),
                    status=status,
                    curve=_curve(row["curve"]) if status == OK else None,
                )
            )
        except ValueError as exc:
            raise ValueError(f"{name}, line {reader.line_num}: {exc}") from None
    return games


def read_curves(paths: Iterable[Path]) -> list[Game]:
    games: list[Game] = []
    for path in paths:
        with path.open(newline="", encoding="utf-8-sig") as handle:
            games += parse_curves(handle, path.name)
    if not games:
        raise ValueError("the files have no games")
    if len({game.game_id for game in games}) != len(games):
        raise ValueError("a game is listed more than once")
    return games


# --- Matching ---------------------------------------------------------------


def winner_curve(game: Game) -> np.ndarray:
    """The eventual winner's chance before each play."""
    curve = np.array(game.curve, dtype=float)
    return curve if game.home_won else 1 - curve


def shape(game: Game) -> np.ndarray:
    """POINTS - 1 evenly spaced steps from the winner's first play to last, then the win.

    The win is added after sampling, so the chance before the last play is always kept.
    """
    curve = winner_curve(game)
    steps = np.linspace(0, len(curve) - 1, POINTS - 1)
    return np.append(np.interp(steps, np.arange(len(curve)), curve), 1.0)


def find_twins(
    subject: Game, pool: Sequence[Game], shapes: np.ndarray, count: int = TWINS
) -> list[tuple[float, Game]]:
    """The nearest games and their gaps. shapes holds shape(game) for each pool game."""
    gaps = np.sqrt(np.mean((shapes - shape(subject)) ** 2, axis=1))
    order = sorted(
        (float(gap), game.game_id, position)
        for position, (gap, game) in enumerate(zip(gaps, pool, strict=True))
        if game.game_id != subject.game_id
    )
    return [(gap, pool[position]) for gap, _, position in order[:count]]


# --- Reports ----------------------------------------------------------------


def sparkline(values: Iterable[float]) -> str:
    return "".join(BLOCKS[min(int(value * len(BLOCKS)), len(BLOCKS) - 1)] for value in values)


def describe(game: Game) -> str:
    winner, points, loser, allowed = game.result
    when = game.game_date or "date unknown"
    return f"{winner} {points}, {loser} {allowed} ({when}, season {game.season})"


def _curve_lines(game: Game, indent: str) -> list[str]:
    low = 100 * float(winner_curve(game).min())
    return [f"{indent}{sparkline(shape(game))}", f"{indent}winner's low point {low:.1f}%"]


def report_header(games: Sequence[Game]) -> list[str]:
    usable = sum(game.status == OK for game in games)
    return [
        f"Twins since {FIRST_SEASON}, FBS against FBS. {usable} usable games, "
        f"{len(games) - usable} without a usable curve.",
        "Curves show the eventual winner's chance of winning. "
        f"Rules version {RULES_VERSION}. Data: CFBD.",
    ]


def twin_lines(subject: Game, pool: Sequence[Game], shapes: np.ndarray) -> list[str]:
    lines = [describe(subject), *_curve_lines(subject, "  ")]
    for place, (gap, twin) in enumerate(find_twins(subject, pool, shapes), start=1):
        label = "close" if gap <= CLOSE_GAP else "not close"
        lines.append(f"  {place}. gap {100 * gap:.1f}, {label}: {describe(twin)}")
        lines += _curve_lines(twin, "     ")
    return lines


def _pool(games: Sequence[Game]) -> tuple[list[Game], np.ndarray]:
    pool = [game for game in games if game.status == OK]
    if len(pool) < 2:
        raise ValueError("fewer than two games have a usable curve")
    return pool, np.array([shape(game) for game in pool])


def twins_report(games: Sequence[Game], game_id: int) -> str:
    subject = next((game for game in games if game.game_id == game_id), None)
    if subject is None:
        raise ValueError(f"game {game_id} is not in these files")
    if subject.status != OK:
        raise ValueError(f"game {game_id} has no usable curve: {subject.status}")
    pool, shapes = _pool(games)
    lines = [*report_header(games), "", *twin_lines(subject, pool, shapes)]
    return "\n".join(lines) + "\n"


def eye_check_report(games: Sequence[Game]) -> str:
    pool, shapes = _pool(games)
    lines, ready = report_header(games), 0
    for number, famous in enumerate(FAMOUS, start=1):
        winner, points, loser, allowed = famous.result
        lines += ["", f"[{number}] {famous.expect}"]
        found = [g for g in games if (g.season, g.result) == (famous.season, famous.result)]
        if len(found) != 1:
            name = f"{winner} {points}, {loser} {allowed} (season {famous.season})"
            lines.append(f"{name}: {len(found)} matching games in these files")
        elif found[0].status != OK:
            lines.append(f"{describe(found[0])}: no usable curve, {found[0].status}")
        else:
            lines += [*twin_lines(found[0], pool, shapes), "  Do these make sense? yes / no"]
            ready += 1
    lines += ["", f"{ready} of {len(FAMOUS)} games can be judged."]
    return "\n".join(lines) + "\n"


# --- Command line -----------------------------------------------------------


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Find past games with the same win-probability shape (read-only)"
    )
    actions = parser.add_subparsers(dest="action", required=True)
    for action, text in (
        ("coverage", "count usable curves by season"),
        ("curves", "export one curve per game as CSV"),
    ):
        command = actions.add_parser(action, help=text)
        command.add_argument("--from", dest="first", type=int, default=FIRST_SEASON)
        command.add_argument("--to", dest="last", type=int, default=LAST_SEASONS[action])
        command.add_argument(
            "--print-sql", action="store_true", help="print the query without connecting"
        )
    for action, text in (
        ("twins", "list the nearest games to one game"),
        ("eye-check", "list the nearest games to ten famous games"),
    ):
        command = actions.add_parser(action, help=text)
        command.add_argument("files", nargs="+", type=Path, help="CSV files from curves")
        if action == "twins":
            command.add_argument("--game-id", type=int, required=True)
    return parser


def _fail(message: str) -> int:
    print(json.dumps({"error": message}), file=sys.stderr)
    return 1


def _export(action: str, first: int, last: int, print_sql: bool) -> int:
    sql = render(action, first, last)
    if print_sql:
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


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    try:
        if args.action in QUERIES:
            if not FIRST_SEASON <= args.first <= args.last:
                parser.error(f"--from must be {FIRST_SEASON} or later, and not after --to")
            if args.action == "curves":
                require_development_season(args.last)
            elif args.last > HOLDOUT_SEASON:
                parser.error(f"--to must be {HOLDOUT_SEASON} or earlier")
            return _export(args.action, args.first, args.last, args.print_sql)
        games = read_curves(args.files)
        if args.action == "twins":
            sys.stdout.write(twins_report(games, args.game_id))
        else:
            sys.stdout.write(eye_check_report(games))
    except NotAuthorized as exc:
        print(f"NOT AUTHORIZED: {exc}", file=sys.stderr)
        return 3
    except (OSError, ValueError, csv.Error) as exc:
        return _fail(str(exc))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
