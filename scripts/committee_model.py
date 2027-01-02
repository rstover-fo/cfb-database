#!/usr/bin/env python3
"""Model how the playoff committee ranks teams, from record, schedule and Elo (read-only).

Definitions, limits and the decision rule are in
docs/plans/2027-01-01-playoff-committee-study.md.

    python scripts/committee_model.py readiness --print-sql   # no database needed
    WAREHOUSE_DB_URL=... python scripts/committee_model.py readiness

Actions: readiness (is each season's final ranking, and every input, in the warehouse)
and evaluate (the registered test, run once by the "Model Feature Experiments" workflow).

Only WAREHOUSE_DB_URL is read. The usual fallbacks to SUPABASE_DB_URL and
.dlt/secrets.toml are left out so this never reaches production by default.

2026 is the holdout. Readiness counts its rows but never shows a team, rank or rating,
and evaluate refuses it.
"""

from __future__ import annotations

import argparse
import csv
import json
import os
import sys
from collections.abc import Sequence
from dataclasses import dataclass
from fractions import Fraction
from pathlib import Path
from typing import Any

import numpy as np

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from scripts.bootstrap_warehouse import _redact_error, connect_database  # noqa: E402
from scripts.research_registry import (  # noqa: E402
    COMMITTEE,
    MODEL_UNIT,
    NotAuthorized,
    require_development_season,
    require_test,
    result_line,
)
from src.pipelines.game_identity import eligible_game_sql  # noqa: E402

DATABASE_ENV = "WAREHOUSE_DB_URL"
STATEMENT_TIMEOUT = "120s"

COMMITTEE_POLL = "Playoff Committee Rankings"
AP_POLL = "AP Top 25"
FIRST_SEASON = 2014  # the first committee ranking
DEFAULT_THROUGH_SEASON = 2026  # readiness only
RANKED_TEAMS = 25
# The last regular week with this many FBS-vs-FBS games is conference title week.
# Army-Navy comes later and is played after the final ranking.
MIN_TITLE_WEEK_GAMES = 5
MIN_FBS_TEAMS = 120
READY = "READY"

# The registered model. Changing any of these needs a new registration.
CANDIDATE = "committee_record_sos_elo"
FEATURES = ("win_pct", "sos", "elo")
RIDGE = 1.0
MIN_TRAIN_SEASONS = 4
FIELD = 12
UNRANKED = RANKED_TEAMS + 1  # any rank past 25 counts as 26

DRAWS = 20_000
SEED = 20270101
MAX_NEWTON_STEPS = 100
TOLERANCE = 1e-9  # log-likelihood still to gain; well above rounding error


# --- SQL --------------------------------------------------------------------


def _base_cte(first: int, last: int) -> str:
    """WITH clause shared by both queries, so readiness also exercises the test's SQL."""
    seasons = f"BETWEEN {first} AND {last}"
    return f"""WITH seasons AS (
    SELECT CAST(s AS bigint) AS season FROM generate_series({first}, {last}) AS s
),
games AS (
    -- One row per game: both tables have a unique index on the game id.
    SELECT
        g.id AS game_id, g.season, g.week, g.start_date, g.notes,
        g.home_id, g.home_team, g.home_conference, g.home_classification, g.home_points,
        g.away_id, g.away_team, g.away_conference, g.away_classification, g.away_points,
        CAST(e.home_postgame_elo AS double precision) AS home_elo,
        CAST(e.away_postgame_elo AS double precision) AS away_elo
    FROM core.games g
    LEFT JOIN analytics.house_elo_game e ON e.game_id = g.id
    WHERE g.season {seasons}
      AND g.season_type = 'regular'
      AND g.completed
      AND g.home_points IS NOT NULL
      AND g.away_points IS NOT NULL
      AND {eligible_game_sql()}
),
title_weeks AS (
    SELECT w.season, MAX(w.week) AS title_week
    FROM (
        SELECT season, week
        FROM games
        WHERE home_classification = 'fbs' AND away_classification = 'fbs'
        GROUP BY season, week
        HAVING COUNT(*) >= {MIN_TITLE_WEEK_GAMES}
    ) w
    GROUP BY w.season
),
counted AS (
    SELECT g.*
    FROM games g
    JOIN title_weeks t ON t.season = g.season AND g.week <= t.title_week
),
team_games AS (
    SELECT
        season, game_id, start_date, home_id AS team_id, home_team AS team,
        home_conference AS conference, home_classification AS classification,
        away_id AS opponent_id, home_points > away_points AS won, home_elo AS elo
    FROM counted
    UNION ALL
    SELECT
        season, game_id, start_date, away_id, away_team,
        away_conference, away_classification,
        home_id, away_points > home_points, away_elo
    FROM counted
),
ratings AS (
    -- The last game in the order compute_house_elo.py processes them.
    SELECT DISTINCT ON (season, team_id) season, team_id, elo
    FROM team_games
    ORDER BY season, team_id, start_date DESC NULLS FIRST, game_id DESC
),
teams AS (
    SELECT
        tg.season,
        tg.team_id,
        mode() WITHIN GROUP (ORDER BY tg.team) AS team,
        mode() WITHIN GROUP (ORDER BY tg.conference) AS conference,
        mode() WITHIN GROUP (ORDER BY tg.classification) AS classification,
        COUNT(*) AS games,
        COUNT(*) FILTER (WHERE tg.won) AS wins,
        AVG(o.elo) AS sos,
        COUNT(*) FILTER (WHERE o.elo IS NULL) AS opponents_without_elo
    FROM team_games tg
    LEFT JOIN ratings o ON o.season = tg.season AND o.team_id = tg.opponent_id
    GROUP BY tg.season, tg.team_id
),
fbs_teams AS (
    SELECT t.*, r.elo
    FROM teams t
    LEFT JOIN ratings r ON r.season = t.season AND r.team_id = t.team_id
    WHERE t.classification = 'fbs'
),
polls AS (
    SELECT DISTINCT
        season,
        poll,
        CASE WHEN season_type = 'postseason' THEN 100 + week ELSE week END AS week_index,
        rank,
        team_id,
        school
    FROM core.rankings
    WHERE season {seasons}
      AND poll IN ('{COMMITTEE_POLL}', '{AP_POLL}')
),
committee_weeks AS (
    SELECT
        season,
        COUNT(DISTINCT week_index) AS committee_weeks,
        MIN(week_index) AS first_week,
        MAX(week_index) AS final_week
    FROM polls
    WHERE poll = '{COMMITTEE_POLL}'
    GROUP BY season
),
final_polls AS (
    -- Both polls in the week of the committee's last ranking.
    SELECT p.season, p.poll, p.rank, f.team_id
    FROM polls p
    JOIN committee_weeks w ON w.season = p.season AND w.final_week = p.week_index
    LEFT JOIN fbs_teams f
        ON f.season = p.season
       AND (f.team_id = p.team_id OR (p.team_id IS NULL AND f.team = p.school))
)"""


def readiness_sql(first: int, last: int) -> str:
    """Counts, weeks and a status. Never add a team, rank, rating or record column."""
    return f"""{_base_cte(first, last)},
final_counts AS (
    SELECT
        season,
        COUNT(*) FILTER (WHERE poll = '{COMMITTEE_POLL}') AS final_rows,
        COUNT(DISTINCT rank) FILTER (
            WHERE poll = '{COMMITTEE_POLL}' AND rank BETWEEN 1 AND {RANKED_TEAMS}
        ) AS final_ranks,
        COUNT(DISTINCT team_id) FILTER (WHERE poll = '{COMMITTEE_POLL}') AS matched_teams,
        COUNT(*) FILTER (WHERE poll = '{AP_POLL}') AS ap_rows
    FROM final_polls
    GROUP BY season
),
inputs AS (
    SELECT
        season,
        COUNT(*) AS fbs_teams,
        COUNT(*) FILTER (
            WHERE elo IS NULL OR sos IS NULL OR opponents_without_elo > 0
        ) AS teams_missing_inputs
    FROM fbs_teams
    GROUP BY season
),
participants AS (
    SELECT DISTINCT ON (season, team__id) season, team__id AS team_id, committee_rank
    FROM core.cfp_participants
    WHERE season BETWEEN {first} AND {last}
    ORDER BY season, team__id, _dlt_load_id DESC, _dlt_id DESC
),
cfp_check AS (
    SELECT
        p.season,
        COUNT(*) AS cfp_ranks_checked,
        COUNT(*) FILTER (WHERE f.rank IS DISTINCT FROM p.committee_rank) AS cfp_ranks_wrong
    FROM participants p
    LEFT JOIN final_polls f
        ON f.season = p.season AND f.team_id = p.team_id AND f.poll = '{COMMITTEE_POLL}'
    WHERE p.committee_rank IS NOT NULL
    GROUP BY p.season
),
title_games AS (
    SELECT g.season, COUNT(*) AS title_games_labelled
    FROM games g
    JOIN title_weeks t ON t.season = g.season AND t.title_week = g.week
    WHERE g.home_classification = 'fbs' AND g.notes ILIKE '%championship%'
    GROUP BY g.season
)
SELECT
    s.season,
    COALESCE(w.committee_weeks, 0) AS committee_weeks,
    w.first_week,
    w.final_week,
    t.title_week,
    COALESCE(c.final_rows, 0) AS final_rows,
    COALESCE(c.matched_teams, 0) AS matched_teams,
    COALESCE(c.ap_rows, 0) AS ap_rows,
    COALESCE(i.fbs_teams, 0) AS fbs_teams,
    COALESCE(i.teams_missing_inputs, 0) AS teams_missing_inputs,
    COALESCE(x.cfp_ranks_checked, 0) AS cfp_ranks_checked,
    COALESCE(x.cfp_ranks_wrong, 0) AS cfp_ranks_wrong,
    COALESCE(g.title_games_labelled, 0) AS title_games_labelled,
    CASE
        WHEN w.season IS NULL THEN 'NO_COMMITTEE'
        WHEN t.title_week IS NULL
          OR NOT (w.final_week = t.title_week + 1 OR w.final_week > 100) THEN 'NO_FINAL'
        WHEN c.final_rows <> {RANKED_TEAMS} OR c.final_ranks <> {RANKED_TEAMS} THEN 'BAD_RANKS'
        WHEN c.matched_teams <> {RANKED_TEAMS} THEN 'UNMATCHED_TEAMS'
        WHEN i.fbs_teams < {MIN_FBS_TEAMS} OR i.teams_missing_inputs > 0 THEN 'MISSING_INPUTS'
        WHEN x.cfp_ranks_wrong > 0 THEN 'CFP_MISMATCH'
        ELSE '{READY}'
    END AS status
FROM seasons s
LEFT JOIN committee_weeks w ON w.season = s.season
LEFT JOIN title_weeks t ON t.season = s.season
LEFT JOIN final_counts c ON c.season = s.season
LEFT JOIN inputs i ON i.season = s.season
LEFT JOIN cfp_check x ON x.season = s.season
LEFT JOIN title_games g ON g.season = s.season
ORDER BY s.season
"""


def inputs_sql(first: int, last: int) -> str:
    """One row per FBS team and season: three inputs, the final rank and the AP rank."""
    return f"""{_base_cte(first, last)}
SELECT
    f.season,
    f.team_id,
    f.team,
    CAST(f.wins AS double precision) / f.games AS win_pct,
    f.sos,
    f.elo,
    c.rank AS committee_rank,
    a.rank AS ap_rank
FROM fbs_teams f
LEFT JOIN final_polls c
    ON c.season = f.season AND c.team_id = f.team_id AND c.poll = '{COMMITTEE_POLL}'
LEFT JOIN (
    -- AP is context only: one row per team, even if it is listed under two school names.
    SELECT season, team_id, MIN(rank) AS rank
    FROM final_polls
    WHERE poll = '{AP_POLL}'
    GROUP BY season, team_id
) a ON a.season = f.season AND a.team_id = f.team_id
ORDER BY f.season, f.team_id
"""


def render_readiness(last: int = DEFAULT_THROUGH_SEASON) -> str:
    """One complete, pasteable SELECT statement with a header comment."""
    return (
        f"-- playoff committee: readiness, seasons {FIRST_SEASON}-{last}. Read-only, one SELECT.\n"
        "-- Generated by: python scripts/committee_model.py readiness --print-sql "
        f"--through-season {last}\n"
        "-- Definitions: docs/plans/2027-01-01-playoff-committee-study.md\n"
        f"{readiness_sql(FIRST_SEASON, last).rstrip()};\n"
    )


def fetch(conn, *queries: str) -> list[list[dict[str, Any]]]:
    """Run the queries in one read-only snapshot."""
    conn.set_session(readonly=True, isolation_level="REPEATABLE READ")
    results = []
    with conn.cursor() as cur:
        cur.execute(f"SET LOCAL statement_timeout = '{STATEMENT_TIMEOUT}'")
        for sql in queries:
            cur.execute(sql)
            names = [column[0] for column in cur.description]
            results.append([dict(zip(names, row, strict=True)) for row in cur.fetchall()])
    conn.rollback()
    return results


# --- Model ------------------------------------------------------------------


@dataclass(frozen=True)
class Season:
    """One season's FBS teams. Every array is in the same team order."""

    season: int
    teams: tuple[str, ...]
    win_pct: np.ndarray
    elo: np.ndarray
    features: np.ndarray  # standardised, one column per FEATURES entry
    committee: np.ndarray  # final rank, or UNRANKED
    ap: np.ndarray  # AP rank in the same week, or UNRANKED


def standardize(values: np.ndarray) -> np.ndarray:
    """Mean 0 and SD 1 within one season."""
    if not np.isfinite(values).all():
        raise ValueError("an input is missing; refusing to fill it")
    spread = values.std()
    if spread == 0:
        raise ValueError("an input is the same for every team")
    return (values - values.mean()) / spread


def build_seasons(rows: Sequence[dict[str, Any]]) -> dict[int, Season]:
    grouped: dict[int, list[dict[str, Any]]] = {}
    for row in rows:
        grouped.setdefault(int(row["season"]), []).append(row)

    def ranks(members: list[dict[str, Any]], key: str) -> np.ndarray:
        return np.array([UNRANKED if r[key] is None else int(r[key]) for r in members])

    seasons = {}
    for season, members in sorted(grouped.items()):
        raw = {name: np.array([r[name] for r in members], dtype=float) for name in FEATURES}
        seasons[season] = Season(
            season=season,
            teams=tuple(r["team"] for r in members),
            win_pct=raw["win_pct"],
            elo=raw["elo"],
            features=np.column_stack([standardize(raw[name]) for name in FEATURES]),
            committee=ranks(members, "committee_rank"),
            ap=ranks(members, "ap_rank"),
        )
    return seasons


def _in_committee_order(season: Season) -> tuple[np.ndarray, int]:
    """Features with ranked teams first, in rank order, and how many are ranked."""
    order = np.argsort(season.committee, kind="stable")
    return season.features[order], int((season.committee <= RANKED_TEAMS).sum())


def _objective(groups: Sequence[tuple[np.ndarray, int]], beta: np.ndarray, ridge: float) -> float:
    total = -0.5 * ridge * float(beta @ beta)
    for features, ranked in groups:
        scores = features @ beta
        for pick in range(ranked):
            total += scores[pick] - np.logaddexp.reduce(scores[pick:])
    return float(total)


def fit_plackett_luce(seasons: Sequence[Season], ridge: float = RIDGE) -> np.ndarray:
    """Coefficients that best explain picking #1 from every team, then #2, and so on."""
    groups = [_in_committee_order(season) for season in seasons]
    size = groups[0][0].shape[1]
    beta = np.zeros(size)
    current = _objective(groups, beta, ridge)
    for _ in range(MAX_NEWTON_STEPS):
        gradient = -ridge * beta
        curvature = ridge * np.eye(size)
        for features, ranked in groups:
            scores = features @ beta
            for pick in range(ranked):
                left = features[pick:]
                weights = np.exp(scores[pick:] - np.logaddexp.reduce(scores[pick:]))
                mean = weights @ left
                gradient += features[pick] - mean
                curvature += (left * weights[:, None]).T @ left - np.outer(mean, mean)
        step = np.linalg.solve(curvature, gradient)
        if gradient @ step < TOLERANCE:
            return beta + step
        scale = 1.0
        while (proposed := _objective(groups, beta + scale * step, ridge)) < current:
            scale /= 2
        beta, current = beta + scale * step, proposed
    raise RuntimeError("the committee model did not converge")


def rank_by(teams: Sequence[str], *keys: np.ndarray) -> np.ndarray:
    """Rank 1 = highest on the first key; later keys, then the team name, break ties."""
    order = sorted(range(len(teams)), key=lambda i: (*(-key[i] for key in keys), teams[i]))
    ranks = np.empty(len(teams), dtype=int)
    ranks[order] = np.arange(1, len(teams) + 1)
    return ranks


def overlap(ranks: np.ndarray, committee: np.ndarray, size: int) -> int:
    return int(((ranks <= size) & (committee <= size)).sum())


def rank_error(ranks: np.ndarray, committee: np.ndarray) -> Fraction:
    """Mean absolute error over the committee's top 12; ranks past 25 count as 26."""
    field = committee <= FIELD
    total = np.abs(np.minimum(ranks, UNRANKED) - committee)[field].sum()
    return Fraction(int(total), int(field.sum()))


def field_probabilities(scores: np.ndarray, draws: int = DRAWS, seed: int = SEED) -> np.ndarray:
    """Chance each team is in the top 12: Gumbel noise turns scores into drawn rankings."""
    noisy = scores + np.random.default_rng(seed).gumbel(size=(draws, len(scores)))
    chosen = np.argpartition(-noisy, FIELD - 1, axis=1)[:, :FIELD]
    return np.bincount(chosen.ravel(), minlength=len(scores)) / draws


# --- Evaluation -------------------------------------------------------------


@dataclass(frozen=True)
class Holdout:
    """One held-out season, predicted from earlier seasons only."""

    season: int
    train: tuple[int, ...]
    coefficients: np.ndarray
    ranks: dict[str, np.ndarray]  # model, elo, record, ap
    committee: np.ndarray
    teams: tuple[str, ...]
    brier: float


def walk_forward(seasons: dict[int, Season], first: int, last: int) -> list[Holdout]:
    results = []
    for year in range(first + MIN_TRAIN_SEASONS, last + 1):
        held, train = seasons[year], tuple(range(first, year))
        beta = fit_plackett_luce([seasons[y] for y in train])
        scores = held.features @ beta
        selected = (held.committee <= FIELD).astype(float)
        results.append(
            Holdout(
                season=year,
                train=train,
                coefficients=beta,
                ranks={
                    "model": rank_by(held.teams, scores),
                    "elo": rank_by(held.teams, held.elo),
                    "record": rank_by(held.teams, held.win_pct, held.elo),
                    "ap": held.ap,
                },
                committee=held.committee,
                teams=held.teams,
                brier=float(((field_probabilities(scores) - selected) ** 2).mean()),
            )
        )
    return results


def _mean(results: Sequence[Holdout], name: str, measure) -> Fraction:
    """Exact, so that equal totals compare equal however the seasons split them."""
    return Fraction(sum(measure(r.ranks[name], r.committee) for r in results), len(results))


def summarize(results: Sequence[Holdout]) -> dict[str, float]:
    """The reported metrics. Each delta is against the better baseline on that metric."""

    def top12(ranks: np.ndarray, committee: np.ndarray) -> int:
        return overlap(ranks, committee, FIELD)

    def top4(ranks: np.ndarray, committee: np.ndarray) -> int:
        return overlap(ranks, committee, 4)

    hits, error = _mean(results, "model", top12), _mean(results, "model", rank_error)
    best_hits = max(_mean(results, name, top12) for name in ("elo", "record"))
    best_error = min(_mean(results, name, rank_error) for name in ("elo", "record"))
    # Subtract as fractions and round once: the pass mark's "< 0" must fail an exact tie.
    return {
        "top12_overlap_mean": float(hits),
        "top12_overlap_delta": float(hits - best_hits),
        "rank_error_mean": float(error),
        "rank_error_delta": float(error - best_error),
        "top4_overlap_mean": float(_mean(results, "model", top4)),
        "top12_brier": float(np.mean([r.brier for r in results])),
    }


def report(results: Sequence[Holdout], values: dict[str, float]) -> None:
    for r in results:
        scores = " ".join(
            f"{name}_top12={overlap(ranks, r.committee, FIELD)} "
            f"{name}_error={float(rank_error(ranks, r.committee)):.2f}"
            for name, ranks in r.ranks.items()
        )
        print(f"HOLDOUT season={r.season} train={r.train[0]}-{r.train[-1]} {scores}")
        weights = " ".join(
            f"{name}={value:+.3f}" for name, value in zip(FEATURES, r.coefficients, strict=True)
        )
        print(f"COEFFICIENTS season={r.season} {weights}")
        for i in np.argsort(r.committee, kind="stable"):
            if (r.committee[i] <= FIELD) != (r.ranks["model"][i] <= FIELD):
                place = r.committee[i] if r.committee[i] <= RANKED_TEAMS else "unranked"
                model_rank = r.ranks["model"][i]
                print(
                    f"MISSED season={r.season} team={r.teams[i]!r} "
                    f"committee={place} model={model_rank}"
                )
    print("SUMMARY " + " ".join(f"{name}={value:.4f}" for name, value in values.items()))


def evaluate(conn, registration: dict, first: int, last: int) -> int:
    readiness, rows = fetch(conn, readiness_sql(first, last), inputs_sql(first, last))
    waiting = [row for row in readiness if row["status"] != READY]
    if waiting:
        for row in waiting:
            print(f"NOT_READY season={row['season']} status={row['status']}")
        print(result_line(registration, "untestable", []))
        return 1
    results = walk_forward(build_seasons(rows), first, last)
    values = summarize(results)
    report(results, values)
    measurement = {"unit": MODEL_UNIT, "n": len(results), "values": values}
    print(result_line(registration, "measured", [measurement]))
    return 0


# --- Command line -----------------------------------------------------------


def _season(value: str) -> int:
    season = int(value)
    if not FIRST_SEASON <= season < 2100:
        raise argparse.ArgumentTypeError(f"must be {FIRST_SEASON} or later and before 2100")
    return season


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Model the playoff committee (read-only)")
    actions = parser.add_subparsers(dest="action", required=True)
    action = actions.add_parser("readiness", help="is each season's data complete?")
    action.add_argument("--through-season", type=_season, default=DEFAULT_THROUGH_SEASON)
    action.add_argument("--print-sql", action="store_true", help="print the query and stop")
    action = actions.add_parser("evaluate", help="run the registered test once")
    action.add_argument("--hypothesis", required=True, help="registered ID, such as H-0001")
    action.add_argument("--from", dest="first", type=_season, required=True)
    action.add_argument("--to", dest="last", type=_season, required=True)
    return parser


def _fail(message: str) -> int:
    print(json.dumps({"error": message}), file=sys.stderr)
    return 1


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    registration = None
    if args.action == "readiness":
        if args.print_sql:
            sys.stdout.write(render_readiness(args.through_season))
            return 0
    else:
        if args.last < args.first + MIN_TRAIN_SEASONS:
            parser.error(f"--to must be at least {MIN_TRAIN_SEASONS} seasons after --from")
        try:
            require_development_season(args.last)
            registration = require_test(
                args.hypothesis,
                runner=COMMITTEE,
                window=(args.first, args.last),
                available=(CANDIDATE,),
            )
        except NotAuthorized as exc:
            print(f"NOT AUTHORIZED: {exc}", file=sys.stderr)
            return 3

    database_url = os.environ.get(DATABASE_ENV)
    if not database_url:
        return _fail(f"{DATABASE_ENV} is required; no other credential source is used")

    conn = None
    try:
        conn = connect_database(database_url)
        if registration is not None:
            return evaluate(conn, registration, args.first, args.last)
        (rows,) = fetch(conn, render_readiness(args.through_season))
    except Exception as exc:
        return _fail(_redact_error(exc, database_url))
    finally:
        if conn is not None:
            conn.close()

    writer = csv.DictWriter(sys.stdout, fieldnames=list(rows[0]), lineterminator="\n")
    writer.writeheader()
    writer.writerows(rows)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
