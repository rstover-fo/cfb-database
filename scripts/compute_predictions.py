#!/usr/bin/env python3
"""Compute house predictions (Elo + ridge-EPA blend) vs the market line.

Architecture mirrors scripts/compute_house_elo.py: the prediction math
(`elo_margin`, `epa_margin`, `blend_margin`, `elo_win_prob`, `compute_edge`,
plus the small lookup helpers below them) is pure -- plain floats/dicts, no
I/O -- so it is fully unit-testable without a database (see
tests/test_predictions.py). Everything below `# --- I/O layer ---` is a thin
wrapper: fetch games + ratings + market lines, feed them through the pure
functions, append the results to predictions.game_predictions
(src/schemas/migrations/024_predictions_schema.sql).

House Elo's `expected_score` (the 400-scale logistic) and the season-carryover
constants (`EloEngine.SEED`, `EloEngine.CARRYOVER`) are imported from
compute_house_elo rather than re-derived, per
docs/plans/2026-07-21-tier2-analytics-plan.md.

Every game gets TWO rows, one per model_version:
  - MODEL_ELO ("elo_v1"): expected_home_margin = elo_margin, epa_margin
    column is always NULL (this model never looks at EPA).
  - MODEL_BLEND ("elo_epa_blend_v1"): expected_home_margin =
    blend_margin(elo_margin, epa_margin); epa_margin column holds the
    computed value, or NULL if either team lacks a usable ridge-EPA fit
    (blend then falls back to Elo-only for expected_home_margin too).
home_win_prob is Elo-only in BOTH rows.

Usage:
    python scripts/compute_predictions.py
        Score upcoming/pending games: NOT completed games in the current
        season or any already-published next-season schedule. Ratings come
        from the live analytics.house_elo_current snapshot (with carryover
        applied for teams whose snapshot predates the game's season) and the
        current analytics.adjusted_epa_build fit (current-or-previous season
        only, per team). Market line: latest betting.line_snapshots per game
        if that table exists, else betting.lines. prediction_date is written
        as `(now() AT TIME ZONE 'utc')::date` -- a SQL-side expression, not a
        Python-computed value -- so every row in the batch gets the exact
        same date the DB itself would use, one single commit.

    python scripts/compute_predictions.py --backfill 2015 2025
        Retroactively score completed games as walk-forward reconstructions.
        Elo comes from analytics.house_elo_game and EPA defaults to the
        leak-free as-of-week ladder described below. A known kickoff is
        required and becomes simulated_as_of_at. Every run appends new rows.

    python scripts/compute_predictions.py --backfill 2015 2025 --as-of-week
        Compatibility alias for the default leak-free backfill behavior:
        the EPA arm reads analytics.adjusted_epa_week_build coefficients
        ENTERING each game's week (greatest stored week_index <= the game's
        week_index with plays >= MIN_TEAM_PLAYS), falling back to the
        PRIOR-season full-season fit (known before the season started), else
        Elo-only for that game's blend. The Elo arm is untouched -- elo_v1
        rows are byte-identical with or without this flag, which is exactly
        the Gate A invariant. week_index convention matches
        scripts/build_features.py: week for regular season, 100 + week for
        postseason.

    python scripts/compute_predictions.py --backfill 2015 2025 \
        --hindsight-experiment LABEL
        Explicitly score the blend from same-season full-season EPA. These
        append-only rows are labeled hindsight_experiment and remain outside
        published forecast evaluation.
"""

import argparse
import logging
import sys

from scripts import compute_house_elo as house_elo_module
from scripts.compute_house_elo import EloEngine, expected_score
from scripts.prediction_provenance import (
    ARTIFACT_SCHEMA_VERSION,
    HINDSIGHT_EXPERIMENT,
    INPUT_SCHEMA_VERSION,
    PUBLISHED_FORECAST,
    WALK_FORWARD_RECONSTRUCTION,
    attach_prediction_provenance,
    identify_model_artifact,
    implementation_fingerprint,
    insert_model_artifacts,
)
from src.pipelines.game_identity import eligible_game_sql

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger(__name__)

# =============================================================================
# Pure prediction math -- no I/O, no DB, unit-tested directly.
# Parameters are FINAL per the design doc; see the plan's tunable ledger.
# =============================================================================

PLAYS = 68
BLEND_ELO = 0.6
BLEND_EPA = 0.4
MODEL_ELO = "elo_v1"
MODEL_BLEND = "elo_epa_blend_v1"

# As-of-week EPA lookup (--as-of-week backfill). Values mirror
# scripts/build_features.py (which cannot be imported here -- it imports
# resolve_elo/fetch_elo_current from this module); keep the two in sync.
POSTSEASON_WEEK_OFFSET = 100
MIN_TEAM_PLAYS = 150


def elo_margin(home_elo: float, away_elo: float, neutral: bool) -> float:
    """Elo-implied expected home margin: elo_diff/DIVISOR, plus a home-field
    bump of HFA/DIVISOR unless the game is at a neutral site."""
    hfa = 0.0 if neutral else EloEngine.HFA
    return (home_elo - away_elo + hfa) / EloEngine.DIVISOR


def elo_win_prob(home_elo: float, away_elo: float, neutral: bool) -> float:
    """Elo-only home win probability (canonical 400-scale logistic), used as
    home_win_prob for BOTH model_versions -- the blend only changes the
    expected margin, never the win probability."""
    hfa = 0.0 if neutral else EloEngine.HFA
    return expected_score(home_elo - away_elo + hfa)


def epa_margin(
    off_h: float, def_h: float, off_a: float, def_a: float, hfa_coef: float, neutral: bool
) -> float:
    """Ridge-adjusted-EPA implied expected home margin.

    Sign convention (analytics.adjusted_epa_build): off_coef higher = better
    offense; def_coef LOWER/more negative = better defense (EPA allowed
    above average), so `def_a` is ADDED (a stingy away defense pulls the
    home margin down) and `def_h` is SUBTRACTED (a stingy home defense pulls
    the home margin up). hfa_coef is the home team's row's fitted
    home-field-advantage coefficient for that team's season; zeroed at a
    neutral site.
    """
    per_play_edge = (off_h + def_a) - (off_a + def_h)
    hfa_term = hfa_coef * PLAYS * (0 if neutral else 1)
    return per_play_edge * PLAYS + hfa_term


def blend_margin(elo_m: float, epa_m: float | None) -> float:
    """0.6*Elo + 0.4*EPA blend; falls back to Elo-only when EPA is
    unavailable (thin/pre-2004 data, or either team missing a ridge fit)."""
    if epa_m is None:
        return elo_m
    return BLEND_ELO * elo_m + BLEND_EPA * epa_m


def compute_edge(
    expected_home_margin: float, market_spread: float | None
) -> tuple[float | None, str | None]:
    """Compare the model's expected home margin against the market.

    market_home_margin = -market_spread (negative spread = home favored,
    matching api/003_game_detail.sql's cover logic). edge =
    expected_home_margin - market_home_margin = expected_home_margin +
    market_spread; edge > 0 means the model likes home more than the market
    does (home undervalued) -> pick home. edge == 0 also picks home (no
    "push" pick). Returns (None, None) when there is no market line to
    compare against.
    """
    if market_spread is None:
        return None, None
    edge = expected_home_margin + market_spread
    edge_pick = "home" if edge >= 0 else "away"
    return edge, edge_pick


def carryover_rating(rating: float, elapsed: int) -> float:
    """Regress `rating` toward EloEngine.SEED for `elapsed` seasons with no
    persisted house_elo_game activity, replicating EloEngine.start_season's
    per-team carryover exactly (SEED/CARRYOVER imported, not re-derived).
    A no-op when elapsed <= 0 (rating is already current)."""
    if elapsed <= 0:
        return rating
    offset = rating - EloEngine.SEED
    return EloEngine.SEED + offset * (EloEngine.CARRYOVER**elapsed)


def resolve_elo(team: str, season: int, elo_current: dict[str, tuple[float, int]]) -> float:
    """Rating to use for `team` in a game played in `season`, from the
    analytics.house_elo_current snapshot ({team: (rating, snapshot_season)}).
    Missing team -> EloEngine.SEED (1500). A snapshot older than `season`
    gets carryover_rating applied for the elapsed seasons."""
    entry = elo_current.get(team)
    if entry is None:
        return EloEngine.SEED
    rating, snapshot_season = entry
    return carryover_rating(rating, season - snapshot_season)


def lookup_epa_coefs(
    epa_by_team_season: dict[tuple[str, int], dict], team: str, season: int, lookback: int
) -> dict | None:
    """Return `team`'s analytics.adjusted_epa_build row for the greatest
    season in [season - lookback, season], or None if none qualifies.

    lookback=1 (upcoming mode): current-or-immediately-previous season only.
    lookback=0 (backfill mode): same-season only (documented leaky-for-blend
    -- see marts/038_prediction_accuracy.sql's header).
    """
    for candidate in range(season, season - lookback - 1, -1):
        row = epa_by_team_season.get((team, candidate))
        if row is not None:
            return row
    return None


def compute_week_index(week: int, season_type: str) -> int:
    """Monotone week ordering: raw week for regular season, 100 + week for
    postseason (CFBD restarts postseason week numbering at 1). Must match
    scripts/build_features.py / migration 027's convention."""
    if season_type == "postseason":
        return POSTSEASON_WEEK_OFFSET + week
    return week


def lookup_epa_coefs_asof(
    week_rows_by_team: dict[str, list[tuple[int, dict]]],
    prior_by_team_season: dict[tuple[str, int], dict],
    team: str,
    season: int,
    week_index: int,
    min_plays: int = MIN_TEAM_PLAYS,
) -> tuple[dict | None, str]:
    """As-of EPA ladder for one team entering `week_index` (Tier 3 Pillar A).

    1. Greatest analytics.adjusted_epa_week_build entry with stored
       week_index <= the game's week_index AND plays >= min_plays -> "week".
    2. Else the team's PRIOR-season (season-1) full-season fit -> "prior_season".
    3. Else (None, "none") -- caller's blend falls back to Elo-only.

    `week_rows_by_team[team]` must be sorted ascending by week_index.
    """
    best: dict | None = None
    for wi, row in week_rows_by_team.get(team, []):
        if wi > week_index:
            break
        if row.get("plays") is not None and row["plays"] >= min_plays:
            best = row
    if best is not None:
        return best, "week"
    prior = prior_by_team_season.get((team, season - 1))
    if prior is not None:
        return prior, "prior_season"
    return None, "none"


def build_predictions_for_game(
    game: dict,
    home_elo: float,
    away_elo: float,
    epa_by_team_season: dict[tuple[str, int], dict],
    epa_lookback: int,
    market: dict | None,
    epa_rows: tuple[dict | None, dict | None] | None = None,
) -> list[dict]:
    """Build the two model_version rows (elo_v1, elo_epa_blend_v1) for one
    game. `game` needs: game_id, season, week, season_type, home_team,
    away_team, neutral_site. `market` is {"provider", "spread",
    "captured_at"} or None. Returns dicts with every predictions.game_predictions
    value column except computed_at/prediction_date (added by the caller).

    `epa_rows` (as-of-week mode): pre-resolved (home_row, away_row) from
    lookup_epa_coefs_asof, bypassing the internal same-season lookup. The
    Elo arm never depends on it -- elo_v1 output is identical either way."""
    neutral = bool(game.get("neutral_site"))
    elo_m = elo_margin(home_elo, away_elo, neutral)
    win_prob = elo_win_prob(home_elo, away_elo, neutral)

    if epa_rows is not None:
        home_epa_row, away_epa_row = epa_rows
    else:
        home_epa_row = lookup_epa_coefs(
            epa_by_team_season, game["home_team"], game["season"], epa_lookback
        )
        away_epa_row = lookup_epa_coefs(
            epa_by_team_season, game["away_team"], game["season"], epa_lookback
        )
    epa_m = None
    if home_epa_row is not None and away_epa_row is not None:
        epa_m = epa_margin(
            home_epa_row["off_coef"],
            home_epa_row["def_coef"],
            away_epa_row["off_coef"],
            away_epa_row["def_coef"],
            home_epa_row["hfa_coef"],
            neutral,
        )

    if market:
        market_provider = market.get("provider")
        market_spread = market.get("spread")
        market_home_margin = -market_spread if market_spread is not None else None
        market_captured_at = market.get("captured_at")
    else:
        market_provider = None
        market_spread = None
        market_home_margin = None
        market_captured_at = None

    base = {
        "game_id": game["game_id"],
        "season": game["season"],
        "week": game["week"],
        "season_type": game["season_type"],
        "home_team": game["home_team"],
        "away_team": game["away_team"],
        "neutral_site": neutral,
        "home_elo_pregame": home_elo,
        "away_elo_pregame": away_elo,
        "elo_margin": elo_m,
        "home_win_prob": win_prob,
        "market_provider": market_provider,
        "market_home_margin": market_home_margin,
        "market_spread": market_spread,
        "market_captured_at": market_captured_at,
    }

    rows = []
    for model_version, expected, epa_col in (
        (MODEL_ELO, elo_m, None),
        (MODEL_BLEND, blend_margin(elo_m, epa_m), epa_m),
    ):
        edge, edge_pick = compute_edge(expected, market_spread)
        rows.append(
            {
                **base,
                "model_version": model_version,
                "epa_margin": epa_col,
                "expected_home_margin": expected,
                "edge": edge,
                "edge_pick": edge_pick,
            }
        )
    return rows


def closed_form_model_artifacts() -> dict[str, tuple[str, dict]]:
    """Return content-addressed artifacts for both transparent models."""
    implementation = implementation_fingerprint(house_elo_module, sys.modules[__name__])
    common_parameters = {
        "elo_seed": EloEngine.SEED,
        "elo_home_field_advantage": EloEngine.HFA,
        "elo_margin_divisor": EloEngine.DIVISOR,
        "elo_carryover": EloEngine.CARRYOVER,
    }
    elo_artifact = {
        "schema_version": ARTIFACT_SCHEMA_VERSION,
        "artifact_kind": "closed_form",
        "parameters": common_parameters,
        "implementation": implementation,
    }
    blend_artifact = {
        "schema_version": ARTIFACT_SCHEMA_VERSION,
        "artifact_kind": "closed_form",
        "parameters": {
            **common_parameters,
            "plays_per_game": PLAYS,
            "blend_elo_weight": BLEND_ELO,
            "blend_epa_weight": BLEND_EPA,
            "as_of_min_team_plays": MIN_TEAM_PLAYS,
            "postseason_week_offset": POSTSEASON_WEEK_OFFSET,
        },
        "implementation": implementation,
    }
    return {
        MODEL_ELO: identify_model_artifact(MODEL_ELO, elo_artifact),
        MODEL_BLEND: identify_model_artifact(MODEL_BLEND, blend_artifact),
    }


_GAME_INPUT_COLUMNS = (
    "game_id",
    "season",
    "week",
    "season_type",
    "start_date",
    "home_team",
    "away_team",
    "neutral_site",
)


def closed_form_input_snapshot(
    game: dict,
    *,
    model_version: str,
    home_elo: float,
    away_elo: float,
    market: dict | None,
    home_epa: dict | None = None,
    away_epa: dict | None = None,
    epa_source: str | None = None,
) -> dict:
    """Capture the exact game, rating, EPA, and market values consumed."""
    snapshot = {
        "schema_version": INPUT_SCHEMA_VERSION,
        "game": {column: game.get(column) for column in _GAME_INPUT_COLUMNS},
        "elo": {"home": home_elo, "away": away_elo},
        "market": market,
    }
    if model_version == MODEL_BLEND:
        snapshot["epa"] = {
            "source": epa_source,
            "home": home_epa,
            "away": away_epa,
        }
    return snapshot


# =============================================================================
# --- I/O layer --- (thin: fetch games/ratings/market, drive the math, write)
# =============================================================================


def get_db_url() -> str:
    """Get database URL from dlt secrets or environment.

    Copied from scripts/compute_house_elo.py's get_db_url pattern (each
    compute_*.py script keeps its own copy rather than importing across
    scripts for this one utility).
    """
    import os

    import dlt

    url = None
    try:
        creds = dlt.secrets.get("destination.postgres.credentials")
        if creds:
            url = str(creds)
    except Exception:
        pass

    if not url:
        url = os.environ.get("SUPABASE_DB_URL") or os.environ.get("DATABASE_URL")

    if not url:
        raise RuntimeError(
            "No database URL found. Set destination.postgres.credentials in "
            ".dlt/secrets.toml or SUPABASE_DB_URL environment variable."
        )

    if "options=" not in url:
        separator = "&" if "?" in url else "?"
        url = f"{url}{separator}options=-c%20statement_timeout%3D0"

    return url


TARGET_GAMES_QUERY = f"""
    SELECT id AS game_id, season, week, season_type, start_date, neutral_site,
           home_team, away_team
    FROM core.games
    WHERE NOT COALESCE(completed, false)
      AND {eligible_game_sql("id")}
      AND season >= (
          SELECT COALESCE(MAX(season), 0) FROM core.games
          WHERE completed AND {eligible_game_sql("id")}
      )
    ORDER BY season, start_date NULLS LAST, id
"""

BACKFILL_GAMES_QUERY = f"""
    SELECT game_id, season, week, season_type, start_date, neutral_site,
           home_team, away_team, home_pregame_elo, away_pregame_elo
    FROM analytics.house_elo_game
    WHERE season = %s
      AND {eligible_game_sql("game_id")}
    ORDER BY start_date NULLS LAST, game_id
"""

# dlt stores whole-point spreads in `spread` (bigint) and half-point spreads in
# `spread__v_double`, never both. Reading only `spread` loses every half-point line.
MARKET_SNAPSHOTS_QUERY = """
    SELECT DISTINCT ON (game_id)
           game_id,
           provider,
           COALESCE(spread__v_double, CAST(spread AS double precision)) AS spread,
           captured_at
    FROM betting.line_snapshots
    WHERE game_id = ANY(%s)
    ORDER BY game_id, CASE WHEN provider = 'consensus' THEN 0 ELSE 1 END, captured_at DESC
"""

# dlt adds `spread__v_double` only when it first loads a half point, so a table it
# just created has `spread` alone, and every line in it is a whole number.
MARKET_SNAPSHOTS_WHOLE_POINT_QUERY = """
    SELECT DISTINCT ON (game_id)
           game_id,
           provider,
           CAST(spread AS double precision) AS spread,
           captured_at
    FROM betting.line_snapshots
    WHERE game_id = ANY(%s)
    ORDER BY game_id, CASE WHEN provider = 'consensus' THEN 0 ELSE 1 END, captured_at DESC
"""

MARKET_LINES_QUERY = """
    SELECT DISTINCT ON (game_id) game_id, provider, spread
    FROM betting.lines
    WHERE game_id = ANY(%s)
    ORDER BY game_id, CASE WHEN provider = 'consensus' THEN 0 ELSE 1 END, provider
"""

# Column order matches the mutable-free writer contract. Database triggers own
# created_at and published_at; the templates below own only the compatibility
# computed_at/prediction_date columns.
_ROW_COLUMNS = [
    "model_version",
    "game_id",
    "season",
    "week",
    "season_type",
    "home_team",
    "away_team",
    "neutral_site",
    "home_elo_pregame",
    "away_elo_pregame",
    "elo_margin",
    "epa_margin",
    "expected_home_margin",
    "home_win_prob",
    "market_provider",
    "market_home_margin",
    "market_spread",
    "market_captured_at",
    "edge",
    "edge_pick",
    "evaluation_mode",
    "simulated_as_of_at",
    "experiment_label",
    "fit_id",
    "input_hash",
    "input_snapshot",
]

_INSERT_SQL = """
    INSERT INTO predictions.game_predictions (
        computed_at, prediction_date, model_version, game_id, season, week,
        season_type, home_team, away_team, neutral_site,
        home_elo_pregame, away_elo_pregame, elo_margin, epa_margin,
        expected_home_margin, home_win_prob,
        market_provider, market_home_margin, market_spread, market_captured_at,
        edge, edge_pick, evaluation_mode, simulated_as_of_at, experiment_label,
        fit_id, input_hash, input_snapshot
    ) VALUES %s
"""

_ROW_PLACEHOLDERS = ", ".join(["%s"] * len(_ROW_COLUMNS))
# Upcoming mode: prediction_date is a fixed SQL-side expression (same value
# for every row in the batch -- one INSERT statement, one transaction-local
# `now()`), never a Python-computed date.
_UPCOMING_TEMPLATE = (
    f"(statement_timestamp(), "
    f"(statement_timestamp() AT TIME ZONE 'utc')::date, {_ROW_PLACEHOLDERS})"
)
# Backfill mode: prediction_date varies per game (each game's start_date),
# so it is a bound parameter, prepended ahead of the shared row values.
_BACKFILL_TEMPLATE = f"(statement_timestamp(), %s, {_ROW_PLACEHOLDERS})"


def _row_values(row: dict, json_adapter) -> tuple:
    return tuple(json_adapter(row[c]) if c == "input_snapshot" else row[c] for c in _ROW_COLUMNS)


def table_exists(conn, schema: str, table: str) -> bool:
    with conn.cursor() as cur:
        cur.execute("SELECT to_regclass(%s)", (f"{schema}.{table}",))
        return cur.fetchone()[0] is not None


def fetch_target_games(conn) -> list[dict]:
    import psycopg2.extras

    with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
        cur.execute(TARGET_GAMES_QUERY)
        return [dict(row) for row in cur.fetchall()]


def fetch_backfill_games(conn, season: int) -> list[dict]:
    import psycopg2.extras

    with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
        cur.execute(BACKFILL_GAMES_QUERY, (season,))
        return [dict(row) for row in cur.fetchall()]


def fetch_elo_current(conn) -> dict[str, tuple[float, int]]:
    result: dict[str, tuple[float, int]] = {}
    with conn.cursor() as cur:
        cur.execute("SELECT team, rating, season FROM analytics.house_elo_current")
        for team, rating, season in cur.fetchall():
            if rating is None or season is None:
                continue
            result[team] = (float(rating), int(season))
    return result


def fetch_epa_week_coefs(conn, season: int) -> dict[str, list[tuple[int, dict]]]:
    """Per-team as-of week coefficients for one season, sorted ascending by
    week_index (the order lookup_epa_coefs_asof requires)."""
    result: dict[str, list[tuple[int, dict]]] = {}
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT team, week_index, off_coef, def_coef, hfa_coef, plays
            FROM analytics.adjusted_epa_week_build
            WHERE season = %s
            ORDER BY team, week_index
            """,
            (season,),
        )
        for team, week_index, off_coef, def_coef, hfa_coef, plays in cur.fetchall():
            if off_coef is None or def_coef is None or hfa_coef is None:
                continue
            result.setdefault(team, []).append(
                (
                    int(week_index),
                    {
                        "team": team,
                        "season": season,
                        "week_index": int(week_index),
                        "off_coef": float(off_coef),
                        "def_coef": float(def_coef),
                        "hfa_coef": float(hfa_coef),
                        "plays": int(plays) if plays is not None else None,
                    },
                )
            )
    return result


def fetch_epa_coefs(conn, season: int | None = None) -> dict[tuple[str, int], dict]:
    query = "SELECT team, season, off_coef, def_coef, hfa_coef FROM analytics.adjusted_epa_build"
    params: tuple = ()
    if season is not None:
        query += " WHERE season = %s"
        params = (season,)

    result: dict[tuple[str, int], dict] = {}
    with conn.cursor() as cur:
        cur.execute(query, params)
        for team, row_season, off_coef, def_coef, hfa_coef in cur.fetchall():
            if off_coef is None or def_coef is None or hfa_coef is None:
                continue
            result[(team, row_season)] = {
                "team": team,
                "season": int(row_season),
                "off_coef": float(off_coef),
                "def_coef": float(def_coef),
                "hfa_coef": float(hfa_coef),
            }
    return result


def fetch_market_from_snapshots(conn, game_ids: list[int]) -> dict[int, dict]:
    if not game_ids:
        return {}
    result: dict[int, dict] = {}
    with conn.cursor() as cur:
        # Checked on every call: a later load can add the column. pg_attribute,
        # unlike information_schema, does not hide columns by privilege.
        cur.execute(
            """
            SELECT EXISTS (
                SELECT 1 FROM pg_catalog.pg_attribute
                WHERE attrelid = to_regclass('betting.line_snapshots')
                  AND attname = 'spread__v_double'
                  AND NOT attisdropped
            )
            """
        )
        has_half_points = cur.fetchone()[0]
        cur.execute(
            MARKET_SNAPSHOTS_QUERY if has_half_points else MARKET_SNAPSHOTS_WHOLE_POINT_QUERY,
            (game_ids,),
        )
        for game_id, provider, spread, captured_at in cur.fetchall():
            result[game_id] = {
                "provider": provider,
                "spread": float(spread) if spread is not None else None,
                "captured_at": captured_at,
            }
    return result


def fetch_market_from_lines(conn, game_ids: list[int]) -> dict[int, dict]:
    if not game_ids:
        return {}
    result: dict[int, dict] = {}
    with conn.cursor() as cur:
        cur.execute(MARKET_LINES_QUERY, (game_ids,))
        for game_id, provider, spread in cur.fetchall():
            result[game_id] = {
                "provider": provider,
                "spread": float(spread) if spread is not None else None,
                "captured_at": None,
            }
    return result


def write_upcoming(conn, rows: list[dict]) -> None:
    from psycopg2.extras import Json, execute_values

    if not rows:
        return
    insert_model_artifacts(conn, rows)
    values = [_row_values(r, Json) for r in rows]
    with conn.cursor() as cur:
        execute_values(cur, _INSERT_SQL, values, template=_UPCOMING_TEMPLATE)
    conn.commit()


def write_backfill_season(conn, rows: list[dict]) -> None:
    from psycopg2.extras import Json, execute_values

    if not rows:
        return
    insert_model_artifacts(conn, rows)
    values = [(r["prediction_date"], *_row_values(r, Json)) for r in rows]
    with conn.cursor() as cur:
        execute_values(cur, _INSERT_SQL, values, template=_BACKFILL_TEMPLATE)
    conn.commit()


def run_upcoming(conn) -> None:
    games = fetch_target_games(conn)
    logger.info(f"Targeted {len(games)} upcoming/pending game(s)")
    if not games:
        logger.info("No target games; nothing to write")
        return

    elo_current = fetch_elo_current(conn)
    epa_by_team_season = fetch_epa_coefs(conn)
    artifacts = closed_form_model_artifacts()

    game_ids = [g["game_id"] for g in games]
    if table_exists(conn, "betting", "line_snapshots"):
        market_by_game = fetch_market_from_snapshots(conn, game_ids)
        logger.info("Market source: betting.line_snapshots (latest per game, consensus preferred)")
    else:
        market_by_game = fetch_market_from_lines(conn, game_ids)
        logger.info("Market source: betting.lines (betting.line_snapshots not present)")

    rows: list[dict] = []
    n_with_market = 0
    for game in games:
        home_elo = resolve_elo(game["home_team"], game["season"], elo_current)
        away_elo = resolve_elo(game["away_team"], game["season"], elo_current)
        home_epa = lookup_epa_coefs(
            epa_by_team_season, game["home_team"], game["season"], lookback=1
        )
        away_epa = lookup_epa_coefs(
            epa_by_team_season, game["away_team"], game["season"], lookback=1
        )
        market = market_by_game.get(game["game_id"])
        if market and market.get("spread") is not None:
            n_with_market += 1
        game_rows = build_predictions_for_game(
            game,
            home_elo,
            away_elo,
            epa_by_team_season,
            epa_lookback=1,
            market=market,
            epa_rows=(home_epa, away_epa),
        )
        for row in game_rows:
            fit_id, artifact = artifacts[row["model_version"]]
            rows.append(
                attach_prediction_provenance(
                    row,
                    evaluation_mode=PUBLISHED_FORECAST,
                    fit_id=fit_id,
                    model_artifact=artifact,
                    input_snapshot=closed_form_input_snapshot(
                        game,
                        model_version=row["model_version"],
                        home_elo=home_elo,
                        away_elo=away_elo,
                        market=market,
                        home_epa=home_epa,
                        away_epa=away_epa,
                        epa_source="current_or_prior_season",
                    ),
                )
            )

    write_upcoming(conn, rows)
    logger.info(
        f"Wrote {len(rows)} prediction row(s) for {len(games)} game(s) "
        f"({n_with_market} with a market line)"
    )


def _historical_prediction_date(game: dict):
    start_date = game.get("start_date")
    if start_date is None:
        raise ValueError(
            f"game_id={game['game_id']} has no kickoff; cannot create historical provenance"
        )
    return start_date.date()


def run_backfill(
    conn,
    start: int,
    end: int,
    as_of_week: bool = True,
    hindsight_experiment: str | None = None,
) -> None:
    if hindsight_experiment is not None:
        hindsight_experiment = hindsight_experiment.strip()
        if not hindsight_experiment:
            raise ValueError("--hindsight-experiment requires a nonempty label")
        if as_of_week:
            raise ValueError("hindsight backfills cannot use as-of-week EPA")
        evaluation_mode = HINDSIGHT_EXPERIMENT
    else:
        if not as_of_week:
            raise ValueError("full-season EPA requires --hindsight-experiment LABEL")
        evaluation_mode = WALK_FORWARD_RECONSTRUCTION

    artifacts = closed_form_model_artifacts()
    total_games = total_rows = total_with_market = 0
    for season in range(start, end + 1):
        games = fetch_backfill_games(conn, season)
        if not games:
            logger.info(
                f"season={season}: no completed games in analytics.house_elo_game, skipping"
            )
            continue

        if as_of_week:
            epa_by_team_season = {}
            week_coefs = fetch_epa_week_coefs(conn, season)
            prior_coefs = fetch_epa_coefs(conn, season=season - 1)
        else:
            epa_by_team_season = fetch_epa_coefs(conn, season=season)
            week_coefs = {}
            prior_coefs = {}
        game_ids = [g["game_id"] for g in games]
        market_by_game = fetch_market_from_lines(conn, game_ids)

        rows: list[dict] = []
        n_with_market = 0
        src_counts = {"week": 0, "prior_season": 0, "none": 0}
        for game in games:
            home_elo = (
                float(game["home_pregame_elo"])
                if game["home_pregame_elo"] is not None
                else EloEngine.SEED
            )
            away_elo = (
                float(game["away_pregame_elo"])
                if game["away_pregame_elo"] is not None
                else EloEngine.SEED
            )
            market = market_by_game.get(game["game_id"])
            if market and market.get("spread") is not None:
                n_with_market += 1

            start_date = game["start_date"]
            prediction_date = _historical_prediction_date(game)

            epa_rows = None
            if as_of_week:
                wi = compute_week_index(int(game["week"]), game["season_type"] or "regular")
                home_row, home_src = lookup_epa_coefs_asof(
                    week_coefs, prior_coefs, game["home_team"], season, wi
                )
                away_row, away_src = lookup_epa_coefs_asof(
                    week_coefs, prior_coefs, game["away_team"], season, wi
                )
                # A game's blend uses EPA only when BOTH sides resolved; count
                # the weaker source so the log reflects effective coverage.
                if home_row is None or away_row is None:
                    src_counts["none"] += 1
                elif "prior_season" in (home_src, away_src):
                    src_counts["prior_season"] += 1
                else:
                    src_counts["week"] += 1
                epa_rows = (home_row, away_row)
                epa_source = {"home": home_src, "away": away_src}
            else:
                home_row = lookup_epa_coefs(
                    epa_by_team_season, game["home_team"], season, lookback=0
                )
                away_row = lookup_epa_coefs(
                    epa_by_team_season, game["away_team"], season, lookback=0
                )
                epa_rows = (home_row, away_row)
                epa_source = "same_season_full_fit"

            game_rows = build_predictions_for_game(
                game,
                home_elo,
                away_elo,
                epa_by_team_season,
                epa_lookback=0,
                market=market,
                epa_rows=epa_rows,
            )
            for row in game_rows:
                fit_id, artifact = artifacts[row["model_version"]]
                provenance_row = attach_prediction_provenance(
                    {**row, "prediction_date": prediction_date},
                    evaluation_mode=evaluation_mode,
                    fit_id=fit_id,
                    model_artifact=artifact,
                    input_snapshot=closed_form_input_snapshot(
                        game,
                        model_version=row["model_version"],
                        home_elo=home_elo,
                        away_elo=away_elo,
                        market=market,
                        home_epa=home_row,
                        away_epa=away_row,
                        epa_source=epa_source,
                    ),
                    simulated_as_of_at=start_date,
                    experiment_label=hindsight_experiment,
                )
                rows.append(provenance_row)

        write_backfill_season(conn, rows)
        if as_of_week:
            logger.info(
                f"AS_OF_EPA season={season} src_week={src_counts['week']} "
                f"src_prior={src_counts['prior_season']} src_none={src_counts['none']}"
            )
        logger.info(
            f"season={season}: {len(games)} game(s), wrote {len(rows)} row(s) "
            f"({n_with_market} with a market line)"
        )
        total_games += len(games)
        total_rows += len(rows)
        total_with_market += n_with_market

    logger.info(
        f"Backfill {start}-{end}: {total_games} game(s) total, {total_rows} row(s) written, "
        f"{total_with_market} with a market line"
    )


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Compute house predictions (Elo + ridge-EPA blend) into "
        "predictions.game_predictions"
    )
    parser.add_argument(
        "--backfill",
        nargs=2,
        type=int,
        metavar=("START", "END"),
        help="Backfill completed games for seasons START..END (inclusive) using "
        "walk-forward pregame Elo + as-of-week EPA; prediction_date and "
        "simulated_as_of_at come from each known kickoff. Default (no flag): "
        "score upcoming/pending games using current ratings.",
    )
    parser.add_argument(
        "--as-of-week",
        action="store_true",
        help="Compatibility alias for the default backfill behavior: leak-free "
        "blend via as-of-week EPA coefficients "
        "(analytics.adjusted_epa_week_build entering each game's week, prior-"
        "season full fit fallback, else Elo-only). elo_v1 rows are unchanged.",
    )
    parser.add_argument(
        "--hindsight-experiment",
        metavar="LABEL",
        help="With --backfill: use same-season full-season EPA and label the "
        "append-only rows as an explicit hindsight experiment.",
    )
    args = parser.parse_args()

    if args.as_of_week and not args.backfill:
        parser.error("--as-of-week requires --backfill")
    if args.hindsight_experiment and not args.backfill:
        parser.error("--hindsight-experiment requires --backfill")
    if args.as_of_week and args.hindsight_experiment:
        parser.error("--as-of-week and --hindsight-experiment are mutually exclusive")

    import psycopg2

    conn = psycopg2.connect(get_db_url())
    try:
        if args.backfill:
            start, end = args.backfill
            if start > end:
                logger.error(f"--backfill start {start} is after end {end}")
                sys.exit(1)
            run_backfill(
                conn,
                start,
                end,
                as_of_week=not bool(args.hindsight_experiment),
                hindsight_experiment=args.hindsight_experiment,
            )
        else:
            run_upcoming(conn)
    except Exception:
        conn.rollback()
        logger.exception("Predictions compute failed")
        sys.exit(1)
    finally:
        conn.close()


if __name__ == "__main__":
    main()
