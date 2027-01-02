"""Half-point spreads in betting.line_snapshots. No database is used.

dlt stores whole-point spreads in the bigint column `spread` and half-point spreads in
`spread__v_double`. Executed checks are in test_half_point_spreads_sql.py.
"""

import re
from datetime import UTC, datetime
from pathlib import Path

import pytest

from scripts import compute_predictions as predictions
from scripts.score_fitted import build_score_row
from scripts.warehouse_migrations import load_manifest

ROOT = Path(__file__).resolve().parents[1]
SCHEMAS = ROOT / "src" / "schemas"
VIEW = SCHEMAS / "api" / "024_line_movement.sql"
MIGRATION = SCHEMAS / "migrations" / "088_line_movement_half_points.sql"
FORECASTS = ROOT / "docs" / "arena" / "forecasts.sql"
CAPTURED = datetime(2026, 9, 6, 12, 30, tzinfo=UTC)

LINE_SPREAD = re.compile(
    r"COALESCE\(\s*(?:l\.)?spread__v_double\s*,"
    r"\s*CAST\(\s*(?:l\.)?spread AS double precision\s*\)\s*\) AS spread\b"
)
READS_TABLE = re.compile(r"\b(?:FROM|JOIN)\s+betting\.line_snapshots\b", re.IGNORECASE)


def _code(path):
    """SQL without line comments, with whitespace collapsed."""
    return " ".join(re.sub(r"--[^\n]*", "", path.read_text(encoding="utf-8")).split())


# -- what the readers say --------------------------------------------------------


def test_prediction_query_reads_the_spread_only_through_both_columns():
    query = predictions.MARKET_SNAPSHOTS_QUERY
    assert len(LINE_SPREAD.findall(query)) == 1
    assert "spread" not in LINE_SPREAD.sub("", query)


def test_whole_point_query_differs_only_in_the_spread_expression():
    expected = LINE_SPREAD.sub(
        "CAST(spread AS double precision) AS spread", predictions.MARKET_SNAPSHOTS_QUERY
    )
    assert predictions.MARKET_SNAPSHOTS_WHOLE_POINT_QUERY == expected


def test_view_reads_the_spread_only_through_both_columns():
    select = _code(VIEW).split("COMMENT ON VIEW", 1)[0]
    assert len(LINE_SPREAD.findall(select)) == 1
    assert "spread" not in LINE_SPREAD.sub("", select).replace("formatted_spread", "")


def test_arena_query_uses_the_same_expression():
    code = _code(FORECASTS)
    assert len(LINE_SPREAD.findall(code)) == 1
    assert "spread__v_double" not in LINE_SPREAD.sub("", code)


def test_only_reviewed_files_read_the_table():
    """A new reader must combine both columns; add it here after checking that it does."""
    roots = (
        "docs/arena",
        "mcp/src",
        "scripts",
        "src/pipelines",
        "src/schemas/api",
        "src/schemas/functions",
        "src/schemas/marts",
        "src/schemas/migrations",
        "src/schemas/public",
    )
    paths = [path for root in roots for path in (ROOT / root).rglob("*")]
    paths += SCHEMAS.glob("*.sql")  # top level only
    readers = {
        path.relative_to(ROOT).as_posix()
        for path in paths
        if path.suffix in {".py", ".sql"} and READS_TABLE.search(path.read_text(encoding="utf-8"))
    }
    assert readers == {
        "docs/arena/forecasts.sql",
        "docs/arena/games.sql",  # counts captures; does not read a spread
        "scripts/compute_predictions.py",
        "src/schemas/api/024_line_movement.sql",
        MIGRATION.relative_to(ROOT).as_posix(),  # same statements as 024
    }


# -- migration 088 ---------------------------------------------------------------


def test_migration_matches_the_view_file():
    assert _code(MIGRATION) == _code(VIEW)


def test_migration_keeps_grants_and_owner_rights():
    code = _code(MIGRATION)
    assert "GRANT SELECT ON api.line_movement TO anon, authenticated;" in code
    assert "GRANT SELECT ON api.line_movement TO analyst_ro;" in code
    assert "security_invoker" not in code.lower()
    assert "cascade" not in code.lower()


@pytest.mark.parametrize("name", ["warehouse-manifest.json", "production-manifest.json"])
def test_manifests_list_the_migration_after_087(name):
    migrations = load_manifest(SCHEMAS / name, ROOT).migrations
    ids = [migration.id for migration in migrations]
    position = ids.index("warehouse.betting.088")
    assert position == ids.index("warehouse.recruiting.087") + 1
    assert migrations[position].kind == "immutable"
    assert migrations[position].path == MIGRATION.relative_to(ROOT).as_posix()


# -- what the writers store ------------------------------------------------------


class _Cursor:
    def __init__(self, rows, has_half_points=True):
        self.rows = rows
        self.has_half_points = has_half_points
        self.executed = []

    def __enter__(self):
        return self

    def __exit__(self, *_):
        return False

    def execute(self, query, params=None):
        self.executed.append((query, params))

    def fetchone(self):
        return (self.has_half_points,)

    def fetchall(self):
        return self.rows


class _Connection:
    def __init__(self, rows, has_half_points=True):
        self.only_cursor = _Cursor(rows, has_half_points)

    def cursor(self):
        return self.only_cursor


def test_fetched_lines_keep_half_points_zero_and_missing():
    conn = _Connection(
        [
            (1, "consensus", -3.5, CAPTURED),
            (2, "consensus", -7.0, CAPTURED),
            (3, "consensus", 0.0, CAPTURED),
            (4, "consensus", None, CAPTURED),
        ]
    )
    market = predictions.fetch_market_from_snapshots(conn, [1, 2, 3, 4])

    assert conn.only_cursor.executed[-1] == (predictions.MARKET_SNAPSHOTS_QUERY, ([1, 2, 3, 4],))
    assert {game: line["spread"] for game, line in market.items()} == {
        1: -3.5,
        2: -7.0,
        3: 0.0,
        4: None,
    }


def test_column_is_checked_on_every_fetch():
    conn = _Connection([], has_half_points=False)
    cursor = conn.only_cursor

    predictions.fetch_market_from_snapshots(conn, [1])
    cursor.has_half_points = True
    predictions.fetch_market_from_snapshots(conn, [1])

    checks, reads = cursor.executed[::2], cursor.executed[1::2]
    assert len(checks) == 2
    assert all("pg_catalog.pg_attribute" in query for query, _ in checks)
    assert [query for query, _ in reads] == [
        predictions.MARKET_SNAPSHOTS_WHOLE_POINT_QUERY,
        predictions.MARKET_SNAPSHOTS_QUERY,
    ]


GAME = {
    "game_id": 1,
    "season": 2026,
    "week": 3,
    "season_type": "regular",
    "home_team": "Home",
    "away_team": "Away",
    "neutral_site": False,
}

# Elo 1600 v 1500 at home expects (100 + 65) / 22 = 7.5 points.
EDGES = [
    (-3.5, 3.5, 4.0, "home"),
    (-7.5, 7.5, 0.0, "home"),
    (-10.5, 10.5, -3.0, "away"),
    (6.5, -6.5, 14.0, "home"),
    (-7.0, 7.0, 0.5, "home"),
    (0.0, 0.0, 7.5, "home"),
    (None, None, None, None),
]


@pytest.mark.parametrize("spread, market_margin, edge, pick", EDGES)
def test_house_rows_store_the_line_and_edge(spread, market_margin, edge, pick):
    market = {"provider": "consensus", "spread": spread, "captured_at": CAPTURED}
    rows = predictions.build_predictions_for_game(
        GAME, 1600, 1500, {}, epa_lookback=1, market=market
    )

    assert len(rows) == 2
    for row in rows:
        assert row["expected_home_margin"] == pytest.approx(7.5)
        assert row["market_spread"] == spread
        assert row["market_home_margin"] == market_margin
        assert row["edge"] == (None if edge is None else pytest.approx(edge))
        assert row["edge_pick"] == pick


@pytest.mark.parametrize("spread, market_margin, edge, pick", EDGES)
def test_fitted_rows_store_the_line_and_edge(spread, market_margin, edge, pick):
    game = {**GAME, "home_tw": {"elo_pregame": 1600}, "away_tw": {"elo_pregame": 1500}}
    market = {"provider": "consensus", "spread": spread, "captured_at": CAPTURED}
    row = build_score_row(game, 7.5, 0.7, market)

    assert row["market_spread"] == spread
    assert row["market_home_margin"] == market_margin
    assert row["edge"] == (None if edge is None else pytest.approx(edge))
    assert row["edge_pick"] == pick
