"""Half-point spreads from the snapshot table to the marts, on disposable Postgres.

Runs only on the loopback cluster selected by F06_TEST_DB_URL.
"""

from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path

import pytest
from psycopg2 import sql

from scripts import compute_predictions as predictions
from scripts.prediction_provenance import PUBLISHED_FORECAST, attach_prediction_provenance
from scripts.warehouse_migrations import apply_manifest, load_manifest
from tests.test_warehouse_migrations_sql import query, warehouse_db  # noqa: F401

ROOT = Path(__file__).resolve().parents[1]
MANIFEST = ROOT / "src" / "schemas" / "warehouse-manifest.json"
MIGRATION = ROOT / "src" / "schemas" / "migrations" / "088_line_movement_half_points.sql"
NOW = datetime.now(UTC).replace(microsecond=0)
SEASON = 2099
CALLER_ROLES = ("anon", "authenticated", "analyst_ro")
COLUMNS = [
    "captured_at",
    "game_id",
    "season",
    "week",
    "home_team",
    "away_team",
    "provider",
    "spread",
    "formatted_spread",
    "over_under",
    "home_moneyline",
    "away_moneyline",
    "line_hash",
]

# game_id: (spread, spread__v_double, line that must be read)
LINES = {
    1: (None, -3.5, -3.5),  # half point, home favored
    2: (-7, None, -7.0),  # whole points
    3: (0, None, 0.0),  # a pick'em is a real line
    4: (None, None, None),  # no line
    5: (None, 6.5, 6.5),  # half point, away favored
    6: (-3, -3.0, -3.0),  # both set and equal
    7: (-4, -3.5, -3.5),  # both set and different: the bigint column was rounded
}


def insert(conn, table, **values):
    columns = ", ".join(f'"{name}"' for name in values)
    marks = ", ".join(["%s"] * len(values))
    query(conn, f"INSERT INTO {table} ({columns}) VALUES ({marks})", tuple(values.values()))


def add_line(conn, game_id, whole, half, *, provider="consensus", hours_ago=1):
    insert(
        conn,
        "betting.line_snapshots",
        captured_at=NOW - timedelta(hours=hours_ago),
        game_id=game_id,
        season=SEASON,
        home_team=f"Home {game_id}",
        away_team=f"Away {game_id}",
        provider=provider,
        spread=whole,
        spread__v_double=half,
        _dlt_load_id="fixture",
        _dlt_id=f"line-{game_id}-{provider}-{hours_ago}",
    )


def query_as(conn, role, statement):
    try:
        with conn.cursor() as cur:
            cur.execute(sql.SQL("SET LOCAL ROLE {}").format(sql.Identifier(role)))
            cur.execute(statement)
            return cur.fetchall()
    finally:
        conn.rollback()


def view_columns(conn):
    return query(
        conn,
        "SELECT column_name, data_type FROM information_schema.columns "
        "WHERE table_schema = 'api' AND table_name = 'line_movement' ORDER BY ordinal_position",
    )


def view_grants(conn):
    return query(
        conn,
        "SELECT r.rolname::text, a.privilege_type::text FROM pg_class c "
        "CROSS JOIN LATERAL aclexplode(c.relacl) a JOIN pg_roles r ON r.oid = a.grantee "
        "WHERE c.oid = 'api.line_movement'::regclass AND a.grantee <> c.relowner ORDER BY 1, 2",
    )


@pytest.fixture
def db(warehouse_db):  # noqa: F811
    conn, _ = warehouse_db
    apply_manifest(conn, load_manifest(MANIFEST, ROOT), mode="bootstrap")
    return conn


def test_lines_are_read_before_and_after_the_half_point_column_exists(warehouse_db):  # noqa: F811
    conn, _ = warehouse_db
    # The table as dlt creates it before its first half-point load.
    query(conn, "CREATE SCHEMA betting")
    query(
        conn,
        "CREATE TABLE betting.line_snapshots "
        "(captured_at timestamptz, game_id bigint, provider varchar, spread bigint)",
    )
    for game_id, whole in ((1, -7), (2, 0), (3, None)):
        insert(
            conn,
            "betting.line_snapshots",
            captured_at=NOW,
            game_id=game_id,
            provider="consensus",
            spread=whole,
        )

    def lines():
        market = predictions.fetch_market_from_snapshots(conn, [1, 2, 3, 4])
        conn.rollback()
        return {game_id: row["spread"] for game_id, row in market.items()}

    assert lines() == {1: -7.0, 2: 0.0, 3: None}

    query(conn, "ALTER TABLE betting.line_snapshots ADD COLUMN spread__v_double double precision")
    insert(
        conn,
        "betting.line_snapshots",
        captured_at=NOW,
        game_id=4,
        provider="consensus",
        spread__v_double=-3.5,
    )

    assert lines() == {1: -7.0, 2: 0.0, 3: None, 4: -3.5}


def test_predictions_and_view_read_every_kind_of_line(db):
    for game_id, (whole, half, _) in LINES.items():
        add_line(db, game_id, whole, half)
    expected = {game_id: line for game_id, (_, _, line) in LINES.items()}

    market = predictions.fetch_market_from_snapshots(db, list(LINES))
    db.rollback()

    assert {game_id: row["spread"] for game_id, row in market.items()} == expected
    for role in CALLER_ROLES:
        found = query_as(db, role, "SELECT game_id, spread FROM api.line_movement")
        assert dict(found) == expected, role


def test_newest_consensus_line_still_wins(db):
    add_line(db, 1, -9, None, hours_ago=48)
    add_line(db, 1, None, -3.5, hours_ago=24)
    add_line(db, 1, -7, None, provider="Another Book", hours_ago=1)

    market = predictions.fetch_market_from_snapshots(db, [1])
    db.rollback()

    assert market[1] == {
        "provider": "consensus",
        "spread": -3.5,
        "captured_at": NOW - timedelta(hours=24),
    }


def test_view_shape_grants_and_second_apply(db):
    add_line(db, 1, None, -3.5)
    columns, grants = view_columns(db), view_grants(db)

    assert [name for name, _ in columns] == COLUMNS
    assert dict(columns)["spread"] == "double precision"
    assert grants == [(role, "SELECT") for role in sorted(CALLER_ROLES)]
    assert query(
        db, "SELECT reloptions FROM pg_class WHERE oid = 'api.line_movement'::regclass"
    ) == [(None,)]

    query(db, MIGRATION.read_text())

    assert view_columns(db) == columns
    assert view_grants(db) == grants
    assert query(db, "SELECT spread FROM api.line_movement") == [(-3.5,)]


def test_half_point_line_reaches_edges_and_accuracy(db):
    game = {
        "game_id": 1,
        "season": SEASON,
        "week": 1,
        "season_type": "regular",
        "start_date": NOW + timedelta(days=3),
        "home_team": "Home 1",
        "away_team": "Away 1",
        "neutral_site": False,
    }
    insert(
        db,
        "core.games",
        id=1,
        completed=False,
        _dlt_load_id="fixture",
        _dlt_id="game-1",
        **{name: value for name, value in game.items() if name != "game_id"},
    )
    add_line(db, 1, None, -3.5)
    market = predictions.fetch_market_from_snapshots(db, [1])[1]
    db.rollback()

    # Elo 1600 v 1500 at home expects 7.5 points, so the edge is 7.5 - 3.5 = 4.
    artifacts = predictions.closed_form_model_artifacts()
    rows = []
    for row in predictions.build_predictions_for_game(
        game, 1600, 1500, {}, epa_lookback=1, market=market
    ):
        fit_id, artifact = artifacts[row["model_version"]]
        snapshot = predictions.closed_form_input_snapshot(
            game,
            model_version=row["model_version"],
            home_elo=1600,
            away_elo=1500,
            market=market,
        )
        rows.append(
            attach_prediction_provenance(
                row,
                evaluation_mode=PUBLISHED_FORECAST,
                fit_id=fit_id,
                model_artifact=artifact,
                input_snapshot=snapshot,
            )
        )
    predictions.write_upcoming(db, rows)

    query(db, "REFRESH MATERIALIZED VIEW marts.scored_matchup_edges")
    assert query(
        db,
        "SELECT market_spread, market_home_margin, edge, edge_pick, abs_edge "
        "FROM api.scored_matchup_edges WHERE model_version = 'elo_v1'",
    ) == [(Decimal("-3.50"), Decimal("3.50"), Decimal("4.00"), "home", Decimal("4.00"))]

    # Home wins by 4 and covers 3.5.
    query(
        db,
        "UPDATE core.games SET completed = true, home_points = 28, away_points = 24 WHERE id = 1",
    )
    query(db, "REFRESH MATERIALIZED VIEW marts.prediction_accuracy")
    assert query(
        db,
        "SELECT edge_threshold, n_with_market, ats_wins, ats_losses, ats_pushes "
        "FROM api.prediction_accuracy WHERE model_version = 'elo_v1' ORDER BY edge_threshold",
    ) == [(0, 1, 1, 0, 0), (3, 1, 1, 0, 0), (6, 0, 0, 0, 0), (10, 0, 0, 0, 0)]
