"""scripts/game_twins.py against the managed warehouse on disposable Postgres.

Runs only on the loopback cluster selected by F06_TEST_DB_URL. Every game is invented.
"""

from __future__ import annotations

import csv
import io
from datetime import UTC, datetime
from pathlib import Path

import pytest
from psycopg2 import errors
from psycopg2.extras import execute_values

from scripts import game_twins as twins
from scripts.warehouse_migrations import apply_manifest, load_manifest
from tests.test_warehouse_migrations_sql import query, warehouse_db  # noqa: F401

ROOT = Path(__file__).resolve().parents[1]
SUPERSEDED = 401549719  # listed in src/pipelines/game_identity.py
HOME, AWAY = 1, 2

GAME_COLUMNS = (
    "id, season, week, season_type, start_date, completed, home_id, home_team, "
    "home_classification, home_points, away_id, away_team, away_classification, away_points, "
    "_dlt_load_id, _dlt_id"
)
PLAY_COLUMNS = (
    "game_id, home_id, play_id, play_number, home_win_probability, home_score, away_score, "
    "_dlt_load_id, _dlt_id"
)


@pytest.fixture
def db(warehouse_db):  # noqa: F811
    conn, target = warehouse_db
    apply_manifest(
        conn, load_manifest(ROOT / "src/schemas/warehouse-manifest.json", ROOT), mode="bootstrap"
    )
    return conn, target


def insert(conn, table: str, columns: str, rows: list[tuple]) -> None:
    with conn.cursor() as cur:
        execute_values(cur, f"INSERT INTO {table} ({columns}) VALUES %s", rows)
    conn.commit()


def add_game(
    conn, game_id, *, season=2020, points=(28, 21), away_level="fbs", completed=True
) -> None:
    # 00:30 UTC is still the evening before in US Eastern time.
    start = datetime(season, 10, 4, 0, 30, tzinfo=UTC)
    row = (game_id, season, 5, "regular", start, completed, HOME, "Home", "fbs", points[0])
    row += (AWAY, "Away", away_level, points[1], "load-1", f"game-{game_id}")
    insert(conn, "core.games", GAME_COLUMNS, [row])


def play_rows(game_id, plays=100, final=(28, 21)) -> list[dict]:
    """A steady climb from 0.5000 to 0.5990, with the final score on the last play."""
    return [
        {
            "game_id": game_id,
            "home_id": HOME,
            "play_id": str(number),  # as text, "10" sorts before "9"
            "play_number": number,
            "home_win_probability": 0.5 + (number - 1) / 1000,
            "home_score": final[0] if number == plays else 0,
            "away_score": final[1] if number == plays else 0,
        }
        for number in range(1, plays + 1)
    ]


def add_plays(conn, rows: list[dict]) -> None:
    names = PLAY_COLUMNS.split(", ")[:-2]
    # Last play first, so insertion order cannot pass for playing order.
    values = [
        (*(row[name] for name in names), "load-1", f"play-{row['game_id']}-{row['play_id']}")
        for row in reversed(rows)
    ]
    insert(conn, "metrics.win_probability", PLAY_COLUMNS, values)


def changed(rows: list[dict], position: int, **values) -> list[dict]:
    rows[position] |= values
    return rows


def unscored_ending() -> list[dict]:
    """The last rows have the final score but no probability. The curve stops 9 points short."""
    rows = play_rows(17)
    rows[94] |= {"home_score": 19, "away_score": 21}
    for row in rows[95:]:
        row |= {"home_win_probability": None, "home_score": 28, "away_score": 21}
    return rows


def corrected_home_score() -> list[dict]:
    """An earlier row shows the final score. The last row with a probability takes it back."""
    rows = play_rows(18)
    rows[94] |= {"home_score": 28, "away_score": 21}
    rows[95] |= {"home_score": 19, "away_score": 21}
    for row in rows[96:]:
        row |= {"home_win_probability": None, "home_score": 28, "away_score": 21}
    return rows


def scores_from_different_plays() -> list[dict]:
    """Each side's highest score matches the final, but the last row is 9 away points short."""
    rows = play_rows(19, final=(28, 12))
    rows[94] |= {"home_score": 0, "away_score": 21}
    return rows


def seed(conn) -> dict[int, str]:
    """One game per case. Returns the expected status of every game that should appear."""
    cases = {
        1: ("ok", play_rows(1)),
        2: ("no_curve", []),
        3: ("no_winner", play_rows(3, final=(21, 21))),
        4: ("wrong_home", changed(play_rows(4), 50, home_id=AWAY)),
        5: ("no_order", changed(play_rows(5), 50, play_number=50)),
        6: ("no_order", changed(play_rows(6), 50, play_number=None)),
        7: ("too_short", play_rows(7, plays=79)),
        8: ("bad_probability", changed(play_rows(8), 50, home_win_probability=1.01)),
        9: ("gaps", [row for row in play_rows(9) if not 40 <= row["play_number"] <= 50]),
        10: ("gaps", play_rows(10)[11:]),
        11: ("ok", play_rows(11, final=(20, 21))),  # 8 points still to come
        12: ("cut_off", play_rows(12, final=(19, 21))),  # 9 points still to come
        13: ("ok", changed(play_rows(13), 50, home_win_probability=None)),
        14: ("ok", changed(play_rows(14), 50, home_score=7)),  # then back to 0
        15: ("ok", play_rows(15, plays=80)),
        16: ("wrong_home", [row | {"home_id": None} for row in play_rows(16)]),
        17: ("cut_off", unscored_ending()),
        18: ("cut_off", corrected_home_score()),
        19: ("cut_off", scores_from_different_plays()),
    }
    for game_id, (_, rows) in cases.items():
        add_game(conn, game_id, points=(21, 21) if game_id == 3 else (28, 21))
        if rows:
            add_plays(conn, rows)
    add_game(conn, 20, away_level="fcs")
    add_game(conn, 21, completed=False)
    add_game(conn, SUPERSEDED)
    add_game(conn, 26, season=2026)
    for game_id in (20, 21, SUPERSEDED, 26):
        add_plays(conn, play_rows(game_id))
    return {game_id: status for game_id, (status, _) in cases.items()}


def run(conn, action: str) -> list[dict]:
    columns, rows = twins.fetch(conn, twins.render(action))
    return [dict(zip(columns, row, strict=True)) for row in rows]


def test_every_game_gets_the_right_status_and_curve(db):
    conn, _ = db
    expected = seed(conn)
    found = {row["game_id"]: row for row in run(conn, "curves")}
    assert {game_id: row["status"] for game_id, row in found.items()} == expected
    assert all((row["curve"] is not None) == (row["status"] == "ok") for row in found.values())
    assert found[1]["game_date"] == "2020-10-03"

    climb = [f"{0.5 + number / 1000:.4f}" for number in range(100)]
    assert found[1]["curve"].split() == climb
    assert found[13]["curve"].split() == climb[:50] + climb[51:]


def test_coverage_counts_every_status_and_the_holdout(db):
    conn, _ = db
    expected = seed(conn)
    found = {row["season"]: row for row in run(conn, "coverage")}
    assert list(found) == list(range(2014, 2027))
    statuses = (twins.OK, *twins.PROBLEMS)
    counts = {status: list(expected.values()).count(status) for status in statuses}
    assert min(counts.values()) > 0  # the fixture covers every status
    assert found[2020] == {
        "season": 2020,
        "games": len(expected),
        **counts,
        "ok_with_score_drop": 1,
    }
    assert (found[2026]["games"], found[2026]["ok"]) == (1, 1)
    assert set(found[2014].values()) == {2014, 0}


def test_export_to_twins(db):
    conn, _ = db
    seed(conn)
    columns, rows = twins.fetch(conn, twins.render("curves"))
    out = io.StringIO()
    writer = csv.writer(out, lineterminator="\n")
    writer.writerow(columns)
    writer.writerows(rows)
    games = twins.parse_curves(io.StringIO(out.getvalue()), "curves.csv")
    report = twins.twins_report(games, 1)
    assert "5 usable games, 14 without a usable curve" in report
    # Games 11 and 14 have exactly the same curve as game 1.
    assert report.count("gap 0.0, close: Home 28, Away 21") >= 2


def test_the_session_is_read_only(db):
    conn, _ = db
    run(conn, "coverage")
    with pytest.raises(errors.ReadOnlySqlTransaction):
        query(conn, "DELETE FROM metrics.win_probability")
