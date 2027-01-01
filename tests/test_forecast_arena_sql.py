"""docs/arena/*.sql against the managed warehouse on disposable Postgres.

Runs only on the loopback cluster selected by F06_TEST_DB_URL. The query output goes
through a CSV into an arena file, as it does for a person following the README.
"""

import csv
import json
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

from scripts import forecast_arena as arena
from scripts.warehouse_migrations import apply_manifest, load_manifest
from tests.test_warehouse_migrations_sql import query, warehouse_db  # noqa: F401

ROOT = Path(__file__).resolve().parents[1]
NOW = datetime.now(UTC).replace(microsecond=0)
OPEN, UNCONFIRMED, FINISHED, LOCKED = 1, 2, 3, 4
KICKOFF = NOW + timedelta(days=3)
MODELS = ("elo_v1", "elo_epa_blend_v1", "fitted_v1")


def insert(conn, table, **values):
    columns = ", ".join(f'"{name}"' for name in values)
    marks = ", ".join(["%s"] * len(values))
    query(conn, f"INSERT INTO {table} ({columns}) VALUES ({marks})", tuple(values.values()))


def add_game(conn, game_id, kickoff, *, tbd=False, completed=False, points=(None, None)):
    insert(
        conn,
        "core.games",
        id=game_id,
        season=2026,
        week=1,
        season_type="postseason",
        start_date=kickoff,
        start_time_tbd=tbd,
        completed=completed,
        neutral_site=True,
        home_team=f"Home {game_id}",
        home_points=points[0],
        away_team=f"Away {game_id}",
        away_points=points[1],
        _dlt_load_id="fixture",
        _dlt_id=f"game-{game_id}",
    )


def add_matchup(conn, order, game_id, season=2026):
    insert(
        conn,
        "core.cfp_games",
        id=order,
        season=season,
        round_name="Semifinal",
        round_order=3,
        matchup_order=order,
        bowl_name=f"Bowl {order}",
        game__id=game_id,
        _dlt_load_id="fixture",
        _dlt_id=f"matchup-{season}-{order}",
    )


def add_prediction(conn, game_id, model, probability, margin, mode="published_forecast"):
    insert(
        conn,
        "predictions.game_predictions",
        model_version=model,
        game_id=game_id,
        season=2026,
        home_team=f"Home {game_id}",
        away_team=f"Away {game_id}",
        home_win_prob=probability,
        expected_home_margin=margin,
        evaluation_mode=mode,
        simulated_as_of_at=None if mode == "published_forecast" else NOW,
        fit_id=f"{MODELS.index(model) + 1:064x}",
        input_hash="a" * 64,
        input_snapshot="{}",
    )


def add_line(conn, game_id, provider, hours_ago, **values):
    insert(
        conn,
        "betting.line_snapshots",
        captured_at=NOW - timedelta(hours=hours_ago),
        game_id=game_id,
        season=2026,
        home_team=f"Home {game_id}",
        away_team=f"Away {game_id}",
        provider=provider,
        _dlt_load_id="fixture",
        _dlt_id=f"line-{game_id}-{provider}-{hours_ago}",
        **values,
    )


@pytest.fixture
def db(warehouse_db):  # noqa: F811
    conn, _ = warehouse_db
    manifest = load_manifest(ROOT / "src/schemas/warehouse-manifest.json", ROOT)
    apply_manifest(conn, manifest, mode="bootstrap")

    add_game(conn, OPEN, KICKOFF)
    add_game(conn, UNCONFIRMED, KICKOFF, tbd=True)
    add_game(conn, FINISHED, NOW - timedelta(days=1), completed=True, points=(31, 28))
    add_game(conn, LOCKED, NOW + timedelta(minutes=30))
    add_game(conn, 9, KICKOFF)  # not a playoff game
    for order, game_id in enumerate((OPEN, UNCONFIRMED, FINISHED, LOCKED, None), start=1):
        add_matchup(conn, order, game_id)
    add_matchup(conn, 1, 9, season=2025)

    for number, model in enumerate(MODELS, start=1):
        insert(
            conn,
            "predictions.model_artifacts",
            fit_id=f"{number:064x}",
            model_version=model,
            artifact="{}",
        )
    add_prediction(conn, OPEN, "elo_v1", 0.55, 2)
    add_prediction(conn, OPEN, "elo_v1", 0.62, 4.5)
    add_prediction(conn, OPEN, "elo_v1", 0.01, -40, mode="walk_forward_reconstruction")
    add_prediction(conn, OPEN, "fitted_v1", 0.58, 3)
    add_prediction(conn, LOCKED, "elo_v1", 0.5, 0)
    add_prediction(conn, 9, "elo_v1", 0.5, 0)
    insert(
        conn,
        "metrics.pregame_win_probability",
        season=2026,
        game_id=OPEN,
        home_team=f"Home {OPEN}",
        away_team=f"Away {OPEN}",
        home_win_probability=0.571,
        _dlt_load_id="fixture",
        _dlt_id="wp-1",
    )
    # The newest capture wins, then consensus. Its spread is stored in the variant column.
    moneylines = {"home_moneyline": -150, "away_moneyline": 130}
    add_line(conn, OPEN, "consensus", 48, spread=-9, **moneylines)
    add_line(conn, OPEN, "consensus", 24, spread__v_double=-3.5, **moneylines)
    add_line(conn, OPEN, "Another Book", 24, spread=-7, **moneylines)
    return conn


def rows(conn, name):
    sql = (ROOT / "docs" / "arena" / name).read_text(encoding="utf-8")
    with conn.cursor() as cur:
        cur.execute(sql)
        names = [column[0] for column in cur.description]
        found = [dict(zip(names, row, strict=True)) for row in cur.fetchall()]
    conn.rollback()
    return found


def export(found, file):
    with file.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=list(found[0]))
        writer.writeheader()
        writer.writerows(found)
    return arena.read_entries(file)


def test_games_show_status_and_coverage(db):
    found = rows(db, "games.sql")

    assert [(row["game_id"], row["status"]) for row in found] == [
        (OPEN, "open"),
        (UNCONFIRMED, "kickoff not confirmed"),
        (FINISHED, "finished"),
        (LOCKED, "locked"),
        (None, "no game yet"),
    ]
    assert [row["import_json"] is not None for row in found] == [True, True, False, False, False]
    first = found[0]
    assert (
        first["elo_v1_forecasts"],
        first["elo_epa_blend_v1_forecasts"],
        first["fitted_v1_forecasts"],
        first["line_captures"],
        first["has_cfbd_probability"],
    ) == (2, 0, 1, 2, True)
    assert first["kickoff_utc"] == KICKOFF.strftime(arena.TIMESTAMP_FORMAT)


def test_forecasts_cover_only_open_playoff_games(db):
    found = {row["entrant"]: row for row in rows(db, "forecasts.sql")}

    assert {row["game_id"] for row in found.values()} == {OPEN}
    assert set(found) == {"house_elo_v1", "house_fitted_v1", "cfbd", "market"}
    assert float(found["house_elo_v1"]["home_win_prob"]) == 0.62  # the later publication
    assert float(found["cfbd"]["home_win_prob"]) == 0.571
    assert found["cfbd"]["home_margin"] is None
    assert float(found["market"]["home_margin"]) == 3.5
    # -150 implies 0.6 and +130 implies 100/230.
    implied = 0.6 / (0.6 + 100 / 230)
    assert float(found["market"]["home_win_prob"]) == pytest.approx(implied, abs=1e-6)
    assert found["market"]["source"]["provider"] == "consensus"


def test_market_prefers_a_book_with_moneylines_over_consensus(db):
    query(
        db,
        "UPDATE betting.line_snapshots SET home_moneyline = NULL, away_moneyline = NULL "
        "WHERE game_id = %s AND provider = 'consensus'",
        (OPEN,),
    )
    query(
        db,
        "UPDATE betting.line_snapshots SET home_moneyline = -200, away_moneyline = 170 "
        "WHERE game_id = %s AND provider = 'Another Book'",
        (OPEN,),
    )
    (market,) = [row for row in rows(db, "forecasts.sql") if row["entrant"] == "market"]
    # -200 implies 2/3 and +170 implies 100/270.
    implied = (2 / 3) / (2 / 3 + 100 / 270)
    assert float(market["home_win_prob"]) == pytest.approx(implied, abs=1e-6)
    assert float(market["home_margin"]) == 7
    assert market["source"]["provider"] == "Another Book"


def test_market_without_moneylines_keeps_the_spread(db):
    query(
        db,
        "UPDATE betting.line_snapshots SET home_moneyline = NULL WHERE game_id = %s",
        (OPEN,),
    )
    (market,) = [row for row in rows(db, "forecasts.sql") if row["entrant"] == "market"]
    assert market["home_win_prob"] is None
    assert json.loads(market["import_json"])["body"]["home_margin"] == 3.5


@pytest.mark.parametrize("team", [None, "", "TBD"])
def test_games_without_two_teams_are_not_imported(db, team):
    query(
        db,
        "UPDATE core.games SET home_team = %s, away_team = %s WHERE id = %s",
        (team, team, OPEN),
    )
    first = rows(db, "games.sql")[0]
    assert (first["game_id"], first["status"], first["import_json"]) == (
        OPEN,
        "teams not set",
        None,
    )
    assert rows(db, "forecasts.sql") == []


@pytest.mark.parametrize(
    "change", ["week = NULL", "season_type = NULL", "season_type = 'spring_regular'"]
)
def test_games_without_a_week_or_season_type_are_not_imported(db, change):
    query(db, f"UPDATE core.games SET {change} WHERE id = %s", (OPEN,))
    first = rows(db, "games.sql")[0]
    assert (first["status"], first["import_json"]) == ("season or week not set", None)
    assert rows(db, "forecasts.sql") == []


def test_undated_line_does_not_beat_a_timestamped_one(db):
    insert(
        db,
        "betting.line_snapshots",
        captured_at=None,
        game_id=OPEN,
        provider="consensus",
        home_team=f"Home {OPEN}",
        spread=-20,
        home_moneyline=-900,
        away_moneyline=600,
        _dlt_load_id="fixture",
        _dlt_id="line-undated",
    )
    (market,) = [row for row in rows(db, "forecasts.sql") if row["entrant"] == "market"]
    assert float(market["home_margin"]) == 3.5


def test_cfbd_takes_one_row_from_the_newest_load(db):
    insert(
        db,
        "metrics.pregame_win_probability",
        season=2026,
        game_id=OPEN,
        home_team=f"Home {OPEN}",
        home_win_probability=0.7,
        _dlt_load_id="newer",  # sorts after "fixture"
        _dlt_id="wp-2",
    )
    (cfbd,) = [row for row in rows(db, "forecasts.sql") if row["entrant"] == "cfbd"]
    assert float(cfbd["home_win_prob"]) == 0.7


def test_query_output_runs_a_whole_contest(db, tmp_path):
    file = tmp_path / "arena.jsonl"
    arena.start(file, "test_contest", 2026, NOW)
    added, _ = arena.append(file, export(rows(db, "games.sql"), tmp_path / "games.csv"), NOW)
    assert [record["body"]["game_id"] for record in added] == [OPEN, UNCONFIRMED]
    entries = export(rows(db, "forecasts.sql"), tmp_path / "forecasts.csv")
    assert len(arena.append(file, entries, NOW)[0]) == 4
    assert arena.append(file, entries, NOW) == ([], 4)

    query(
        db,
        "UPDATE core.games SET completed = true, home_points = 24, away_points = 17 WHERE id = %s",
        (OPEN,),
    )
    finished = rows(db, "results.sql")
    assert [row["game_id"] for row in finished] == [OPEN, FINISHED]
    results = export(finished, tmp_path / "results.csv")
    later = KICKOFF + timedelta(hours=5)
    assert len(arena.append(file, results, later, from_export=True)[0]) == 1

    report = {row["entrant"]: row for row in arena.score(arena.load(file)[1])["entrants"]}
    assert report["house_elo_v1"]["brier"] == pytest.approx(0.38**2)
    assert report["market"]["margin_mae"] == pytest.approx(3.5)
    assert report["house_elo_epa_blend_v1"]["missing"] == 1
