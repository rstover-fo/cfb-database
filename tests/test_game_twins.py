"""scripts/game_twins.py without a database, on invented games only."""

from __future__ import annotations

import csv
import io
from pathlib import Path

import numpy as np
import pytest
from pglast import parser

from scripts import game_twins as twins

ROOT = Path(__file__).resolve().parents[1]
URL = "postgresql://reader:hunter2@127.0.0.1:5999/warehouse"


@pytest.fixture(autouse=True)
def no_ambient_settings(monkeypatch):
    for name in ("WAREHOUSE_DB_URL", "SUPABASE_DB_URL", "DATABASE_URL"):
        monkeypatch.delenv(name, raising=False)


def no_connection(monkeypatch):
    monkeypatch.setattr(twins, "connect_database", lambda url: pytest.fail("must not connect"))


def game(game_id: int, curve=None, *, home_won=True, season=2020, status="ok", **changes):
    """An invented game. curve is the home team's chance; the default is a steady climb."""
    if curve is None and status == "ok":
        curve = np.linspace(0.5, 0.9, 100)
    values = {
        "game_id": game_id,
        "season": season,
        "game_date": f"{season}-10-03",
        "home_team": f"Home {game_id}",
        "away_team": f"Away {game_id}",
        "home_points": 28 if home_won else 21,
        "away_points": 21 if home_won else 28,
        "status": status,
        "curve": tuple(float(value) for value in curve) if status == "ok" else None,
    }
    return twins.Game(**(values | changes))


def csv_text(games) -> str:
    out = io.StringIO()
    writer = csv.writer(out, lineterminator="\n")
    writer.writerow(twins.CURVE_COLUMNS)
    for g in games:
        curve = " ".join(f"{value:.4f}" for value in g.curve) if g.curve else ""
        writer.writerow([getattr(g, name) for name in twins.CURVE_COLUMNS[:-1]] + [curve])
    return out.getvalue()


def save(tmp_path, games, name="curves.csv") -> str:
    path = tmp_path / name
    path.write_text(csv_text(games), encoding="utf-8")
    return str(path)


def nearest(subject, pool, **options):
    return twins.find_twins(subject, pool, np.array([twins.shape(g) for g in pool]), **options)


# --- SQL --------------------------------------------------------------------


@pytest.mark.parametrize("action", ["coverage", "curves"])
def test_query_is_one_postgres_select(action):
    statements = parser.parse_sql(twins.render(action))
    assert [type(item.stmt).__name__ for item in statements] == ["SelectStmt"]


@pytest.mark.parametrize("action", ["coverage", "curves"])
def test_committed_sql_matches_the_script(action):
    committed = (ROOT / "docs" / "stories" / f"{action}.sql").read_text(encoding="utf-8")
    assert committed == twins.render(action)


def output_columns(sql: str) -> list[str]:
    (statement,) = parser.parse_sql(sql)
    return [t.name or t.val.fields[-1].sval for t in statement.stmt.targetList]


def test_coverage_shows_counts_only():
    assert output_columns(twins.render("coverage")) == [
        "season",
        "games",
        "ok",
        "no_curve",
        "no_winner",
        "wrong_home",
        "no_order",
        "too_short",
        "bad_probability",
        "gaps",
        "cut_off",
        "ok_with_score_drop",
    ]


def test_curves_match_the_file_format_and_stop_at_2025():
    sql = twins.render("curves")
    assert tuple(output_columns(sql)) == twins.CURVE_COLUMNS
    assert "BETWEEN 2014 AND 2025" in sql
    assert "2026" not in sql


# --- Shape and distance -----------------------------------------------------


def test_shape_without_interpolation_is_the_curve_then_the_win():
    curve = np.linspace(0.2, 0.68, 49)
    assert twins.shape(game(1, curve)) == pytest.approx([*curve, 1.0])


@pytest.mark.parametrize("plays", [80, 151, 240])
def test_shape_always_has_fifty_points_and_ends_with_the_win(plays):
    points = twins.shape(game(1, np.full(plays, 0.3), home_won=False))
    assert len(points) == 50
    assert points[0] == pytest.approx(0.7)
    assert points[-1] == 1.0


def test_home_and_road_comebacks_are_the_same_shape():
    comeback = np.concatenate([np.linspace(0.5, 0.02, 90), np.linspace(0.02, 0.8, 30)])
    home, road = game(1, comeback), game(2, 1 - comeback, home_won=False)
    collapse = game(3, comeback, home_won=False)
    (first, second) = nearest(home, [home, road, collapse])
    assert (first[1].game_id, second[1].game_id) == (2, 3)
    assert first[0] == pytest.approx(0)
    assert second[0] > 0.3


def test_game_length_barely_matters():
    short, long = game(1, np.linspace(0.3, 0.95, 80)), game(2, np.linspace(0.3, 0.95, 200))
    ((gap, _),) = nearest(short, [short, long])
    assert gap < 0.01


def test_gap_is_the_root_mean_square_difference():
    low, high = game(1, np.full(100, 0.5)), game(2, np.full(100, 0.6))
    # The 49 points before the win differ by 0.1. The win itself is the same.
    ((gap, _),) = nearest(low, [low, high])
    assert gap == pytest.approx(np.sqrt(49 * 0.1**2 / 50))


@pytest.mark.parametrize("home_won", [True, False])
@pytest.mark.parametrize("plays", [80, 98, 150])
def test_a_last_play_swing_changes_the_gap(plays, home_won):
    low, high = np.full(plays, 0.5), np.full(plays, 0.5)
    low[-1], high[-1] = 0.01, 0.99
    first, second = game(1, low, home_won=home_won), game(2, high, home_won=home_won)
    ((gap, _),) = nearest(first, [first, second])
    assert gap == pytest.approx(0.98 / np.sqrt(50))


def test_twins_are_nearest_first_then_by_game_id():
    levels = {1: 0.5, 9: 0.55, 4: 0.55, 7: 0.9, 3: 0.52}
    pool = [game(number, np.full(100, level)) for number, level in levels.items()]
    assert [g.game_id for _, g in nearest(pool[0], pool)] == [3, 4, 9]
    assert [g.game_id for _, g in nearest(pool[0], pool, count=10)] == [3, 4, 9, 7]


def test_close_means_ten_points_or_less():
    subject = game(1, np.full(100, 0.5))
    pool = [subject, game(2, np.full(100, 0.59)), game(3, np.full(100, 0.65))]
    report = twins.twins_report(pool, 1)
    assert ", close: Home 2" in report
    assert ", not close: Home 3" in report


def test_sparkline_covers_the_whole_range():
    assert twins.sparkline([0, 0.5, 1]) == "▁▅█"


# --- Reports ----------------------------------------------------------------


def test_games_without_a_curve_are_counted_but_never_matched():
    pool = [game(1), game(2), game(3, status="cut_off")]
    report = twins.twins_report(pool, 1)
    assert "Twins since 2014" in report
    assert "2 usable games, 1 without a usable curve" in report
    assert "Home 2" in report
    assert "Home 3" not in report


def test_report_shows_the_low_point_from_the_winners_side():
    curve = np.full(100, 0.5)
    curve[60] = 0.97
    report = twins.twins_report([game(1, curve, home_won=False), game(2)], 1)
    assert "Away 1 28, Home 1 21 (2020-10-03, season 2020)" in report
    assert "winner's low point 3.0%" in report


@pytest.mark.parametrize(
    ("game_id", "message"),
    [(3, "game 3 has no usable curve: gaps"), (4, "game 4 is not in these files")],
)
def test_a_game_that_cannot_be_matched_says_why(tmp_path, capsys, game_id, message):
    path = save(tmp_path, [game(1), game(2), game(3, status="gaps")])
    assert twins.main(["twins", path, "--game-id", str(game_id)]) == 1
    captured = capsys.readouterr()
    assert captured.out == ""
    assert message in captured.err


def test_ten_different_famous_games_from_before_the_holdout():
    assert len({(famous.season, famous.result) for famous in twins.FAMOUS}) == 10
    assert all(2014 <= famous.season <= 2025 for famous in twins.FAMOUS)
    assert all(famous.result[1] > famous.result[3] and famous.expect for famous in twins.FAMOUS)


def famous_game(game_id: int, famous, *, home_won=True, **options):
    winner, points, loser, allowed = famous.result
    home, away = (winner, points), (loser, allowed)
    if not home_won:
        home, away = away, home
    return game(
        game_id,
        season=famous.season,
        home_team=home[0],
        home_points=home[1],
        away_team=away[0],
        away_points=away[1],
        **options,
    )


def test_eye_check_finds_games_or_says_why_not(tmp_path, capsys, monkeypatch):
    no_connection(monkeypatch)
    first, second, third = twins.FAMOUS[:3]
    path = save(
        tmp_path,
        [
            famous_game(1, first),
            famous_game(2, second, home_won=False, curve=np.full(100, 0.4)),
            famous_game(3, third, status="cut_off"),
            game(4),
        ],
    )
    assert twins.main(["eye-check", path]) == 0
    report = capsys.readouterr().out
    assert report.count("Do these make sense?") == 2
    assert "2 of 10 games can be judged." in report
    assert "no usable curve, cut_off" in report
    assert report.count("0 matching games in these files") == 7
    assert all(famous.expect in report for famous in twins.FAMOUS)


# --- Curve files ------------------------------------------------------------


def test_several_files_are_combined(tmp_path, capsys, monkeypatch):
    no_connection(monkeypatch)
    paths = [save(tmp_path, [game(1)], "a.csv"), save(tmp_path, [game(2)], "b.csv")]
    assert twins.main(["twins", *paths, "--game-id", "1"]) == 0
    assert "1. gap 0.0, close: Home 2" in capsys.readouterr().out


def test_an_export_survives_the_round_trip():
    games = [game(1), game(2, home_won=False), game(3, status="no_curve")]
    found = twins.parse_curves(io.StringIO(csv_text(games)), "curves.csv")
    assert [g.status for g in found] == ["ok", "ok", "no_curve"]
    assert found[0].curve == pytest.approx(games[0].curve, abs=0.0001)
    assert found[1].result == ("Away 2", 28, "Home 2", 21)
    assert found[2].curve is None


BAD_FILES = {
    "header must be": "game_id,season\n1,2020\n",
    "unknown status": csv_text([game(1, status="fine")]),
    "before 2014": csv_text([game(1, season=2013)]),
    "outside 0 to 1": csv_text([game(1, np.full(100, 1.2))]),
    "fewer than 80": csv_text([game(1, np.full(79, 0.5))]),
    "could not convert": csv_text([game(1)]).replace("0.5000", "half"),
    "invalid literal": csv_text([game(1)]).replace(",28,", ",many,"),
    "expected 9 values": csv_text([game(1)]).rstrip("\n") + ",extra\n",
    "no games": csv_text([]),
    "more than once": csv_text([game(1), game(1)]),
}


@pytest.mark.parametrize("message", BAD_FILES)
def test_bad_files_are_refused(tmp_path, capsys, message):
    path = tmp_path / "curves.csv"
    path.write_text(BAD_FILES[message], encoding="utf-8")
    assert twins.main(["eye-check", str(path)]) == 1
    captured = capsys.readouterr()
    assert captured.out == ""
    assert message in captured.err


def test_nan_is_not_a_probability():
    text = csv_text([game(1)]).replace("0.5000", "nan")
    with pytest.raises(ValueError, match="outside 0 to 1"):
        twins.parse_curves(io.StringIO(text), "curves.csv")


# --- Holdout ----------------------------------------------------------------


@pytest.mark.parametrize("extra", [[], ["--print-sql"]])
def test_2026_curves_are_refused_before_connecting(monkeypatch, capsys, extra):
    monkeypatch.setenv("WAREHOUSE_DB_URL", URL)
    no_connection(monkeypatch)
    assert twins.main(["curves", "--to", "2026", *extra]) == 3
    captured = capsys.readouterr()
    assert captured.out == ""
    assert "holdout" in captured.err


@pytest.mark.parametrize("status", ["ok", "no_curve"])
@pytest.mark.parametrize("arguments", [["eye-check"], ["twins", "--game-id", "1"]])
def test_a_file_with_one_2026_game_is_refused(tmp_path, capsys, status, arguments):
    path = save(tmp_path, [game(1), game(2), game(3, season=2026, status=status)])
    assert twins.main([arguments[0], path, *arguments[1:]]) == 3
    captured = capsys.readouterr()
    assert captured.out == ""
    assert "holdout" in captured.err


@pytest.mark.parametrize(
    "arguments",
    [
        ["coverage", "--to", "2027"],
        ["coverage", "--from", "2013"],
        ["curves", "--from", "2020", "--to", "2019"],
        ["twins", "curves.csv"],
        [],
    ],
)
def test_wrong_arguments_exit_2(arguments):
    with pytest.raises(SystemExit) as stopped:
        twins.main(arguments)
    assert stopped.value.code == 2


# --- Connection -------------------------------------------------------------


class FakeCursor:
    description = [("season",), ("games",)]

    def __init__(self, conn):
        self.conn = conn

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def execute(self, statement):
        if self.conn.error:
            raise self.conn.error
        self.conn.statements.append(statement)

    def fetchall(self):
        return [(2014, 5), (2015, 6)]


class FakeConnection:
    def __init__(self, error=None):
        self.error = error
        self.statements = []
        self.session = None
        self.closed = False

    def set_session(self, **options):
        self.session = options

    def cursor(self):
        return FakeCursor(self)

    def rollback(self):
        pass

    def close(self):
        self.closed = True


@pytest.mark.parametrize("action", ["coverage", "curves"])
def test_print_sql_never_connects(monkeypatch, capsys, action):
    monkeypatch.setenv("WAREHOUSE_DB_URL", URL)
    no_connection(monkeypatch)
    assert twins.main([action, "--print-sql"]) == 0
    assert capsys.readouterr().out == twins.render(action)


def test_other_database_variables_are_ignored(monkeypatch, capsys):
    monkeypatch.setenv("SUPABASE_DB_URL", URL)
    monkeypatch.setenv("DATABASE_URL", URL)
    no_connection(monkeypatch)
    assert twins.main(["coverage"]) == 1
    assert "WAREHOUSE_DB_URL is required" in capsys.readouterr().err


def test_output_is_csv_from_a_read_only_session(monkeypatch, capsys):
    conn = FakeConnection()
    monkeypatch.setenv("WAREHOUSE_DB_URL", URL)
    monkeypatch.setattr(twins, "connect_database", lambda url: conn)
    assert twins.main(["coverage"]) == 0
    assert capsys.readouterr().out == "season,games\n2014,5\n2015,6\n"
    assert conn.session == {"readonly": True, "isolation_level": "REPEATABLE READ"}
    assert conn.statements == ["SET LOCAL statement_timeout = '120s'", twins.render("coverage")]
    assert conn.closed


def test_database_errors_are_redacted(monkeypatch, capsys):
    conn = FakeConnection(error=RuntimeError(f"could not query {URL} as hunter2"))
    monkeypatch.setenv("WAREHOUSE_DB_URL", URL)
    monkeypatch.setattr(twins, "connect_database", lambda url: conn)
    assert twins.main(["curves"]) == 1
    captured = capsys.readouterr()
    assert captured.out == ""
    assert "could not query" in captured.err
    assert "hunter2" not in captured.err
    assert conn.closed
