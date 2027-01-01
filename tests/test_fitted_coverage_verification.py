"""Execute the daily verifier's real SQL against canonical pending fixtures."""

import sqlite3

import pytest

from scripts.verify_load import Report, check_fitted_coverage

# The verifier compares kickoffs with the database clock, so fixtures use
# kickoffs far enough from today that they cannot change sides.
PAST_KICKOFF = "2000-09-01T12:00:00Z"
FUTURE_KICKOFF = "2099-09-01T12:00:00Z"


def _insert_pending(conn, game_ids, start_date, season=2026):
    conn.executemany(
        "INSERT INTO core.games VALUES (?, ?, false, ?)",
        [(game_id, season, start_date) for game_id in game_ids],
    )


def _publish(conn, game_ids, published_at):
    conn.executemany(
        """INSERT INTO predictions.game_predictions
           VALUES (?, 'fitted_v1', 'published_forecast', ?)""",
        [(game_id, published_at) for game_id in game_ids],
    )


def _run(conn, capsys):
    report = Report()
    check_fitted_coverage(conn.cursor(), report)
    return report, capsys.readouterr().out


@pytest.fixture
def warehouse():
    conn = sqlite3.connect(":memory:")
    conn.executescript("""
        ATTACH DATABASE ':memory:' AS core;
        ATTACH DATABASE ':memory:' AS predictions;
        CREATE TABLE core.games (
            id INTEGER PRIMARY KEY,
            season INTEGER,
            completed BOOLEAN,
            start_date TEXT
        );
        CREATE TABLE predictions.game_predictions (
            game_id INTEGER,
            model_version TEXT,
            evaluation_mode TEXT,
            published_at TEXT
        );
    """)
    yield conn
    conn.close()


def test_only_incomplete_superseded_original_is_empty_pending(warehouse, capsys):
    warehouse.execute("INSERT INTO core.games VALUES (401866625, 2026, false, NULL)")
    report = Report()
    check_fitted_coverage(warehouse.cursor(), report)
    assert report.failures == 0
    assert "no canonical pending games" in capsys.readouterr().out


def test_superseded_completed_row_does_not_advance_pending_anchor(warehouse, capsys):
    warehouse.executemany(
        "INSERT INTO core.games VALUES (?, ?, ?, ?)",
        [
            (401866625, 2027, True, "2027-09-01T12:00:00Z"),
            (401917058, 2026, False, FUTURE_KICKOFF),
        ],
    )
    report = Report()
    check_fitted_coverage(warehouse.cursor(), report)
    assert report.failures == 1
    assert "season=2026: fitted_v1 covers 0/1" in capsys.readouterr().out


def test_large_covered_season_cannot_hide_empty_next_season(warehouse, capsys):
    warehouse.executemany(
        "INSERT INTO core.games VALUES (?, 2026, false, NULL)", [(n,) for n in range(1, 1601)]
    )
    warehouse.executemany(
        "INSERT INTO core.games VALUES (?, 2027, false, NULL)", [(n,) for n in range(1601, 1621)]
    )
    warehouse.executemany(
        """INSERT INTO predictions.game_predictions
           VALUES (?, 'fitted_v1', 'published_forecast', '2026-08-01T12:00:00Z')""",
        [(n,) for n in range(1, 1601)],
    )
    report = Report()
    check_fitted_coverage(warehouse.cursor(), report)
    assert report.failures == 1
    output = capsys.readouterr().out
    assert "[PASS] fitted_coverage: season=2026" in output
    assert "[FAIL] fitted_coverage: season=2027" in output


def test_replacement_and_rematch_count_once_despite_prediction_snapshots(warehouse, capsys):
    warehouse.executemany(
        "INSERT INTO core.games VALUES (?, 2026, false, NULL)",
        [(401866625,), (401917058,), (123,)],
    )
    warehouse.executemany(
        """INSERT INTO predictions.game_predictions
           VALUES (?, 'fitted_v1', 'published_forecast', '2026-08-01T12:00:00Z')""",
        [(401917058,), (401917058,), (123,)],
    )
    report = Report()
    check_fitted_coverage(warehouse.cursor(), report)
    assert report.failures == 0
    assert "covers 2/2" in capsys.readouterr().out


@pytest.mark.parametrize(
    ("evaluation_mode", "published_at"),
    [
        ("legacy_unknown", "2026-08-01T12:00:00Z"),
        ("walk_forward_reconstruction", None),
        ("hindsight_experiment", None),
        ("published_forecast", None),
    ],
)
def test_nonpublished_or_unpublished_rows_do_not_satisfy_coverage(
    warehouse, capsys, evaluation_mode, published_at
):
    warehouse.execute("INSERT INTO core.games VALUES (1, 2026, false, NULL)")
    warehouse.execute(
        "INSERT INTO predictions.game_predictions VALUES (1, 'fitted_v1', ?, ?)",
        (evaluation_mode, published_at),
    )

    report = Report()
    check_fitted_coverage(warehouse.cursor(), report)

    assert report.failures == 1
    assert "covers 0/1" in capsys.readouterr().out


def test_at_or_after_past_kickoff_warns_without_failing(warehouse, capsys):
    _insert_pending(warehouse, [1], PAST_KICKOFF)
    _publish(warehouse, [1], PAST_KICKOFF)
    _publish(warehouse, [1], "2000-09-01T12:00:01Z")

    report, output = _run(warehouse, capsys)

    assert report.failures == 0
    assert "[WARN] fitted_missed_forecast: season=2026: 1 uncompleted game(s)" in output
    assert "(game ids: 1)" in output
    assert "no pending games before kickoff" in output


def test_at_or_after_future_kickoff_does_not_satisfy_coverage(warehouse, capsys):
    _insert_pending(warehouse, [1], FUTURE_KICKOFF)
    _publish(warehouse, [1], FUTURE_KICKOFF)
    _publish(warehouse, [1], "2099-09-01T12:00:01Z")

    report, output = _run(warehouse, capsys)

    assert report.failures == 1
    assert "covers 0/1" in output
    assert "fitted_missed_forecast" not in output


def test_strictly_prekickoff_published_row_satisfies_coverage(warehouse, capsys):
    _insert_pending(warehouse, [1], FUTURE_KICKOFF)
    _publish(warehouse, [1], "2099-09-01T11:59:59Z")

    report, output = _run(warehouse, capsys)

    assert report.failures == 0
    assert "covers 1/1" in output


def test_missed_games_do_not_count_against_upcoming_coverage(warehouse, capsys):
    _insert_pending(warehouse, range(1, 18), FUTURE_KICKOFF)
    _insert_pending(warehouse, [901, 902], PAST_KICKOFF)
    _publish(warehouse, range(1, 18), "2000-08-01T12:00:00Z")
    _publish(warehouse, [901, 902], "2000-09-01T15:00:00Z")

    report, output = _run(warehouse, capsys)

    assert report.failures == 0
    assert "[PASS] fitted_coverage: season=2026: fitted_v1 covers 17/17" in output
    assert "[WARN] fitted_missed_forecast: season=2026: 2 uncompleted game(s)" in output
    assert "(game ids: 901, 902)" in output


def test_uncovered_upcoming_games_fail_and_are_named(warehouse, capsys):
    _insert_pending(warehouse, range(1, 18), FUTURE_KICKOFF)
    _insert_pending(warehouse, [901, 902], FUTURE_KICKOFF)
    _publish(warehouse, range(1, 18), "2000-08-01T12:00:00Z")

    report, output = _run(warehouse, capsys)

    assert report.failures == 1
    assert "[FAIL] fitted_coverage: season=2026: fitted_v1 covers 17/19" in output
    assert "uncovered game ids: 901, 902" in output
    assert "fitted_missed_forecast" not in output


def test_uncovered_game_ids_are_capped_at_ten(warehouse, capsys):
    _insert_pending(warehouse, range(1, 13), FUTURE_KICKOFF)
    _insert_pending(warehouse, range(101, 113), PAST_KICKOFF)

    report, output = _run(warehouse, capsys)

    assert report.failures == 1
    assert "uncovered game ids: 1, 2, 3, 4, 5, 6, 7, 8, 9, 10 (+2 more)" in output
    assert "game ids: 101, 102, 103, 104, 105, 106, 107, 108, 109, 110 (+2 more)" in output


def test_only_missed_games_warn_once_without_failing(warehouse, capsys):
    _insert_pending(warehouse, [901, 902], PAST_KICKOFF)

    report, output = _run(warehouse, capsys)

    assert report.failures == 0
    assert "[PASS] fitted_coverage: season=2026: no pending games before kickoff" in output
    assert output.count("[WARN]") == 1
    assert "[FAIL]" not in output


def test_earlier_prekickoff_forecast_for_started_game_does_not_warn(warehouse, capsys):
    _insert_pending(warehouse, [1], PAST_KICKOFF)
    _publish(warehouse, [1], "2000-08-31T12:00:00Z")
    _publish(warehouse, [1], "2000-09-01T15:00:00Z")

    report, output = _run(warehouse, capsys)

    assert report.failures == 0
    assert "[WARN]" not in output


def test_unknown_kickoff_without_forecast_fails(warehouse, capsys):
    _insert_pending(warehouse, [1], None)

    report, output = _run(warehouse, capsys)

    assert report.failures == 1
    assert "covers 0/1" in output
    assert "fitted_missed_forecast" not in output
