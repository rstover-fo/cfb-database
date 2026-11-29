"""Session limits, statistics, and cancellation for mart refresh."""

import logging
import signal
import time
from unittest.mock import MagicMock

import psycopg2
import pytest

from scripts import refresh_marts as runner
from src.pipelines.config.refresh_assets import RefreshAsset
from src.pipelines.utils.refresh_plan import RefreshGraph


def reverse_registered_graph():
    return RefreshGraph(
        [
            RefreshAsset("marts.leaf", ("marts.middle",), "test"),
            RefreshAsset("marts.middle", ("marts.parent",), "test"),
            RefreshAsset("marts.parent", ("core.input",), "test"),
            RefreshAsset("marts.independent", (), "test"),
        ],
        ["core.input", "core.unused"],
    )


def _patch_db(monkeypatch, connection):
    monkeypatch.setattr(runner, "REFRESH_GRAPH", reverse_registered_graph())
    monkeypatch.setattr(runner, "get_db_url", lambda: "postgresql://test")
    monkeypatch.setattr(psycopg2, "connect", lambda _url: connection)


def _session_calls(connection):
    cursor = connection.cursor.return_value.__enter__.return_value
    calls = []

    def execute(sql, params=None):
        calls.append((sql, params))

    cursor.execute.side_effect = execute
    cursor.fetchall.return_value = []
    return cursor, calls


@pytest.mark.parametrize(
    ("statement_timeout_seconds", "lock_timeout_seconds"),
    [(2700, 300), (10, 20)],
)
def test_session_timeouts_use_configured_milliseconds(
    monkeypatch, statement_timeout_seconds, lock_timeout_seconds
):
    connection = MagicMock()
    _patch_db(monkeypatch, connection)
    _cursor, calls = _session_calls(connection)
    monkeypatch.setattr(runner, "refresh_view", lambda *args, **kwargs: True)

    assert (
        runner.refresh_marts(
            views=["marts.independent"],
            statement_timeout_seconds=statement_timeout_seconds,
            lock_timeout_seconds=lock_timeout_seconds,
        )
        == 0
    )

    timeout_calls = [(sql, params) for sql, params in calls if "set_config" in sql]
    assert timeout_calls == [
        (
            "SELECT set_config('statement_timeout', %s, false)",
            (str(statement_timeout_seconds * 1000),),
        ),
        (
            "SELECT set_config('lock_timeout', %s, false)",
            (str(lock_timeout_seconds * 1000),),
        ),
    ]
    assert not any("statement_timeout = 0" in sql for sql, _params in calls)
    connection.close.assert_called_once()


@pytest.mark.parametrize(
    "kwargs",
    [
        {"statement_timeout_seconds": 0},
        {"statement_timeout_seconds": -1},
        {"lock_timeout_seconds": 0},
        {"lock_timeout_seconds": -5},
    ],
)
def test_non_positive_timeouts_are_rejected(monkeypatch, kwargs):
    monkeypatch.setattr(
        runner,
        "get_db_url",
        lambda: pytest.fail("rejected timeouts must not resolve a database"),
    )
    with pytest.raises(ValueError):
        runner.refresh_marts(**kwargs)


def test_successful_refresh_analyzes_the_view():
    connection = MagicMock()
    calls = []
    connection.cursor.return_value.execute.side_effect = lambda sql, params=None: calls.append(sql)

    assert runner.refresh_view("marts.parent", connection, True, False) is True

    assert calls == [
        "REFRESH MATERIALIZED VIEW CONCURRENTLY marts.parent",
        "ANALYZE marts.parent",
    ]
    assert connection.commit.call_count == 2
    connection.rollback.assert_not_called()
    connection.cursor.return_value.close.assert_called_once()


def test_failed_refresh_does_not_analyze():
    connection = MagicMock()
    calls = []

    def execute(sql, params=None):
        calls.append(sql)
        raise RuntimeError("refresh failed")

    connection.cursor.return_value.execute.side_effect = execute

    assert runner.refresh_view("marts.parent", connection, True, False) is False

    assert calls == ["REFRESH MATERIALIZED VIEW CONCURRENTLY marts.parent"]
    connection.rollback.assert_called_once()
    connection.commit.assert_not_called()
    connection.cursor.return_value.close.assert_called_once()


def test_analyze_failure_after_refresh_still_succeeds(caplog):
    connection = MagicMock()
    calls = []

    def execute(sql, params=None):
        calls.append(sql)
        if sql.startswith("ANALYZE"):
            raise RuntimeError("analyze failed")

    connection.cursor.return_value.execute.side_effect = execute

    with caplog.at_level(logging.WARNING):
        assert runner.refresh_view("marts.parent", connection, True, False) is True

    assert "ANALYZE marts.parent" in calls
    assert "analyze failed" in caplog.text
    connection.commit.assert_called_once()
    connection.rollback.assert_called_once()


def test_external_ancestors_are_analyzed_before_refresh(monkeypatch):
    connection = MagicMock()
    _patch_db(monkeypatch, connection)
    _cursor, calls = _session_calls(connection)
    order = []

    def execute(sql, params=None):
        calls.append((sql, params))
        order.append(sql)

    _cursor.execute.side_effect = execute

    def refresh(name, *_args, **_kwargs):
        order.append(f"refresh {name}")
        return True

    monkeypatch.setattr(runner, "refresh_view", refresh)

    assert runner.refresh_marts(views=["marts.leaf", "marts.independent"]) == 0

    analyze_sql = [sql for sql, _params in calls if sql.startswith("ANALYZE")]
    assert analyze_sql == ["ANALYZE core.input"]
    assert order.index("ANALYZE core.input") < order.index("refresh marts.leaf")
    assert "ANALYZE core.unused" not in order
    assert "ANALYZE marts.parent" not in order


def test_source_analyze_failure_still_refreshes(monkeypatch, caplog):
    connection = MagicMock()
    _patch_db(monkeypatch, connection)
    cursor, _calls = _session_calls(connection)
    refreshed = []

    def execute(sql, params=None):
        if isinstance(sql, str) and sql.startswith("ANALYZE"):
            raise RuntimeError("source analyze failed")

    cursor.execute.side_effect = execute

    def refresh(name, *_args, **_kwargs):
        refreshed.append(name)
        return True

    monkeypatch.setattr(runner, "refresh_view", refresh)

    with caplog.at_level(logging.WARNING):
        assert runner.refresh_marts(views=["marts.leaf"]) == 0

    assert refreshed == ["marts.leaf"]
    assert "source analyze failed" in caplog.text


def test_preflight_logs_existing_refresh_sessions(monkeypatch, caplog):
    connection = MagicMock()
    _patch_db(monkeypatch, connection)
    cursor, calls = _session_calls(connection)

    def execute(sql, params=None):
        calls.append((sql, params))
        if "pg_stat_activity" in sql:
            cursor.fetchall.return_value = [
                (
                    4242,
                    "active",
                    "1:00:00",
                    "REFRESH MATERIALIZED VIEW CONCURRENTLY marts.play_epa",
                )
            ]

    cursor.execute.side_effect = execute
    monkeypatch.setattr(runner, "refresh_view", lambda *args, **kwargs: True)

    with caplog.at_level(logging.WARNING):
        assert runner.refresh_marts(views=["marts.independent"]) == 0

    preflight = next(sql for sql, _params in calls if "pg_stat_activity" in sql)
    assert "pid" in preflight
    assert "now() - query_start" in preflight
    assert "left(query, 100)" in preflight
    assert "REFRESH MATERIALIZED VIEW%" in preflight
    assert "pg_backend_pid()" in preflight
    # An idle session's pg_stat_activity.query is its LAST statement; only a
    # genuinely running REFRESH may be reported.
    assert "state = 'active'" in preflight
    assert "pg_cancel_backend" not in preflight
    assert "pg_terminate_backend" not in preflight
    assert "4242" in caplog.text
    assert "REFRESH MATERIALIZED VIEW CONCURRENTLY marts.play_epa" in caplog.text


def test_preflight_failure_does_not_fail_the_run(monkeypatch, caplog):
    connection = MagicMock()
    _patch_db(monkeypatch, connection)
    cursor, _calls = _session_calls(connection)

    def execute(sql, params=None):
        if "pg_stat_activity" in sql:
            raise RuntimeError("permission denied")

    cursor.execute.side_effect = execute
    monkeypatch.setattr(runner, "refresh_view", lambda *args, **kwargs: True)

    with caplog.at_level(logging.WARNING):
        assert runner.refresh_marts(views=["marts.independent"]) == 0

    assert "permission denied" in caplog.text


@pytest.mark.parametrize("signum", [signal.SIGTERM, signal.SIGINT])
def test_termination_signal_cancels_and_counts_remaining_views(monkeypatch, caplog, signum):
    connection = MagicMock()
    _patch_db(monkeypatch, connection)
    cursor, _calls = _session_calls(connection)
    refreshed = []
    previous = signal.getsignal(signum)

    def execute(sql, params=None):
        if "statement_timeout" in sql:
            signal.raise_signal(signum)

    cursor.execute.side_effect = execute

    def refresh(name, *_args, **_kwargs):
        refreshed.append(name)
        return True

    monkeypatch.setattr(runner, "refresh_view", refresh)

    with caplog.at_level(logging.WARNING):
        assert runner.refresh_marts() == 4

    assert refreshed == []
    connection.cancel.assert_called()
    assert "not refreshed" in caplog.text
    assert signal.getsignal(signum) == previous


def test_sigterm_during_refresh_cancels_the_statement_and_stops(monkeypatch, caplog):
    connection = MagicMock()
    _patch_db(monkeypatch, connection)
    _session_calls(connection)
    refresh_sql = []

    def execute(sql, params=None):
        refresh_sql.append(sql)
        if isinstance(sql, str) and sql.startswith("REFRESH"):
            signal.raise_signal(signal.SIGTERM)
            deadline = time.monotonic() + 3
            while time.monotonic() < deadline:
                if connection.cancel.called:
                    raise psycopg2.extensions.QueryCanceledError(
                        "canceling statement due to user request"
                    )
                time.sleep(0.01)
            raise AssertionError("in-flight refresh was not cancelled")

    connection.cursor.return_value.execute.side_effect = execute

    with caplog.at_level(logging.INFO):
        assert runner.refresh_marts() == 4

    assert refresh_sql == ["REFRESH MATERIALIZED VIEW CONCURRENTLY marts.parent"]
    connection.cancel.assert_called()
    assert "not refreshed" in caplog.text
    assert "marts.parent failed" in caplog.text


def test_sigterm_during_source_analyze_cancels_and_skips_remaining(monkeypatch, caplog):
    connection = MagicMock()
    two_source_graph = RefreshGraph(
        [RefreshAsset("marts.only", ("core.a", "core.b"), "test")],
        ["core.a", "core.b"],
    )
    monkeypatch.setattr(runner, "REFRESH_GRAPH", two_source_graph)
    monkeypatch.setattr(runner, "get_db_url", lambda: "postgresql://test")
    monkeypatch.setattr(psycopg2, "connect", lambda _url: connection)
    cursor = connection.cursor.return_value.__enter__.return_value
    cursor.fetchall.return_value = []
    analyze_sql = []

    def execute(sql, params=None):
        if isinstance(sql, str) and sql.startswith("ANALYZE"):
            analyze_sql.append(sql)
            signal.raise_signal(signal.SIGTERM)
            deadline = time.monotonic() + 5
            while time.monotonic() < deadline:
                if connection.cancel.called:
                    raise psycopg2.extensions.QueryCanceledError(
                        "canceling statement due to user request"
                    )
                time.sleep(0.01)
            raise AssertionError("in-flight source ANALYZE was not cancelled")

    cursor.execute.side_effect = execute
    monkeypatch.setattr(
        runner,
        "refresh_view",
        lambda *_args, **_kwargs: pytest.fail("must not refresh after termination"),
    )

    with caplog.at_level(logging.WARNING):
        assert runner.refresh_marts() == 1

    assert analyze_sql == ["ANALYZE core.a"]
    connection.cancel.assert_called()
    assert "next relation was core.b" in caplog.text
    assert "not refreshed" in caplog.text


def test_dry_run_prints_analyze_and_does_not_connect(monkeypatch, capsys):
    monkeypatch.setattr(runner, "REFRESH_GRAPH", reverse_registered_graph())

    def forbidden():
        pytest.fail("dry-run must not connect")

    monkeypatch.setattr(runner, "get_db_url", forbidden)
    monkeypatch.setattr(psycopg2, "connect", lambda _url: pytest.fail("dry-run must not connect"))

    assert runner.refresh_marts(views=["marts.leaf", "marts.independent"], dry_run=True) == 0

    output = capsys.readouterr().out
    assert "ANALYZE core.input;" in output
    assert "ANALYZE core.unused" not in output
    leaf_refresh = output.index("REFRESH MATERIALIZED VIEW CONCURRENTLY marts.leaf;")
    assert output.index("ANALYZE core.input;") < leaf_refresh
    assert leaf_refresh < output.index("ANALYZE marts.leaf;")
    assert "ANALYZE marts.independent;" in output
    independent_refresh = output.index("REFRESH MATERIALIZED VIEW CONCURRENTLY marts.independent;")
    assert independent_refresh < output.index("ANALYZE marts.independent;")


def test_receipt_dry_run_does_not_print_analyze(monkeypatch, capsys):
    monkeypatch.setattr(runner, "get_db_url", lambda: pytest.fail("dry-run must not connect"))

    assert (
        runner.refresh_marts(views=["marts.house_elo_game"], require_receipts=True, dry_run=True)
        == 0
    )

    assert "ANALYZE" not in capsys.readouterr().out


def test_cli_timeout_flags_reach_refresh_marts(monkeypatch):
    captured = {}

    def fake_refresh(**kwargs):
        captured.update(kwargs)
        return 0

    monkeypatch.setattr(runner, "refresh_marts", fake_refresh)
    monkeypatch.setattr(
        "sys.argv",
        [
            "refresh_marts.py",
            "--statement-timeout-seconds",
            "15",
            "--lock-timeout-seconds",
            "25",
            "--dry-run",
        ],
    )

    with pytest.raises(SystemExit) as exit_info:
        runner.main()

    assert exit_info.value.code == 0
    assert captured["statement_timeout_seconds"] == 15
    assert captured["lock_timeout_seconds"] == 25
    assert captured["dry_run"] is True


def test_cli_timeout_defaults_reach_refresh_marts(monkeypatch):
    captured = {}

    def fake_refresh(**kwargs):
        captured.update(kwargs)
        return 0

    monkeypatch.setattr(runner, "refresh_marts", fake_refresh)
    monkeypatch.setattr("sys.argv", ["refresh_marts.py", "--dry-run"])

    with pytest.raises(SystemExit) as exit_info:
        runner.main()

    assert exit_info.value.code == 0
    assert captured["statement_timeout_seconds"] == 2700
    assert captured["lock_timeout_seconds"] == 300


@pytest.mark.parametrize(
    ("flag", "value"),
    [
        ("--statement-timeout-seconds", "0"),
        ("--statement-timeout-seconds", "-5"),
        ("--lock-timeout-seconds", "0"),
        ("--lock-timeout-seconds", "nope"),
    ],
)
def test_cli_rejects_non_positive_timeouts(monkeypatch, flag, value):
    monkeypatch.setattr("sys.argv", ["refresh_marts.py", flag, value])

    with pytest.raises(SystemExit) as exit_info:
        runner.main()

    assert exit_info.value.code == 2


def epa_chain_graph():
    # The registered player-EPA chain plus an independent view. Registration
    # order puts play_epa first, as in src/pipelines/config/refresh_assets.py.
    return RefreshGraph(
        [
            RefreshAsset("marts.play_epa", ("core.plays",), "test"),
            RefreshAsset("marts.player_game_epa", ("analytics.player_game_epa_build",), "test"),
            RefreshAsset("marts.player_season_epa", ("marts.player_game_epa",), "test"),
            RefreshAsset("marts.independent", (), "test"),
        ],
        ["core.plays", "analytics.player_game_epa_build", "stats.play_stats"],
    )


def _patch_epa_chain(monkeypatch, connection, *, maintain_ok=True, failing=()):
    monkeypatch.setattr(runner, "REFRESH_GRAPH", epa_chain_graph())
    monkeypatch.setattr(runner, "get_db_url", lambda: "postgresql://test")
    monkeypatch.setattr(psycopg2, "connect", lambda _url: connection)
    cursor, calls = _session_calls(connection)
    order = []

    def execute(sql, params=None):
        calls.append((sql, params))
        if isinstance(sql, str) and sql.startswith("ANALYZE"):
            order.append(sql)

    cursor.execute.side_effect = execute

    def refresh(name, *_args, **_kwargs):
        order.append(f"refresh {name}")
        return name not in failing

    def maintain(conn, season, *, cancel_event=None, **_kwargs):
        order.append(f"maintain {season}")
        assert conn is connection
        assert cancel_event is not None
        if not maintain_ok:
            raise runner.epa_build.PlayerGameEpaBuildError("batch 1/15 failed: statement timeout")

    monkeypatch.setattr(runner, "refresh_view", refresh)
    monkeypatch.setattr(runner.epa_build, "maintain_season", maintain)
    monkeypatch.setattr("src.pipelines.config.years.get_current_season", lambda: 2026)
    return order


def test_player_epa_build_maintained_after_play_epa_before_player_game_epa(monkeypatch):
    connection = MagicMock()
    order = _patch_epa_chain(monkeypatch, connection)

    assert runner.refresh_marts() == 0

    assert order.index("ANALYZE stats.play_stats") < order.index("refresh marts.play_epa")
    assert order.index("refresh marts.play_epa") < order.index("maintain 2026")
    assert order.index("maintain 2026") < order.index("refresh marts.player_game_epa")
    assert order.index("refresh marts.player_game_epa") < order.index(
        "refresh marts.player_season_epa"
    )
    assert order.count("maintain 2026") == 1


def test_maintainer_failure_fails_player_game_epa_and_blocks_player_season_epa(monkeypatch, caplog):
    connection = MagicMock()
    order = _patch_epa_chain(monkeypatch, connection, maintain_ok=False)

    with caplog.at_level(logging.ERROR):
        assert runner.refresh_marts() == 2

    refreshed = [entry for entry in order if entry.startswith("refresh ")]
    assert refreshed == ["refresh marts.play_epa", "refresh marts.independent"]
    assert "maintainer failed" in caplog.text
    assert "statement timeout" in caplog.text
    assert "Blocked marts.player_season_epa" in caplog.text


def test_play_epa_failure_blocks_maintainer_and_player_game_epa(monkeypatch, caplog):
    connection = MagicMock()
    order = _patch_epa_chain(monkeypatch, connection, failing={"marts.play_epa"})

    with caplog.at_level(logging.ERROR):
        assert runner.refresh_marts() == 3

    assert not any(entry.startswith("maintain") for entry in order)
    assert "refresh marts.player_game_epa" not in order
    assert "refresh marts.player_season_epa" not in order
    assert "refresh marts.independent" in order
    assert "Blocked marts.player_game_epa after upstream failure: ['marts.play_epa']" in (
        caplog.text
    )


def test_dry_run_prints_maintainer_step_and_executes_nothing(monkeypatch, capsys):
    monkeypatch.setattr(runner, "REFRESH_GRAPH", epa_chain_graph())
    monkeypatch.setattr(runner, "get_db_url", lambda: pytest.fail("dry-run must not connect"))
    monkeypatch.setattr(psycopg2, "connect", lambda _url: pytest.fail("dry-run must not connect"))
    monkeypatch.setattr(
        runner.epa_build,
        "maintain_season",
        lambda *_a, **_k: pytest.fail("dry-run must not maintain"),
    )
    monkeypatch.setattr("src.pipelines.config.years.get_current_season", lambda: 2026)

    assert runner.refresh_marts(dry_run=True) == 0

    output = capsys.readouterr().out
    step = output.index("maintain analytics.player_game_epa_build season 2026")
    assert output.count("maintain analytics.player_game_epa_build") == 1
    assert output.index("REFRESH MATERIALIZED VIEW CONCURRENTLY marts.play_epa;") < step
    assert step < output.index("REFRESH MATERIALIZED VIEW CONCURRENTLY marts.player_game_epa;")
    assert "ANALYZE stats.play_stats;" in output


def test_views_subset_without_player_game_epa_does_not_run_maintainer(monkeypatch):
    connection = MagicMock()
    order = _patch_epa_chain(monkeypatch, connection)

    assert runner.refresh_marts(views=["marts.play_epa", "marts.independent"]) == 0

    assert not any(entry.startswith("maintain") for entry in order)
    assert "ANALYZE stats.play_stats" not in order


def test_views_with_only_player_game_epa_runs_maintainer(monkeypatch):
    # Unselected parents are assumed current, as for any targeted refresh.
    connection = MagicMock()
    order = _patch_epa_chain(monkeypatch, connection)

    assert runner.refresh_marts(views=["marts.player_game_epa"]) == 0

    assert order[-2:] == ["maintain 2026", "refresh marts.player_game_epa"]
    assert "ANALYZE stats.play_stats" in order


def test_termination_during_maintainer_stops_the_refresh(monkeypatch, caplog):
    connection = MagicMock()
    order = _patch_epa_chain(monkeypatch, connection)

    def maintain(conn, season, *, cancel_event=None, **_kwargs):
        order.append(f"maintain {season}")
        signal.raise_signal(signal.SIGTERM)
        deadline = time.monotonic() + 3
        while time.monotonic() < deadline and not cancel_event.is_set():
            time.sleep(0.01)
        raise runner.epa_build.PlayerGameEpaBuildCancelled("before batch 2/15")

    monkeypatch.setattr(runner.epa_build, "maintain_season", maintain)

    with caplog.at_level(logging.WARNING):
        # player_game_epa failed (1) + player_season_epa and independent not refreshed (2)
        assert runner.refresh_marts() == 3

    assert "refresh marts.player_game_epa" not in order
    connection.cancel.assert_called()
    assert "not refreshed" in caplog.text


def test_plan_orders_play_epa_first_even_when_registered_later(monkeypatch, capsys):
    # No SQL edge links the two views; the maintainer's ordering constraint does.
    monkeypatch.setattr(
        runner,
        "REFRESH_GRAPH",
        RefreshGraph(
            [
                RefreshAsset("marts.player_game_epa", ("core.x",), "test"),
                RefreshAsset("marts.play_epa", ("core.x",), "test"),
            ],
            ["core.x"],
        ),
    )
    monkeypatch.setattr(runner, "get_db_url", lambda: pytest.fail("must not connect"))
    monkeypatch.setattr("src.pipelines.config.years.get_current_season", lambda: 2026)

    assert runner.refresh_marts(dry_run=True) == 0

    out = capsys.readouterr().out
    assert out.index("CONCURRENTLY marts.play_epa;") < out.index("maintain ")
    assert out.index("maintain ") < out.index("CONCURRENTLY marts.player_game_epa;")


def test_planner_order_after_rejects_a_cycle():
    graph = RefreshGraph(
        [
            RefreshAsset("marts.a", ("core.x",), "test"),
            RefreshAsset("marts.b", ("marts.a",), "test"),
        ],
        ["core.x"],
    )
    with pytest.raises(ValueError, match="ordering cycle"):
        graph.plan(order_after={"marts.a": ("marts.b",)})
    # Ordering only: a constraint never selects or adds lineage.
    assert graph.plan(views=["marts.a"], order_after={"marts.a": ("marts.b",)}).views == (
        "marts.a",
    )
    assert graph.ancestors("marts.a") == {"core.x"}


@pytest.mark.parametrize("changed", ["core.plays", "marts.play_epa", "stats.play_stats"])
def test_changed_maintainer_inputs_plan_the_player_epa_chain(changed):
    plan = runner._plan_refresh(None, [changed], None)

    assert plan.changed == (changed,)
    views = plan.views
    assert "marts.player_game_epa" in views
    assert views.index("marts.player_game_epa") < views.index("marts.player_season_epa")
    if changed == "core.plays":
        assert views.index("marts.play_epa") < views.index("marts.player_game_epa")
    else:
        assert "marts.play_epa" not in views  # a changed root is assumed current


def test_unrelated_changed_relation_does_not_plan_the_player_epa_chain():
    views = runner._plan_refresh(None, ["ratings.sdv_ratings_weekly"], None).views
    assert views and "marts.player_game_epa" not in views


def test_changed_unknown_relation_is_still_rejected(monkeypatch):
    monkeypatch.setattr(runner, "get_db_url", lambda: pytest.fail("must not connect"))
    assert runner.refresh_marts(changed=["stats.play_statz"], dry_run=True) == 1
    assert runner.refresh_marts(views=["marts.play_epa"], changed=["core.plays"]) == 1


def test_changed_play_stats_dry_run_prints_the_maintainer(monkeypatch, capsys):
    monkeypatch.setattr(runner, "get_db_url", lambda: pytest.fail("dry-run must not connect"))
    monkeypatch.setattr("src.pipelines.config.years.get_current_season", lambda: 2026)

    assert runner.refresh_marts(changed=["stats.play_stats"], dry_run=True) == 0

    out = capsys.readouterr().out
    assert "ANALYZE stats.play_stats;" in out
    step = out.index("maintain analytics.player_game_epa_build season 2026")
    assert step < out.index("CONCURRENTLY marts.player_game_epa;")
    assert out.index("CONCURRENTLY marts.player_game_epa;") < out.index(
        "CONCURRENTLY marts.player_season_epa;"
    )


@pytest.mark.parametrize(
    ("changed", "expected"),
    [
        (
            "core.plays",
            [
                "refresh marts.play_epa",
                "maintain 2026",
                "refresh marts.player_game_epa",
                "refresh marts.player_season_epa",
            ],
        ),
        (
            "marts.play_epa",
            ["maintain 2026", "refresh marts.player_game_epa", "refresh marts.player_season_epa"],
        ),
        (
            "stats.play_stats",
            ["maintain 2026", "refresh marts.player_game_epa", "refresh marts.player_season_epa"],
        ),
    ],
)
def test_changed_maintainer_input_runs_the_maintainer_chain(monkeypatch, changed, expected):
    connection = MagicMock()
    order = _patch_epa_chain(monkeypatch, connection)

    assert runner.refresh_marts(changed=[changed]) == 0

    assert [entry for entry in order if not entry.startswith("ANALYZE")] == expected
    assert "ANALYZE stats.play_stats" in order


def test_termination_as_the_maintainer_returns_does_not_publish(monkeypatch, caplog):
    connection = MagicMock()
    order = _patch_epa_chain(monkeypatch, connection)

    def maintain(conn, season, *, cancel_event=None, **_kwargs):
        # The signal lands after the last maintainer statement, e.g. while the
        # maintainer is returning; maintain_season itself reports success.
        order.append(f"maintain {season}")
        signal.raise_signal(signal.SIGTERM)
        deadline = time.monotonic() + 3
        while time.monotonic() < deadline and not cancel_event.is_set():
            time.sleep(0.01)

    monkeypatch.setattr(runner.epa_build, "maintain_season", maintain)

    with caplog.at_level(logging.ERROR):
        assert runner.refresh_marts() == 3

    assert "refresh marts.player_game_epa" not in order
    assert "not refreshing marts.player_game_epa" in caplog.text


def test_registered_plans_order_play_epa_before_player_game_epa():
    from src.pipelines.utils.refresh_plan import REFRESH_GRAPH

    for kwargs in ({}, {"schema": "marts"}, {"views": ["marts.player_game_epa", "marts.play_epa"]}):
        views = REFRESH_GRAPH.plan(**kwargs).views
        assert views.index("marts.play_epa") < views.index("marts.player_game_epa"), kwargs
