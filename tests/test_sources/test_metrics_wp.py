"""Tests for the in-game (per-play) win probability source and its runner.

Covers src/pipelines/sources/metrics.py::metrics_wp_source /
win_probability_resource (mocked CFBD client -- no network) and
src/pipelines/run.py::run_metrics_wp_pipeline (mocked psycopg2/rate-limiter/
dlt -- no DB, no network). See docs/pipeline-manifest.md row 47 for why this
source is game-id-driven instead of year-driven like every other metrics.py
resource.
"""

from datetime import UTC, datetime
from unittest.mock import MagicMock, patch

import httpx
import pytest


def _http_error(status_code: int) -> httpx.HTTPStatusError:
    request = httpx.Request("GET", "https://api.collegefootballdata.com/metrics/wp")
    response = httpx.Response(status_code, request=request)
    return httpx.HTTPStatusError("error", request=request, response=response)


# ---------------------------------------------------------------------------
# win_probability_resource / metrics_wp_source
# ---------------------------------------------------------------------------


class TestWinProbabilityResource:
    def test_emits_one_request_per_game_with_game_id_param(self):
        """One /metrics/wp call per game_id, params={"gameId": <id>} -- the
        endpoint requires gameId; a year param 400s (docs/pipeline-manifest.md
        row 47), which is exactly the bug this rewrite fixes."""
        from src.pipelines.sources.metrics import win_probability_resource

        with (
            patch("src.pipelines.sources.metrics.get_client") as mock_get_client,
            patch("src.pipelines.sources.metrics.make_request") as mock_make_request,
        ):
            mock_get_client.return_value = MagicMock()
            mock_make_request.return_value = []

            list(win_probability_resource(game_ids=[401628455, 400756843]))

            assert mock_make_request.call_count == 2
            calls = mock_make_request.call_args_list
            assert calls[0].args[1] == "/metrics/wp"
            assert calls[0].kwargs["params"] == {"gameId": 401628455}
            assert calls[1].kwargs["params"] == {"gameId": 400756843}

    def test_stamps_game_id_and_season_onto_every_row(self):
        from src.pipelines.sources.metrics import win_probability_resource

        mock_response = [
            {"playId": 1, "homeWinProbability": 0.55},
            {"playId": 2, "homeWinProbability": 0.58},
        ]

        with (
            patch("src.pipelines.sources.metrics.get_client") as mock_get_client,
            patch("src.pipelines.sources.metrics.make_request") as mock_make_request,
        ):
            mock_get_client.return_value = MagicMock()
            mock_make_request.return_value = mock_response

            results = list(
                win_probability_resource(game_ids=[401628455], game_seasons={401628455: 2024})
            )

            assert len(results) == 2
            for row in results:
                assert row["game_id"] == 401628455
                assert row["season"] == 2024

    def test_missing_season_entry_leaves_season_unstamped(self):
        """A game_id absent from game_seasons gets game_id stamped but no
        season key added (rather than a misleading None)."""
        from src.pipelines.sources.metrics import win_probability_resource

        with (
            patch("src.pipelines.sources.metrics.get_client") as mock_get_client,
            patch("src.pipelines.sources.metrics.make_request") as mock_make_request,
        ):
            mock_get_client.return_value = MagicMock()
            mock_make_request.return_value = [{"playId": 1}]

            results = list(win_probability_resource(game_ids=[401628455], game_seasons=None))

            assert results[0]["game_id"] == 401628455
            assert "season" not in results[0]

    def test_400_response_skips_game_and_continues(self):
        from src.pipelines.sources.metrics import win_probability_resource

        with (
            patch("src.pipelines.sources.metrics.get_client") as mock_get_client,
            patch("src.pipelines.sources.metrics.make_request") as mock_make_request,
        ):
            mock_get_client.return_value = MagicMock()
            mock_make_request.side_effect = [_http_error(400), [{"playId": 99}]]

            results = list(win_probability_resource(game_ids=[111, 222]))

            assert mock_make_request.call_count == 2
            assert len(results) == 1
            assert results[0]["game_id"] == 222

    def test_404_response_skips_game_and_continues(self):
        from src.pipelines.sources.metrics import win_probability_resource

        with (
            patch("src.pipelines.sources.metrics.get_client") as mock_get_client,
            patch("src.pipelines.sources.metrics.make_request") as mock_make_request,
        ):
            mock_get_client.return_value = MagicMock()
            mock_make_request.side_effect = [_http_error(404), [{"playId": 99}]]

            results = list(win_probability_resource(game_ids=[111, 222]))

            assert len(results) == 1
            assert results[0]["game_id"] == 222

    def test_other_status_errors_are_not_swallowed(self):
        """Non-400/404 errors must propagate, not be skipped. Iterating a
        @dlt.resource-wrapped generator surfaces the original exception as
        __cause__ of dlt's ResourceExtractionError rather than raising it
        bare -- assert on the cause to test the resource's own behavior
        (raise, don't swallow) without coupling to dlt's wrapper type."""
        from dlt.extract.exceptions import ResourceExtractionError

        from src.pipelines.sources.metrics import win_probability_resource

        with (
            patch("src.pipelines.sources.metrics.get_client") as mock_get_client,
            patch("src.pipelines.sources.metrics.make_request") as mock_make_request,
        ):
            mock_get_client.return_value = MagicMock()
            mock_make_request.side_effect = _http_error(500)

            with pytest.raises(ResourceExtractionError) as exc_info:
                list(win_probability_resource(game_ids=[111]))

            assert isinstance(exc_info.value.__cause__, httpx.HTTPStatusError)
            assert exc_info.value.__cause__.response.status_code == 500

    def test_merge_write_disposition_and_compound_primary_key(self):
        """(game_id, play_id), not bare play_id -- CFBD's playId uniqueness
        scope (global vs. per-game) is unconfirmed; see the comment above
        win_probability_resource."""
        from src.pipelines.sources.metrics import win_probability_resource

        with patch("src.pipelines.sources.metrics.get_client") as mock_get_client:
            mock_get_client.return_value = MagicMock()

            resource = win_probability_resource(game_ids=[401628455])

            assert resource.write_disposition == "merge"
            schema = resource.compute_table_schema()
            pk_columns = {name for name, col in schema["columns"].items() if col.get("primary_key")}
            assert pk_columns == {"game_id", "play_id"}

    def test_metrics_wp_source_returns_win_probability_resource(self):
        from src.pipelines.sources.metrics import metrics_wp_source

        with patch("src.pipelines.sources.metrics.get_client") as mock_get_client:
            mock_get_client.return_value = MagicMock()

            source = metrics_wp_source(game_ids=[401628455])

            assert set(source.resources.keys()) == {"win_probability"}

    def test_metrics_source_no_longer_returns_win_probability(self):
        """Regression guard: the dead year-driven win_probability resource
        must stay out of metrics_source's default list (it always 400'd)."""
        from src.pipelines.sources.metrics import metrics_source

        with patch("src.pipelines.sources.metrics.get_client") as mock_get_client:
            mock_get_client.return_value = MagicMock()

            source = metrics_source(years=[2024])

            assert "win_probability" not in set(source.resources.keys())


# ---------------------------------------------------------------------------
# run_metrics_wp_pipeline (src/pipelines/run.py)
# ---------------------------------------------------------------------------


def _game_rows(pairs):
    """(game_id, season) pairs as _METRICS_WP_GAMES_QUERY rows: unknown kickoff, FBS."""
    return [(game_id, season, None, True) for game_id, season in pairs]


def _mock_conn(candidate_rows, existing_rows=None, existing_raises=None, ledger_rows=()):
    """Build a MagicMock psycopg2 connection matching run_metrics_wp_pipeline's
    `with conn.cursor() as cur: cur.execute(...); cur.fetchall()` usage, with
    the games query returning `candidate_rows`, the existing-ids query either
    returning `existing_rows` or raising `existing_raises`, and the miss-ledger
    query returning `ledger_rows` (or raising it, if an exception)."""
    conn = MagicMock()
    cur = conn.cursor.return_value.__enter__.return_value
    existing = existing_raises if existing_raises is not None else existing_rows or []
    ledger = ledger_rows if isinstance(ledger_rows, BaseException) else list(ledger_rows)
    cur.fetchall.side_effect = [_game_rows(candidate_rows), existing, ledger]
    return conn


def _mock_pipeline(*rows_per_batch):
    """A mock dlt pipeline whose normalize trace reports real row counts.

    A bare MagicMock count converts to 1, which would look like rows written.
    Pass one count (or exception) per batch; with none, every batch writes 0.
    """
    pipeline = MagicMock()
    pipeline.last_trace.last_normalize_info.row_counts = {}
    outcomes = iter(rows_per_batch)

    def run(source):
        outcome = next(outcomes, 0)
        if isinstance(outcome, BaseException):
            raise outcome
        pipeline.last_trace.last_normalize_info.row_counts = {"win_probability": outcome}
        return "load-info"

    pipeline.run.side_effect = run
    return pipeline


class TestRunMetricsWpPipelineBatching:
    def test_chunks_missing_games_into_batch_size_groups(self):
        """120 missing games at batch_size=50 -> 3 pipeline.run() calls
        (50, 50, 20), mirroring run_game_stats_weekly's proven batching."""
        from src.pipelines.run import run_metrics_wp_pipeline

        candidate_rows = [(i, 2024) for i in range(1, 121)]
        conn = _mock_conn(candidate_rows, existing_rows=[])

        mock_pipeline = _mock_pipeline()

        with (
            patch("src.pipelines.run._metrics_wp_db_url", return_value="postgres://fake"),
            patch("psycopg2.connect", return_value=conn),
            patch("src.pipelines.run.dlt.pipeline", return_value=mock_pipeline),
            patch("src.pipelines.run.metrics_wp_source") as mock_source,
        ):
            result = run_metrics_wp_pipeline(seasons=[2024], batch_size=50)

        assert result["missing"] == 120
        assert result["batches"] == 3
        assert mock_pipeline.run.call_count == 3
        batch_sizes = [len(call.kwargs["game_ids"]) for call in mock_source.call_args_list]
        assert batch_sizes == [50, 50, 20]

    def test_already_loaded_games_are_excluded(self):
        from src.pipelines.run import run_metrics_wp_pipeline

        candidate_rows = [(1, 2024), (2, 2024), (3, 2024)]
        conn = _mock_conn(candidate_rows, existing_rows=[(1,), (2,)])

        mock_pipeline = _mock_pipeline()

        with (
            patch("src.pipelines.run._metrics_wp_db_url", return_value="postgres://fake"),
            patch("psycopg2.connect", return_value=conn),
            patch("src.pipelines.run.dlt.pipeline", return_value=mock_pipeline),
            patch("src.pipelines.run.metrics_wp_source") as mock_source,
        ):
            result = run_metrics_wp_pipeline(seasons=[2024], batch_size=50)

        assert result["candidates"] == 3
        assert result["missing"] == 1
        mock_source.assert_called_once()
        assert mock_source.call_args.kwargs["game_ids"] == [3]

    def test_undefined_table_on_fresh_backfill_treated_as_empty(self):
        """metrics.win_probability doesn't exist until the first successful
        load creates it (dlt table-on-first-write). A fresh backfill must
        treat that as 'nothing loaded yet', not crash."""
        import psycopg2.errors

        from src.pipelines.run import run_metrics_wp_pipeline

        candidate_rows = [(1, 2014), (2, 2014)]
        conn = _mock_conn(candidate_rows, existing_raises=psycopg2.errors.UndefinedTable())

        mock_pipeline = _mock_pipeline()

        with (
            patch("src.pipelines.run._metrics_wp_db_url", return_value="postgres://fake"),
            patch("psycopg2.connect", return_value=conn),
            patch("src.pipelines.run.dlt.pipeline", return_value=mock_pipeline),
            patch("src.pipelines.run.metrics_wp_source") as mock_source,
        ):
            result = run_metrics_wp_pipeline(seasons=[2014], batch_size=50)

        assert result["missing"] == 2
        mock_source.assert_called_once()

    def test_no_missing_games_skips_pipeline_run(self):
        from src.pipelines.run import run_metrics_wp_pipeline

        candidate_rows = [(1, 2024)]
        conn = _mock_conn(candidate_rows, existing_rows=[(1,)])

        mock_pipeline = MagicMock()

        with (
            patch("src.pipelines.run._metrics_wp_db_url", return_value="postgres://fake"),
            patch("psycopg2.connect", return_value=conn),
            patch("src.pipelines.run.dlt.pipeline", return_value=mock_pipeline),
        ):
            result = run_metrics_wp_pipeline(seasons=[2024], batch_size=50)

        assert result["missing"] == 0
        assert result["batches"] == 0
        mock_pipeline.run.assert_not_called()


class TestRunMetricsWpPipelineBudgetGuard:
    def test_insufficient_budget_refuses_without_running_pipeline(self):
        from src.pipelines.run import run_metrics_wp_pipeline

        candidate_rows = [(i, 2024) for i in range(1, 11)]
        conn = _mock_conn(candidate_rows, existing_rows=[])

        mock_rate_limiter = MagicMock()
        mock_rate_limiter.check_budget.return_value = False
        mock_rate_limiter.remaining = 3

        mock_pipeline = MagicMock()

        with (
            patch("src.pipelines.run._metrics_wp_db_url", return_value="postgres://fake"),
            patch("psycopg2.connect", return_value=conn),
            patch("src.pipelines.run.get_rate_limiter", return_value=mock_rate_limiter),
            patch("src.pipelines.run.dlt.pipeline", return_value=mock_pipeline),
        ):
            result = run_metrics_wp_pipeline(seasons=[2024], batch_size=50)

        mock_rate_limiter.check_budget.assert_called_once_with(10)
        mock_pipeline.run.assert_not_called()
        assert result["batches"] == 0
        assert "error" in result

    def test_sufficient_budget_proceeds(self):
        from src.pipelines.run import run_metrics_wp_pipeline

        candidate_rows = [(1, 2024)]
        conn = _mock_conn(candidate_rows, existing_rows=[])

        mock_rate_limiter = MagicMock()
        mock_rate_limiter.check_budget.return_value = True

        mock_pipeline = _mock_pipeline()

        with (
            patch("src.pipelines.run._metrics_wp_db_url", return_value="postgres://fake"),
            patch("psycopg2.connect", return_value=conn),
            patch("src.pipelines.run.get_rate_limiter", return_value=mock_rate_limiter),
            patch("src.pipelines.run.dlt.pipeline", return_value=mock_pipeline),
            patch("src.pipelines.run.metrics_wp_source"),
        ):
            result = run_metrics_wp_pipeline(seasons=[2024], batch_size=50)

        assert result["batches"] == 1
        mock_pipeline.run.assert_called_once()


class TestRunMetricsWpPipelineAnalyze:
    """data_freshness dates this table by analyze time, so the runner analyzes
    it after writing rows -- and only then."""

    ANALYZE = "ANALYZE metrics.win_probability"

    def _run(self, conn, pipeline, n_games=3, existing=(), budget=True):
        from src.pipelines.run import run_metrics_wp_pipeline

        conn.cursor.return_value.__enter__.return_value.fetchall.side_effect = [
            _game_rows((i, 2024) for i in range(1, n_games + 1)),
            [(i,) for i in existing],
            [],
        ]
        rate_limiter = MagicMock()
        rate_limiter.check_budget.return_value = budget
        rate_limiter.remaining = 0

        with (
            patch("src.pipelines.run._metrics_wp_db_url", return_value="postgres://fake"),
            patch("psycopg2.connect", return_value=conn),
            patch("src.pipelines.run.get_rate_limiter", return_value=rate_limiter),
            patch("src.pipelines.run.dlt.pipeline", return_value=pipeline),
            patch("src.pipelines.run.metrics_wp_source"),
        ):
            return run_metrics_wp_pipeline(seasons=[2024], batch_size=2)

    def _statements(self, conn):
        cursor = conn.cursor.return_value.__enter__.return_value
        return [call.args[0] for call in cursor.execute.call_args_list]

    def test_analyzes_once_after_all_batches(self):
        conn = MagicMock()
        pipeline = _mock_pipeline(300, 150)
        batches_done_at_analyze = []

        def execute(sql, params=None):
            if sql == self.ANALYZE:
                batches_done_at_analyze.append(pipeline.run.call_count)

        conn.cursor.return_value.__enter__.return_value.execute.side_effect = execute

        result = self._run(conn, pipeline)

        assert result["rows_written"] == 450
        assert self._statements(conn).count(self.ANALYZE) == 1
        assert batches_done_at_analyze == [2]
        assert conn.autocommit is True

    def test_zero_rows_normalized_skips_analyze(self):
        conn = MagicMock()

        result = self._run(conn, _mock_pipeline(0, 0))

        assert result["batches"] == 2
        assert result["rows_written"] == 0
        assert self.ANALYZE not in self._statements(conn)

    def test_missing_normalize_trace_skips_analyze(self):
        conn = MagicMock()
        pipeline = MagicMock()
        pipeline.last_trace.last_normalize_info = None

        result = self._run(conn, pipeline)

        assert result["rows_written"] == 0
        assert self.ANALYZE not in self._statements(conn)

    def test_no_missing_games_skips_analyze(self):
        conn = MagicMock()

        result = self._run(conn, _mock_pipeline(), existing=(1, 2, 3))

        assert result["rows_written"] == 0
        assert self.ANALYZE not in self._statements(conn)

    def test_refused_budget_skips_analyze(self):
        conn = MagicMock()

        result = self._run(conn, _mock_pipeline(), budget=False)

        assert "error" in result
        assert result["rows_written"] == 0
        assert self.ANALYZE not in self._statements(conn)

    def test_later_batch_failure_still_analyzes_and_propagates(self):
        conn = MagicMock()
        failure = RuntimeError("batch 2 failed")

        with pytest.raises(RuntimeError) as exc_info:
            self._run(conn, _mock_pipeline(300, failure))

        assert exc_info.value is failure
        assert self._statements(conn).count(self.ANALYZE) == 1

    def test_analyze_failure_does_not_mask_batch_failure(self):
        conn = MagicMock()
        failure = RuntimeError("batch 2 failed")

        def execute(sql, params=None):
            if sql == self.ANALYZE:
                raise RuntimeError("analyze failed")

        conn.cursor.return_value.__enter__.return_value.execute.side_effect = execute

        with pytest.raises(RuntimeError) as exc_info:
            self._run(conn, _mock_pipeline(300, failure))

        assert exc_info.value is failure

    def test_analyze_failure_warns_and_returns_summary(self, caplog):
        conn = MagicMock()

        def execute(sql, params=None):
            if sql == self.ANALYZE:
                raise RuntimeError("analyze failed")

        conn.cursor.return_value.__enter__.return_value.execute.side_effect = execute

        result = self._run(conn, _mock_pipeline(300, 150))

        assert result["rows_written"] == 450
        assert result["batches"] == 2
        assert "ANALYZE metrics.win_probability failed" in caplog.text


# ---------------------------------------------------------------------------
# meta.fanout_misses: recording and holding back empty games
# ---------------------------------------------------------------------------


class TestWinProbabilityMisses:
    def test_records_400_404_and_empty_200(self):
        from src.pipelines.sources.metrics import win_probability_resource

        with (
            patch("src.pipelines.sources.metrics.get_client", return_value=MagicMock()),
            patch("src.pipelines.sources.metrics.make_request") as make_request,
        ):
            make_request.side_effect = [
                _http_error(400),
                _http_error(404),
                [],
                [{"playId": "1"}],
            ]
            misses: list[tuple[int, int]] = []
            rows = list(win_probability_resource([1, 2, 3, 4], misses=misses))

        assert misses == [(1, 400), (2, 404), (3, 200)]
        assert [row["game_id"] for row in rows] == [4]


class TestRunMetricsWpPipelineLedger:
    def _run(self, conn, pipeline, **kwargs):
        from src.pipelines.run import run_metrics_wp_pipeline

        def source(game_ids, game_seasons, misses):
            misses.extend((game_id, 200) for game_id in game_ids)
            return MagicMock()

        limiter = MagicMock()
        limiter.check_budget.return_value = True

        with (
            patch("src.pipelines.run._metrics_wp_db_url", return_value="postgres://fake"),
            patch("psycopg2.connect", return_value=conn),
            patch("src.pipelines.run.get_rate_limiter", return_value=limiter),
            patch("src.pipelines.run.dlt.pipeline", return_value=pipeline),
            patch("src.pipelines.run.metrics_wp_source", side_effect=source),
            patch("src.pipelines.run._record_fanout_misses") as record,
        ):
            self.record = record
            return run_metrics_wp_pipeline(seasons=[2024], batch_size=1, **kwargs)

    def _held_conn(self):
        """Game 1 was tried a moment ago; game 2 never."""
        return _mock_conn([(1, 2024), (2, 2024)], ledger_rows=[("1", datetime.now(UTC))])

    def test_unattended_run_holds_a_recent_miss(self):
        result = self._run(self._held_conn(), _mock_pipeline(), honor_misses=True)

        assert result["missing"] == 2
        assert result["held_by_ledger"] == 1
        assert result["loaded_this_run"] == 1
        self.record.assert_called_once_with("win_probability", [("2", 200)])

    def test_explicit_run_requests_it_after_untried_games(self):
        result = self._run(self._held_conn(), _mock_pipeline())

        assert result["held_by_ledger"] == 0
        assert [call.args[1] for call in self.record.call_args_list] == [
            [("2", 200)],
            [("1", 200)],
        ]

    def test_all_held_reports_the_backlog_without_loading(self):
        conn = _mock_conn([(1, 2024)], ledger_rows=[("1", datetime.now(UTC))])
        pipeline = _mock_pipeline()

        result = self._run(conn, pipeline, honor_misses=True)

        assert (result["missing"], result["held_by_ledger"], result["batches"]) == (1, 1, 0)
        pipeline.run.assert_not_called()

    def test_failed_batch_records_only_earlier_batches(self):
        conn = _mock_conn([(1, 2024), (2, 2024)])

        with pytest.raises(RuntimeError):
            self._run(conn, _mock_pipeline(0, RuntimeError("batch 2 failed")))

        self.record.assert_called_once_with("win_probability", [("2", 200)])

    def test_missing_ledger_table_holds_nothing(self):
        import psycopg2.errors

        conn = _mock_conn([(1, 2024)], ledger_rows=psycopg2.errors.UndefinedTable())

        result = self._run(conn, _mock_pipeline(), honor_misses=True)

        assert result["loaded_this_run"] == 1
