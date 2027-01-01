"""run_stats_pipeline's per-game skip. psycopg2 and dlt are faked."""

from datetime import UTC, datetime, timedelta
from unittest.mock import MagicMock, patch

import pytest

from src.pipelines.run import run_stats_pipeline


def _conn(games, loaded=(), attempts=()):
    """Fake connection answering the games, loaded-ids and ledger queries."""
    conn = MagicMock()
    cursor = conn.cursor.return_value.__enter__.return_value
    cursor.fetchall.side_effect = [games, [(i,) for i in loaded], list(attempts)]
    return conn


def _games(*ids):
    kickoff = datetime.now(UTC) - timedelta(days=1)
    return [(game_id, 2026, kickoff, True) for game_id in ids]


def _run(conn, pipeline, source, **kwargs):
    with (
        patch("src.pipelines.run._metrics_wp_db_url", return_value="postgres://fake"),
        patch("psycopg2.connect", return_value=conn) as connect,
        patch("src.pipelines.run.dlt.pipeline", return_value=pipeline),
        patch("src.pipelines.run.stats_source", source),
        patch("src.pipelines.run._record_fanout_misses") as record,
    ):
        run_stats_pipeline(years=[2026], **kwargs)
    return connect, record


def _source_that_misses(miss, empty):
    def build(**kwargs):
        kwargs["play_stats_misses"].append(miss)
        kwargs["play_stats_empties"].append(empty)
        return MagicMock()

    return MagicMock(side_effect=build)


def test_selects_games_from_core_games():
    conn = _conn(_games(1, 2))
    source = MagicMock()

    _run(conn, MagicMock(), source, skip_loaded_games=True)

    cursor = conn.cursor.return_value.__enter__.return_value
    statements = [call.args[0] for call in cursor.execute.call_args_list]
    assert "FROM core.games" in statements[0]
    assert "stats.play_stats" in statements[1]
    assert source.call_args.kwargs["play_stats_game_ids"] == [2, 1]
    conn.close.assert_called_once()


def test_nothing_to_request_stays_an_empty_list():
    """None would mean "walk the whole season" to the resource."""
    source = MagicMock()

    _run(_conn([]), MagicMock(), source, skip_loaded_games=True)

    assert source.call_args.kwargs["play_stats_game_ids"] == []


def test_records_misses_after_the_load_succeeds():
    pipeline = MagicMock()

    _, record = _run(_conn(_games(1)), pipeline, _source_that_misses(5, 6), skip_loaded_games=True)

    record.assert_called_once_with("play_stats", [("5", 400), ("6", 200)])


def test_failed_load_records_nothing():
    pipeline = MagicMock()
    pipeline.run.side_effect = RuntimeError("merge failed")

    with (
        patch("src.pipelines.run.dlt.pipeline", return_value=pipeline),
        patch("src.pipelines.run.stats_source", _source_that_misses(5, 6)),
        patch("src.pipelines.run._record_fanout_misses") as record,
        pytest.raises(RuntimeError, match="merge failed"),
    ):
        run_stats_pipeline(years=[2026])

    record.assert_not_called()


@pytest.mark.parametrize(
    "kwargs",
    [{}, {"skip_loaded_games": True, "only": ["player_returning"]}],
    ids=["explicit-run", "no-play-stats"],
)
def test_no_selection_opens_no_connection(kwargs):
    source = MagicMock()

    connect, _ = _run(_conn([]), MagicMock(), source, **kwargs)

    connect.assert_not_called()
    assert source.call_args.kwargs["play_stats_game_ids"] is None


def test_skip_requires_explicit_years():
    with pytest.raises(ValueError, match="explicit years"):
        run_stats_pipeline(skip_loaded_games=True)
