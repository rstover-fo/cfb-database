"""Tests for the per-game fan-out planner (src/pipelines/utils/game_fanout.py)."""

from datetime import UTC, datetime, timedelta

from src.pipelines.utils.game_fanout import FanoutGame, plan_game_fanout

NOW = datetime(2026, 10, 15, 9, 0, tzinfo=UTC)


def _game(game_id, age=timedelta(days=30), *, fbs=True):
    """A completed game that kicked off `age` before NOW (None: unknown kickoff)."""
    return FanoutGame(game_id, 2026, None if age is None else NOW - age, fbs)


def _plan(games, loaded=(), attempts=None, **overrides):
    options = {"now": NOW, "refetch_recent": True, "sweep": False, "honor_misses": True}
    options.update(overrides)
    return plan_game_fanout(games, set(loaded), attempts or {}, **options)


class TestRecentWindow:
    def test_boundary_is_exactly_seven_days(self):
        games = [_game(1, timedelta(days=7)), _game(2, timedelta(days=7, seconds=1))]

        plan = _plan(games, loaded=[1, 2])

        assert plan.game_ids == [1]

    def test_recent_empty_ignores_the_ledger(self):
        games = [_game(1, timedelta(days=1)), _game(2, timedelta(days=1), fbs=False)]
        attempts = {1: NOW - timedelta(hours=1), 2: NOW - timedelta(hours=1)}

        plan = _plan(games, attempts=attempts)

        assert plan.game_ids == [1, 2]
        assert plan.counts["held"] == 0

    def test_loaded_recent_games_are_skipped_without_refetch(self):
        plan = _plan([_game(1, timedelta(days=1))], loaded=[1], refetch_recent=False)

        assert plan.game_ids == []


class TestRetryPolicy:
    def test_fbs_games_retry_after_seven_days(self):
        games = [_game(1), _game(2)]
        attempts = {1: NOW - timedelta(days=7), 2: NOW - timedelta(days=7, seconds=1)}

        plan = _plan(games, attempts=attempts)

        assert plan.game_ids == [2]
        assert plan.counts["held"] == 1

    def test_other_games_retry_after_thirty_days(self):
        games = [_game(1, fbs=False), _game(2, fbs=False)]
        attempts = {1: NOW - timedelta(days=30), 2: NOW - timedelta(days=30, seconds=1)}

        plan = _plan(games, attempts=attempts)

        assert plan.game_ids == [2]
        assert plan.counts["held"] == 1

    def test_retries_go_oldest_attempt_first(self):
        games = [_game(1), _game(2), _game(3)]
        attempts = {
            1: NOW - timedelta(days=8),
            2: NOW - timedelta(days=20),
            3: NOW - timedelta(days=9),
        }

        assert _plan(games, attempts=attempts).game_ids == [2, 3, 1]

    def test_dishonored_ledger_requests_held_games_last(self):
        games = [_game(1, timedelta(days=8)), _game(2, timedelta(days=60))]
        attempts = {1: NOW - timedelta(days=1)}

        plan = _plan(games, attempts=attempts, honor_misses=False)

        assert plan.game_ids == [2, 1]
        assert plan.counts["held"] == 0


class TestOrdering:
    def test_tiers_in_order(self):
        games = [
            _game(28 * 10 + 14, timedelta(days=50)),  # loaded, in the day-15 slice
            _game(2, timedelta(days=60)),  # retry due
            _game(3, timedelta(days=1), fbs=False),  # recent, not FBS, tried
            _game(4, timedelta(days=90)),  # never tried
            _game(5, timedelta(days=3)),  # recent FBS
        ]
        attempts = {2: NOW - timedelta(days=10), 3: NOW - timedelta(days=1)}

        plan = _plan(games, loaded=[294], attempts=attempts, sweep=True)

        assert plan.game_ids == [5, 4, 3, 2, 294]
        assert plan.counts == {
            "recent_fbs": 1,
            "never_tried": 1,
            "recent_other": 1,
            "retry_due": 1,
            "sweep": 1,
            "held": 0,
        }

    def test_unknown_kickoff_sorts_last_and_is_eligible(self):
        games = [_game(1, None), _game(2, timedelta(days=100)), _game(3, timedelta(days=20))]

        assert _plan(games).game_ids == [3, 2, 1]

    def test_known_empty_backlog_does_not_block_an_untried_game(self):
        empties = [_game(i, timedelta(days=20)) for i in range(1, 351)]
        untried = _game(999, timedelta(days=200), fbs=False)
        attempts = {g.game_id: NOW - timedelta(days=10) for g in empties}

        plan = _plan([*empties, untried], attempts=attempts)

        assert plan.game_ids[0] == 999
        assert len(plan.game_ids) == 351


class TestSweep:
    def _swept(self, day):
        now = datetime(2026, 12, day, 9, 0, tzinfo=UTC)
        games = [_game(i, timedelta(days=200)) for i in range(1000, 1100)]
        return _plan(games, loaded=range(1000, 1100), now=now, sweep=True).game_ids

    def test_days_1_to_28_cover_every_loaded_game_once(self):
        swept = [game_id for day in range(1, 29) for game_id in self._swept(day)]

        assert sorted(swept) == list(range(1000, 1100))

    def test_days_29_to_31_sweep_nothing(self):
        assert [self._swept(day) for day in (29, 30, 31)] == [[], [], []]

    def test_unknown_kickoff_is_reached_by_the_slice(self):
        plan = _plan([_game(14, None)], loaded=[14], sweep=True)

        assert plan.game_ids == [14]

    def test_no_sweep_when_disabled(self):
        assert _plan([_game(14)], loaded=[14]).game_ids == []
