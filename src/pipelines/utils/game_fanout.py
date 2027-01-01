"""Choose which games a one-request-per-game loader should ask CFBD for.

Used by the `play_stats` and `win_probability` loaders. Pure: no database, no
HTTP, and the caller supplies `now`.

This is also where the retry policy for those two `meta.fanout_misses` sources
lives. It is separate from run.FANOUT_MISS_RETRY_DAYS (coach profiles, player
overviews): a game's data often arrives a day or two after kickoff, so the
ledger is ignored inside RECENT_WINDOW and older FBS games are retried sooner
than a flat 30 days.
"""

from collections import Counter
from collections.abc import Collection, Iterable, Mapping
from dataclasses import dataclass
from datetime import datetime, timedelta

# Games that kicked off this recently are requested whatever the ledger says.
RECENT_WINDOW = timedelta(days=7)

# How long an older game with no rows waits after its last empty answer.
FBS_RETRY_AFTER = timedelta(days=7)
OTHER_RETRY_AFTER = timedelta(days=30)

# The sweep re-fetches 1/28 of older loaded games per day of the month, so late
# upstream corrections arrive about monthly. Days 29-31 sweep nothing.
SWEEP_SLICES = 28

# Selection tiers in fetch order, which is what survives a per-run cap.
TIERS = ("recent_fbs", "never_tried", "recent_other", "retry_due", "sweep")


@dataclass(frozen=True)
class FanoutGame:
    """A completed game that a per-game loader could request."""

    game_id: int
    season: int
    start_date: datetime | None
    fbs: bool  # either side is FBS


@dataclass(frozen=True)
class FanoutPlan:
    """Game ids to request, in order, and why.

    `counts` has one entry per tier plus "held": older games with no rows whose
    retry is not due yet.
    """

    game_ids: list[int]
    counts: dict[str, int]

    def summary(self) -> str:
        return ", ".join(f"{name}={count}" for name, count in self.counts.items())


def _newest_first(game: FanoutGame) -> tuple:
    """Sort key: latest kickoff first, unknown kickoff last, then highest id."""
    if game.start_date is None:
        return (1, 0.0, -game.game_id)
    return (0, -game.start_date.timestamp(), -game.game_id)


def plan_game_fanout(
    games: Iterable[FanoutGame],
    loaded_ids: Collection[int],
    last_attempts: Mapping[int, datetime],
    *,
    now: datetime,
    refetch_recent: bool,
    sweep: bool,
    honor_misses: bool,
) -> FanoutPlan:
    """Select and order the games to request.

    Args:
        games: Completed games in scope.
        loaded_ids: Game ids that already have rows.
        last_attempts: Game id -> last recorded miss (aware datetime).
        now: Current time, timezone-aware.
        refetch_recent: Also request loaded games inside RECENT_WINDOW.
        sweep: Request today's slice of older loaded games.
        honor_misses: When False, a game whose retry is not due is requested
            anyway, behind the never-tried games.
    """
    tiers: dict[str, list[FanoutGame]] = {tier: [] for tier in TIERS}
    held = 0

    for game in games:
        loaded = game.game_id in loaded_ids
        recent = game.start_date is not None and game.start_date >= now - RECENT_WINDOW
        last_attempt = last_attempts.get(game.game_id)
        in_window = recent and (refetch_recent or not loaded)

        if in_window and game.fbs:
            tiers["recent_fbs"].append(game)
        elif not loaded and last_attempt is None:
            tiers["never_tried"].append(game)
        elif in_window:
            tiers["recent_other"].append(game)
        elif not loaded:
            retry_after = FBS_RETRY_AFTER if game.fbs else OTHER_RETRY_AFTER
            if not honor_misses or now - last_attempt > retry_after:
                tiers["retry_due"].append(game)
            else:
                held += 1
        elif sweep and not recent and game.game_id % SWEEP_SLICES == now.day - 1:
            tiers["sweep"].append(game)

    for tier, members in tiers.items():
        if tier == "retry_due":
            # Longest-waiting first, so a cap cannot starve any of them.
            members.sort(key=lambda g: (last_attempts[g.game_id], g.game_id))
        else:
            members.sort(key=_newest_first)

    counts: Counter = Counter({tier: len(members) for tier, members in tiers.items()})
    counts["held"] = held
    return FanoutPlan(
        game_ids=[game.game_id for tier in TIERS for game in tiers[tier]],
        counts=dict(counts),
    )
