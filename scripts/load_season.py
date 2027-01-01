#!/usr/bin/env python3
"""Load or refresh all data for a specific season.

Orchestrates pipeline sources in dependency order and refreshes materialized views.

Usage:
    python scripts/load_season.py                                   # Load current season
    python scripts/load_season.py --season 2025                     # Load everything for 2025
    python scripts/load_season.py --season 2025 --sources games,stats  # Load specific sources
    python scripts/load_season.py --season 2026 --sources stats:player_returning  # One resource
    python scripts/load_season.py --season 2025 --dry-run           # Show what would run
    python scripts/load_season.py --season 2025 --skip-refresh      # Load data, skip mart refresh
    python scripts/load_season.py --season 2025 --weekly            # game_stats week-by-week
"""

import argparse
import json
import logging
import os
import sys
import time
from datetime import UTC, datetime, timedelta

import httpx

from src.pipelines.season_lifecycle import season_is_final
from src.pipelines.utils.request_outcomes import request_failure_summary

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger(__name__)

# Source loading order matters: dependencies first
SOURCE_ORDER = [
    "reference",  # Teams, conferences, venues (no year filter)
    "conferences",  # Conference membership: affiliations (bulk) + changes (year-driven)
    "coaches",  # Year-driven coach-season records (coach_tenures excluded, see below)
    "coach_profiles",  # Per-coach-id drainer -- backlog then ~0-2 calls/day, see below
    "games",  # Game results
    "playoffs",  # CFP bracket/games/participants, 2014+
    "game_stats",  # Team and player box scores
    "plays",  # Play-by-play (largest dataset)
    "stats",  # Aggregated season stats
    "passing",  # /passing charting: air yards, aDOT, depth/direction/location, YAC (2025+)
    "passing_season",  # /passing season aggregates -- own unit, see passing.py
    "rushing",  # /rushing charting: rusher attribution, rush direction, TD status (2025+)
    "ratings",  # SP+, Elo, FPI, SRS, CORE, SRS-expanded
    "rankings",  # AP, Coaches polls
    "recruiting",  # Recruits, team composites
    "betting",  # Betting lines
    "draft",  # NFL draft picks
    "metrics",  # PPA, pregame win probability
    "metrics_wp",  # In-game win probability -- game-id-driven, see run_metrics_wp_pipeline
    "wepa",  # Year-keyed opponent-adjusted EPA metrics, 4 calls
    "player_overview",  # Per-(season,player) drainer, finished seasons only -- see below
    "rosters",  # Team rosters
]

# Estimated API calls per source per season (rough averages)
ESTIMATED_CALLS = {
    "reference": 10,
    # conference_affiliations is one bulk unfiltered call (not year-scoped --
    # counted here anyway since it costs something every source-grain run)
    # + conference_changes, one call per year.
    "conferences": 2,
    # coach_seasons only: one call per year. coach_tenures (per-team fan-out)
    # is deliberately excluded from this source's daily cost -- see
    # IMMUTABLE_ONCE_FINAL's comment and coaches.py's module docstring.
    "coaches": 1,
    # NOT an estimate of steady-state cost -- coach_profiles is a per-coach-id
    # drainer (run.py::run_coach_profiles_pipeline, MAX_COACH_PROFILES_PER_RUN):
    # this is its cap, so the backlog (every coach id ever seen in
    # coach_seasons) drains at up to 200 calls/day until it empties, then
    # costs ~0-2 calls/day (new head-coaching hires only). Mirrors
    # metrics_wp's estimate being "a typical week," not a hard ceiling --
    # here it's the reverse: the ceiling, not a typical day.
    "coach_profiles": 200,
    "games": 15,
    # cfp_bracket + cfp_games + cfp_participants, one call each per year
    # (2014+ only; 0 calls for an earlier season -- see playoffs.py's
    # CFP_START guard).
    "playoffs": 3,
    "game_stats": 200,
    "plays": 400,
    # NOT 20. Most of the stats source's resources are one call per year, but
    # a full run's play_stats issues one /plays/stats request PER GAME
    # (~3,830 completed games, all divisions), player_success_game walks ~20
    # weeks (regular 1-16 + postseason 1-4), and game_advanced makes 2 calls
    # (regular+postseason) -- the source tracks the season's schedule rather
    # than its resource count. The old estimate understated a daily run by
    # ~80x and hid this source behind "plays" in every budget projection.
    # The unattended daily run is cheaper: see UNATTENDED_STATS_ESTIMATED_CALLS.
    "stats": 3_865,
    # /passing charting (passing.py): 3 week-iterated resources
    # (passing_plays, passing_player_games, passing_team_games) x ~20 calls
    # each (regular weeks 1-16 + postseason weeks 1-4) = 60. Zero calls for
    # a season before PASSING_DATA_START (2025) -- the era guard skips every
    # resource before spending anything. Was 62 until 2026-10-22, when the
    # 2 season-grain resources moved into their own unit below.
    "passing": 60,
    # The 2 season-grain /passing aggregates (passing_player_season,
    # passing_team_season), 1 bare-year call each. Their own load unit
    # (split out of `passing` 2026-10-22, Daily Season Load #99-#101) so a
    # timeout on the chronically slow /passing/players/season cannot discard
    # the week-grain extract -- see passing.py's passing_season_source.
    "passing_season": 2,
    # /rushing charting (rushing.py): same shape as passing -- 3 week-iterated
    # resources (rushing_plays, rushing_player_games, rushing_team_games) x
    # ~20 calls each (regular weeks 1-16 + postseason weeks 1-4) + 2
    # season-grain resources (rushing_player_season, rushing_team_season) x 1
    # call each = 62. Zero calls for a season before the era guard (2025) --
    # live probe 2026-09-03 confirmed a bare-year request 400s on the
    # game-grain endpoints (they require year+week or year+team), same trap
    # as passing.
    "rushing": 62,
    # sp/elo/fpi/srs/core/sp_conferences/srs_expanded: one call per year each.
    "ratings": 13,
    "rankings": 20,
    "recruiting": 15,
    "betting": 5,
    "draft": 5,
    "metrics": 30,
    # One call per completed game still missing from metrics.win_probability.
    # ~70 is a typical in-season week's worth of newly-completed FBS+FCS
    # games (the steady-state daily/weekly incremental case); a full-season
    # backfill run resolves far more missing games and costs proportionally
    # more -- this estimate is for the dry-run printout, not a hard cap.
    "metrics_wp": 70,
    "wepa": 4,
    # NOT an estimate of steady-state cost -- player_overview is a
    # per-(season,player) drainer (run.py::run_player_overview_pipeline,
    # MAX_PLAYER_OVERVIEW_PER_RUN): this is its cap. Only finished seasons
    # are eligible (the completed-season gate), so the backlog grows by one
    # season's worth at a time (a few thousand players) each January rather
    # than continuously, and drains at up to 250 calls/day in between.
    "player_overview": 250,
    # One call per team, and the team list is the season's schedule -- both
    # sides, so FCS visitors count. 350 for 2026, not the 150 this said when
    # it meant "FBS only".
    "rosters": 350,
}

# `stats` on the unattended path, where play_stats requests only recent games,
# games still lacking rows, and the day's correction-sweep slice
# (src/pipelines/utils/game_fanout.py).
UNATTENDED_STATS_ESTIMATED_CALLS = 420


# Sources whose data for a FINISHED season cannot change, so re-fetching them
# daily buys nothing and costs the whole budget.
#
# WHY THIS EXISTS. The daily workflow calls load_season.py --weekly with no
# --season, so get_current_season() resolves to `year - 1` until August: every
# off-season run re-ingested the entire, complete, immutable previous season.
# plays fans out to one /plays/stats call PER GAME (~1,600 for a full season)
# and rosters to one call per team, against the then-75,000/month budget -- roughly
# 2,000 calls a day for data that cannot have changed. That is what exhausted
# the quota and produced the 2026-07-25 run that spent three hours being
# rate-limited (see api_client.RateLimitExhausted).
#
# NOT on this list, deliberately:
#   reference   -- no year filter and ~10 calls; always cheap, always current.
#
#   coaches, conferences -- cheap (1-2 calls/season) AND their data mutates
#                  off-season: a coaching change or conference realignment
#                  lands well after a season is "final" by the games-completed
#                  definition below, so skipping them for a finished season
#                  would freeze coach_seasons/conference_affiliations exactly
#                  when hires and realignment announcements happen. Same
#                  reasoning as the `reference` exclusion above, just also
#                  worth spelling out since both are new sources.
#
#   metrics_wp  -- NOT skipped, though it was briefly added here. The 2026-07-26
#                  daily load showed why it looked like it belonged: it reported
#
#                      3829 completed games in [2025], 1312 already have win
#                      probability, 2517 missing -- 51 batches of up to 50
#
#                  for a season that ended in January, i.e. ~2,500 calls a day
#                  for data that cannot change. But skipping the whole source
#                  once a season is final is the wrong remedy (PR #54 review,
#                  P1): run_metrics_wp_pipeline computes missing games as
#                  completed-minus-loaded, so a backfill INTERRUPTED by the very
#                  quota exhaustion that motivated the skip leaves recoverable
#                  games in that 2,517. The unattended daily path passes no
#                  --season, so those rows would never be retried and the gap
#                  would become permanent by construction.
#
#                  The real defect was unbounded cost, not eligibility, and it
#                  is fixed where it lives: run_metrics_wp_pipeline caps games
#                  per run (MAX_GAMES_PER_RUN) and logs what it deferred, so the
#                  backlog drains at a bounded price instead of costing
#                  everything or nothing.
#
#   coach_profiles -- same shape as metrics_wp, not the same reasoning as
#                  coaches/conferences above: a coach profile (career totals,
#                  current team, alma mater) is itself immutable-ish, but the
#                  CANDIDATE SET (every coach id seen in coach_seasons) keeps
#                  growing regardless of whether any one season is finished --
#                  a coaching change is itself the event that adds a new id.
#                  Skipping it for a finished season would stop the backlog
#                  from draining for exactly the seasons most likely to have
#                  produced new hires. Cost is bounded in the pipeline instead
#                  (run.MAX_COACH_PROFILES_PER_RUN), same remedy as metrics_wp.
#
#   player_overview -- NOT skipped, but for the opposite reason from
#                  coach_profiles: its data is immutable-once-final in the
#                  literal sense (a finished season's box score/usage/PPA
#                  cannot change), which is exactly why it belongs in
#                  IMMUTABLE_ONCE_FINAL's opposite -- finished seasons are
#                  its ENTIRE duty cycle, not an exemption from one. The
#                  completed-season gate inside run_player_overview_pipeline
#                  (not this frozenset) is what keeps an in-progress season's
#                  mutating totals from being loaded early; putting it here
#                  would skip the only seasons it is allowed to touch.
IMMUTABLE_ONCE_FINAL = frozenset(
    {
        "playoffs",
        "game_stats",
        "plays",
        "stats",
        # passing (passing.py): same immutable-once-final policy as stats --
        # a finished season's charting is only immutable-ish, since
        # parseStatus="partial" rows may be re-charted by CFBD's upstream
        # vendor after the fact. Corrections ride explicit --season
        # re-runs, not a daily re-ingest, same as stats/game_advanced.
        "passing",
        # passing_season: split out of passing (2026-10-22) but keeps its
        # immutable-once-final policy for the same re-charting reason.
        "passing_season",
        # rushing (rushing.py): same immutable-once-final policy as passing --
        # 2025 is partially charted upstream and improves only via explicit
        # --sources rushing re-pulls; the daily path never picks those up.
        "rushing",
        "ratings",
        "rankings",
        "recruiting",
        "betting",
        "draft",
        "metrics",
        "wepa",
        "rosters",
    }
)


def sources_to_skip(active_sources, season_final: bool, allow_skip: bool):
    """Immutable sources to skip for a finished season.

    ``allow_skip`` is False whenever the caller named a season or specific
    sources explicitly. A backfill (``--season 2019 --sources plays``) targets
    a finished season BY DEFINITION, so skipping there would silently turn
    every backfill into a no-op -- the failure mode this guard must not
    introduce. Only the unattended daily path, which passes neither, is
    eligible.
    """
    if not (allow_skip and season_final):
        return []
    return [s for s in active_sources if s in IMMUTABLE_ONCE_FINAL]


# Sources that carry the UPCOMING season's preseason inputs, refreshed
# off-season alongside the schedule.
#
# WHY THIS EXISTS. Off-season the unattended path resolves `season` to
# `get_current_season()` = `year - 1`, and that season is finished, so every
# source in IMMUTABLE_ONCE_FINAL is skipped -- correctly, its data cannot
# change. But the skip left the upcoming season with no ingest at all beyond
# the games/betting schedule refresh below. CFBD publishes returning
# production (/player/returning), preseason SP+ (/ratings/sp), talent and
# team recruiting for a season during the spring and summer, and nothing in
# the daily path ever asked for them: on 2026-07-28, with the 2026 schedule
# loaded since spring, stats.player_returning, ratings.sp_ratings,
# recruiting.team_talent and recruiting.team_recruiting all had zero 2026
# rows, so marts.returning_production could not answer "returning production
# for 2026" and features.team_week had no preseason-known substrate.
#
# This refresh runs EVERY off-season day, so it is defined at resource grain,
# not source grain. The `stats` source is not uniformly priced: play_stats
# issues one /plays/stats request PER GAME (~1,640 for a season's schedule)
# while player_returning is a single call per year. Running the whole source
# daily would cost ~1,640 calls a day -- the exact fan-out that exhausted the
# quota on 2026-07-25 -- so only the resources that carry preseason inputs are
# named here. `ratings` and `recruiting` are flat single-call-per-year
# resources (six and five respectively), so they run whole.
#
# Total ~12 calls/day. An endpoint CFBD has not published yet returns an empty
# list or a 400 the source modules already log and skip, so this merges
# nothing rather than failing, and self-heals the day each one lands.
# `rosters` is deliberately NOT here -- one call per team (~150/day) and it
# does not firm up until August, when the normal in-season path picks it up.
#
# scripts/probe_offseason_availability.py reports, per endpoint, whether CFBD
# has published a given season yet; use it to tell "loader is broken" from
# "CFBD is merely early".
PRESEASON_STATS_RESOURCES = ("player_returning",)
PRESEASON_INPUT_SOURCES = ("stats", "ratings", "recruiting")

# What the off-season refresh above actually costs per day, as opposed to what
# ESTIMATED_CALLS says a full source-grain run of the same names would cost.
# `ratings` runs whole at 7 calls/year (sp, elo, fpi, srs, core,
# sp_conferences, srs_expanded); `recruiting` runs whole at 5.
PRESEASON_ESTIMATED_CALLS = len(PRESEASON_STATS_RESOURCES) + 7 + 5


# Sources whose runner accepts a resource filter. Only `stats` needs one so
# far -- it is the one source whose resources differ in cost by three orders
# of magnitude (play_stats is per game, the rest are per year).
RESOURCE_FILTERABLE = frozenset({"stats"})

# Table/mart names that are easy to reach for but are not the dlt resource
# name. `returning_production` is the MART; the resource behind it is
# `player_returning`. Mapping the near-miss beats failing an operator who
# asked for exactly the right data under the name the warehouse shows them.
RESOURCE_ALIASES = {"stats": {"returning_production": "player_returning"}}

# Non-critical for daily-run exit status: stats.passing_* and stats.rushing_*
# feed only charting marts (marts.passing_charting_*, marts.rushing_charting_*)
# and cfb-app API views. `passing_season` carries two of those passing tables
# (passing_player_season, passing_team_season) -- split out of `passing` on
# 2026-10-22 so a timeout on the chronically slow /passing/players/season
# cannot discard the week-grain extract -- and inherits the same reasoning.
# No daily downstream step (Elo, adjusted EPA, predictions, features,
# projections, flat files, verify_load) reads any of them; all three sources
# merge, so a missed day self-heals on the next successful run. Everything
# else in SOURCE_ORDER stays critical.
NON_CRITICAL_SOURCES = frozenset({"passing", "passing_season", "rushing"})

# Sources the daily compute steps cannot run without (see daily-load.yml).
COMPUTE_CRITICAL_SOURCES = ("games", "plays", "stats")


def resolve_resource_names(source: str, names: list[str]) -> list[str]:
    """Map warehouse-facing aliases onto dlt resource names."""
    aliases = RESOURCE_ALIASES.get(source, {})
    return [aliases.get(name, name) for name in names]


def validate_resource_filters(filters: dict[str, list[str]]) -> None:
    """Reject unknown resource names BEFORE any source runs.

    The check already existed inside stats_source, but it fired mid-run: a
    2026-07-28 backfill got through ratings and recruiting before failing on
    `stats:returning_production` (the mart name, not the resource name), and
    the valid-names hint was buried under dlt's load logs. Failing at parse
    time puts it on the first line of output instead.
    """
    from src.pipelines.sources.stats import stats_source

    known = {"stats": {r.name for r in stats_source(years=[2000]).resources.values()}}
    for source, names in filters.items():
        unknown = [n for n in names if n not in known.get(source, set())]
        if unknown:
            raise ValueError(
                f"Unknown {source} resource(s): {unknown}. "
                f"Valid: {sorted(known.get(source, set()))}"
            )


def parse_source_specs(specs: list[str]) -> tuple[list[str], dict[str, list[str]]]:
    """Split "source[:res+res]" specs into source names and resource filters.

    `--sources stats:player_returning` loads returning production for a season
    without paying for play_stats' one-request-per-game fan-out -- the
    difference between ~1 call and ~1,640 for a season with a full schedule.
    Pure, so the parse is testable without a DB or an API key.
    """
    names: list[str] = []
    filters: dict[str, list[str]] = {}
    for spec in specs:
        name, _, resources = spec.partition(":")
        names.append(name)
        if not resources:
            continue
        if name not in RESOURCE_FILTERABLE:
            raise ValueError(
                f"Source {name!r} does not support a resource filter "
                f"(filterable: {sorted(RESOURCE_FILTERABLE)})"
            )
        filters[name] = resolve_resource_names(name, [r for r in resources.split("+") if r])
    return names, filters


def upcoming_schedule_season(season: int, month: int) -> int | None:
    """Return the next season to schedule-refresh during the off-season.

    Before August, get_current_season() still points at the previous season,
    but the upcoming season's schedule is already published on CFBD. Auto-mode
    loads keep it fresh via a cheap games-only pull (~15 calls) so the daily
    automation never depends on a manual dispatch to pick up the new season.
    """
    return season + 1 if month < 8 else None


def _is_timeout_exception(error: BaseException) -> bool:
    """True for the two shapes a CFBD endpoint timeout reaches this script in.

    A client-side timeout is an ``httpx.TimeoutException`` (connect/read).
    An upstream timeout is an HTTP **504 Gateway Timeout** response: once PR
    #155 raised the season-aggregate read budget to 120s, CFBD's own gateway
    gives up first, so the same slow endpoint that read-timed-out on
    2026-10-19 (run 39253582408) arrived as a 504 on every retry on
    2026-10-22 (run 39796553707) -- and the tolerance missed it. Only 504
    counts: 500/502/503 are outages, not a slow computation, and must stay
    loud (the transient retry budget already bridges short ones).
    """
    if isinstance(error, httpx.TimeoutException):
        return True
    return isinstance(error, httpx.HTTPStatusError) and error.response.status_code == 504


def _exception_has_timeout(error: BaseException) -> bool:
    """True if any exception in the __cause__/__context__ chain is a timeout.

    "Timeout" per _is_timeout_exception: a client-side httpx timeout OR an
    exhausted HTTP 504 Gateway Timeout response.
    """
    pending: list[BaseException] = [error]
    seen: set[int] = set()
    while pending:
        current = pending.pop()
        if id(current) in seen:
            continue
        seen.add(id(current))
        if _is_timeout_exception(current):
            return True
        if current.__context__ is not None:
            pending.append(current.__context__)
        if current.__cause__ is not None:
            pending.append(current.__cause__)
    return False


TOLERATED_STREAK_STATE_VERSION = 1


def _empty_tolerated_streak_state() -> dict:
    return {"version": TOLERATED_STREAK_STATE_VERSION, "streaks": {}}


def _utc_today_str() -> str:
    return datetime.now(UTC).strftime("%Y-%m-%d")


def load_tolerated_streak_state(path: str | None) -> dict:
    """Load streak JSON from path, or an empty in-memory state when path is unset.

    Every nested entry is validated, not just the top-level shape (review
    finding on revision 2): the file round-trips through the Actions cache
    and a hand-edited or truncated copy must degrade, never crash the load.
    A malformed ENTRY drops that entry with a warning; a malformed FILE
    degrades to the empty state.
    """
    if not path:
        return _empty_tolerated_streak_state()
    try:
        with open(path, encoding="utf-8") as fh:
            data = json.load(fh)
        if not isinstance(data, dict) or data.get("version") != TOLERATED_STREAK_STATE_VERSION:
            raise ValueError("unsupported tolerated streak state version")
        raw_streaks = data.get("streaks")
        if not isinstance(raw_streaks, dict):
            raise ValueError("invalid streaks object")
    except (OSError, json.JSONDecodeError, ValueError, TypeError) as e:
        logger.warning(
            "Could not load tolerated streak state from %s (%s); starting empty", path, e
        )
        return _empty_tolerated_streak_state()

    streaks: dict = {}
    for name, entry in raw_streaks.items():
        if (
            isinstance(name, str)
            and isinstance(entry, dict)
            and isinstance(entry.get("count"), int)
            and not isinstance(entry.get("count"), bool)
            and isinstance(entry.get("last_date"), str)
        ):
            streaks[name] = {"count": entry["count"], "last_date": entry["last_date"]}
        else:
            logger.warning("Dropping malformed tolerated streak entry for %r in %s", name, path)
    return {"version": TOLERATED_STREAK_STATE_VERSION, "streaks": streaks}


def save_tolerated_streak_state(path: str | None, state: dict) -> None:
    if not path:
        return
    try:
        with open(path, "w", encoding="utf-8") as fh:
            json.dump(state, fh, indent=2)
            fh.write("\n")
    except OSError as e:
        logger.warning("Could not persist tolerated streak state to %s (%s); continuing", path, e)


def update_tolerated_streaks(state: dict, results: dict, today: str) -> None:
    """Advance streaks for tolerable timeouts; clear entries for sources that loaded OK.

    "Consecutive" is literal (review finding on revision 2): a streak only
    continues when the previous toleration was YESTERDAY. A same-day rerun
    keeps the count unchanged, and anything older -- a gap day, a stretch of
    skipped runs, a stale entry preserved while a source failed for other
    reasons -- RESTARTS the count at 1 instead of inheriting it, so a
    two-month-old count of 2 cannot turn today's first timeout into a veto.
    Entries whose last_date is older than yesterday are pruned afterward for
    the same reason: they can never legally continue, so carrying them only
    invites the stale-veto bug this comment exists to prevent.
    """
    yesterday = (datetime.strptime(today, "%Y-%m-%d").date() - timedelta(days=1)).strftime(
        "%Y-%m-%d"
    )
    streaks = state.setdefault("streaks", {})
    for name, res in results.items():
        if name.startswith("_"):
            continue
        if res.get("status") == "ok":
            streaks.pop(name, None)
        elif res.get("status") == "error" and res.get("tolerable_timeout"):
            entry = streaks.setdefault(name, {"count": 0, "last_date": ""})
            if entry.get("last_date") == today:
                pass  # same-UTC-date rerun: no double increment
            elif entry.get("last_date") == yesterday:
                entry["count"] = int(entry.get("count", 0)) + 1
                entry["last_date"] = today
            else:
                entry["count"] = 1
                entry["last_date"] = today
    for name in [n for n, e in streaks.items() if e.get("last_date") not in (today, yesterday)]:
        del streaks[name]


def apply_aggregate_timeout_tolerance(
    results: dict,
    *,
    tolerate_aggregate_timeouts: bool,
    tolerated_streak_limit: int,
    streak_state: dict,
    today: str,
) -> tuple[list[str], list[str]]:
    """Apply revision-2 opt-in tolerance; mutates results and streak_state.

    Returns (tolerated_source_names, vetoed_source_names). Without
    tolerate_aggregate_timeouts every list is empty and results are unchanged.
    """
    if not tolerate_aggregate_timeouts:
        return [], []

    update_tolerated_streaks(streak_state, results, today)

    failures = [(name, res) for name, res in results.items() if res.get("status") == "error"]
    candidates = [(name, res) for name, res in failures if res.get("tolerable_timeout")]
    if not candidates or len(candidates) != len(failures):
        return [], []

    streaks = streak_state.get("streaks", {})
    vetoed = [
        name
        for name, _ in candidates
        if int(streaks.get(name, {}).get("count", 0)) >= tolerated_streak_limit
    ]
    if vetoed:
        for name in vetoed:
            entry = streaks[name]
            logger.error(
                "Tolerated-timeout streak limit reached for source %s: %s consecutive "
                "tolerated day(s) (limit %s); failing the run",
                name,
                entry.get("count"),
                tolerated_streak_limit,
            )
        _append_github_step_summary_streak_failure(vetoed, streaks, tolerated_streak_limit)
        return [], vetoed

    for name, res in candidates:
        res["status"] = "tolerated"
    return [name for name, _ in candidates], []


def _append_github_step_summary_player_success_game(skips: list[str]) -> None:
    """Surface skipped player_success_game weeks where the log truncation hides them.

    Same best-effort contract as the other step-summary writers: the warning
    is already in the log and the printed summary, so a broken summary file
    must not crash the load before the mart refresh's result is reported.
    """
    if not skips:
        return
    path = os.environ.get("GITHUB_STEP_SUMMARY")
    if not path:
        return
    lines = [
        "\n### Warning: player_success_game week(s) skipped\n",
        "Retries were exhausted (rate limit or read timeout) for the week(s) "
        "below. The stats load continued, and downstream steps were not "
        "skipped. Merge fills the gap on the next successful run.\n",
    ]
    for skip in skips:
        lines.append(f"- {skip}\n")
    try:
        with open(path, "a", encoding="utf-8") as fh:
            fh.write("".join(lines))
    except OSError as e:
        logger.warning(
            "Could not write GITHUB_STEP_SUMMARY player_success_game warning (%s); continuing",
            e,
        )


def _append_github_step_summary_warning(
    tolerated: list[str], streaks: dict, streak_limit: int
) -> None:
    path = os.environ.get("GITHUB_STEP_SUMMARY")
    if not path:
        return
    lines = [
        "\n### Warning: non-critical timeout(s)\n",
        "The following source(s) timed out after retries. Charting data merges on "
        "the next successful run; downstream steps continued.\n",
    ]
    for name in tolerated:
        count = int(streaks.get(name, {}).get("count", 0))
        lines.append(f"- `{name}`: consecutive tolerated day {count} of {streak_limit}\n")
    # Best-effort decoration only (Greptile review on PR #155): the whole point
    # of a tolerated downgrade is that the run continues, so a broken summary
    # file must not crash load_season() before the mart refresh runs. The
    # warning already went to the log above; losing the markdown copy is the
    # cheaper failure.
    try:
        with open(path, "a", encoding="utf-8") as fh:
            fh.write("".join(lines))
    except OSError as e:
        logger.warning("Could not write GITHUB_STEP_SUMMARY warning (%s); continuing", e)


def _append_github_step_summary_streak_failure(
    vetoed: list[str], streaks: dict, streak_limit: int
) -> None:
    path = os.environ.get("GITHUB_STEP_SUMMARY")
    if not path:
        return
    lines = ["\n### Failure: tolerated-timeout streak limit\n"]
    for name in vetoed:
        count = int(streaks.get(name, {}).get("count", 0))
        lines.append(
            f"- `{name}` reached {count} consecutive tolerated day(s) (limit {streak_limit})\n"
        )
    try:
        with open(path, "a", encoding="utf-8") as fh:
            fh.write("".join(lines))
    except OSError as e:
        logger.warning("Could not write GITHUB_STEP_SUMMARY failure (%s); continuing", e)


def _count_failures(results: dict) -> int:
    """Count every non-"ok" result as a failure for the summary tally.

    Must stay in lockstep with the row icon's predicate (anything but "ok"
    or "tolerated" prints FAIL) and with main()'s exit-code check.
    _mart_refresh can report status "partial" (some matviews failed to refresh,
    others didn't) -- that is not "ok" and must fail the run, or a stale mart
    layer behind N failed refreshes prints "0 failed" and exits 0. Counting only
    status == "error" was exactly that bug. Status "tolerated" is a loud partial
    success for a lone non-critical timeout and does not fail the run.
    """
    return sum(1 for r in results.values() if r["status"] not in ("ok", "tolerated"))


def _root_cause(error: BaseException) -> BaseException:
    """Innermost exception in the __cause__/__context__ chain (cycle-safe).

    dlt wraps a failed extraction as PipelineStepFailed -> ResourceExtractionError
    -> the real httpx error; the innermost link is the one an operator needs.
    """
    current = error
    seen = {id(current)}
    while True:
        nxt = current.__cause__ if current.__cause__ is not None else current.__context__
        if nxt is None or id(nxt) in seen:
            return current
        seen.add(id(nxt))
        current = nxt


def _failure_result(error: Exception, elapsed: float) -> dict:
    """Keep request context when dlt wraps a failed resource extraction."""
    result = {
        "status": "error",
        "duration_s": round(elapsed, 1),
        "error": str(error),
        "error_type": type(error).__name__,
    }
    root = _root_cause(error)
    if root is not error:
        result["root_cause"] = f"{type(root).__name__}: {root}"
    request_failure = request_failure_summary(error)
    if request_failure is not None:
        result["request_failure"] = request_failure
    return result


# Cap per failure line in the end-of-run summary. Long enough for dlt's
# one-paragraph wrapper plus the failing URL; short enough that the summary
# block stays a summary. The full traceback is still in the log body.
MAX_SUMMARY_ERROR_CHARS = 300


def _one_line(text: str, limit: int = MAX_SUMMARY_ERROR_CHARS) -> str:
    """Collapse whitespace/newlines to one bounded line for summary output."""
    collapsed = " ".join(str(text).split())
    if len(collapsed) <= limit:
        return collapsed
    return collapsed[: limit - 3] + "..."


def _failure_detail_lines(res: dict) -> list[str]:
    """Exception type + message (and root cause) for one failed unit.

    Exists because run 39796553707 proved the mid-run traceback does not
    survive GitHub's log rendering: the web UI truncated the log before the
    15:18 `passing failed` line, leaving only the bare `[FAIL] passing
    1017.6s` summary row -- three runs were diagnosed from the wrong (older)
    failure shape as a result. The summary block prints last and the step
    summary is markdown, so the real error stays visible in both.
    """
    if "error" not in res:
        return []
    lines = [_one_line(f"{res.get('error_type', 'Error')}: {res['error']}")]
    if res.get("root_cause"):
        lines.append(_one_line(f"cause: {res['root_cause']}"))
    return lines


def _append_github_step_summary_failures(results: dict) -> None:
    """Write each failed unit's exception type/message to the job summary.

    Same best-effort contract as the warning/streak writers above: losing the
    markdown copy must not mask the real failure, which is already in the log
    and the printed summary.
    """
    path = os.environ.get("GITHUB_STEP_SUMMARY")
    if not path:
        return
    failed = {
        name: res for name, res in results.items() if res.get("status") not in ("ok", "tolerated")
    }
    if not failed:
        return
    lines = ["\n### Failed load unit(s)\n"]
    for name, res in failed.items():
        detail = _failure_detail_lines(res)
        if detail:
            lines.append(f"- `{name}`: {detail[0]}\n")
            for extra in detail[1:]:
                lines.append(f"  - {extra}\n")
        else:
            # e.g. _mart_refresh "partial": no exception object, but the unit
            # still failed the run and must appear here.
            lines.append(f"- `{name}`: status {res.get('status')} ({res})\n")
    try:
        with open(path, "a", encoding="utf-8") as fh:
            fh.write("".join(lines))
    except OSError as e:
        logger.warning("Could not write GITHUB_STEP_SUMMARY failure detail (%s); continuing", e)


def _write_github_outputs(summary: dict) -> None:
    """Tell later workflow steps which sources loaded. No-op outside Actions.

    ``compute_ready`` is true only when every compute-critical source loaded or
    was skipped because the season is finished. A missing source is not ready.
    """
    path = os.environ.get("GITHUB_OUTPUT")
    if not path:
        return
    status = {
        name: res["status"]
        for name, res in summary.get("results", {}).items()
        if name != "_mart_refresh"
    }
    status.update(dict.fromkeys(summary.get("skipped_final", []), "skipped_final"))
    ready = all(status.get(src) in ("ok", "skipped_final") for src in COMPUTE_CRITICAL_SOURCES)
    try:
        with open(path, "a", encoding="utf-8") as output:
            output.write(f"source_status={json.dumps(status, separators=(',', ':'))}\n")
            output.write(f"compute_ready={'true' if ready else 'false'}\n")
    except OSError as e:
        logger.warning("Could not write GITHUB_OUTPUT (%s); compute will be skipped", e)


def load_season(
    season: int,
    sources: list[str] | None = None,
    dry_run: bool = False,
    skip_refresh: bool = False,
    weekly: bool = False,
    upcoming_schedule: int | None = None,
    allow_skip_final: bool = False,
    tolerate_aggregate_timeouts: bool = False,
    tolerated_streak_limit: int = 3,
) -> dict:
    """Load or refresh all data for a given season.

    Args:
        season: The season year to load
        sources: Specific sources to load (None = all)
        dry_run: If True, show plan without executing
        skip_refresh: If True, skip mart refresh after loading
        weekly: If True, load game_stats week-by-week (~35K rows per merge)
        upcoming_schedule: If set, also refresh this season's schedule and
            betting lines plus its preseason inputs (PRESEASON_INPUT_SOURCES)
            after the main load

    Returns:
        Summary dict with timing and row counts
    """
    from src.pipelines.run import (
        run_betting_pipeline,
        run_coach_profiles_pipeline,
        run_coaches_pipeline,
        run_conferences_pipeline,
        run_draft_pipeline,
        run_game_stats_pipeline,
        run_game_stats_weekly,
        run_games_pipeline,
        run_metrics_pipeline,
        run_metrics_wp_pipeline,
        run_passing_pipeline,
        run_passing_season_pipeline,
        run_player_overview_pipeline,
        run_playoffs_pipeline,
        run_plays_pipeline,
        run_rankings_pipeline,
        run_ratings_pipeline,
        run_recruiting_pipeline,
        run_reference_pipeline,
        run_rosters_pipeline,
        run_rushing_pipeline,
        run_stats_pipeline,
        run_wepa_pipeline,
    )
    from src.pipelines.sources.stats import (
        reset_player_success_game_skips,
        take_player_success_game_skips,
    )
    from src.pipelines.utils.rate_limiter import get_rate_limiter

    # Determine which sources to run. A source may be narrowed to specific
    # resources with "source:res+res" -- see parse_source_spec.
    requested = sources if sources else [s for s in SOURCE_ORDER if s != "rosters"]
    active_sources, resource_filters = parse_source_specs(requested)
    if resource_filters:
        try:
            validate_resource_filters(resource_filters)
        except ValueError as e:
            logger.error(str(e))
            return {"error": str(e)}

    # Validate sources
    valid = set(SOURCE_ORDER)
    invalid = [s for s in active_sources if s not in valid]
    if invalid:
        logger.error(f"Unknown sources: {invalid}. Valid: {sorted(valid)}")
        return {"error": f"Unknown sources: {invalid}"}

    # Run in SOURCE_ORDER regardless of how the caller typed them. That list
    # is dependency order, not presentation order: `--sources rosters,games`
    # would otherwise resolve roster teams from core.games BEFORE loading the
    # schedule that populates it, failing the roster load and then loading the
    # games it needed. Sorting here rather than at parse time keeps the
    # unknown-source error reporting the operator's own spelling.
    active_sources = sorted(active_sources, key=SOURCE_ORDER.index)

    # Drop immutable sources for a finished season before estimating, so the
    # dry-run figure and the budget check reflect what will actually be
    # fetched rather than what would have been.
    skipped_final = []
    season_final = False
    if allow_skip_final:
        import psycopg2

        from scripts.compute_predictions import get_db_url

        conn_check = psycopg2.connect(get_db_url())
        try:
            season_final = season_is_final(conn_check, season)
        finally:
            conn_check.close()
        skipped_final = sources_to_skip(active_sources, season_final, allow_skip_final)
        if skipped_final:
            saved = sum(ESTIMATED_CALLS.get(s, 50) for s in skipped_final)
            logger.info(
                "Season %d is finished; skipping %d immutable source(s) -- %s "
                "(~%d API calls saved). Data for a completed season cannot "
                "change; pass --season %d or --no-skip-final to force a reload.",
                season,
                len(skipped_final),
                ", ".join(skipped_final),
                saved,
                season,
            )
            active_sources = [s for s in active_sources if s not in skipped_final]
        elif season_final:
            logger.info("Season %d is finished but no immutable source was selected", season)

    # Estimate API calls. A resource-filtered source costs a call per named
    # resource per season, not the whole source's per-game fan-out.
    def estimate(src: str) -> int:
        named = resource_filters.get(src)
        if src == "games" and season_final:
            return 1
        if named:
            return len(named)
        if src == "stats" and allow_skip_final:
            return UNATTENDED_STATS_ESTIMATED_CALLS
        return ESTIMATED_CALLS.get(src, 50)

    total_est = sum(estimate(s) for s in active_sources)

    # Check rate limit budget
    rate_limiter = get_rate_limiter()
    status = rate_limiter.get_status()
    remaining = status["remaining"]

    logger.info(f"Season: {season}")
    logger.info(f"Sources: {', '.join(active_sources)}")
    logger.info(f"Estimated API calls: ~{total_est:,}")
    logger.info(f"Rate limit remaining: {remaining:,}")

    if total_est > remaining:
        logger.warning(
            f"Estimated calls ({total_est:,}) may exceed remaining budget ({remaining:,})"
        )

    if dry_run:
        print(f"\n[DRY RUN] Would load {len(active_sources)} sources for season {season}")
        for src in active_sources:
            named = resource_filters.get(src)
            label = f"{src}:{'+'.join(named)}" if named else src
            print(f"  {label:32s}  ~{estimate(src):,} API calls")
        print(f"\n  Total estimated:  ~{total_est:,} calls")
        print(f"  Budget remaining: {remaining:,} calls")
        if upcoming_schedule:
            print(
                f"  + Refresh {upcoming_schedule} schedule + betting lines "
                "(games + betting sources, ~20 calls)"
            )
            print(
                f"  + Refresh {upcoming_schedule} preseason inputs "
                f"({', '.join(PRESEASON_INPUT_SOURCES)}; stats limited to "
                f"{', '.join(PRESEASON_STATS_RESOURCES)}, "
                f"~{PRESEASON_ESTIMATED_CALLS:,} calls)"
            )
        if not skip_refresh:
            print("  + Refresh all materialized views after loading")
        return {"dry_run": True, "estimated_calls": total_est}

    # A previous in-process call (or a test) must not leak week skips into
    # this run's summary. The resource appends during the stats extract.
    reset_player_success_game_skips()

    # Map source names to runner functions
    game_stats_runner = (
        (lambda: run_game_stats_weekly(years=[season]))
        if weekly
        else (lambda: run_game_stats_pipeline(years=[season]))
    )
    runners = {
        "reference": lambda: run_reference_pipeline(),
        "conferences": lambda: run_conferences_pipeline(years=[season]),
        # coach_tenures (per-team fan-out) is deliberately not invoked here --
        # backfill/preseason only, see run_coach_tenures_pipeline.
        "coaches": lambda: run_coaches_pipeline(years=[season]),
        # Season-independent by design -- a per-coach-id backlog drainer, not
        # scoped to the season this load_season() call targets. See
        # run_coach_profiles_pipeline and the IMMUTABLE_ONCE_FINAL comment above.
        "coach_profiles": lambda: run_coach_profiles_pipeline(),
        # Even after finality, keep the cheap /games schedule merge reachable
        # so corrections and newly published rows can reopen the season.  The
        # expensive drives/media/weather/records bundle is immutable enough to
        # skip on the unattended path once lifecycle policy says final.
        "games": lambda: run_games_pipeline(years=[season], schedule_only=season_final),
        "playoffs": lambda: run_playoffs_pipeline(years=[season]),
        "game_stats": game_stats_runner,
        "plays": lambda: run_plays_pipeline(years=[season]),
        # The unattended daily path (allow_skip_final) also skips games already
        # loaded or recently empty; explicit runs stay full re-fetches.
        "stats": lambda: run_stats_pipeline(
            years=[season],
            only=resource_filters.get("stats"),
            skip_loaded_games=allow_skip_final,
        ),
        "passing": lambda: run_passing_pipeline(years=[season]),
        "passing_season": lambda: run_passing_season_pipeline(years=[season]),
        "rushing": lambda: run_rushing_pipeline(years=[season]),
        "ratings": lambda: run_ratings_pipeline(years=[season]),
        "rankings": lambda: run_rankings_pipeline(years=[season]),
        "recruiting": lambda: run_recruiting_pipeline(years=[season]),
        "betting": lambda: run_betting_pipeline(years=[season]),
        "draft": lambda: run_draft_pipeline(years=[season]),
        "metrics": lambda: run_metrics_pipeline(years=[season]),
        "metrics_wp": lambda: run_metrics_wp_pipeline(
            seasons=[season], honor_misses=allow_skip_final
        ),
        "wepa": lambda: run_wepa_pipeline(years=[season]),
        # Season-independent by design -- the completed-season gate inside
        # run_player_overview_pipeline decides which seasons are eligible,
        # not the season this load_season() call targets. See
        # run_player_overview_pipeline and the IMMUTABLE_ONCE_FINAL comment
        # above. PLAYER_OVERVIEW_MAX_PER_RUN (set by backfill-sources.yml's
        # player_overview_max input) raises the drainer's CAP only -- it
        # never widens scope, which stays newest-completed-season-first
        # across every eligible season regardless of the cap. Read inside
        # the lambda (not bound as a default arg) so each call picks up the
        # env as it stands at call time rather than freezing it at import.
        # GitHub sets an empty-string env for an unset input, and
        # int(os.environ.get(...)) on "" would crash, so fall back to 250
        # (today's default) unless the value is actually digits.
        "player_overview": lambda: run_player_overview_pipeline(
            max_players=int(v)
            if (v := os.environ.get("PLAYER_OVERVIEW_MAX_PER_RUN", "")).isdigit()
            else 250
        ),
        # Excluded from the default active set above (one call per team), so
        # this only runs when an operator asks for it by name:
        # --sources rosters. The team list resolves from the season's
        # schedule -- no --teams required, unlike the `cfb-pipeline` CLI.
        "rosters": lambda: run_rosters_pipeline(years=[season]),
    }

    results = {}
    total_start = time.time()

    for src in active_sources:
        runner = runners.get(src)
        if not runner:
            logger.warning(f"No runner for source: {src} (skipping)")
            continue

        logger.info(f"Loading {src} for season {season}...")
        src_start = time.time()
        try:
            info = runner()
            elapsed = time.time() - src_start
            results[src] = {"status": "ok", "duration_s": round(elapsed, 1), "info": str(info)}
            logger.info(f"  {src} completed in {elapsed:.1f}s")
        except Exception as e:
            elapsed = time.time() - src_start
            result = _failure_result(e, elapsed)
            if src in NON_CRITICAL_SOURCES and _exception_has_timeout(e):
                result["tolerable_timeout"] = True
            results[src] = result
            logger.error(f"  {src} failed after {elapsed:.1f}s: {e}")

    # Off-season: keep the upcoming season's published schedule and betting
    # lines fresh. Betting matters here because line_snapshots only records
    # pending games -- pre-August, only the upcoming season has any, so
    # skipping it would lose exactly the preseason line-movement history the
    # append-only snapshot feature exists to capture.
    if upcoming_schedule:
        preseason_runners = {
            # Resource-level: the full stats source would fan out one
            # /plays/stats call per scheduled game, every day.
            "stats": lambda: run_stats_pipeline(
                years=[upcoming_schedule], only=list(PRESEASON_STATS_RESOURCES)
            ),
            "ratings": lambda: run_ratings_pipeline(years=[upcoming_schedule]),
            "recruiting": lambda: run_recruiting_pipeline(years=[upcoming_schedule]),
        }
        upcoming_runners = {
            "games_upcoming": lambda: run_games_pipeline(years=[upcoming_schedule]),
            "betting_upcoming": lambda: run_betting_pipeline(years=[upcoming_schedule]),
            # Preseason inputs (returning production, SP+, talent, recruiting):
            # published progressively through the spring/summer, so ask daily
            # and let an unpublished endpoint no-op.
            **{f"{src}_upcoming": preseason_runners[src] for src in PRESEASON_INPUT_SOURCES},
        }
        for name, runner in upcoming_runners.items():
            logger.info(f"Refreshing upcoming season {upcoming_schedule}: {name}...")
            src_start = time.time()
            try:
                info = runner()
                elapsed = time.time() - src_start
                results[name] = {
                    "status": "ok",
                    "duration_s": round(elapsed, 1),
                    "info": str(info),
                }
            except Exception as e:
                elapsed = time.time() - src_start
                results[name] = _failure_result(e, elapsed)
                logger.error(f"  {name} failed after {elapsed:.1f}s: {e}")

    # Revision 2 (owner-approved): downgrade is strictly opt-in via
    # --tolerate-aggregate-timeouts so backfills and manual runs stay strict;
    # only daily-load.yml passes the flag on its unattended branch. Streak
    # state is a deliberate prototype in TOLERATED_STREAK_FILE (GitHub Actions
    # cache) with no DB writes; cache eviction resets a streak and is accepted.
    streak_path = os.environ.get("TOLERATED_STREAK_FILE")
    # Manual --tolerate-aggregate-timeouts without TOLERATED_STREAK_FILE has no
    # durable streak: the guard runs against empty in-memory state.
    streak_state = load_tolerated_streak_state(streak_path if tolerate_aggregate_timeouts else None)
    today = _utc_today_str()
    tolerated_names, _vetoed = apply_aggregate_timeout_tolerance(
        results,
        tolerate_aggregate_timeouts=tolerate_aggregate_timeouts,
        tolerated_streak_limit=tolerated_streak_limit,
        streak_state=streak_state,
        today=today,
    )
    if tolerate_aggregate_timeouts and streak_path:
        save_tolerated_streak_state(streak_path, streak_state)
    if tolerated_names:
        logger.warning(
            "Tolerating non-critical timeout(s) for source(s) %s: charting data will "
            "merge on the next successful run; continuing with downstream steps.",
            ", ".join(tolerated_names),
        )
        _append_github_step_summary_warning(
            tolerated_names, streak_state.get("streaks", {}), tolerated_streak_limit
        )

    # Refresh marts
    if not skip_refresh:
        logger.info("Refreshing materialized views...")
        from scripts.refresh_marts import refresh_marts

        refresh_start = time.time()
        failures = refresh_marts(concurrently=True)
        refresh_elapsed = time.time() - refresh_start
        results["_mart_refresh"] = {
            "status": "ok" if failures == 0 else "partial",
            "duration_s": round(refresh_elapsed, 1),
            "failures": failures,
        }

    total_elapsed = time.time() - total_start

    # Print summary
    print(f"\n{'=' * 60}")
    print(f"Season {season} Load Summary")
    print(f"{'=' * 60}")
    successes = sum(1 for r in results.values() if r["status"] == "ok")
    tolerated_names = [name for name, res in results.items() if res["status"] == "tolerated"]
    tolerated_count = len(tolerated_names)
    errors = _count_failures(results)
    for name, res in results.items():
        if res["status"] == "ok":
            status_icon = "OK"
        elif res["status"] == "tolerated":
            status_icon = "WARN"
        else:
            status_icon = "FAIL"
        print(f"  [{status_icon:4s}] {name:25s} {res['duration_s']:>8.1f}s")
        if status_icon == "FAIL":
            # The real error must survive log truncation (run 39796553707:
            # the web UI dropped the mid-run traceback, leaving only this
            # block) -- see _failure_detail_lines.
            for line in _failure_detail_lines(res):
                print(f"         {line}")
    # Taken here, after the stats extract, so a skipped player_success_game
    # week is visible even though the stats unit itself stayed "ok".
    player_success_game_skips = take_player_success_game_skips()
    for skip in player_success_game_skips:
        print(f"  [WARN] {skip}")
    if player_success_game_skips:
        _append_github_step_summary_player_success_game(player_success_game_skips)
    print(f"{'=' * 60}")
    if errors:
        _append_github_step_summary_failures(results)
    # The tolerated segment only appears when it happened: the common all-ok
    # line stays byte-identical to what operators (and tests) already read.
    tolerated_text = (
        f"{tolerated_count} tolerated (non-critical timeout), " if tolerated_count else ""
    )
    print(
        f"  Total: {total_elapsed:.1f}s | {successes} succeeded, "
        f"{tolerated_text}{errors} failed (incl. partial)"
    )

    return {
        "season": season,
        "skipped_final": skipped_final,
        "total_duration_s": round(total_elapsed, 1),
        "successes": successes,
        "errors": errors,
        "tolerated": tolerated_names,
        "player_success_game_skips": player_success_game_skips,
        "results": results,
    }


def main() -> None:
    parser = argparse.ArgumentParser(description="Load all data for a specific season")
    parser.add_argument(
        "--season",
        type=int,
        default=None,
        help="Season year to load (default: current season)",
    )
    parser.add_argument(
        "--sources",
        type=str,
        default=None,
        help="Comma-separated sources to load (default: all). A source may be "
        "narrowed to specific resources with source:res+res, e.g. "
        "stats:player_returning -- which loads returning production without "
        "play_stats' one-request-per-game fan-out.",
    )
    parser.add_argument("--dry-run", action="store_true", help="Show plan without executing")
    parser.add_argument(
        "--skip-refresh", action="store_true", help="Skip mart refresh after loading"
    )
    parser.add_argument(
        "--no-skip-final",
        action="store_true",
        help="Turn off both unattended-path skips (no --season, no --sources): "
        "immutable sources of a finished season, and per-game requests for games "
        "already loaded or recently empty (stats play_stats, metrics_wp).",
    )
    parser.add_argument(
        "--weekly",
        action="store_true",
        help="Load game_stats week-by-week (~35K rows per merge) to avoid timeouts",
    )
    parser.add_argument(
        "--tolerate-aggregate-timeouts",
        action="store_true",
        help="Downgrade non-critical season-aggregate timeouts to tolerated (daily load only)",
    )
    parser.add_argument(
        "--tolerated-streak-limit",
        type=int,
        default=3,
        help="Consecutive tolerated daily runs per source before failing (default: 3)",
    )
    args = parser.parse_args()

    season = args.season
    upcoming = None
    if season is None:
        from datetime import datetime

        from src.pipelines.config.years import get_current_season

        season = get_current_season()
        upcoming = upcoming_schedule_season(season, datetime.now().month)
        logger.info(f"No --season given; using current season {season}")
        if upcoming:
            logger.info(f"Off-season: will also refresh the {upcoming} schedule")

    sources = args.sources.split(",") if args.sources else None

    # The daily workflow runs with neither --season nor --sources. Anything
    # more specific is a deliberate operator request -- most often a backfill,
    # which targets a finished season by definition -- so the skips are off.
    allow_skip_final = args.season is None and not args.sources and not args.no_skip_final

    from src.pipelines.utils.provider_quota import log_provider_quota
    from src.pipelines.utils.quota_admission import quota_operation

    with quota_operation(
        "load_season", {"season": season, "sources": sources}, enabled=not args.dry_run
    ) as operation:
        if not args.dry_run:
            log_provider_quota()
        summary = load_season(
            season=season,
            sources=sources,
            dry_run=args.dry_run,
            skip_refresh=args.skip_refresh,
            weekly=args.weekly,
            upcoming_schedule=upcoming,
            allow_skip_final=allow_skip_final,
            tolerate_aggregate_timeouts=args.tolerate_aggregate_timeouts,
            tolerated_streak_limit=args.tolerated_streak_limit,
        )
        if operation and (summary.get("error") or summary.get("errors", 0)):
            operation.outcome = "failed"

    _write_github_outputs(summary)

    # Validation failures return {"error": str} (singular) before any source
    # runs; per-source failures count up {"errors": int} via _count_failures,
    # which counts any non-"ok" status -- including _mart_refresh's "partial"
    # -- not just literal status == "error". Both must exit nonzero, or a
    # mistyped --sources (or a partially-failed mart refresh) reports success
    # having loaded/refreshed nothing.
    if summary.get("error") or summary.get("errors", 0) > 0:
        sys.exit(1)


if __name__ == "__main__":
    main()
