"""Bounded maintainer for the current season of analytics.player_game_epa_build.

Daily run #138 (2026-11-29): the live current-season arm of
marts.player_game_epa recomputed the whole 2026 season in one REFRESH
statement and hit the 2700 s mart-refresh timeout, which also blocked
marts.player_season_epa. This module keeps the current season in the
staging table instead, a batch of games per statement, so no single
statement grows with the length of the season.

The pipeline is migration 022's per-season statement with each of its three
scans (two of stats.play_stats, one of marts.play_epa) bounded by
``season = %(season)s AND game_id = ANY(%(game_ids)s)``. Attribution is
unchanged: the same role mapping, ``team = offense`` guard, garbage-time
filter, 3-play minimum, and name selection. Output rows are grouped by
game_id, so a batch of games is a clean partition of the season.

Every run recomputes the whole season. There is deliberately no
"only new games" shortcut: play_stats is re-merged for completed games every
day, so upstream corrections in earlier weeks must reach the staging table.
Games present in staging but gone from stats.play_stats are deleted.

Each batch commits on its own, so an interrupted run leaves the season current
per game, not per season. The receipt row in analytics.player_game_epa_build_seasons
says which: a run marks the season started (completed_at NULL) before its
first batch and completed only after every batch, the final ANALYZE and the
budget check succeed. The marts/011 release guard refuses to publish a season
whose receipt is not completed.

scripts/refresh_marts.py calls maintain_season() after marts.play_epa and
before marts.player_game_epa. The CLI below is the manual fold tool:

    python -m src.pipelines.player_game_epa_build --season 2026 --dry-run
    python -m src.pipelines.player_game_epa_build --season 2026
"""

from __future__ import annotations

import argparse
import logging
import sys
import time
from collections.abc import Callable, Sequence
from dataclasses import dataclass

logger = logging.getLogger(__name__)

STAGING_TABLE = "analytics.player_game_epa_build"
# One row per season this maintainer has run: started_at is set and
# completed_at cleared before the first batch; completed_at is set only after
# the whole season succeeded. Read by the marts/011 release guard.
RECEIPT_TABLE = "analytics.player_game_epa_build_seasons"
MAINTAINED_VIEW = "marts.player_game_epa"
# The maintainer reads this view, so it must be current (refreshed earlier in
# the same plan, or assumed current when the plan does not include it).
REQUIRED_UPSTREAM_VIEW = "marts.play_epa"
# Plain tables the maintainer reads; refresh_marts ANALYZEs them first.
SOURCE_RELATIONS = ("stats.play_stats",)

DEFAULT_BATCH_SIZE = 100
# Tripwires, not tuning knobs: a degenerate plan fails in minutes with a clear
# message instead of consuming the 45-minute mart-refresh statement timeout.
DEFAULT_BATCH_TIMEOUT_SECONDS = 300
DEFAULT_TOTAL_BUDGET_SECONDS = 900

# The single source of the stat_type -> role mapping (was duplicated in
# marts/011 and migrations/022; 022 is immutable and must stay equal to this,
# which tests/test_player_game_epa_build.py checks). See 011's header for why
# the defender-side 'Interception'/'Sack' and the generic 'Touchdown' are not
# mapped.
STAT_TYPE_ROLES: tuple[tuple[str, str], ...] = (
    ("Completion", "passing"),
    ("Incompletion", "passing"),
    ("Interception Thrown", "passing"),
    ("Sack Taken", "passing"),
    ("Rush", "rushing"),
    ("Reception", "receiving"),
    ("Target", "receiving"),
)


class PlayerGameEpaBuildError(RuntimeError):
    """The maintainer stopped; marts.player_game_epa must not be refreshed."""


class PlayerGameEpaBuildCancelled(PlayerGameEpaBuildError):
    """A termination signal arrived between batches."""


@dataclass(frozen=True)
class MaintainResult:
    season: int
    games: int
    batches: int
    rows_deleted: int
    rows_inserted: int
    elapsed_seconds: float


def _roles_values_sql() -> str:
    # Literals from the constant above, never from input.
    return ",\n".join(
        f"        ('{stat_type}', '{category}')" for stat_type, category in STAT_TYPE_ROLES
    )


def batch_sql() -> str:
    """INSERT for one batch of games of one season (psycopg2 pyformat params).

    Same CTEs, joins, and aggregates as migration 022's per-season statement;
    only the three scan predicates gain the game_id bound. psycopg2 renders
    the parameters client-side, so the planner sees literals and can prune
    by season and use the game_id indexes on both inputs.
    """
    return f"""
INSERT INTO {STAGING_TABLE}
WITH stat_type_roles (stat_type, play_category) AS (
    VALUES
{_roles_values_sql()}
),
role_athletes AS (
    SELECT DISTINCT
        ps.game_id, ps.play_id, ps.athlete_id, ps.team, r.play_category
    FROM stats.play_stats ps
    JOIN stat_type_roles r ON r.stat_type = ps.stat_type
    WHERE ps.season = %(season)s
      AND ps.game_id = ANY(%(game_ids)s::bigint[])
),
role_plays AS (
    SELECT
        pe.game_id, pe.season, pe.offense AS team,
        ra.athlete_id, ra.play_category, ra.play_id,
        pe.epa, pe.success, pe.explosive, pe.yards_gained
    FROM role_athletes ra
    JOIN marts.play_epa pe
        ON pe.game_id = ra.game_id AND pe.play_id = ra.play_id
    WHERE ra.team = pe.offense
      AND NOT pe.is_garbage_time
      AND pe.season = %(season)s
      AND pe.game_id = ANY(%(game_ids)s::bigint[])
),
athlete_names AS (
    SELECT game_id, athlete_id, MAX(athlete_name) AS player_name
    FROM stats.play_stats
    WHERE season = %(season)s
      AND game_id = ANY(%(game_ids)s::bigint[])
    GROUP BY game_id, athlete_id
)
SELECT
    rp.game_id, rp.season, rp.team,
    MAX(an.player_name) AS player_name,
    rp.athlete_id, rp.play_category,
    COUNT(*) AS plays,
    SUM(rp.epa)::NUMERIC(8, 2) AS total_epa,
    AVG(rp.epa)::NUMERIC(6, 4) AS epa_per_play,
    AVG(rp.success)::NUMERIC(5, 3) AS success_rate,
    SUM(rp.explosive) AS explosive_plays,
    SUM(rp.yards_gained) AS total_yards
FROM role_plays rp
LEFT JOIN athlete_names an
    ON an.game_id = rp.game_id AND an.athlete_id = rp.athlete_id
GROUP BY rp.game_id, rp.season, rp.team, rp.athlete_id, rp.play_category
HAVING COUNT(*) >= 3
"""


# Duplicated in marts/011 (the release guard reads it) so that file stands
# alone; tests/test_player_game_epa_build.py keeps the two equal. The
# maintainer creates it because it must record receipts before 011 is released.
RECEIPT_DDL = f"""CREATE TABLE IF NOT EXISTS {RECEIPT_TABLE} (
    season BIGINT PRIMARY KEY,
    started_at TIMESTAMPTZ NOT NULL,
    completed_at TIMESTAMPTZ,
    games INTEGER,
    batches INTEGER,
    rows_inserted BIGINT
)"""

RECEIPT_START_SQL = f"""
INSERT INTO {RECEIPT_TABLE} (season, started_at)
VALUES (%(season)s, clock_timestamp())
ON CONFLICT (season) DO UPDATE
SET started_at = EXCLUDED.started_at,
    completed_at = NULL,
    games = NULL,
    batches = NULL,
    rows_inserted = NULL
RETURNING started_at
"""

# Matches only the run that wrote started_at, so a run that overlapped a newer
# one cannot mark the newer run's season complete.
RECEIPT_COMPLETE_SQL = f"""
UPDATE {RECEIPT_TABLE}
SET completed_at = clock_timestamp(),
    games = %(games)s,
    batches = %(batches)s,
    rows_inserted = %(rows_inserted)s
WHERE season = %(season)s
  AND started_at = %(started_at)s
  AND completed_at IS NULL
"""

DELETE_SQL = (
    f"DELETE FROM {STAGING_TABLE} "
    "WHERE season = %(season)s AND game_id = ANY(%(game_ids)s::bigint[])"
)

# Games with play_stats rows this season, plus games already staged for it,
# so a game removed upstream is still visited and its staged rows deleted.
SEASON_GAME_IDS_SQL = f"""
SELECT game_id FROM stats.play_stats WHERE season = %(season)s
UNION
SELECT game_id FROM {STAGING_TABLE} WHERE season = %(season)s
ORDER BY 1
"""

LOCAL_STATEMENT_TIMEOUT_SQL = "SELECT set_config('statement_timeout', %s, true)"
ANALYZE_SQL = f"ANALYZE {STAGING_TABLE}"


def batches(game_ids: Sequence[int], batch_size: int) -> list[list[int]]:
    """Split sorted, distinct game ids into consecutive batches."""
    if type(batch_size) is not int or batch_size <= 0:
        raise ValueError("batch_size must be a positive integer")
    ordered = sorted(set(game_ids))
    return [ordered[i : i + batch_size] for i in range(0, len(ordered), batch_size)]


def _set_local_timeout(cur, seconds: float) -> None:
    # Transaction-local: reverts to the session value at commit/rollback.
    # At least 1 ms: 0 would mean no timeout at all.
    cur.execute(LOCAL_STATEMENT_TIMEOUT_SQL, (str(max(1, int(seconds * 1000))),))


def _start_receipt(conn, season: int, *, timeout_seconds: int):
    """Mark the season's maintenance started (not completed) and commit."""
    with conn.cursor() as cur:
        _set_local_timeout(cur, timeout_seconds)
        cur.execute(RECEIPT_DDL)
        cur.execute(RECEIPT_START_SQL, {"season": season})
        started_at = cur.fetchone()[0]
    conn.commit()
    return started_at


def season_game_ids(conn, season: int, *, timeout_seconds: int) -> list[int]:
    with conn.cursor() as cur:
        _set_local_timeout(cur, timeout_seconds)
        cur.execute(SEASON_GAME_IDS_SQL, {"season": season})
        ids = [int(row[0]) for row in cur.fetchall()]
    conn.commit()
    return ids


def _require_positive(name: str, value: object) -> None:
    if type(value) is not int or value <= 0:
        raise ValueError(f"{name} must be a positive integer")


def maintain_season(
    conn,
    season: int,
    *,
    batch_size: int = DEFAULT_BATCH_SIZE,
    batch_timeout_seconds: int = DEFAULT_BATCH_TIMEOUT_SECONDS,
    total_budget_seconds: int = DEFAULT_TOTAL_BUDGET_SECONDS,
    cancel_event=None,
    clock: Callable[[], float] = time.monotonic,
) -> MaintainResult:
    """Recompute one season of the staging table, one batch of games per transaction.

    Each batch DELETEs and re-INSERTs its games in one transaction under a
    transaction-local statement_timeout, then commits, so the staging table
    is consistent per game even if a later batch fails. The season's receipt
    is reset to "started" before the first batch and marked completed only
    when the call returns. Raises PlayerGameEpaBuildError on a statement
    failure or timeout, on exceeding the total budget (the final ANALYZE
    included), and (as PlayerGameEpaBuildCancelled) when ``cancel_event`` is
    set between batches or by the time the final ANALYZE ends. The caller must
    not refresh marts.player_game_epa after a raise.
    """
    _require_positive("season", season)
    _require_positive("batch_size", batch_size)
    _require_positive("batch_timeout_seconds", batch_timeout_seconds)
    _require_positive("total_budget_seconds", total_budget_seconds)

    started = clock()

    def _elapsed() -> float:
        return clock() - started

    def _fail(message: str, exc: BaseException | None = None) -> None:
        try:
            conn.rollback()
        except Exception:  # noqa: BLE001 - keep the original failure
            logger.warning("Could not roll back after player_game_epa_build failure")
        if exc is None:
            raise PlayerGameEpaBuildError(message)
        raise PlayerGameEpaBuildError(f"{message}: {exc}") from exc

    def _raise_if_cancelled(moment: str) -> None:
        if cancel_event is not None and cancel_event.is_set():
            try:
                conn.rollback()
            except Exception:  # noqa: BLE001
                pass
            raise PlayerGameEpaBuildCancelled(
                f"termination signal received {moment} of season {season}; "
                f"{STAGING_TABLE} is current per game, not per season"
            )

    def _remaining_timeout() -> float:
        # A statement after the last batch may use what is left of the total
        # budget, and never more than one batch's timeout.
        return min(float(batch_timeout_seconds), total_budget_seconds - _elapsed())

    try:
        started_at = _start_receipt(conn, season, timeout_seconds=batch_timeout_seconds)
    except Exception as exc:  # noqa: BLE001 - surfaced as a build failure
        _fail(f"Could not record the start of season {season} in {RECEIPT_TABLE}", exc)

    try:
        game_ids = season_game_ids(conn, season, timeout_seconds=batch_timeout_seconds)
    except Exception as exc:  # noqa: BLE001 - surfaced as a build failure
        _fail(f"Could not list season {season} games for {STAGING_TABLE}", exc)

    plan = batches(game_ids, batch_size)
    logger.info(
        "Maintaining %s season %s: %s game(s) in %s batch(es) of up to %s",
        STAGING_TABLE,
        season,
        len(game_ids),
        len(plan),
        batch_size,
    )
    insert_sql = batch_sql()
    deleted_total = 0
    inserted_total = 0
    for index, batch in enumerate(plan, start=1):
        _raise_if_cancelled(f"before batch {index}/{len(plan)}")
        if _elapsed() > total_budget_seconds:
            _fail(
                f"{STAGING_TABLE} season {season} exceeded its {total_budget_seconds}s "
                f"budget after {index - 1}/{len(plan)} batch(es) ({_elapsed():.1f}s)"
            )
        params = {"season": season, "game_ids": list(batch)}
        batch_start = clock()
        try:
            with conn.cursor() as cur:
                _set_local_timeout(cur, batch_timeout_seconds)
                cur.execute(DELETE_SQL, params)
                deleted = max(cur.rowcount, 0)
                cur.execute(insert_sql, params)
                inserted = max(cur.rowcount, 0)
            conn.commit()
        except Exception as exc:  # noqa: BLE001 - surfaced as a build failure
            _fail(
                f"{STAGING_TABLE} season {season} batch {index}/{len(plan)} "
                f"(games {batch[0]}..{batch[-1]}, {len(batch)} game(s)) failed "
                f"under its {batch_timeout_seconds}s statement_timeout",
                exc,
            )
        deleted_total += deleted
        inserted_total += inserted
        logger.info(
            "  batch %s/%s: %s game(s), -%s/+%s row(s) in %.2fs",
            index,
            len(plan),
            len(batch),
            deleted,
            inserted,
            clock() - batch_start,
        )

    _raise_if_cancelled("after the last batch")
    if _elapsed() >= total_budget_seconds:
        _fail(
            f"{STAGING_TABLE} season {season} exceeded its {total_budget_seconds}s "
            f"budget ({_elapsed():.1f}s)"
        )

    # Bounded by the rest of the budget: after the last commit the session
    # timeout (2700 s in refresh_marts) would otherwise apply.
    try:
        with conn.cursor() as cur:
            _set_local_timeout(cur, _remaining_timeout())
            cur.execute(ANALYZE_SQL)
        conn.commit()
    except Exception as exc:  # noqa: BLE001 - statistics are best effort
        logger.warning("ANALYZE %s failed after maintenance: %s", STAGING_TABLE, exc)
        try:
            conn.rollback()
        except Exception:  # noqa: BLE001
            pass

    # A signal that cancelled the ANALYZE above was swallowed with it.
    _raise_if_cancelled("during the final ANALYZE")
    if _elapsed() >= total_budget_seconds:
        _fail(
            f"{STAGING_TABLE} season {season} exceeded its {total_budget_seconds}s "
            f"budget during the final ANALYZE ({_elapsed():.1f}s)"
        )

    try:
        with conn.cursor() as cur:
            _set_local_timeout(cur, _remaining_timeout())
            cur.execute(
                RECEIPT_COMPLETE_SQL,
                {
                    "season": season,
                    "started_at": started_at,
                    "games": len(game_ids),
                    "batches": len(plan),
                    "rows_inserted": inserted_total,
                },
            )
            completed = cur.rowcount
    except Exception as exc:  # noqa: BLE001 - surfaced as a build failure
        _fail(f"Could not record the completion of season {season} in {RECEIPT_TABLE}", exc)
    if completed != 1:
        _fail(
            f"{RECEIPT_TABLE} season {season} was restarted by another maintenance run "
            "before this one finished; not recording it as complete"
        )
    if _elapsed() > total_budget_seconds:
        _fail(
            f"{STAGING_TABLE} season {season} exceeded its {total_budget_seconds}s "
            f"budget before its receipt committed ({_elapsed():.1f}s)"
        )
    try:
        conn.commit()
    except Exception as exc:  # noqa: BLE001 - surfaced as a build failure
        _fail(f"Could not commit the completion of season {season} in {RECEIPT_TABLE}", exc)

    result = MaintainResult(
        season=season,
        games=len(game_ids),
        batches=len(plan),
        rows_deleted=deleted_total,
        rows_inserted=inserted_total,
        elapsed_seconds=round(_elapsed(), 2),
    )
    logger.info(
        "  ✓ %s season %s maintained: %s game(s), %s batch(es), -%s/+%s row(s) (%.2fs)",
        STAGING_TABLE,
        season,
        result.games,
        result.batches,
        result.rows_deleted,
        result.rows_inserted,
        result.elapsed_seconds,
    )
    return result


def dry_run_lines(season: int, batch_size: int = DEFAULT_BATCH_SIZE) -> list[str]:
    return [
        f"-- maintain {STAGING_TABLE} season {season} in batches of {batch_size} game(s)",
        "-- mark the season started (not completed), in one transaction:",
        LOCAL_STATEMENT_TIMEOUT_SQL + ";",
        RECEIPT_DDL + ";",
        RECEIPT_START_SQL.strip() + ";",
        "COMMIT;",
        "-- game list:",
        SEASON_GAME_IDS_SQL.strip() + ";",
        "-- per batch, in one transaction:",
        LOCAL_STATEMENT_TIMEOUT_SQL + ";",
        DELETE_SQL + ";",
        batch_sql().strip() + ";",
        "COMMIT;",
        "-- after the last batch, each bounded by the rest of the total budget:",
        LOCAL_STATEMENT_TIMEOUT_SQL + ";",
        ANALYZE_SQL + ";",
        "COMMIT;",
        "-- only if every batch, the budget, and no termination signal allowed it:",
        LOCAL_STATEMENT_TIMEOUT_SQL + ";",
        RECEIPT_COMPLETE_SQL.strip() + ";",
        "COMMIT;",
    ]


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--season", type=int, required=True)
    parser.add_argument("--batch-size", type=int, default=DEFAULT_BATCH_SIZE)
    parser.add_argument("--batch-timeout-seconds", type=int, default=DEFAULT_BATCH_TIMEOUT_SECONDS)
    parser.add_argument("--total-budget-seconds", type=int, default=DEFAULT_TOTAL_BUDGET_SECONDS)
    parser.add_argument(
        "--dry-run", action="store_true", help="Print the batch plan and SQL; execute nothing"
    )
    args = parser.parse_args(argv)

    if args.dry_run:
        for line in dry_run_lines(args.season, args.batch_size):
            print(line)
        return 0

    import psycopg2

    from scripts.refresh_marts import _apply_session_timeouts, get_db_url

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    conn = psycopg2.connect(get_db_url())
    try:
        # Session ceiling as in refresh_marts; each batch sets a lower local one.
        _apply_session_timeouts(conn, 2700, 300)
        maintain_season(
            conn,
            args.season,
            batch_size=args.batch_size,
            batch_timeout_seconds=args.batch_timeout_seconds,
            total_budget_seconds=args.total_budget_seconds,
        )
    except PlayerGameEpaBuildError as exc:
        logger.error("%s", exc)
        return 1
    finally:
        conn.close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
