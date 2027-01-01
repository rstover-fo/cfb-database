#!/usr/bin/env python3
"""Refresh all materialized views in dependency order.

Usage:
    python scripts/refresh_marts.py                    # Refresh all marts
    python scripts/refresh_marts.py --no-concurrent    # Without CONCURRENTLY (blocks reads)
    python scripts/refresh_marts.py --schema marts     # Only marts schema
    python scripts/refresh_marts.py --schema analytics # Only analytics schema
    python scripts/refresh_marts.py --dry-run          # Print SQL without executing
    python scripts/refresh_marts.py --views marts.house_elo,marts.house_elo_game
    python scripts/refresh_marts.py --exclude marts.play_epa  # Already refreshed
    python scripts/refresh_marts.py --changed ratings.sdv_ratings_weekly --dry-run
    python scripts/refresh_marts.py --views marts.house_elo_game --require-receipts
    python scripts/refresh_marts.py --statement-timeout-seconds 2700 --lock-timeout-seconds 300
"""

import argparse
import logging
import signal
import sys
import threading
import uuid
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime

import dlt

from src.pipelines.utils.refresh_plan import REFRESH_GRAPH

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger(__name__)

RECEIPT_REFRESH_VIEW = "marts.house_elo_game"
RECEIPT_REFRESH_INPUT = "analytics.house_elo_game"

# Planner settings one view's own REFRESH needs, as (setting, value) pairs.
# marts.player_game_epa: Postgres estimates one row out of the play_epa join and
# puts an unindexed per-game athlete-name aggregate on the inner side of a
# nested loop, the likely cause of the 2700 s timeouts. Removable once the
# rewritten 011_player_game_epa.sql has been released and a refresh of it has
# been measured with nested loops on.
REFRESH_PLANNER_SETTINGS = {
    "marts.player_game_epa": (("enable_nestloop", "off"),),
}


def _validate_receipt_refresh_plan(views: tuple[str, ...]) -> None:
    """Keep the first receipt-enforced adapter intentionally narrow."""
    if views != (RECEIPT_REFRESH_VIEW,):
        raise ValueError(
            "--require-receipts supports only --views marts.house_elo_game; "
            "mixed, schema, full, and changed-relation plans are not yet supported"
        )
    dependency = REFRESH_GRAPH.assets[RECEIPT_REFRESH_VIEW].depends_on
    if dependency != (RECEIPT_REFRESH_INPUT,):
        raise ValueError(
            f"{RECEIPT_REFRESH_VIEW} receipt adapter requires the sole declared input "
            f"{RECEIPT_REFRESH_INPUT}; found {dependency}"
        )


def _print_receipt_refresh_dry_run() -> None:
    print(
        f"  [DRY RUN] receipt-required ordinary refresh: {RECEIPT_REFRESH_VIEW} "
        f"<= {RECEIPT_REFRESH_INPUT}/source-wide"
    )
    print("  SELECT warehouse_refresh.get_house_elo_game_plan();")
    print("  SELECT warehouse_refresh.start_house_elo_game_refresh(<run_id>, <opaque_plan>);")
    print(
        "  SELECT * FROM warehouse_refresh.publish_house_elo_game_refresh("
        "<run_id>, <generation_id>);"
    )
    print(
        "  On a known failure after rollback: "
        "warehouse_refresh.fail_house_elo_game_refresh(<run_id>, <generation_id>, <outcome>)"
    )
    print("  Live generation, cadence, and staleness validation is not run during --dry-run.")


def _receipt_failure_outcome(exc: BaseException) -> str:
    """Generation races and no-longer-ready inputs are blocked, not failed."""
    return "blocked" if getattr(exc, "pgcode", None) in {"40001", "55000"} else "failed"


class _TerminationRequested(BaseException):
    """A termination signal arrived between receipt protocol statements.

    conn.cancel() only cancels an in-flight query, so a signal landing in the
    gap between RPC statements would otherwise let the protocol continue and
    even report success. BaseException on purpose: the receipt path's cleanup
    treats non-Exception as an interruption, the same way a KeyboardInterrupt
    behaved before the script installed its own signal handlers.
    """


def _refresh_house_elo_game_with_receipts(conn, cancel_event=None) -> bool:
    """Refresh the supported mart through the atomic generation RPC protocol."""
    from psycopg2.extras import Json

    run_id = str(uuid.uuid4())
    generation_id = str(uuid.uuid4())
    started = False
    start_commit_pending = False
    publication_commit_pending = False

    def _raise_if_termination_requested(moment: str) -> None:
        if cancel_event is not None and cancel_event.is_set():
            raise _TerminationRequested(f"termination signal received {moment}")

    def _start_protocol() -> None:
        with conn.cursor() as cur:
            cur.execute("SET LOCAL ROLE warehouse_refresher")
            cur.execute("SELECT warehouse_refresh.get_house_elo_game_plan()")
            plan = cur.fetchone()[0]
            cur.execute(
                "SELECT warehouse_refresh.start_house_elo_game_refresh(%s,%s::jsonb)",
                (run_id, Json(plan)),
            )
            cur.fetchone()

    def _publish() -> tuple:
        with conn.cursor() as cur:
            cur.execute("SET TRANSACTION ISOLATION LEVEL READ COMMITTED")
            cur.execute("SET LOCAL ROLE warehouse_refresher")
            cur.execute(
                "SELECT * FROM warehouse_refresh.publish_house_elo_game_refresh(%s,%s)",
                (run_id, generation_id),
            )
            return cur.fetchone()

    try:
        _raise_if_termination_requested("before the receipt plan request")
        _call_on_worker(_start_protocol)
        start_commit_pending = True
        conn.commit()
        started = True
        start_commit_pending = False

        _raise_if_termination_requested("after the durable start, before publication")
        published_generation, replayed, published_rows = _call_on_worker(_publish)
        publication_commit_pending = True
        conn.commit()
        publication_commit_pending = False
        logger.info(
            "Receipt publication committed for %s: generation=%s rows=%s replayed=%s",
            RECEIPT_REFRESH_VIEW,
            published_generation,
            published_rows,
            replayed,
        )
        return True
    except BaseException as exc:  # noqa: BLE001 - interruptions need the same durable cleanup
        interrupted = not isinstance(exc, Exception)
        try:
            conn.rollback()
        except Exception:  # noqa: BLE001 - a broken connection cannot be recovered here
            pass

        if start_commit_pending:
            logger.error(
                "Receipt refresh operation start has an unknown commit outcome: run=%s "
                "generation=%s; inspect durable records before retrying",
                run_id,
                generation_id,
            )
            if interrupted:
                raise
            return False
        if publication_commit_pending:
            logger.error(
                "Receipt refresh publication has an unknown commit outcome: run=%s "
                "generation=%s; inspect the generation before retrying",
                run_id,
                generation_id,
            )
            if interrupted:
                raise
            return False
        if not started:
            logger.error("Receipt refresh could not start for %s: %s", RECEIPT_REFRESH_VIEW, exc)
            if interrupted:
                raise
            return False

        outcome = _receipt_failure_outcome(exc)
        try:
            with conn.cursor() as cur:
                cur.execute("SET LOCAL ROLE warehouse_refresher")
                cur.execute(
                    "SELECT warehouse_refresh.fail_house_elo_game_refresh(%s,%s,%s)",
                    (run_id, generation_id, outcome),
                )
                cur.fetchone()
            conn.commit()
        except Exception:  # noqa: BLE001 - retain the original publication error
            logger.exception("Could not persist receipt refresh failure for run=%s", run_id)
        logger.error(
            "Receipt refresh %s for %s: run=%s generation=%s: %s",
            outcome,
            RECEIPT_REFRESH_VIEW,
            run_id,
            generation_id,
            exc,
        )
        if interrupted:
            raise
        return False


def get_db_url() -> str:
    """Get database URL from dlt secrets or environment.

    Adds statement_timeout=0 for long-running EPA view refreshes.
    """
    import os

    url = None
    try:
        creds = dlt.secrets.get("destination.postgres.credentials")
        if creds:
            url = str(creds)
    except Exception:
        pass

    if not url:
        url = os.environ.get("SUPABASE_DB_URL") or os.environ.get("DATABASE_URL")

    if not url:
        raise RuntimeError(
            "No database URL found. Set destination.postgres.credentials in "
            ".dlt/secrets.toml or SUPABASE_DB_URL environment variable."
        )

    # Add statement_timeout=0 for long-running EPA views
    # This is required for Supabase which has a default timeout
    if "options=" not in url:
        separator = "&" if "?" in url else "?"
        url = f"{url}{separator}options=-c%20statement_timeout%3D0"

    return url


def _require_positive_seconds(name: str, value: int) -> None:
    if type(value) is not int or value <= 0:
        raise ValueError(f"{name} must be a positive integer number of seconds")


def _parse_positive_seconds(value: str) -> int:
    try:
        seconds = int(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError(f"{value!r} is not an integer number of seconds") from exc
    try:
        _require_positive_seconds("timeout", seconds)
    except ValueError as exc:
        raise argparse.ArgumentTypeError(str(exc)) from exc
    return seconds


def _analyze_statement(relation: str) -> str:
    return f"ANALYZE {relation}"


def _planner_statements(view_name: str) -> list[str]:
    """SET LOCAL statements for one view's refresh.

    LOCAL ties each setting to the refresh's own transaction (psycopg2 opens one
    at the first statement), so the commit or rollback that ends the refresh also
    reverts it and no later view can inherit it.
    """
    return [
        f"SET LOCAL {name} = {value}" for name, value in REFRESH_PLANNER_SETTINGS.get(view_name, ())
    ]


def _external_ancestors(views: list[str]) -> tuple[str, ...]:
    ancestors: set[str] = set()
    for view in views:
        ancestors.update(REFRESH_GRAPH.ancestors(view))
    return tuple(sorted(ancestors - set(REFRESH_GRAPH.assets)))


def _apply_session_timeouts(
    conn, statement_timeout_seconds: int, lock_timeout_seconds: int
) -> None:
    # The session pooler ignores startup options, so get_db_url's
    # statement_timeout=0 does not apply on this connection. SET rejects bind
    # parameters, so set_config writes the same session value. From 2026-09-28
    # a bad plan held REFRESH until the 180-minute job died.
    with conn.cursor() as cur:
        cur.execute(
            "SELECT set_config('statement_timeout', %s, false)",
            (str(statement_timeout_seconds * 1000),),
        )
        cur.execute(
            "SELECT set_config('lock_timeout', %s, false)",
            (str(lock_timeout_seconds * 1000),),
        )
    conn.commit()


def _call_on_worker(fn):
    """Run a blocking database call on a worker thread, polling for signals.

    Blocking psycopg2 runs the query in C and delivers Python signal handlers
    only after that call returns. The main thread polls so SIGTERM can call
    conn.cancel, which is safe from another thread because it uses its own
    connection.
    """
    with ThreadPoolExecutor(max_workers=1) as pool:
        future = pool.submit(fn)
        while True:
            try:
                return future.result(timeout=1.0)
            except TimeoutError:
                continue


def _analyze_relations(conn, relations: tuple[str, ...], cancel_event=None) -> None:
    for relation in relations:
        if cancel_event is not None and cancel_event.is_set():
            logger.warning(
                "Skipping source ANALYZE after termination signal; next relation was %s", relation
            )
            return

        def _analyze_one(relation=relation) -> None:
            with conn.cursor() as cur:
                cur.execute(_analyze_statement(relation))
            conn.commit()

        try:
            _call_on_worker(_analyze_one)
        except Exception as exc:
            logger.warning(
                "ANALYZE %s failed; continuing with existing statistics: %s", relation, exc
            )
            try:
                conn.rollback()
            except Exception:
                logger.warning("Could not roll back after ANALYZE %s failed", relation)


def _warn_existing_refreshes(conn) -> None:
    sql = (
        "SELECT pid, state, now() - query_start, left(query, 100) "
        "FROM pg_stat_activity "
        "WHERE query LIKE 'REFRESH MATERIALIZED VIEW%' "
        # pg_stat_activity.query keeps a session's LAST statement, so without
        # the state filter an idle session that finished its refresh would be
        # reported as a running one.
        "AND state = 'active' "
        "AND pid <> pg_backend_pid()"
    )
    try:
        with conn.cursor() as cur:
            cur.execute(sql)
            rows = cur.fetchall()
        # psycopg2 keeps the SELECT's transaction open until commit or rollback.
        conn.rollback()
    except Exception as exc:
        logger.warning("Could not list in-flight REFRESH sessions: %s", exc)
        try:
            conn.rollback()
        except Exception:
            logger.warning("Could not roll back after the REFRESH session check failed")
        return
    for pid, state, runtime, query in rows:
        logger.warning(
            "REFRESH already running in another session, likely an orphan from a killed "
            "runner: pid=%s state=%s runtime=%s query=%s",
            pid,
            state,
            runtime,
            query,
        )


def refresh_view(view_name: str, conn, concurrently: bool, dry_run: bool) -> bool:
    """Refresh a single materialized view. Returns True if successful."""
    refresh_type = "CONCURRENTLY" if concurrently else ""
    sql = f"REFRESH MATERIALIZED VIEW {refresh_type} {view_name}"

    logger.info(f"{'[DRY RUN] ' if dry_run else ''}Refreshing {view_name}...")

    planner_statements = _planner_statements(view_name)

    if dry_run:
        if planner_statements:
            for statement in ("BEGIN", *planner_statements, sql, "COMMIT"):
                print(f"  {statement};")
        else:
            print(f"  {sql};")
        print(f"  {_analyze_statement(view_name)};")
        return True

    def _run() -> bool:
        cursor = conn.cursor()
        try:
            start = datetime.now()
            for statement in planner_statements:
                cursor.execute(statement)
            cursor.execute(sql)
            conn.commit()
            elapsed = (datetime.now() - start).total_seconds()
            logger.info(f"  ✓ {view_name} refreshed ({elapsed:.2f}s)")
            # Autovacuum does not analyze materialized views, so the refresh
            # leaves stale planner statistics behind.
            try:
                cursor.execute(_analyze_statement(view_name))
                conn.commit()
            except Exception as exc:
                logger.warning("ANALYZE %s failed after a successful refresh: %s", view_name, exc)
                try:
                    conn.rollback()
                except Exception:
                    logger.warning("Could not roll back after ANALYZE %s failed", view_name)
            return True
        except Exception as exc:
            conn.rollback()
            logger.error(f"  ✗ {view_name} failed: {exc}")
            return False
        finally:
            cursor.close()

    return _call_on_worker(_run)


def refresh_marts(
    schema: str | None = None,
    concurrently: bool = True,
    dry_run: bool = False,
    views: list[str] | None = None,
    changed: list[str] | None = None,
    require_receipts: bool = False,
    statement_timeout_seconds: int = 2700,
    lock_timeout_seconds: int = 300,
    exclude: list[str] | None = None,
) -> int:
    """Refresh selected SQL descendants; return failed plus blocked count.

    Explicit views are registry-validated and dependency-ordered. Other parents
    are assumed current, as with the existing targeted refresh contract.
    Changed relations must already be committed; their SQL descendants are
    selected automatically. This does not execute ingestion or compute jobs.
    Excluded views are dropped from the selection and assumed current.
    statement_timeout_seconds and lock_timeout_seconds bound this session
    and must be positive.
    """
    _require_positive_seconds("statement_timeout_seconds", statement_timeout_seconds)
    _require_positive_seconds("lock_timeout_seconds", lock_timeout_seconds)
    try:
        plan = REFRESH_GRAPH.plan(views=views, changed=changed, schema=schema, exclude=exclude)
    except ValueError as exc:
        logger.error("Invalid refresh plan: %s", exc)
        return 1
    views = list(plan.views)
    if exclude:
        logger.info("Excluding %s", ", ".join(exclude))
    if require_receipts:
        try:
            _validate_receipt_refresh_plan(plan.views)
        except ValueError as exc:
            logger.error("Invalid receipt refresh plan: %s", exc)
            return 1
    if not views:
        logger.info("No dependent materialized views require refresh")
        return 0

    logger.info(f"Refreshing {len(views)} materialized view(s)")
    if require_receipts:
        logger.info("Receipt-required publication uses an ordinary atomic refresh (reads block)")
    elif concurrently:
        logger.info("Using CONCURRENTLY (reads not blocked)")
    else:
        logger.info("Not using CONCURRENTLY (reads blocked during refresh)")

    if dry_run:
        if require_receipts:
            _print_receipt_refresh_dry_run()
            return 0
        for relation in _external_ancestors(views):
            print(f"  {_analyze_statement(relation)};")
        for view in views:
            refresh_view(view, conn=None, concurrently=concurrently, dry_run=True)
        return 0

    import psycopg2

    db_url = get_db_url()
    conn = psycopg2.connect(db_url)
    cancel_event = threading.Event()
    previous_handlers = {}

    def _handle_termination(signum, _frame):
        logger.warning(
            "Termination signal %s arrived; cancelling the in-flight statement",
            signum,
        )
        cancel_event.set()
        try:
            conn.cancel()
        except Exception:
            logger.warning("Could not cancel the in-flight statement")

    failures = 0
    try:
        try:
            for signum in (signal.SIGTERM, signal.SIGINT):
                previous_handlers[signum] = signal.signal(signum, _handle_termination)
        except ValueError:
            logger.warning("Termination handlers were not installed outside the main thread")
            for signum, previous in previous_handlers.items():
                signal.signal(signum, previous)
            previous_handlers.clear()

        _apply_session_timeouts(conn, statement_timeout_seconds, lock_timeout_seconds)

        if require_receipts:
            try:
                failures = 0 if _refresh_house_elo_game_with_receipts(conn, cancel_event) else 1
            except _TerminationRequested:
                logger.error("Receipt refresh aborted by termination signal")
                failures = 1
        else:
            # The daily job rewrites source tables such as stats.play_stats
            # immediately before this refresh, so their statistics are stale.
            _analyze_relations(conn, _external_ancestors(views), cancel_event)
            _warn_existing_refreshes(conn)
            unsuccessful: set[str] = set()
            for index, view in enumerate(views):
                if cancel_event.is_set():
                    remaining = len(views) - index
                    logger.error(
                        "Aborting refresh after termination signal; %s view(s) were not refreshed",
                        remaining,
                    )
                    failures += remaining
                    break
                blocked_by = REFRESH_GRAPH.ancestors(view).intersection(unsuccessful)
                if blocked_by:
                    logger.error("Blocked %s after upstream failure: %s", view, sorted(blocked_by))
                    unsuccessful.add(view)
                    failures += 1
                elif not refresh_view(view, conn, concurrently, dry_run):
                    unsuccessful.add(view)
                    failures += 1
    finally:
        for signum, previous in previous_handlers.items():
            signal.signal(signum, previous)
        conn.close()

    if failures:
        logger.warning(f"{failures} view(s) failed or were blocked")
    else:
        logger.info("All views refreshed successfully")

    return failures


def main() -> None:
    parser = argparse.ArgumentParser(description="Refresh materialized views")
    parser.add_argument(
        "--no-concurrent",
        action="store_true",
        help="Don't use CONCURRENTLY (blocks reads during refresh)",
    )
    parser.add_argument(
        "--schema",
        choices=["marts", "analytics"],
        help="Only refresh views in this schema",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Print SQL without executing",
    )
    parser.add_argument(
        "--views",
        help=(
            "Comma-separated registered matview names to refresh in dependency order "
            "(overrides --schema and the full layered list)"
        ),
    )
    parser.add_argument(
        "--changed",
        help="Committed relations; refresh SQL descendants (overrides --schema)",
    )
    parser.add_argument(
        "--exclude",
        help="Comma-separated registered matviews to leave out of the selection",
    )
    parser.add_argument(
        "--require-receipts",
        action="store_true",
        help="Require atomic generation validation/publication (marts.house_elo_game only)",
    )
    parser.add_argument(
        "--statement-timeout-seconds",
        type=_parse_positive_seconds,
        default=2700,
        help="Session statement_timeout in seconds (default 2700)",
    )
    parser.add_argument(
        "--lock-timeout-seconds",
        type=_parse_positive_seconds,
        default=300,
        help="Session lock_timeout in seconds (default 300)",
    )
    args = parser.parse_args()
    if args.views is not None and args.changed is not None:
        parser.error("--views and --changed cannot be combined")

    view_list = (
        [v.strip() for v in args.views.split(",") if v.strip()] if args.views is not None else None
    )

    exclude_list = (
        [v.strip() for v in args.exclude.split(",") if v.strip()]
        if args.exclude is not None
        else None
    )

    failures = refresh_marts(
        schema=args.schema,
        concurrently=not args.no_concurrent,
        dry_run=args.dry_run,
        views=view_list,
        changed=[v.strip() for v in args.changed.split(",") if v.strip()]
        if args.changed is not None
        else None,
        require_receipts=args.require_receipts,
        statement_timeout_seconds=args.statement_timeout_seconds,
        lock_timeout_seconds=args.lock_timeout_seconds,
        exclude=exclude_list,
    )
    sys.exit(failures)


if __name__ == "__main__":
    main()
