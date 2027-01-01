"""Transfer portal history on PostgreSQL 17 (migration 087).

These run only against a disposable loopback cluster selected by F06_TEST_DB_URL.
"""

from contextlib import closing
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path

import psycopg2
import pytest
from psycopg2 import errors, sql

from scripts.verify_load import Report, check_portal_history
from scripts.warehouse_migrations import apply_manifest, load_manifest
from src.pipelines.utils import portal_history
from src.pipelines.utils.portal_history import (
    PortalResponse,
    record_portal_response,
    record_portal_responses,
)
from tests.test_portal_history import hours, players, portal_row
from tests.test_warehouse_migrations_sql import query, warehouse_db  # noqa: F401

ROOT = Path(__file__).resolve().parents[1]
MANIFEST_PATH = ROOT / "src" / "schemas" / "warehouse-manifest.json"
MIGRATION = ROOT / "src" / "schemas" / "migrations" / "087_transfer_portal_history.sql"
OPERATIONS_DOC = ROOT / "docs" / "warehouse-operations.md"
TABLES = ("transfer_portal_checks", "transfer_portal_changes")
CALLER_ROLES = ("anon", "authenticated", "service_role", "analyst_ro")
SEASON = 2027


@pytest.fixture
def managed_db(warehouse_db):  # noqa: F811
    conn, target = warehouse_db
    apply_manifest(conn, load_manifest(MANIFEST_PATH, ROOT), mode="bootstrap")
    return conn, target


def record(conn, at, rows, season=SEASON):
    return record_portal_response(conn, PortalResponse(season, at, rows))


def counts(conn):
    return tuple(query(conn, f"SELECT count(*) FROM recruiting.{table}")[0][0] for table in TABLES)


def record_full_history(conn):
    """Baseline, a change, a confirmed removal and a return, a day apart."""
    stays, leaves = players(2)
    moved = {**stays, "destination": "Texas"}
    record(conn, hours(0), [stays, leaves])
    record(conn, hours(24), [moved])
    record(conn, hours(48), [moved])
    record(conn, hours(72), [moved, leaves])


def test_baseline_change_removal_and_return(managed_db):
    conn, _ = managed_db

    record_full_history(conn)

    assert query(
        conn,
        "SELECT first_name, entry_version, change_type, changed_fields, observed_at, "
        "absent_since, destination FROM recruiting.transfer_portal_changes "
        "ORDER BY first_name, entry_version",
    ) == [
        ("Player0", 1, "baseline", [], hours(0), None, None),
        ("Player0", 2, "changed", ["destination"], hours(24), None, "Texas"),
        ("Player1", 1, "baseline", [], hours(0), None, None),
        ("Player1", 2, "removed", [], hours(48), hours(24), None),
        ("Player1", 3, "returned", [], hours(72), None, None),
    ]
    assert query(
        conn,
        "SELECT absence_rule, response_rows, distinct_entries, known_entries, absent_entries, "
        "baseline_count, entered_count, changed_count, returned_count, removed_count, "
        "(SELECT count(*) FROM jsonb_object_keys(pending_absences)) "
        "FROM recruiting.transfer_portal_checks ORDER BY fetched_at",
    ) == [
        ("standard", 2, 2, 0, 0, 2, 0, 0, 0, 0, 0),
        ("standard", 1, 1, 2, 1, 0, 0, 1, 0, 0, 1),
        ("standard", 1, 1, 2, 1, 0, 0, 0, 0, 1, 0),
        ("standard", 2, 2, 2, 0, 0, 0, 0, 1, 0, 0),
    ]


def test_identical_data_adds_a_check_and_no_changes(managed_db):
    conn, _ = managed_db
    record(conn, hours(0), players(2))

    result = record(conn, hours(1), players(2))

    assert result.status == "recorded"
    assert counts(conn) == (2, 2)


def test_values_round_trip_without_false_changes(managed_db):
    conn, _ = managed_db
    plain = portal_row(
        first="Plain",
        rating="0.8765",
        stars=None,
        transferDate="2027-01-01T06:30:00-05:00",
    )
    collision = [
        portal_row(first="Twin", destination="Texas", transferDate="2027-01-01T00:00:00Z"),
        portal_row(first="Twin", destination="Oregon", transferDate="2027-01-03T00:00:00Z"),
    ]
    record(conn, hours(0), [plain, *collision])

    result = record(conn, hours(24), [*reversed(collision), plain])

    assert result.plan.changes == ()
    assert counts(conn) == (2, 2)
    assert query(
        conn,
        "SELECT first_name, rating, stars, transfer_date, destination, "
        "jsonb_array_length(colliding_entries) "
        "FROM recruiting.transfer_portal_changes ORDER BY first_name",
    ) == [
        ("Plain", Decimal("0.8765"), None, datetime(2027, 1, 1, 11, 30, tzinfo=UTC), None, None),
        ("Twin", Decimal("0.9"), 4, datetime(2027, 1, 3, tzinfo=UTC), "Oregon", 2),
    ]


def test_stale_response_writes_nothing(managed_db):
    conn, _ = managed_db
    record(conn, hours(24), players(2))

    assert record(conn, hours(0), players(3)).status == "stale"
    assert record(conn, hours(24), players(3)).status == "stale"
    assert counts(conn) == (1, 2)


def test_seasons_stay_separate(managed_db):
    conn, _ = managed_db
    record(conn, hours(24), players(2))
    next_season = [{**row, "season": 2028} for row in players(1)]

    result = record(conn, hours(0), next_season, season=2028)

    assert result.status == "recorded"
    assert [change.change_type for change in result.plan.changes] == ["baseline"]
    assert query(
        conn,
        "SELECT season, count(*) FROM recruiting.transfer_portal_changes GROUP BY 1 ORDER BY 1",
    ) == [(2027, 2), (2028, 1)]


@pytest.mark.parametrize(
    "statement",
    [
        "UPDATE recruiting.transfer_portal_checks SET season = season",
        "DELETE FROM recruiting.transfer_portal_checks",
        # The foreign key rejects a plain TRUNCATE before the trigger is reached.
        "TRUNCATE recruiting.transfer_portal_checks CASCADE",
        "UPDATE recruiting.transfer_portal_changes SET season = season",
        "DELETE FROM recruiting.transfer_portal_changes",
        "TRUNCATE recruiting.transfer_portal_changes",
    ],
)
def test_history_cannot_be_rewritten(managed_db, statement):
    conn, _ = managed_db
    record(conn, hours(0), players(1))

    with pytest.raises(errors.RaiseException, match="append-only"):
        query(conn, statement)
    conn.rollback()

    assert counts(conn) == (1, 1)


def test_caller_roles_cannot_read_or_write(managed_db):
    conn, _ = managed_db
    for role in CALLER_ROLES:
        for table in TABLES:
            relation = f"recruiting.{table}"
            assert query(
                conn,
                "SELECT has_table_privilege(%s, %s, 'SELECT, INSERT, UPDATE, DELETE, TRUNCATE')",
                (role, relation),
            ) == [(False,)]
            for statement in (
                f"SELECT * FROM {relation}",
                f"INSERT INTO {relation} DEFAULT VALUES",
            ):
                try:
                    with conn.cursor() as cur:
                        cur.execute(sql.SQL("SET LOCAL ROLE {}").format(sql.Identifier(role)))
                        with pytest.raises(errors.InsufficientPrivilege):
                            cur.execute(statement)
                finally:
                    conn.rollback()


SEQUENCES = tuple(
    f"recruiting.{table}_{column}_seq"
    for table, column in zip(TABLES, ("check_id", "change_id"), strict=True)
)
FUNCTION = "recruiting.reject_portal_history_mutation()"


def assert_caller_roles_have_no_privileges(conn):
    for role in CALLER_ROLES:
        for table in TABLES:
            assert query(
                conn,
                "SELECT has_table_privilege(%s, %s, "
                "'SELECT, INSERT, UPDATE, DELETE, TRUNCATE, REFERENCES, TRIGGER')",
                (role, f"recruiting.{table}"),
            ) == [(False,)], (role, table)
        for sequence in SEQUENCES:
            assert query(
                conn,
                "SELECT has_sequence_privilege(%s, %s, 'USAGE, SELECT, UPDATE')",
                (role, sequence),
            ) == [(False,)], (role, sequence)
        assert query(
            conn, "SELECT has_function_privilege(%s, %s, 'EXECUTE')", (role, FUNCTION)
        ) == [(False,)], role


def test_caller_roles_have_no_sequence_or_function_privileges(managed_db):
    conn, _ = managed_db

    assert_caller_roles_have_no_privileges(conn)


def test_migration_removes_broad_default_privileges(warehouse_db):  # noqa: F811
    conn, _ = warehouse_db
    manifest = load_manifest(MANIFEST_PATH, ROOT)
    apply_manifest(conn, manifest, mode="bootstrap", target="warehouse.access.086")
    roles = sql.SQL(", ").join(map(sql.Identifier, CALLER_ROLES))
    for kind in ("TABLES", "SEQUENCES", "FUNCTIONS"):
        query(
            conn,
            sql.SQL("ALTER DEFAULT PRIVILEGES GRANT ALL ON {} TO {}").format(sql.SQL(kind), roles),
        )

    apply_manifest(conn, manifest, mode="upgrade")

    assert_caller_roles_have_no_privileges(conn)
    # No entry is left for anyone but the owner, PUBLIC included.
    assert (
        query(
            conn,
            "SELECT c.relname, acl.grantee FROM pg_class c "
            "CROSS JOIN LATERAL aclexplode(c.relacl) acl "
            "WHERE c.oid = ANY(%s::regclass[]) AND acl.grantee <> c.relowner "
            "UNION ALL "
            "SELECT p.proname, acl.grantee FROM pg_proc p "
            "CROSS JOIN LATERAL aclexplode(COALESCE(p.proacl, acldefault('f', p.proowner))) acl "
            "WHERE p.oid = %s::regprocedure AND acl.grantee <> p.proowner",
            ([*(f"recruiting.{table}" for table in TABLES), *SEQUENCES], FUNCTION),
        )
        == []
    )
    # The host's defaults were in force and are left alone.
    query(conn, "CREATE TABLE recruiting.unrelated (id int)")
    assert query(conn, "SELECT has_table_privilege('anon', 'recruiting.unrelated', 'SELECT')") == [
        (True,)
    ]


@pytest.mark.parametrize(
    "prepare,message",
    [
        (lambda conn: setattr(conn, "autocommit", True), "autocommit"),
        (lambda conn: conn.cursor().execute("SELECT 1"), "idle"),
    ],
    ids=["autocommit", "open_transaction"],
)
def test_unsafe_connection_is_rejected(managed_db, prepare, message):
    conn, _ = managed_db
    prepare(conn)

    with pytest.raises(RuntimeError, match=message):
        record(conn, hours(0), players(1))

    conn.rollback()
    conn.autocommit = False
    assert counts(conn) == (0, 0)


def test_two_seasons_through_the_entry_point(managed_db):
    conn, target = managed_db
    next_season = [{**row, "season": 2028} for row in players(1)]

    results = record_portal_responses(
        [
            PortalResponse(2027, hours(0), players(2)),
            PortalResponse(2028, hours(0), next_season),
        ],
        db_url=target,
    )

    assert [(r.season, r.status) for r in results] == [(2027, "recorded"), (2028, "recorded")]
    assert query(
        conn,
        "SELECT season, count(*) FROM recruiting.transfer_portal_changes GROUP BY 1 ORDER BY 1",
    ) == [(2027, 2), (2028, 1)]


def test_large_star_value_is_stored(managed_db):
    conn, _ = managed_db

    record(conn, hours(0), [portal_row(stars=2**40)])

    assert query(conn, "SELECT stars FROM recruiting.transfer_portal_changes") == [(2**40,)]


def portal_check(target, capsys, now):
    """Run check_portal_history as verify() does, on a read-only session."""
    report = Report()
    with closing(psycopg2.connect(target)) as conn:
        conn.set_session(readonly=True)
        with conn.cursor() as cur:
            check_portal_history(cur, report, now=now)
            cur.execute("SELECT 1")  # the transaction is still usable
    return capsys.readouterr().out, report.failures


def test_check_warns_when_the_table_is_absent(warehouse_db, capsys):  # noqa: F811
    conn, target = warehouse_db
    apply_manifest(
        conn,
        load_manifest(MANIFEST_PATH, ROOT),
        mode="bootstrap",
        target="warehouse.access.086",
    )

    output, failures = portal_check(target, capsys, hours(1))

    assert "[WARN] portal_history: table absent" in output
    assert failures == 0


def test_check_warns_when_no_check_is_recorded(managed_db, capsys):
    _, target = managed_db

    output, failures = portal_check(target, capsys, hours(1))

    assert "[WARN] portal_history: season=2027: no check recorded" in output
    assert failures == 0


@pytest.mark.parametrize(
    "age_hours,status,failures",
    [(1, "PASS", 0), (97, "FAIL", 1)],
    ids=["fresh", "stale"],
)
def test_check_passes_when_fresh_and_fails_when_stale(
    managed_db, capsys, age_hours, status, failures
):
    conn, target = managed_db
    record(conn, hours(0), players(1))

    output, failed = portal_check(target, capsys, hours(age_hours))

    assert f"[{status}] portal_history: season=2027" in output
    assert failed == failures


def test_check_warns_when_removals_are_paused(managed_db, capsys):
    conn, target = managed_db
    record(conn, hours(0), players(1))
    record(conn, hours(96), [])  # empty response: not_counted

    output, failures = portal_check(target, capsys, hours(97))

    assert "[WARN] portal_history: season=2027: removals paused" in output
    assert failures == 0


def test_failed_change_insert_leaves_no_check(managed_db, monkeypatch):
    conn, _ = managed_db

    def fail(*args):
        raise RuntimeError("insert failed")

    monkeypatch.setattr(portal_history, "_insert_changes", fail)

    with pytest.raises(RuntimeError, match="insert failed"):
        record(conn, hours(0), players(2))

    assert counts(conn) == (0, 0)


def test_second_recorder_waits_for_the_lock(managed_db, monkeypatch):
    conn, target = managed_db
    real_insert = portal_history._insert_changes
    blocked = []
    monkeypatch.setattr(portal_history, "LOCK_TIMEOUT", "200ms")

    with closing(psycopg2.connect(target)) as other:

        def insert_while_the_other_tries(cur, check_id, response, plan):
            real_insert(cur, check_id, response, plan)
            if cur.connection is conn:  # lock held, nothing committed yet
                with pytest.raises(errors.LockNotAvailable):
                    record(other, hours(1), players(2))
                blocked.append(True)

        monkeypatch.setattr(portal_history, "_insert_changes", insert_while_the_other_tries)
        record(conn, hours(0), players(2))

        result = record(other, hours(1), players(2))

    assert blocked == [True]
    assert result.plan.known_entries == 2
    assert result.plan.changes == ()
    assert counts(conn) == (2, 2)


def test_missing_tables_are_reported(warehouse_db):  # noqa: F811
    conn, _ = warehouse_db
    apply_manifest(
        conn,
        load_manifest(MANIFEST_PATH, ROOT),
        mode="bootstrap",
        target="warehouse.access.086",
    )

    assert record(conn, hours(0), players(1)).status == "not_installed"


def test_migration_can_be_applied_again(managed_db):
    conn, _ = managed_db
    record_full_history(conn)
    before = counts(conn)

    query(conn, MIGRATION.read_text())

    assert counts(conn) == before


def test_documented_as_of_query(managed_db):
    conn, _ = managed_db
    record_full_history(conn)
    document = OPERATIONS_DOC.read_text()
    block = document.split("-- The portal as it was known at a point in time.", 1)[1]
    documented = block.split("```", 1)[0].strip().rstrip(";")
    example_date = "2027-01-15T12:00:00Z"
    assert example_date in documented

    def as_of(moment):
        statement = documented.replace(example_date, moment.isoformat())
        return query(conn, f"SELECT first_name, destination FROM ({statement}) portal ORDER BY 1")

    assert as_of(hours(1)) == [("Player0", None), ("Player1", None)]
    assert as_of(hours(49)) == [("Player0", "Texas")]
