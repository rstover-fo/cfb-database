"""Boundary, behavior and catalog checks for public.run_analyst_query (migration 086).

The database tests run only against a disposable loopback cluster selected by
F06_TEST_DB_URL. Caller tests connect through a LOGIN NOINHERIT role that holds
the API roles the way PostgREST's login does, rather than as a superuser.
"""

import re
import uuid
from contextlib import contextmanager
from pathlib import Path

import psycopg2
import pytest
from psycopg2 import errors, sql
from psycopg2.extensions import make_dsn

from scripts.warehouse_migrations import apply_manifest, load_manifest
from tests.test_warehouse_migrations_sql import query, warehouse_db  # noqa: F401

ROOT = Path(__file__).resolve().parents[1]
SCHEMAS = ROOT / "src" / "schemas"
MIGRATION_PATH = "src/schemas/migrations/086_analyst_query_definer.sql"
MIGRATION = ROOT / MIGRATION_PATH
SUPERSEDED = SCHEMAS / "public" / "012_run_analyst_query.sql"
VALIDATION = SCHEMAS / "public" / "validation_run_analyst_query.sql"
BASELINE = SCHEMAS / "baseline" / "20260907_pre_f05.sql"
ROWS = ROOT / "tests" / "fixtures" / "warehouse" / "representative_rows.sql"

OWNER = "analyst_query_owner"
API_ROLES = ("anon", "authenticated", "service_role")
PINNED_PATH = ["search_path=pg_catalog, api, public, pg_temp"]
FIXTURE_GAME = 999900000001


# -- static checks ------------------------------------------------------------


def _code(text):
    """SQL without line comments."""
    return re.sub(r"--[^\n]*", "", text)


def test_superseded_file_defines_and_grants_nothing():
    code = _code(SUPERSEDED.read_text())
    assert not re.search(r"\bcreate\b[^;]*\bfunction\b", code, re.IGNORECASE)
    assert not re.search(r"\bgrant\b", code, re.IGNORECASE)
    assert "superseded by migration 086" in code


def test_migration_is_listed_in_both_manifests():
    managed = load_manifest(SCHEMAS / "warehouse-manifest.json", ROOT)
    production = load_manifest(SCHEMAS / "production-manifest.json", ROOT)
    assert MIGRATION_PATH in [migration.path for migration in managed.migrations]
    production_ids = [migration.id for migration in production.migrations]
    assert (
        production_ids.index("warehouse.access.086")
        == production_ids.index("warehouse.api.085") + 1
    )
    assert production_ids[-1] == "warehouse.access.086"
    assert "warehouse.marts.074" not in production_ids


# -- database helpers ---------------------------------------------------------


@contextmanager
def as_role(conn, role):
    """One transaction under SET LOCAL ROLE, always rolled back afterwards."""
    try:
        with conn.cursor() as cur:
            cur.execute(sql.SQL("SET LOCAL ROLE {}").format(sql.Identifier(role)))
            yield cur
    finally:
        conn.rollback()


def rpc(cur, query_sql):
    cur.execute("SELECT public.run_analyst_query(%s)", (query_sql,))
    return cur.fetchone()[0]


def run(conn, role, query_sql):
    with as_role(conn, role) as cur:
        return rpc(cur, query_sql)


def assert_rejected(conn, role, query_sql, error, message):
    with as_role(conn, role) as cur:
        with pytest.raises(error) as raised:
            rpc(cur, query_sql)
        assert message in raised.value.diag.message_primary, query_sql


def setting(cur, name):
    cur.execute("SELECT current_setting(%s)", (name,))
    return cur.fetchone()[0]


def nested(query_sql):
    """Run query_sql one execution level deeper, from inside the caller's query."""
    return f"SELECT query_to_xml($nested${query_sql}$nested$, true, false, '')"


def catalog_state(conn, names):
    owner = names[OWNER]
    function = "'public.run_analyst_query(text)'::regprocedure"
    memberships = """
        SELECT {shown}.rolname, a.admin_option, a.inherit_option, a.set_option
        FROM pg_auth_members a
        JOIN pg_roles parent ON parent.oid = a.roleid
        JOIN pg_roles member ON member.oid = a.member
        WHERE {filtered}.rolname = %s
        ORDER BY 1
    """
    return {
        "function": query(
            conn,
            "SELECT pg_get_userbyid(proowner), prosecdef, proconfig, provolatile, prosrc "
            f"FROM pg_proc WHERE oid = {function}",
        ),
        "acl": query(
            conn,
            "SELECT r.rolname, a.privilege_type, a.is_grantable FROM pg_proc p "
            "CROSS JOIN LATERAL aclexplode(p.proacl) a "
            "LEFT JOIN pg_roles r ON r.oid = a.grantee "
            f"WHERE p.oid = {function} ORDER BY 1, 2",
        ),
        "members": query(conn, memberships.format(shown="member", filtered="parent"), (owner,)),
        "parents": query(conn, memberships.format(shown="parent", filtered="member"), (owner,)),
        "attributes": query(
            conn,
            "SELECT rolcanlogin, rolsuper, rolcreaterole, rolcreatedb, rolreplication, "
            "rolbypassrls FROM pg_roles WHERE rolname = %s",
            (owner,),
        ),
        "create_on_public": query(
            conn, "SELECT has_schema_privilege(%s, 'public', 'CREATE')", (owner,)
        ),
    }


def assert_postconditions(state, names, creator=None):
    [(owner, definer, config, volatility, _)] = state["function"]
    assert (owner, definer, config, volatility) == (names[OWNER], True, PINNED_PATH, "v")
    assert len(state["acl"]) == len(API_ROLES)
    assert set(state["acl"]) == {(names[role], "EXECUTE", False) for role in API_ROLES}
    # A non-superuser creator keeps only the automatic admin-only edge.
    assert state["members"] == ([(creator, True, False, False)] if creator else [])
    assert state["parents"] == [(names["analyst_ro"], False, True, False)]
    assert state["attributes"] == [(False,) * 6]
    assert state["create_on_public"] == [(False,)]


# -- managed build, called the way PostgREST calls it -------------------------


@pytest.fixture
def managed_db(warehouse_db):  # noqa: F811
    conn, target = warehouse_db
    apply_manifest(conn, load_manifest(SCHEMAS / "warehouse-manifest.json", ROOT), mode="bootstrap")
    query(conn, ROWS.read_text())
    return conn, target


@pytest.fixture
def api_login(managed_db):
    """A connection whose session user holds SET, not INHERIT, on the API roles."""
    admin, target = managed_db
    login = "f086_login_" + uuid.uuid4().hex[:12]
    password = uuid.uuid4().hex
    query(
        admin,
        sql.SQL("CREATE ROLE {} LOGIN NOINHERIT PASSWORD {}").format(
            sql.Identifier(login), sql.Literal(password)
        ),
    )
    try:
        for role in API_ROLES:
            query(
                admin,
                sql.SQL("GRANT {} TO {} WITH INHERIT FALSE, SET TRUE").format(
                    sql.Identifier(role), sql.Identifier(login)
                ),
            )
        conn = psycopg2.connect(make_dsn(target, user=login, password=password))
        try:
            yield conn, login
        finally:
            conn.close()
    finally:
        admin.rollback()
        query(admin, sql.SQL("DROP ROLE {}").format(sql.Identifier(login)))


def test_query_cannot_change_role_or_session_user(api_login):
    conn, login = api_login
    # Control: outside the RPC this login can move between API roles.
    with as_role(conn, "anon") as cur:
        cur.execute("SELECT set_config('role', 'service_role', true)")
        cur.execute("SELECT current_user")
        assert cur.fetchone() == ("service_role",)

    for caller in API_ROLES:
        for statement in ("RESET ROLE", "SET ROLE service_role", "SET LOCAL ROLE none"):
            assert_rejected(conn, caller, statement, errors.RaiseException, "only SELECT/WITH")
            assert_rejected(
                conn,
                caller,
                f"SELECT 1; {statement}",
                errors.RaiseException,
                "multiple statements",
            )
        for name in ("role", "session_authorization"):
            for target in (*API_ROLES, "none", login):
                for is_local in ("true", "false"):
                    attempt = f"SELECT set_config('{name}', '{target}', {is_local})"
                    for query_sql in (attempt, nested(attempt)):
                        assert_rejected(
                            conn,
                            caller,
                            query_sql,
                            errors.InsufficientPrivilege,
                            "within security-definer function",
                        )


def test_query_has_owner_role_access_only_and_cannot_write(api_login):
    conn, _ = api_login
    # Control: anon can read this table directly, but not through the RPC.
    with as_role(conn, "anon") as cur:
        cur.execute("SELECT count(*) FROM features.training_fits")
        assert cur.fetchone() == (0,)

    for caller in API_ROLES:
        assert run(conn, caller, "SELECT current_user AS u") == [{"u": OWNER}]
        for relation in ("core.games", "scouting.players", "features.training_fits"):
            for query_sql in (
                f"SELECT count(*) FROM {relation}",
                nested(f"SELECT count(*) FROM {relation}"),
            ):
                assert_rejected(
                    conn,
                    caller,
                    query_sql,
                    errors.InsufficientPrivilege,
                    "permission denied",
                )
        assert_rejected(
            conn,
            caller,
            "SELECT set_config('transaction_read_only', 'off', true)",
            errors.ActiveSqlTransaction,
            "read-write mode",
        )
        assert_rejected(
            conn,
            caller,
            "SELECT lo_create(0)",
            errors.ReadOnlySqlTransaction,
            "read-only transaction",
        )
        assert_rejected(
            conn,
            caller,
            "WITH w AS (DELETE FROM api.game_line_scores RETURNING *) SELECT * FROM w",
            errors.FeatureNotSupported,
            "top level",
        )
        assert_rejected(
            conn,
            caller,
            "DELETE FROM api.game_line_scores",
            errors.RaiseException,
            "only SELECT/WITH",
        )


def test_settings_changed_by_a_query_do_not_persist(api_login):
    conn, _ = api_login
    changes = {
        "TimeZone": "Pacific/Chatham",
        "application_name": "f086-probe",
        "lock_timeout": "1234ms",
        "row_security": "off",
        "search_path": "core",
    }
    for caller in API_ROLES:
        for name, value in changes.items():
            with as_role(conn, caller) as cur:
                before = setting(cur, name)
                assert before != value
                result = rpc(cur, f"SELECT set_config('{name}', '{value}', false) AS v")
                assert result == [{"v": value}]
                assert setting(cur, name) == before
                conn.commit()
                assert setting(cur, name) == before


def test_caller_role_is_restored_and_nested_calls_are_denied(api_login):
    conn, _ = api_login
    nested_call = "SELECT public.run_analyst_query('SELECT 1') AS r"
    for caller in API_ROLES:
        with as_role(conn, caller) as cur:
            for _attempt in range(2):
                assert rpc(cur, "SELECT 1 AS n") == [{"n": 1}]
                cur.execute("SELECT current_user")
                assert cur.fetchone() == (caller,)
        for query_sql in (nested_call, nested(nested_call)):
            assert_rejected(
                conn,
                caller,
                query_sql,
                errors.InsufficientPrivilege,
                "permission denied for function run_analyst_query",
            )


def test_temp_table_does_not_shadow_an_api_view(api_login):
    conn, _ = api_login
    query_sql = f"SELECT game_id FROM game_line_scores WHERE game_id IN (-1, {FIXTURE_GAME})"
    for caller in API_ROLES:
        with as_role(conn, caller) as cur:
            cur.execute("CREATE TEMP TABLE game_line_scores (game_id bigint)")
            cur.execute("INSERT INTO game_line_scores VALUES (-1)")
            cur.execute("GRANT SELECT ON game_line_scores TO PUBLIC")
            # Control: with an unpinned path the temp table wins.
            cur.execute("SET LOCAL search_path = api")
            cur.execute(query_sql)
            assert cur.fetchall() == [(-1,)]
            assert rpc(cur, query_sql) == [{"game_id": FIXTURE_GAME}]


def test_legitimate_queries_keep_working(api_login):
    conn, _ = api_login
    series = "SELECT n FROM generate_series(1, 500) AS s(n)"
    for caller in API_ROLES:
        assert run(conn, caller, "SELECT 1 AS n;") == [{"n": 1}]
        assert run(conn, caller, "WITH x AS (SELECT 2 AS n) SELECT n FROM x") == [{"n": 2}]
        assert len(run(conn, caller, series)) == 200
        assert run(conn, caller, f"{series} LIMIT 3") == [{"n": 1}, {"n": 2}, {"n": 3}]
        assert run(conn, caller, f"{series} WHERE false") == []
        assert run(
            conn,
            caller,
            f"SELECT home_q2 FROM game_line_scores WHERE game_id = {FIXTURE_GAME}",
        ) == [{"home_q2": 0}]
        assert run(conn, caller, "SELECT similarity('abc', 'abc') AS s") == [{"s": 1}]
        assert_rejected(conn, caller, None, errors.RaiseException, "only SELECT/WITH")


def test_every_api_view_is_readable_and_direct_access_is_unchanged(api_login, managed_db):
    conn, _ = api_login
    admin, _ = managed_db
    views = [
        row[0]
        for row in query(
            admin,
            "SELECT relname FROM pg_class "
            "WHERE relnamespace = 'api'::regnamespace AND relkind = 'v' ORDER BY 1",
        )
    ]
    assert "line_movement" in views
    select = {
        view: sql.SQL("SELECT * FROM api.{} LIMIT 1").format(sql.Identifier(view)).as_string(conn)
        for view in views
    }
    for caller in API_ROLES:
        for view in views:
            run(conn, caller, select[view])
    for caller in ("anon", "authenticated"):
        with as_role(conn, caller) as cur:
            cur.execute(select["line_movement"])
    for view in views:
        with as_role(conn, "service_role") as cur:
            cur.execute(select[view])


def test_catalog_state_reapply_health_check_and_superseded_file(managed_db):
    conn, _ = managed_db
    names = {role: role for role in (*API_ROLES, "analyst_ro", OWNER)}
    state = catalog_state(conn, names)
    assert_postconditions(state, names)
    for role in ("analyst_ro", OWNER):
        with as_role(conn, role) as cur:
            with pytest.raises(errors.InsufficientPrivilege):
                rpc(cur, "SELECT 1")

    query(conn, MIGRATION.read_text())
    assert catalog_state(conn, names) == state

    query(conn, VALIDATION.read_text())

    with pytest.raises(errors.RaiseException, match="superseded by migration 086"):
        query(conn, SUPERSEDED.read_text())
    conn.rollback()
    assert catalog_state(conn, names) == state


# -- non-superuser migration role ---------------------------------------------


def _prior_function_sql():
    """The definition and grants that 086 replaces, from the immutable baseline."""
    text = BASELINE.read_text()
    start = text.index("CREATE FUNCTION public.run_analyst_query(")
    end = text.index("$_$;", start) + len("$_$;")
    grants = [
        line
        for line in text.splitlines()
        if line.startswith(("GRANT ", "REVOKE ")) and "FUNCTION public.run_analyst_query(" in line
    ]
    assert len(grants) == 5
    return "\n".join([text[start:end], *grants])


def _rename(text, names):
    for original, replacement in names.items():
        text = re.sub(rf"\b{original}\b", replacement, text)
    return text


@pytest.fixture
def creator_db(warehouse_db):  # noqa: F811
    """A CREATEROLE non-superuser that owns the database, with stand-in roles.

    Roles are cluster-wide, so every role name here is unique to one test.
    """
    admin, target = warehouse_db
    suffix = uuid.uuid4().hex[:12]
    names = {role: f"f086_{role}_{suffix}" for role in (*API_ROLES, "analyst_ro", OWNER)}
    creator = f"f086_creator_{suffix}"
    password = uuid.uuid4().hex
    database = sql.Identifier(query(admin, "SELECT current_database()")[0][0])
    query(
        admin,
        sql.SQL(
            "CREATE ROLE {} LOGIN INHERIT NOSUPERUSER NOCREATEDB CREATEROLE "
            "NOREPLICATION NOBYPASSRLS PASSWORD {}"
        ).format(sql.Identifier(creator), sql.Literal(password)),
    )
    try:
        query(
            admin,
            sql.SQL("ALTER DATABASE {} OWNER TO {}").format(database, sql.Identifier(creator)),
        )
        conn = psycopg2.connect(make_dsn(target, user=creator, password=password))
        try:
            for role in (*API_ROLES, "analyst_ro"):
                query(conn, sql.SQL("CREATE ROLE {} NOLOGIN").format(sql.Identifier(names[role])))
            query(
                admin,
                sql.SQL("GRANT {} TO {} WITH INHERIT TRUE, SET TRUE").format(
                    sql.Identifier(names["service_role"]), sql.Identifier(creator)
                ),
            )
            query(
                conn,
                _rename(
                    """
                    GRANT analyst_ro TO anon, authenticated, service_role;
                    CREATE SCHEMA api;
                    CREATE VIEW api.probe AS SELECT 1 AS n;
                    GRANT USAGE ON SCHEMA api TO analyst_ro;
                    GRANT SELECT ON api.probe TO analyst_ro;
                    ALTER DEFAULT PRIVILEGES IN SCHEMA public
                        GRANT ALL ON FUNCTIONS TO anon, authenticated, service_role;
                    """,
                    names,
                ),
            )
            yield conn, names, creator
        finally:
            conn.close()
    finally:
        admin.rollback()
        query(admin, sql.SQL("ALTER DATABASE {} OWNER TO CURRENT_USER").format(database))
        for role in (names[OWNER], creator):
            if query(admin, "SELECT 1 FROM pg_roles WHERE rolname = %s", (role,)):
                query(admin, sql.SQL("DROP OWNED BY {} CASCADE").format(sql.Identifier(role)))
        for role in (*names.values(), creator):
            query(admin, sql.SQL("DROP ROLE IF EXISTS {}").format(sql.Identifier(role)))


@pytest.mark.parametrize("prior", [True, False], ids=["replaces-prior", "creates-new"])
def test_non_superuser_migration_role_can_apply_and_reapply(creator_db, prior):
    conn, names, creator = creator_db
    assert query(
        conn, "SELECT rolsuper, rolcreaterole FROM pg_roles WHERE rolname = current_user"
    ) == [(False, True)]
    if prior:
        query(conn, _rename(_prior_function_sql(), names))
    migration = _rename(MIGRATION.read_text(), names)

    query(conn, migration)
    state = catalog_state(conn, names)
    assert_postconditions(state, names, creator=creator)
    query(conn, migration)
    assert catalog_state(conn, names) == state

    service = names["service_role"]
    with as_role(conn, service) as cur:
        assert rpc(cur, "SELECT current_user AS u") == [{"u": names[OWNER]}]
        assert rpc(cur, "SELECT n FROM probe") == [{"n": 1}]
    assert_rejected(
        conn,
        service,
        f"SELECT set_config('role', '{service}', true)",
        errors.InsufficientPrivilege,
        "within security-definer function",
    )
