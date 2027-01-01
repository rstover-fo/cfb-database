"""Query text and CLI behavior of scripts/transfer_pairs.py, without a database."""

from pathlib import Path

import pytest
from pglast import parser

from scripts import transfer_pairs

PLANS = Path(__file__).resolve().parents[1] / "docs" / "plans"
ACTIONS = ("readiness", "checks", "pairs")
URL = "postgresql://reader:hunter2@127.0.0.1:5999/warehouse"


class FakeCursor:
    description = [("section",), ("usable_transfers",)]

    def __init__(self, conn):
        self.conn = conn

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def execute(self, statement):
        if self.conn.error:
            raise self.conn.error
        self.conn.statements.append(statement)

    def fetchall(self):
        return [("1 position", 7), ("4 program", None)]


class FakeConnection:
    def __init__(self, error=None):
        self.error = error
        self.statements = []
        self.session = None
        self.closed = False

    def set_session(self, **options):
        self.session = options

    def cursor(self):
        return FakeCursor(self)

    def rollback(self):
        pass

    def close(self):
        self.closed = True


@pytest.fixture(autouse=True)
def no_ambient_urls(monkeypatch):
    for name in ("WAREHOUSE_DB_URL", "SUPABASE_DB_URL", "DATABASE_URL"):
        monkeypatch.delenv(name, raising=False)


@pytest.mark.parametrize("action", ACTIONS)
def test_query_is_one_postgres_select(action):
    statements = parser.parse_sql(transfer_pairs.render(action))

    assert [type(item.stmt).__name__ for item in statements] == ["SelectStmt"]


@pytest.mark.parametrize("action", ["readiness", "checks"])
def test_committed_sql_matches_the_script(action):
    committed = (PLANS / f"2027-01-01-what-travels-{action}.sql").read_text()

    assert committed == transfer_pairs.render(action)


@pytest.mark.parametrize("action", ACTIONS)
def test_query_avoids_missing_and_current_only_reference_tables(action):
    code = "\n".join(line.split("--")[0] for line in transfer_pairs.render(action).splitlines())

    assert "ref." not in code


def test_readiness_output_has_no_production_columns():
    final_select = transfer_pairs.render("readiness").rsplit("\nSELECT\n", 1)[1]

    for name in ("epa_per_play", "success_rate", "from_wepa", "to_wepa"):
        assert name not in final_select


def test_through_season_reaches_every_bound():
    sql = transfer_pairs.render("readiness", 2023)

    assert "BETWEEN 2014 AND 2023" in sql
    assert "to_season >= 2022" in sql
    assert "AND 2026" not in sql


def test_first_season_cannot_be_an_arrival_season():
    with pytest.raises(SystemExit) as raised:
        transfer_pairs.main(["readiness", "--print-sql", "--through-season", "2014"])

    assert raised.value.code == 2


def test_print_sql_never_connects(monkeypatch, capsys):
    monkeypatch.setattr(
        transfer_pairs, "connect_database", lambda url: pytest.fail("must not connect")
    )

    assert transfer_pairs.main(["pairs", "--print-sql"]) == 0
    assert capsys.readouterr().out == transfer_pairs.render("pairs")


def test_other_database_variables_are_ignored(monkeypatch, capsys):
    monkeypatch.setenv("SUPABASE_DB_URL", URL)
    monkeypatch.setenv("DATABASE_URL", URL)
    monkeypatch.setattr(
        transfer_pairs, "connect_database", lambda url: pytest.fail("must not connect")
    )

    assert transfer_pairs.main(["readiness"]) == 1
    captured = capsys.readouterr()
    assert captured.out == ""
    assert "WAREHOUSE_DB_URL is required" in captured.err


def test_results_are_csv_from_a_read_only_session(monkeypatch, capsys):
    conn = FakeConnection()
    monkeypatch.setenv("WAREHOUSE_DB_URL", URL)
    monkeypatch.setattr(transfer_pairs, "connect_database", lambda url: conn)

    assert transfer_pairs.main(["readiness"]) == 0
    assert capsys.readouterr().out == "section,usable_transfers\n1 position,7\n4 program,\n"
    assert conn.session == {"readonly": True, "isolation_level": "REPEATABLE READ"}
    assert conn.statements == [
        "SET LOCAL statement_timeout = '120s'",
        transfer_pairs.render("readiness"),
    ]
    assert conn.closed


def test_database_errors_are_redacted_and_close_the_connection(monkeypatch, capsys):
    conn = FakeConnection(error=RuntimeError(f"could not query {URL} as hunter2"))
    monkeypatch.setenv("WAREHOUSE_DB_URL", URL)
    monkeypatch.setattr(transfer_pairs, "connect_database", lambda url: conn)

    assert transfer_pairs.main(["checks"]) == 1
    captured = capsys.readouterr()
    assert captured.out == ""
    assert "could not query" in captured.err
    assert "hunter2" not in captured.err
    assert conn.closed
