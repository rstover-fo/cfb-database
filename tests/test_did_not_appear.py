"""Query text and CLI behavior of scripts/did_not_appear.py, without a database."""

from datetime import date
from pathlib import Path

import pytest
from pglast import parser

from scripts import did_not_appear

PLANS = Path(__file__).resolve().parents[1] / "docs" / "plans"
ACTIONS = ("checks", "flags", "reports", "agreement", "agreement-detail")
AGREEMENT = ("agreement", "agreement-detail")
URL = "postgresql://reader:hunter2@127.0.0.1:5999/warehouse"
HEADER = "game_date,team,player_name,status"
VALID = f"{HEADER}\n2023-09-30,Example State,First Last,out\n2023-09-30,Example Tech,,none_listed\n"
REPORTS = (
    did_not_appear.ReportRow(date(2023, 9, 30), "Example State", "First Last", "out"),
    did_not_appear.ReportRow(date(2023, 9, 30), "Example Tech", None, "none_listed"),
)


class FakeCursor:
    description = [("team",), ("player_name",)]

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
        return [("Example State", "First Last"), ("Example Tech", None)]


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


def render(action, season=did_not_appear.DEFAULT_SEASON):
    return did_not_appear.render(action, season, REPORTS if action in AGREEMENT else None)


def statement_types(sql):
    return [type(item.stmt).__name__ for item in parser.parse_sql(sql)]


@pytest.mark.parametrize("action", ACTIONS)
def test_query_is_one_postgres_select(action):
    assert statement_types(render(action)) == ["SelectStmt"]


@pytest.mark.parametrize("action", ["checks", "flags", "reports"])
def test_committed_sql_matches_the_script(action):
    committed = (PLANS / f"2027-01-01-did-not-appear-{action}.sql").read_text()

    assert committed == did_not_appear.render(action)


@pytest.mark.parametrize("action", ACTIONS)
def test_queries_never_claim_a_cause(action):
    assert "injur" not in render(action).lower()


def test_flags_use_the_exact_label():
    assert "'did not appear' AS finding" in render("flags")


def test_season_reaches_every_filter():
    lines = render("flags", 2019).splitlines()
    body = "\n".join(line for line in lines if not line.startswith("--"))

    assert "g.season = 2019" in body
    assert "2023" not in body


def test_season_before_2014_is_rejected():
    with pytest.raises(SystemExit) as raised:
        did_not_appear.main(["flags", "--print-sql", "--season", "2013"])

    assert raised.value.code == 2


def test_print_sql_never_connects(monkeypatch, capsys):
    monkeypatch.setattr(
        did_not_appear, "connect_database", lambda url: pytest.fail("must not connect")
    )

    assert did_not_appear.main(["flags", "--print-sql"]) == 0
    assert capsys.readouterr().out == did_not_appear.render("flags")


def test_other_database_variables_are_ignored(monkeypatch, capsys):
    monkeypatch.setenv("SUPABASE_DB_URL", URL)
    monkeypatch.setenv("DATABASE_URL", URL)
    monkeypatch.setattr(
        did_not_appear, "connect_database", lambda url: pytest.fail("must not connect")
    )

    assert did_not_appear.main(["flags"]) == 1
    captured = capsys.readouterr()
    assert captured.out == ""
    assert "WAREHOUSE_DB_URL is required" in captured.err


def test_results_are_csv_from_a_read_only_session(monkeypatch, capsys):
    conn = FakeConnection()
    monkeypatch.setenv("WAREHOUSE_DB_URL", URL)
    monkeypatch.setattr(did_not_appear, "connect_database", lambda url: conn)

    assert did_not_appear.main(["flags"]) == 0
    assert capsys.readouterr().out == (
        "team,player_name\nExample State,First Last\nExample Tech,\n"
    )
    assert conn.session == {
        "readonly": True,
        "isolation_level": "REPEATABLE READ",
        "autocommit": False,
    }
    assert conn.statements == [
        "SET LOCAL statement_timeout = '120s'",
        did_not_appear.render("flags"),
    ]
    assert conn.closed


def test_database_errors_are_redacted_and_close_the_connection(monkeypatch, capsys):
    conn = FakeConnection(error=RuntimeError(f"could not query {URL} as hunter2"))
    monkeypatch.setenv("WAREHOUSE_DB_URL", URL)
    monkeypatch.setattr(did_not_appear, "connect_database", lambda url: conn)

    assert did_not_appear.main(["checks"]) == 1
    captured = capsys.readouterr()
    assert captured.out == ""
    assert "could not query" in captured.err
    assert "hunter2" not in captured.err
    assert conn.closed


def test_close_errors_are_redacted(monkeypatch, capsys):
    class FailsToClose(FakeConnection):
        def close(self):
            raise RuntimeError(f"could not close {URL} as hunter2")

    monkeypatch.setenv("WAREHOUSE_DB_URL", URL)
    monkeypatch.setattr(did_not_appear, "connect_database", lambda url: FailsToClose())

    assert did_not_appear.main(["flags"]) == 1
    captured = capsys.readouterr()
    assert captured.out == ""
    assert "could not close" in captured.err
    assert "hunter2" not in captured.err


@pytest.mark.parametrize(
    "argv",
    [["agreement", "--print-sql"], ["flags", "--print-sql", "--report-file", "reports.csv"]],
)
def test_report_file_is_required_only_for_agreement(argv):
    with pytest.raises(SystemExit) as raised:
        did_not_appear.main(argv)

    assert raised.value.code == 2


def load(tmp_path, text, season=2023):
    path = tmp_path / "reports.csv"
    path.write_text(text, encoding="utf-8")
    return did_not_appear.load_reports(path, season)


def test_load_reports_reads_valid_rows(tmp_path):
    rows = load(tmp_path, VALID)

    assert rows == REPORTS
    assert rows[1].player_name is None


GOOD_ROW = "2023-09-30,Example State,First Last,out"


@pytest.mark.parametrize(
    ("text", "message"),
    [
        pytest.param(
            f"game_date,team,player,status\n{GOOD_ROW}\n",
            "header must be exactly",
            id="wrong-header",
        ),
        pytest.param(
            f"{HEADER}\n2023-09-30,Example State,out\n",
            "line 2: expected 4 values",
            id="wrong-value-count",
        ),
        pytest.param(
            f"{HEADER}\n9/30/2023,Example State,First Last,out\n",
            "game_date must be YYYY-MM-DD",
            id="bad-date",
        ),
        pytest.param(
            f"{HEADER}\n2022-09-30,Example State,First Last,out\n",
            "outside the 2023 season",
            id="date-outside-season",
        ),
        pytest.param(
            f"{HEADER}\n2023-09-30, ,First Last,out\n", "team is required", id="blank-team"
        ),
        pytest.param(
            f"{HEADER}\n2023-09-30,Example State,First Last,absent\n",
            "status must be one of",
            id="unknown-status",
        ),
        pytest.param(
            f"{HEADER}\n2023-09-30,Example State,,out\n",
            "give a player_name",
            id="blank-player-with-out",
        ),
        pytest.param(
            f"{HEADER}\n2023-09-30,Example State,First Last,none_listed\n",
            "give a player_name",
            id="player-with-none-listed",
        ),
        pytest.param(
            f"{HEADER}\n{GOOD_ROW}\n2023-09-30,Example State,First Last,probable\n",
            "listed more than once",
            id="duplicate-player",
        ),
        pytest.param(
            f"{HEADER}\n{GOOD_ROW}\n2023-09-30,Example State,,none_listed\n",
            "both a player and none_listed",
            id="player-and-none-listed",
        ),
        pytest.param(f"{HEADER}\n", "has no rows", id="header-only"),
    ],
)
def test_load_reports_rejects(tmp_path, text, message):
    with pytest.raises(ValueError, match=message):
        load(tmp_path, text)


def test_missing_player_name_is_typed_text():
    for action in AGREEMENT:
        assert "'Example Tech', CAST(NULL AS text), 'none_listed'" in render(action)


def test_report_text_is_quoted(tmp_path):
    reports = load(tmp_path, f"{HEADER}\n2023-09-30,Hawai'i,O'Neil,out\n")

    for action in AGREEMENT:
        sql = did_not_appear.render(action, 2023, reports)
        assert "'Hawai''i'" in sql
        assert "'O''Neil'" in sql
        assert statement_types(sql) == ["SelectStmt"]
