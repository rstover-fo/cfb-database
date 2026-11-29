"""Structure and control flow of the bounded player_game_epa staging maintainer.

No database: the connection is a recording fake. Executed-SQL equality with
the legacy live arm is in tests/test_player_game_epa_build_sql.py.
"""

from __future__ import annotations

import json
import re
import threading
from pathlib import Path

import pytest
from pglast import parser

from src.pipelines import player_game_epa_build as build

ROOT = Path(__file__).resolve().parent.parent
MIGRATION_022 = ROOT / "src/schemas/migrations/022_player_epa_staged_build.sql"

_MAPPING_RE = re.compile(r"\(\s*'([^']+)'\s*,\s*'(passing|rushing|receiving)'\s*\)")


def _rendered(sql: str) -> str:
    return sql.replace("%(season)s", "2026").replace("%(game_ids)s", "ARRAY[1, 2]")


def _ctes(sql: str) -> dict[str, dict]:
    stmt = json.loads(parser.parse_sql_json(_rendered(sql)))["stmts"][0]["stmt"]
    select = stmt["InsertStmt"]["selectStmt"]["SelectStmt"]
    return {
        cte["CommonTableExpr"]["ctename"]: cte["CommonTableExpr"]["ctequery"]["SelectStmt"]
        for cte in select["withClause"]["ctes"]
    }


def _range_vars(node) -> list[str]:
    found = []
    if isinstance(node, dict):
        if "RangeVar" in node:
            rv = node["RangeVar"]
            if "schemaname" in rv:
                found.append(f"{rv['schemaname']}.{rv['relname']}")
        for value in node.values():
            found.extend(_range_vars(value))
    elif isinstance(node, list):
        for value in node:
            found.extend(_range_vars(value))
    return found


class RecordingCursor:
    def __init__(self, conn):
        self.conn = conn
        self.rowcount = -1
        self._rows: list[tuple] = []

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def execute(self, sql, params=None):
        self.conn.statements.append((sql, params))
        if self.conn.on_execute is not None:
            self.conn.on_execute(sql, params)
        if sql is build.SEASON_GAME_IDS_SQL:
            self._rows = [(g,) for g in self.conn.game_ids]
        elif sql == build.DELETE_SQL:
            self.rowcount = len(params["game_ids"])
        elif sql.lstrip().startswith("INSERT"):
            self.rowcount = 2 * len(params["game_ids"])

    def fetchall(self):
        return list(self._rows)


class RecordingConn:
    def __init__(self, game_ids, on_execute=None):
        self.game_ids = list(game_ids)
        self.on_execute = on_execute
        self.statements: list[tuple[str, object]] = []
        self.commits = 0
        self.rollbacks = 0

    def cursor(self):
        return RecordingCursor(self)

    def commit(self):
        self.statements.append(("COMMIT", None))
        self.commits += 1

    def rollback(self):
        self.statements.append(("ROLLBACK", None))
        self.rollbacks += 1


def _batch_params(conn) -> list[list[int]]:
    return [p["game_ids"] for sql, p in conn.statements if sql == build.DELETE_SQL]


def test_batch_sql_bounds_every_scan():
    ctes = _ctes(build.batch_sql())
    assert set(ctes) == {"stat_type_roles", "role_athletes", "role_plays", "athlete_names"}
    scans = {
        "role_athletes": "stats.play_stats",
        "role_plays": "marts.play_epa",
        "athlete_names": "stats.play_stats",
    }
    sql = build.batch_sql()
    for name, relation in scans.items():
        assert relation in _range_vars(ctes[name]["fromClause"]), name
        # Each block carries both bounds on the scanned relation.
        block = sql.split(f"{name} AS (")[1].split("\n)")[0]
        alias = {"role_athletes": "ps.", "role_plays": "pe.", "athlete_names": ""}[name]
        assert f"{alias}season = %(season)s" in block, name
        assert f"{alias}game_id = ANY(%(game_ids)s::bigint[])" in block, name
    # No other relation is read and nothing is unbounded.
    assert set(_range_vars(ctes)) == {"stats.play_stats", "marts.play_epa"}
    assert not re.search(r"season\s*(>=|<=|>|<)", sql)
    assert not re.search(r"\b(19|20)\d{2}\b", sql)


def test_batch_sql_keeps_attribution_semantics():
    sql = build.batch_sql()
    assert "WHERE ra.team = pe.offense" in sql
    assert "AND NOT pe.is_garbage_time" in sql
    assert "HAVING COUNT(*) >= 3" in sql
    assert "MAX(athlete_name) AS player_name" in sql
    assert "SELECT DISTINCT" in sql


def test_delete_is_bounded_by_season_and_batch():
    assert "season = %(season)s" in build.DELETE_SQL
    assert "game_id = ANY(%(game_ids)s::bigint[])" in build.DELETE_SQL


@pytest.mark.parametrize("size", [1, 3, 100])
def test_batches_respect_max_size(size):
    ids = list(range(401_000, 401_250))
    plan = build.batches(ids, size)
    assert all(1 <= len(batch) <= size for batch in plan)


def test_batches_cover_every_game_once():
    ids = [5, 3, 9, 3, 1, 7, 5, 2]
    plan = build.batches(ids, 3)
    flat = [g for batch in plan for g in batch]
    assert flat == sorted(set(ids))
    assert build.batches([], 3) == []


@pytest.mark.parametrize("size", [0, -1, 2.0, True])
def test_batches_reject_bad_size(size):
    with pytest.raises(ValueError):
        build.batches([1], size)


def test_stale_games_are_included_for_deletion():
    sql = build.SEASON_GAME_IDS_SQL
    assert "FROM stats.play_stats WHERE season = %(season)s" in sql
    assert f"FROM {build.STAGING_TABLE} WHERE season = %(season)s" in sql
    assert "UNION" in sql
    # A game listed only by the staging half is visited like any other.
    conn = RecordingConn([10, 11, 12])
    build.maintain_season(conn, 2026, batch_size=2, clock=lambda: 0.0)
    assert _batch_params(conn) == [[10, 11], [12]]


def test_stat_type_roles_match_migration_022():
    from_022 = _MAPPING_RE.findall(MIGRATION_022.read_text())
    assert tuple(from_022) == build.STAT_TYPE_ROLES
    assert _MAPPING_RE.findall(build.batch_sql()) == from_022


def test_each_batch_is_one_transaction_with_a_local_timeout():
    conn = RecordingConn(range(1, 6))
    result = build.maintain_season(conn, 2026, batch_size=2, batch_timeout_seconds=7)

    sqls = [sql for sql, _ in conn.statements]
    # list: timeout, list, commit; then per batch: timeout, delete, insert, commit; analyze
    first_batch = sqls.index(build.DELETE_SQL)
    assert sqls[first_batch - 1] == build.LOCAL_STATEMENT_TIMEOUT_SQL
    assert sqls[first_batch + 1].lstrip().startswith("INSERT")
    assert sqls[first_batch + 2] == "COMMIT"
    timeouts = [p for sql, p in conn.statements if sql == build.LOCAL_STATEMENT_TIMEOUT_SQL]
    assert timeouts == [("7000",)] * 4
    assert "true)" in build.LOCAL_STATEMENT_TIMEOUT_SQL
    assert sqls[-2:] == [build.ANALYZE_SQL, "COMMIT"]
    assert result.games == 5 and result.batches == 3
    assert result.rows_deleted == 5 and result.rows_inserted == 10
    assert conn.rollbacks == 0


def test_batch_failure_rolls_back_and_raises():
    def on_execute(sql, params):
        if sql.lstrip().startswith("INSERT") and params["game_ids"] == [3, 4]:
            raise RuntimeError("canceling statement due to statement timeout")

    conn = RecordingConn(range(1, 6), on_execute=on_execute)
    with pytest.raises(build.PlayerGameEpaBuildError, match=r"batch 2/3 .*statement timeout"):
        build.maintain_season(conn, 2026, batch_size=2)

    assert conn.rollbacks == 1
    assert _batch_params(conn) == [[1, 2], [3, 4]]
    assert build.ANALYZE_SQL not in [sql for sql, _ in conn.statements]


def test_total_budget_exceeded_raises_before_the_next_batch():
    ticks = iter([0.0, 0.0, 0.0, 5.0, 1000.0, 1000.0, 1000.0])
    conn = RecordingConn(range(1, 6))
    with pytest.raises(build.PlayerGameEpaBuildError, match="exceeded its 900s budget"):
        build.maintain_season(conn, 2026, batch_size=2, clock=lambda: next(ticks))
    assert len(_batch_params(conn)) == 1


def test_termination_signal_stops_between_batches():
    cancel = threading.Event()

    def on_execute(sql, params):
        if sql == build.DELETE_SQL and params["game_ids"] == [1, 2]:
            cancel.set()

    conn = RecordingConn(range(1, 6), on_execute=on_execute)
    with pytest.raises(build.PlayerGameEpaBuildCancelled, match="before batch 2/3"):
        build.maintain_season(conn, 2026, batch_size=2, cancel_event=cancel)
    # The batch in flight committed; nothing after it started.
    assert _batch_params(conn) == [[1, 2]]


def test_empty_season_does_nothing_but_succeeds():
    conn = RecordingConn([])
    result = build.maintain_season(conn, 2026)
    assert result.batches == 0
    assert build.DELETE_SQL not in [sql for sql, _ in conn.statements]


@pytest.mark.parametrize(
    "kwargs",
    [
        {"batch_size": 0},
        {"batch_timeout_seconds": 0},
        {"total_budget_seconds": -1},
    ],
)
def test_bad_limits_are_rejected(kwargs):
    with pytest.raises(ValueError):
        build.maintain_season(RecordingConn([1]), 2026, **kwargs)


def test_cli_dry_run_prints_plan_and_connects_to_nothing(monkeypatch, capsys):
    import psycopg2

    monkeypatch.setattr(psycopg2, "connect", lambda *_a, **_k: pytest.fail("dry-run connected"))
    assert build.main(["--season", "2026", "--dry-run"]) == 0
    out = capsys.readouterr().out
    assert "season 2026" in out
    assert build.DELETE_SQL in out
    assert "INSERT INTO analytics.player_game_epa_build" in out


MART_011 = ROOT / "src/schemas/marts/011_player_game_epa.sql"
RELEASE = ROOT / "deploys/mart-releases/player-game-epa.json"


def _matview_create(sql_text: str) -> tuple[dict, str]:
    for raw in json.loads(parser.parse_sql_json(sql_text))["stmts"]:
        create = raw["stmt"].get("CreateTableAsStmt")
        if create and create["objtype"] == "OBJECT_MATVIEW":
            location = raw.get("stmt_location", 0)
            text = sql_text.encode()[location : location + raw["stmt_len"]].decode()
            return create, text
    raise AssertionError("no CREATE MATERIALIZED VIEW")


def test_mart_definition_has_no_live_arm():
    create, text = _matview_create(MART_011.read_text())
    assert set(_range_vars(create["query"])) == {"analytics.player_game_epa_build"}
    assert "stats.play_stats" not in text
    assert "marts.play_epa" not in text
    assert "UNION" not in text.upper()
    # The staged horizon is gone: no season bound to bump each year.
    assert not re.search(r"\b\d{4}\b", text), text
    assert "WHERE" not in text.upper()


def test_mart_definition_keeps_column_order():
    create, _text = _matview_create(MART_011.read_text())
    names = [
        target["ResTarget"].get("name")
        or target["ResTarget"]["val"]["ColumnRef"]["fields"][-1]["String"]["sval"]
        for target in create["query"]["SelectStmt"]["targetList"]
    ]
    assert names == [
        "game_id",
        "season",
        "team",
        "player_name",
        "athlete_id",
        "play_category",
        "plays",
        "total_epa",
        "epa_per_play",
        "success_rate",
        "explosive_plays",
        "total_yards",
    ]


def test_mart_file_sets_no_session_settings():
    # Mart releases reject file-level SET/RESET.
    for raw in json.loads(parser.parse_sql_json(MART_011.read_text()))["stmts"]:
        assert "VariableSetStmt" not in raw["stmt"]


def test_release_manifest_pins_current_files_and_closure():
    from scripts.mart_release import load_release

    manifest = load_release(RELEASE, ROOT)
    assert [f.path for f in manifest.files] == [
        "src/schemas/marts/011_player_game_epa.sql",
        "src/schemas/marts/012_player_season_epa.sql",
    ]
    assert manifest.roots == ("marts.player_game_epa",)
    assert {r.identity for r in manifest.restores} == {
        "marts.player_game_epa",
        "marts.player_season_epa",
    }
    game_log = "public.get_player_game_log(p_player_id text, p_season integer)"
    assert manifest.consumers == (game_log,)
    roles = {(v.role, game_log in v.covers) for v in manifest.validations}
    assert {("anon", True), ("authenticated", True)} <= roles
