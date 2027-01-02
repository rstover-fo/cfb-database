"""scripts/committee_model.py without a database, on invented seasons only."""

from __future__ import annotations

import json
from pathlib import Path

import numpy as np
import pytest
from pglast import parser

from scripts import committee_model as model
from scripts import research_registry as registry

ROOT = Path(__file__).resolve().parents[1]
SQL_FILE = ROOT / "docs" / "plans" / "2027-01-01-playoff-committee-readiness.sql"
URL = "postgresql://reader:hunter2@127.0.0.1:5999/warehouse"
TEST = ["evaluate", "--hypothesis", "H-0001", "--from", "2014", "--to", "2025"]
TRUE_WEIGHTS = np.array([2.0, 0.8, 1.5])


@pytest.fixture(autouse=True)
def no_ambient_settings(monkeypatch):
    for name in ("WAREHOUSE_DB_URL", "SUPABASE_DB_URL", "DATABASE_URL", registry.CLAIM_ENV):
        monkeypatch.delenv(name, raising=False)


def no_connection(monkeypatch):
    monkeypatch.setattr(model, "connect_database", lambda url: pytest.fail("must not connect"))


def season_rows(season: int, teams: int = 60) -> list[dict]:
    """Invented teams whose committee order is drawn from TRUE_WEIGHTS plus noise."""
    rng = np.random.default_rng(season)
    raw = rng.normal(size=(teams, 3))
    scaled = (raw - raw.mean(axis=0)) / raw.std(axis=0)
    order = np.argsort(-(scaled @ TRUE_WEIGHTS + rng.gumbel(size=teams)))
    rank = {int(team): place for place, team in enumerate(order, start=1)}
    return [
        {
            "season": season,
            "team_id": i,
            "team": f"Team {i:02d}",
            "win_pct": raw[i, 0],
            "sos": raw[i, 1],
            "elo": raw[i, 2],
            "committee_rank": rank[i] if rank[i] <= 25 else None,
            "ap_rank": rank[i] if rank[i] <= 25 else None,
        }
        for i in range(teams)
    ]


def rows_for(first: int = 2014, last: int = 2025) -> list[dict]:
    return [row for season in range(first, last + 1) for row in season_rows(season)]


# --- SQL --------------------------------------------------------------------


@pytest.mark.parametrize("build", [model.readiness_sql, model.inputs_sql])
def test_query_is_one_postgres_select(build):
    statements = parser.parse_sql(build(2014, 2025))
    assert [type(item.stmt).__name__ for item in statements] == ["SelectStmt"]


def test_committed_sql_matches_the_script():
    assert SQL_FILE.read_text(encoding="utf-8") == model.render_readiness()


def test_readiness_shows_counts_and_a_status_only():
    (statement,) = parser.parse_sql(model.readiness_sql(2014, 2026))
    columns = [t.name or t.val.fields[-1].sval for t in statement.stmt.targetList]
    assert columns == [
        "season",
        "committee_weeks",
        "first_week",
        "final_week",
        "title_week",
        "final_rows",
        "matched_teams",
        "ap_rows",
        "fbs_teams",
        "teams_missing_inputs",
        "cfp_ranks_checked",
        "cfp_ranks_wrong",
        "title_games_labelled",
        "status",
    ]


@pytest.mark.parametrize(("build", "bounds"), [(model.readiness_sql, 3), (model.inputs_sql, 2)])
def test_the_last_season_reaches_every_source(build, bounds):
    sql = build(2014, 2023)
    assert sql.count("BETWEEN 2014 AND 2023") == bounds
    assert "generate_series(2014, 2023)" in sql
    assert "2026" not in sql


# --- Command line -----------------------------------------------------------


class FakeCursor:
    description = [("season",), ("status",)]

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
        return [(2014, "READY"), (2015, "NO_FINAL")]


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


def test_print_sql_never_connects(monkeypatch, capsys):
    no_connection(monkeypatch)
    assert model.main(["readiness", "--print-sql"]) == 0
    assert capsys.readouterr().out == model.render_readiness()


def test_other_database_variables_are_ignored(monkeypatch, capsys):
    monkeypatch.setenv("SUPABASE_DB_URL", URL)
    monkeypatch.setenv("DATABASE_URL", URL)
    no_connection(monkeypatch)
    assert model.main(["readiness"]) == 1
    assert "WAREHOUSE_DB_URL is required" in capsys.readouterr().err


def test_readiness_is_csv_from_a_read_only_session(monkeypatch, capsys):
    conn = FakeConnection()
    monkeypatch.setenv("WAREHOUSE_DB_URL", URL)
    monkeypatch.setattr(model, "connect_database", lambda url: conn)
    assert model.main(["readiness"]) == 0
    assert capsys.readouterr().out == "season,status\n2014,READY\n2015,NO_FINAL\n"
    assert conn.session == {"readonly": True, "isolation_level": "REPEATABLE READ"}
    assert conn.statements == ["SET LOCAL statement_timeout = '120s'", model.render_readiness()]
    assert conn.closed


def test_database_errors_are_redacted(monkeypatch, capsys):
    conn = FakeConnection(error=RuntimeError(f"could not query {URL} as hunter2"))
    monkeypatch.setenv("WAREHOUSE_DB_URL", URL)
    monkeypatch.setattr(model, "connect_database", lambda url: conn)
    assert model.main(["readiness"]) == 1
    captured = capsys.readouterr()
    assert captured.out == ""
    assert "could not query" in captured.err
    assert "hunter2" not in captured.err
    assert conn.closed


# --- Holdout and registry guards --------------------------------------------


def test_2026_is_refused_before_the_registry_or_database(monkeypatch, capsys):
    monkeypatch.setenv("WAREHOUSE_DB_URL", URL)
    no_connection(monkeypatch)
    monkeypatch.setattr(model, "require_test", lambda *a, **k: pytest.fail("checked too late"))
    assert model.main([*TEST[:-1], "2026"]) == 3
    assert "holdout" in capsys.readouterr().err


def test_an_unauthorized_test_never_connects(monkeypatch, capsys):
    monkeypatch.setenv("WAREHOUSE_DB_URL", URL)
    no_connection(monkeypatch)
    arguments = ["evaluate", "--hypothesis", "H-9999", "--from", "2014", "--to", "2025"]
    assert model.main(arguments) == 3
    assert "NOT AUTHORIZED" in capsys.readouterr().err


def test_the_test_is_checked_as_a_committee_run(monkeypatch):
    seen = {}

    def refuse(hypothesis, **arguments):
        seen.update(arguments, hypothesis=hypothesis)
        raise registry.NotAuthorized("stop here")

    monkeypatch.setattr(model, "require_test", refuse)
    assert model.main(TEST) == 3
    assert seen == {
        "hypothesis": "H-0001",
        "runner": "committee",
        "window": (2014, 2025),
        "available": ("committee_record_sos_elo",),
    }


def test_too_few_seasons_is_a_usage_error():
    with pytest.raises(SystemExit) as raised:
        model.main(["evaluate", "--hypothesis", "H-0001", "--from", "2014", "--to", "2017"])
    assert raised.value.code == 2


# --- Math -------------------------------------------------------------------


def test_standardize():
    scaled = model.standardize(np.array([1.0, 2.0, 3.0]))
    assert scaled.mean() == pytest.approx(0)
    assert scaled.std() == pytest.approx(1)


@pytest.mark.parametrize(
    ("values", "message"), [([1.0, 1.0], "same for every team"), ([1.0, np.nan], "missing")]
)
def test_unusable_inputs_are_refused(values, message):
    with pytest.raises(ValueError, match=message):
        model.standardize(np.array(values))


def test_known_coefficients_are_recovered():
    seasons = model.build_seasons(rows_for(1900, 1979))
    fitted = model.fit_plackett_luce(list(seasons.values()))
    assert fitted == pytest.approx(TRUE_WEIGHTS, abs=0.15)


def test_a_perfectly_separated_season_stays_finite():
    rows = season_rows(2014)
    ordered = sorted(rows, key=lambda row: -row["elo"])
    for place, row in enumerate(ordered, start=1):
        row["committee_rank"] = place if place <= 25 else None
    fitted = model.fit_plackett_luce(list(model.build_seasons(rows).values()))
    assert np.isfinite(fitted).all()
    assert fitted[2] > abs(fitted[0]) + abs(fitted[1])


def test_ties_go_to_the_next_key_then_the_name():
    teams = ("Delta", "Alpha", "Beta", "Gamma")
    wins, elo = np.array([1.0, 1.0, 1.0, 0.5]), np.array([10.0, 10.0, 20.0, 99.0])
    assert model.rank_by(teams, wins, elo).tolist() == [3, 2, 1, 4]


def test_overlap_and_rank_error():
    committee = np.array([*range(1, 26), *[model.UNRANKED] * 5])
    assert model.overlap(committee, committee, 12) == 12
    assert model.rank_error(committee, committee) == 0
    ranks = np.arange(1, 31)
    ranks[[11, 29]] = ranks[[29, 11]]  # the committee's #12 is the model's #30
    assert model.overlap(ranks, committee, 12) == 11
    assert model.rank_error(ranks, committee) == pytest.approx((26 - 12) / 12)


def test_field_probabilities():
    chances = model.field_probabilities(np.linspace(5, -5, 40), draws=2000)
    assert chances.sum() == pytest.approx(12)
    assert chances[0] > 0.9 > 0.1 > chances[-1]
    assert np.array_equal(chances, model.field_probabilities(np.linspace(5, -5, 40), draws=2000))


# --- Walk-forward -----------------------------------------------------------


def test_each_season_is_predicted_from_earlier_ones():
    results = model.walk_forward(model.build_seasons(rows_for()), 2014, 2025)
    assert [r.season for r in results] == list(range(2018, 2026))
    assert [r.train for r in results] == [tuple(range(2014, y)) for y in range(2018, 2026)]


@pytest.mark.parametrize("changed", [2020, 2021])
def test_a_held_out_or_later_ranking_cannot_change_a_prediction(changed):
    rows = rows_for(2014, 2021)
    before = model.walk_forward(model.build_seasons(rows), 2014, 2020)[-1]
    for row in rows:
        if row["season"] == changed and row["committee_rank"] is not None:
            row["committee_rank"] = 26 - row["committee_rank"]
    after = model.walk_forward(model.build_seasons(rows), 2014, 2020)[-1]
    assert before.season == after.season == 2020
    assert np.array_equal(before.coefficients, after.coefficients)
    assert np.array_equal(before.ranks["model"], after.ranks["model"])


def test_deltas_use_the_better_baseline():
    committee = np.array([*range(1, 26), *[model.UNRANKED] * 5])
    perfect = np.arange(1, 31)
    one_wrong = perfect.copy()
    one_wrong[[11, 29]] = one_wrong[[29, 11]]
    holdout = model.Holdout(
        season=2018,
        train=(2014, 2015, 2016, 2017),
        coefficients=np.zeros(3),
        ranks={"model": one_wrong, "elo": perfect[::-1].copy(), "record": perfect, "ap": perfect},
        committee=committee,
        teams=tuple(f"Team {i}" for i in range(30)),
        brier=0.05,
    )
    values = model.summarize([holdout])
    assert values["top12_overlap_mean"] == 11
    assert values["top12_overlap_delta"] == -1
    assert values["rank_error_delta"] == pytest.approx(14 / 12)
    assert values["top4_overlap_mean"] == 4
    assert set(values) == set(registry.COMMITTEE_METRICS)


def off_by(places: int) -> np.ndarray:
    """A ranking with total rank error `places`: the committee's #12 sits that far down."""
    ranks = np.arange(1, 31)
    ranks[[11, 11 + places]] = ranks[[11 + places, 11]]
    return ranks


@pytest.mark.parametrize(
    ("model_totals", "delta", "verdict"),
    [
        # 24 ranks each, split differently: averaging twelfths as floats gave -2.8e-17.
        ((5, 1, 2, 2, 5, 4, 1, 4), 0.0, "FAIL"),
        # One rank better in total, the smallest real improvement.
        ((5, 1, 2, 2, 5, 4, 1, 3), -1 / 96, "PASS"),
    ],
    ids=["exact_tie", "one_rank_better"],
)
def test_rank_error_must_improve_on_the_baseline_total(model_totals, delta, verdict):
    committee = np.array([*range(1, 26), *[model.UNRANKED] * 5])
    baseline_totals = (2, 4, 3, 4, 5, 1, 4, 1)
    results = [
        model.Holdout(
            season=season,
            train=tuple(range(2014, season)),
            coefficients=np.zeros(3),
            ranks={"model": off_by(ours), "elo": off_by(14), "record": off_by(theirs)},
            committee=committee,
            teams=tuple(f"Team {i}" for i in range(30)),
            brier=0.05,
        )
        for season, ours, theirs in zip(
            range(2018, 2026), model_totals, baseline_totals, strict=True
        )
    ]
    values = model.summarize(results)
    assert values["top12_overlap_mean"] == 11
    assert values["top12_overlap_delta"] == 0
    assert values["rank_error_delta"] == delta
    body = latest_registration(registry.check(ROOT)[0])["body"]
    measurement = {"unit": registry.MODEL_UNIT, "n": len(results), "values": values}
    assert registry.judge(body, "development", "measured", [measurement])["verdict"] == verdict


# --- Results ----------------------------------------------------------------


def latest_registration(records: list[dict]) -> dict:
    """The one in force. A rerun after UNTESTABLE registers the same candidate again."""
    return [
        r
        for r in records
        if r["type"] == "registration"
        and model.CANDIDATE in registry.registered_candidates(r)
        and r["body"]["runner"] == registry.COMMITTEE
    ][-1]


def set_workflow_env(monkeypatch):
    for key, value in {
        "WAREHOUSE_DB_URL": URL,
        "GITHUB_SERVER_URL": "https://github.com",
        "GITHUB_REPOSITORY": "rstover-fo/cfb-database",
        "GITHUB_RUN_ID": "123",
        "GITHUB_SHA": "a" * 40,
    }.items():
        monkeypatch.setenv(key, value)


@pytest.fixture
def run(monkeypatch, tmp_path, capsys):
    """Run evaluate past the gate on invented rows, and record what it printed."""
    committed, _ = registry.check(ROOT)
    record = latest_registration(committed)
    set_workflow_env(monkeypatch)
    monkeypatch.setattr(model, "require_test", lambda *a, **k: record)
    monkeypatch.setattr(model, "connect_database", lambda url: FakeConnection())
    path = tmp_path / registry.REGISTRY_PATH
    path.parent.mkdir(parents=True)
    kept = committed[: committed.index(record) + 1]
    path.write_text("".join(registry.canonical_json(r) + "\n" for r in kept), encoding="utf-8")

    def go(readiness, rows):
        monkeypatch.setattr(model, "fetch", lambda conn, *queries: [readiness, rows])
        code = model.main(TEST)
        output = capsys.readouterr()
        lines = [x for x in output.out.splitlines() if x.startswith("RESEARCH_RESULT ")]
        bodies = [
            registry.append(
                tmp_path, [json.loads(line.removeprefix("RESEARCH_RESULT "))], by="test"
            )[0]["body"]
            for line in lines
        ]
        return code, output, bodies

    return go


def status_rows(**changed) -> list[dict]:
    return [
        {"season": season, "status": changed.get(f"y{season}", "READY")}
        for season in range(2014, 2026)
    ]


def test_the_printed_result_is_accepted_by_the_registry(run):
    code, output, (body,) = run(status_rows(), rows_for())
    assert code == 0
    assert body["outcome"] == "measured"
    assert body["measurements"][0]["n"] == 8
    assert set(body["measurements"][0]["values"]) == set(registry.COMMITTEE_METRICS)
    assert output.out.count("HOLDOUT season=") == 8


def test_one_unready_season_makes_the_test_untestable(run):
    code, output, (body,) = run(status_rows(y2019="NO_FINAL"), rows_for())
    assert code == 1
    assert body["verdict"] == "UNTESTABLE"
    assert "NOT_READY season=2019 status=NO_FINAL" in output.out
    assert "HOLDOUT" not in output.out


def test_a_crash_prints_no_result(run):
    rows = rows_for()
    rows[0]["elo"] = None
    code, output, bodies = run(status_rows(), rows)
    assert code == 1
    assert bodies == []
    assert "missing" in output.err


def test_the_registration_matches_the_code():
    body = latest_registration(registry.check(ROOT)[0])["body"]
    first, last = body["seasons"]["from"], body["seasons"]["to"]
    assert (first, last) == (model.FIRST_SEASON, registry.LAST_DEVELOPMENT_SEASON)
    assert body["pass_mark"]["min_n"] == last - first + 1 - model.MIN_TRAIN_SEASONS
    marks = [(r["metric"], r["op"], r["value"]) for r in body["pass_mark"]["rules"]]
    assert sorted(marks) == sorted(registry.COMMITTEE_FLOOR)
    definition = body["candidates"][0]["definition"]
    for phrase in (
        f"top {model.RANKED_TEAMS}",
        f"ridge penalty {model.RIDGE}",
        f"at least {model.MIN_TITLE_WEEK_GAMES} FBS-vs-FBS games",
        f"at least {model.MIN_TRAIN_SEASONS} training seasons",
        *(f"({name})" for name in model.FEATURES),
    ):
        assert phrase in definition


def test_a_second_registration_keeps_those_checks_working(monkeypatch, tmp_path, request):
    """After UNTESTABLE, on a copy of the registry: register again, then repeat both checks."""
    committed, _ = registry.check(ROOT)
    first = latest_registration(committed)
    copy = tmp_path / "copy"
    path = copy / registry.REGISTRY_PATH
    path.parent.mkdir(parents=True)
    kept = committed[: committed.index(first) + 1]
    path.write_text("".join(registry.canonical_json(r) + "\n" for r in kept), encoding="utf-8")

    monkeypatch.setattr(registry, "MAX_REGISTRATIONS_PER_WEEK", 100)  # not under test
    set_workflow_env(monkeypatch)
    line = registry.result_line(first, "untestable", [])
    registry.append(copy, [json.loads(line.removeprefix("RESEARCH_RESULT "))], by="test")
    body = {
        **first["body"],
        "reopens": [*first["body"]["reopens"], first["id"]],
        "reopen_basis": "new_data",
        "reopen_reason": "Invented: the missing rankings were loaded after the first run, "
        "so every season is now complete.",
    }
    (second,) = registry.append(copy, [{"type": "registration", "body": body}], by="test")

    records = registry.check(copy)
    monkeypatch.setattr(registry, "check", lambda root: records)
    _, _, (result,) = request.getfixturevalue("run")(status_rows(), rows_for())
    assert result["registration"] == second["id"]
    test_the_registration_matches_the_code()
