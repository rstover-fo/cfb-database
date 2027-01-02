"""scripts/committee_model.py against the managed warehouse on disposable Postgres.

Runs only on the loopback cluster selected by F06_TEST_DB_URL. Every team, game and
ranking is invented.
"""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta
from itertools import count
from pathlib import Path

import pytest
from psycopg2 import errors
from psycopg2.extras import execute_values

from scripts import committee_model as model
from scripts.warehouse_migrations import apply_manifest, load_manifest
from tests.test_warehouse_migrations_sql import query, warehouse_db  # noqa: F401

ROOT = Path(__file__).resolve().parents[1]
TEAMS = 30  # team 1 is the strongest
TITLE_WEEK = 6
SMALL = 99  # an FCS team
IDS = count(1)
POLL = model.COMMITTEE_POLL

GAME_COLUMNS = (
    "id, season, week, season_type, start_date, completed, home_id, home_team, "
    "home_classification, home_conference, home_points, away_id, away_team, "
    "away_classification, away_conference, away_points, notes, _dlt_load_id, _dlt_id"
)
ELO_COLUMNS = (
    "game_id, season, week, season_type, start_date, home_team, away_team, "
    "home_postgame_elo, away_postgame_elo"
)
RANKING_COLUMNS = "season, season_type, week, poll, rank, team_id, school, _dlt_load_id, _dlt_id"


def name(team: int) -> str:
    return f"Team {team:02d}"


def rating(team: int, week: int) -> int:
    return (1200 if team == SMALL else 1800 - 10 * team) + week


def schedule() -> list[tuple[int, int, int]]:
    """(week, home, away). Six full rounds, one FCS game, one game after title week."""
    ring, games = list(range(1, TEAMS + 1)), []
    for week in range(1, TITLE_WEEK + 1):
        games += [(week, ring[i], ring[-1 - i]) for i in range(TEAMS // 2)]
        ring = [ring[0], ring[-1], *ring[1:-1]]
    return [*games, (TITLE_WEEK, TEAMS, SMALL), (TITLE_WEEK + 1, 6, 5)]


def home_wins(week: int, home: int, away: int) -> bool:
    # The stronger team wins, except in the late game, which must not count.
    return True if week > TITLE_WEEK else home < away


def insert(conn, table: str, columns: str, rows: list[tuple]) -> None:
    with conn.cursor() as cur:
        execute_values(cur, f"INSERT INTO {table} ({columns}) VALUES %s", rows)
    conn.commit()


def seed(conn, season: int) -> None:
    games, elos = [], []
    for number, (week, home, away) in enumerate(schedule()):
        game_id = season * 1000 + number
        start = datetime(season, 9, 1, 17, tzinfo=UTC) + timedelta(days=7 * week)
        points = (28, 14) if home_wins(week, home, away) else (14, 28)
        level = "fcs" if away == SMALL else "fbs"
        notes = "Invented Championship" if (week, number % 15) == (TITLE_WEEK, 0) else None
        games.append(
            (game_id, season, week, "regular", start, True, home, name(home), "fbs", "East")
            + (points[0], away, name(away), level, "West", points[1], notes)
            + ("load-1", f"game-{next(IDS)}")
        )
        elos.append(
            (game_id, season, week, "regular", start, name(home), name(away))
            + (rating(home, week), rating(away, week))
        )
    insert(conn, "core.games", GAME_COLUMNS, games)
    insert(conn, "analytics.house_elo_game", ELO_COLUMNS, elos)

    def ranking(week, poll, team, rank):
        ids = ("load-1", f"rank-{next(IDS)}")
        return (season, "regular", week, poll, rank, team, name(team), *ids)

    ranks = [
        row
        for team in range(1, 26)
        for row in (
            ranking(5, POLL, team, 26 - team),  # an earlier, different order
            ranking(TITLE_WEEK + 1, POLL, team, team),
            ranking(TITLE_WEEK + 1, model.AP_POLL, team, team),
        )
    ]
    insert(conn, "core.rankings", RANKING_COLUMNS, ranks)
    insert(
        conn,
        "core.cfp_participants",
        "season, team__id, committee_rank, _dlt_load_id, _dlt_id",
        [(season, team, team, "load-2", f"cfp-{next(IDS)}") for team in range(1, 5)],
    )


def expected_inputs() -> dict[int, tuple[float, float, float]]:
    """win_pct, sos and elo worked out from the schedule, without the script's SQL."""
    counted = [game for game in schedule() if game[0] <= TITLE_WEEK]
    values = {}
    for team in range(1, TEAMS + 1):
        played = [game for game in counted if team in game[1:]]
        wins = sum(home_wins(week, home, away) == (team == home) for week, home, away in played)
        opponents = [away if team == home else home for _, home, away in played]
        sos = sum(rating(opponent, TITLE_WEEK) for opponent in opponents) / len(opponents)
        values[team] = (wins / len(played), sos, rating(team, TITLE_WEEK))
    return values


@pytest.fixture
def db(warehouse_db, monkeypatch):  # noqa: F811
    conn, target = warehouse_db
    monkeypatch.setattr(model, "MIN_FBS_TEAMS", TEAMS)
    apply_manifest(
        conn, load_manifest(ROOT / "src/schemas/warehouse-manifest.json", ROOT), mode="bootstrap"
    )
    return conn, target


def rows(conn, sql: str) -> list[dict]:
    """Run inside the open transaction, so a test can change rows and roll back."""
    with conn.cursor() as cur:
        cur.execute(sql)
        names = [column[0] for column in cur.description]
        return [dict(zip(names, row, strict=True)) for row in cur.fetchall()]


def inputs(conn) -> dict[int, dict]:
    found = rows(conn, model.inputs_sql(2014, 2014))
    assert len(found) == TEAMS
    return {row["team_id"]: row for row in found}


def test_an_empty_warehouse_has_no_committee_rankings(db):
    conn, _ = db
    (found,) = model.fetch(conn, model.render_readiness())
    assert [row["season"] for row in found] == list(range(2014, 2027))
    assert {row["status"] for row in found} == {"NO_COMMITTEE"}


CHANGES = {
    "NO_COMMITTEE": f"DELETE FROM core.rankings WHERE poll = '{POLL}'",
    "NO_FINAL": f"DELETE FROM core.rankings WHERE poll = '{POLL}' AND week = 7",
    "BAD_RANKS": f"UPDATE core.rankings SET rank = 25 WHERE poll = '{POLL}' AND rank = 24",
    "UNMATCHED_TEAMS": (
        f"UPDATE core.rankings SET team_id = {SMALL} WHERE poll = '{POLL}' AND rank = 3"
    ),
    "MISSING_INPUTS": "DELETE FROM analytics.house_elo_game WHERE game_id = 2014075",
    "CFP_MISMATCH": "UPDATE core.cfp_participants SET committee_rank = 9 WHERE team__id = 4",
}
HARMLESS = {
    "postseason": "UPDATE core.rankings SET season_type = 'postseason', week = 1 WHERE week = 7",
    "no_team_id": "UPDATE core.rankings SET team_id = NULL",
    "stale_participant": (
        "INSERT INTO core.cfp_participants "
        "(season, team__id, committee_rank, _dlt_load_id, _dlt_id) "
        "VALUES (2014, 4, 9, 'load-1', 'cfp-stale')"
    ),
}


def test_one_season_from_rows_to_inputs(db):
    conn, _ = db
    seed(conn, 2014)

    (ready,) = rows(conn, model.readiness_sql(2014, 2014))
    assert ready == {
        "season": 2014,
        "committee_weeks": 2,
        "first_week": 5,
        "final_week": 7,
        "title_week": 6,
        "final_rows": 25,
        "matched_teams": 25,
        "ap_rows": 25,
        "fbs_teams": 30,
        "teams_missing_inputs": 0,
        "cfp_ranks_checked": 4,
        "cfp_ranks_wrong": 0,
        "title_games_labelled": 2,  # games 75 and 90
        "status": "READY",
    }

    original = inputs(conn)
    for team, (win_pct, sos, elo) in expected_inputs().items():
        row = original[team]
        assert (row["win_pct"], row["sos"], row["elo"]) == pytest.approx((win_pct, sos, elo))
        assert row["committee_rank"] == row["ap_rank"] == (team if team <= 25 else None)
    conn.rollback()

    for status, change in CHANGES.items():
        with conn.cursor() as cur:
            cur.execute(change)
            assert cur.rowcount > 0, status
        (found,) = rows(conn, model.readiness_sql(2014, 2014))
        assert found["status"] == status
        conn.rollback()

    for label, change in HARMLESS.items():
        with conn.cursor() as cur:
            cur.execute(change)
            assert cur.rowcount > 0, label
        (found,) = rows(conn, model.readiness_sql(2014, 2014))
        assert found["status"] == "READY", label
        assert inputs(conn) == original, label
        conn.rollback()


def test_evaluate_end_to_end(db, monkeypatch, capsys):
    conn, _ = db
    for season in range(2014, 2020):
        seed(conn, season)
    fake = {"id": "H-0001"}
    monkeypatch.setenv("WAREHOUSE_DB_URL", "postgresql://unused.invalid:5432/none")
    monkeypatch.setattr(model, "connect_database", lambda url: conn)
    monkeypatch.setattr(model, "require_test", lambda *a, **k: fake)
    arguments = ["evaluate", "--hypothesis", "H-0001", "--from", "2014", "--to", "2019"]
    assert model.main(arguments) == 0
    output = capsys.readouterr().out
    (line,) = [x for x in output.splitlines() if x.startswith("RESEARCH_RESULT ")]
    (measured,) = json.loads(line.removeprefix("RESEARCH_RESULT "))["body"]["measurements"]
    assert measured["n"] == 2
    # Invented Elo follows the committee order exactly, so that baseline is perfect.
    assert measured["values"]["top12_overlap_delta"] <= 0
    assert "elo_top12=12 elo_error=0.00" in output


def test_a_second_ap_row_changes_no_input_or_metric(db):
    conn, _ = db
    for season in range(2014, 2020):
        seed(conn, season)

    def run() -> tuple[list[dict], dict[str, float]]:
        found = rows(conn, model.inputs_sql(2014, 2019))
        results = model.walk_forward(model.build_seasons(found), 2014, 2019)
        return found, model.summarize(results)

    before = run()
    with conn.cursor() as cur:
        cur.execute(
            f"INSERT INTO core.rankings ({RANKING_COLUMNS}) "
            "SELECT season, season_type, week, poll, 25, team_id, 'Other Name', "
            "_dlt_load_id, _dlt_id || '-again' "
            f"FROM core.rankings WHERE poll = '{model.AP_POLL}' AND team_id = 1"
        )
        assert cur.rowcount == 6
    assert run() == before


def test_the_session_is_read_only(db):
    conn, _ = db
    model.fetch(conn, "SELECT 1 AS one")
    with pytest.raises(errors.ReadOnlySqlTransaction):
        query(conn, "DELETE FROM core.rankings")
