"""scripts/transfer_pairs.py against the managed warehouse on disposable Postgres.

Runs only on the loopback cluster selected by F06_TEST_DB_URL. Rows go into the
source tables and the real marts are refreshed, so the queries meet the same
column types and play floors as production.
"""

import csv
import io
import os
from pathlib import Path
from urllib.parse import urlsplit

import pytest
from psycopg2 import errors

from scripts import transfer_pairs
from scripts.warehouse_migrations import apply_manifest, load_manifest
from tests.test_warehouse_migrations_sql import query, warehouse_db  # noqa: F401

ROOT = Path(__file__).resolve().parents[1]
THROUGH = 2024
NO_ROW = object()  # the player is missing from that source, not listed without a position

TEAMS = {
    "Alpha": ("fbs", "SEC"),
    "Beta": ("fbs", "Sun Belt"),
    "Notre Dame": ("fbs", "FBS Independents"),
    "Gamma": ("fbs", "Mid-American"),
    "Pacific": ("fbs", "Pac-12"),
    "Delta": ("fcs", "Big Sky"),
}
MATCHUPS = (("Alpha", "Beta"), ("Notre Dame", "Gamma"), ("Pacific", "Delta"))

# athlete, role, name, season, team, plays, EPA, roster position, stats position
STINTS = (
    ("qb-up", "passing", "Quinn Up", 2021, "Beta", 200, 20, "ATH", NO_ROW),
    ("qb-up", "passing", "Quinn Up", 2022, "Alpha", 300, 45, "QB", NO_ROW),
    ("qb-low", "passing", "Lou Low", 2021, "Delta", 120, 12, "QB", NO_ROW),
    ("qb-low", "passing", "Lou Low", 2022, "Beta", 400, 40, "QB", NO_ROW),
    ("qb-stay", "passing", "Sam Stay", 2021, "Alpha", 300, 30, "QB", NO_ROW),
    ("qb-stay", "passing", "Sam Stay", 2022, "Alpha", 300, 60, "QB", NO_ROW),
    ("qb-chain", "passing", "Chase Chain", 2021, "Beta", 300, 30, "QB", NO_ROW),
    ("qb-chain", "passing", "Chase Chain", 2022, "Notre Dame", 300, 30, "QB", NO_ROW),
    ("qb-chain", "passing", "Chase Chain", 2023, "Pacific", 300, 30, "QB", NO_ROW),
    ("qb-pac", "passing", "Pat Pac", 2023, "Alpha", 260, 26, "QB", NO_ROW),
    ("qb-pac", "passing", "Pat Pac", 2024, "Pacific", 260, 26, "QB", NO_ROW),
    ("qb-gap", "passing", "Gus Gap", 2021, "Beta", 300, 30, "QB", NO_ROW),
    ("qb-gap", "passing", "Gus Gap", 2023, "Alpha", 300, 30, "QB", NO_ROW),
    ("qb-two", "passing", "Tom Two", 2021, "Beta", 200, 20, "QB", NO_ROW),
    ("qb-two", "passing", "Tom Two", 2021, "Gamma", 100, 10, "QB", NO_ROW),
    ("qb-two", "passing", "Tom Two", 2022, "Alpha", 300, 30, "QB", NO_ROW),
    ("qb-run", "rushing", "Ron Run", 2021, "Beta", 100, 10, "QB", NO_ROW),
    ("qb-run", "rushing", "Ron Run", 2022, "Alpha", 100, 10, "QB", NO_ROW),
    ("rb-name", "rushing", "Rob Name", 2021, "Gamma", 80, 8, "RB", NO_ROW),
    ("rb-name", "rushing", "Robert Name", 2022, "Alpha", 90, 9, NO_ROW, NO_ROW),
    ("rb-stats", "rushing", "Stu Stats", 2021, "Delta", 100, 10, NO_ROW, "RB"),
    ("rb-stats", "rushing", None, 2022, "Beta", 130, 13, NO_ROW, "RB"),  # name missing
    ("rb-nopos", "rushing", "Nate Nopos", 2021, "Beta", 80, 8, "?", NO_ROW),
    ("rb-nopos", "rushing", "Nate Nopos", 2022, "Alpha", 80, 8, NO_ROW, NO_ROW),
    ("rb-ghost", "rushing", "Gil Ghost", 2021, "Ghost", 100, 10, "RB", NO_ROW),
    ("rb-ghost", "rushing", "Gil Ghost", 2022, "Alpha", 100, 10, "RB", NO_ROW),
    ("rb-switch", "rushing", "Sid Switch", 2021, "Beta", 90, 9, "RB", NO_ROW),
    ("rb-switch", "rushing", "Sid Switch", 2022, "Alpha", 90, 9, "WR", NO_ROW),
    ("wr-ctx", "receiving", "Wes Wide", 2021, "Beta", 60, 6, "WR", NO_ROW),
    ("wr-ctx", "receiving", "Wes Wide", 2022, "Alpha", 60, 6, "WR", NO_ROW),
    # Delta 2022 has only this back, one rush short of the minimum.
    ("rb-thin", "rushing", "Theo Thin", 2022, "Delta", 74, 7, "RB", NO_ROW),
    # Changed position across a missed season.
    ("rb-gapswitch", "rushing", "Gabe Switch", 2021, "Beta", 100, 10, "QB", NO_ROW),
    ("rb-gapswitch", "rushing", "Gabe Switch", 2023, "Alpha", 100, 10, "RB", NO_ROW),
    # Duplicate rows that disagree: roster for one player, stats for the other.
    ("rb-dup", "rushing", "Dee Dup", 2021, "Gamma", 90, 9, "RB", NO_ROW),
    ("rb-dup", "rushing", "Dee Dup", 2022, "Beta", 90, 9, "RB", NO_ROW),
    ("rb-dupstats", "rushing", "Stan Dup", 2021, "Notre Dame", 90, 9, NO_ROW, "RB"),
    ("rb-dupstats", "rushing", "Stan Dup", 2022, "Gamma", 90, 9, NO_ROW, "RB"),
    # A position no role lists.
    ("rb-db", "rushing", "Dan Back", 2021, "Gamma", 80, 8, "DB", NO_ROW),
    ("rb-db", "rushing", "Dan Back", 2022, "Beta", 80, 8, "DB", NO_ROW),
    # Roster and stats disagree in one season.
    ("rb-cross", "rushing", "Cal Cross", 2021, "Notre Dame", 90, 9, "RB", "WR"),
    ("rb-cross", "rushing", "Cal Cross", 2022, "Pacific", 90, 9, "RB", NO_ROW),
    # Duplicate stats rows disagree; the roster position must not hide that.
    ("rb-dupcross", "rushing", "Cruz Cross", 2021, "Gamma", 90, 9, "RB", "RB"),
    ("rb-dupcross", "rushing", "Cruz Cross", 2022, "Pacific", 90, 9, "RB", NO_ROW),
    # Roster and stats agree.
    ("rb-agree", "rushing", "Abby Agree", 2021, "Gamma", 90, 9, "RB", "RB"),
    ("rb-agree", "rushing", "Abby Agree", 2022, "Alpha", 90, 9, "RB", "RB"),
)
# Repeats a row above (dlt does not constrain the merge key), then one person
# whose ID changed between schools.
EXTRA_ROSTER = (
    ("qb-up", "Quinn", "Up", "Alpha", 2022, "QB"),
    ("new-a", "Ned", "Newid", "Gamma", 2021, "WR"),
    ("new-b", "Ned", "Newid", "Beta", 2022, "WR"),
    ("rb-dup", "Dee", "Dup", "Beta", 2022, "WR"),
)
EXTRA_STATS = (
    (2022, "rb-dupstats", "Gamma", "WR"),
    (2021, "rb-dupcross", "Gamma", "WR"),
)
PORTAL = (
    (2022, "Quinn", "Up", "Beta", "Alpha"),
    (2022, "Ned", "Newid", "Gamma", "Beta"),
    (2022, "Wes", "Drawn", "Beta", None),
)
WEPA = (("qb-up", 2021, "Beta", 0.05), ("qb-up", 2022, "Alpha", 0.2))


def _insert(table, columns, rows, batch="fixture"):
    """INSERT text; every dlt table also gets its two bookkeeping columns."""

    def literal(value):
        if value is None:
            return "NULL"
        return str(value) if isinstance(value, (int, float)) else "'" + value + "'"

    dlt = not table.startswith("analytics.")
    values = []
    for index, row in enumerate(rows):
        cells = [literal(value) for value in row]
        if dlt:
            cells += ["'fixture'", f"'{batch}-{table}-{index}'"]
        values.append("(" + ", ".join(cells) + ")")
    names = [*columns, "_dlt_load_id", "_dlt_id"] if dlt else list(columns)
    return f"INSERT INTO {table} ({', '.join(names)}) VALUES\n" + ",\n".join(values) + ";\n"


def stint_sql(stints, extra_roster=(), extra_stats=(), batch="fixture"):
    """Play, roster and stats rows for one set of stints."""
    build = [
        (index, season, team, name, athlete, role, plays, epa, epa / plays, 0.5, 1, 100)
        for index, (athlete, role, name, season, team, plays, epa, *_) in enumerate(stints)
    ]
    roster = [
        (athlete, *name.split(), team, season, position)
        for athlete, _, name, season, team, _, _, position, _ in stints
        if position is not NO_ROW
    ]
    success = [
        (season, athlete, team, position)
        for athlete, _, _, season, team, _, _, _, position in stints
        if position is not NO_ROW
    ]
    tables = (
        (
            "analytics.player_game_epa_build",
            ("game_id", "season", "team", "player_name", "athlete_id", "play_category")
            + ("plays", "total_epa", "epa_per_play", "success_rate")
            + ("explosive_plays", "total_yards"),
            build,
        ),
        (
            "core.roster",
            ("id", "first_name", "last_name", "team", "year", '"position"'),
            [*roster, *extra_roster],
        ),
        (
            "stats.player_success_season",
            ("season", "id", "team", '"position"'),
            [*success, *extra_stats],
        ),
    )
    return "".join(_insert(table, columns, rows, batch) for table, columns, rows in tables if rows)


def fixture_sql():
    games = [
        (season * 10 + index, season, home, *TEAMS[home], away, *TEAMS[away])
        for season in range(2021, THROUGH + 1)
        for index, (home, away) in enumerate(MATCHUPS)
    ]
    wepa = [(season, athlete, athlete, team, value, 1) for athlete, season, team, value in WEPA]
    return "".join(
        (
            _insert(
                "core.games",
                ("id", "season", "home_team", "home_classification", "home_conference")
                + ("away_team", "away_classification", "away_conference"),
                games,
            ),
            stint_sql(STINTS, EXTRA_ROSTER, EXTRA_STATS),
            _insert(
                "recruiting.transfer_portal",
                ("season", "first_name", "last_name", "origin", "destination"),
                PORTAL,
            ),
            _insert(
                "metrics.wepa_players_passing",
                ("year", "id", "athlete_id", "team", "wepa", "plays"),
                wepa,
            ),
        )
    )


EXPECTED_PAIRS = {
    # athlete, from season: type, teams, levels, low, usable, high
    ("qb-chain", 2021): ("transfer", "Beta", "Notre Dame", "G5", "P4", True, True, True),
    ("qb-chain", 2022): ("transfer", "Notre Dame", "Pacific", "P4", "P4", True, True, True),
    ("qb-low", 2021): ("transfer", "Delta", "Beta", "FCS", "G5", True, False, False),
    ("qb-pac", 2023): ("transfer", "Alpha", "Pacific", "P4", "G5", True, True, True),
    ("qb-stay", 2021): ("stay", "Alpha", "Alpha", "P4", "P4", True, True, True),
    ("qb-up", 2021): ("transfer", "Beta", "Alpha", "G5", "P4", True, True, False),
    ("rb-agree", 2021): ("transfer", "Gamma", "Alpha", "G5", "P4", True, True, False),
    ("rb-ghost", 2021): ("transfer", "Ghost", "Alpha", "UNKNOWN", "P4", False, False, False),
    ("rb-name", 2021): ("transfer", "Gamma", "Alpha", "G5", "P4", True, True, False),
    ("rb-stats", 2021): ("transfer", "Delta", "Beta", "FCS", "G5", True, True, False),
    ("wr-ctx", 2021): ("transfer", "Beta", "Alpha", "G5", "P4", True, True, False),
}

# low, usable, high, players, with WEPA, stayers, recent, verdict
EXPECTED_POSITIONS = {
    "QB": (5, 4, 3, 3, 1, 1, 2, "STOP"),
    "RB": (3, 3, 0, 3, 0, 0, 0, "STOP"),
    "WR_TE": (1, 1, 0, 1, 0, 0, 0, "CONTEXT"),
}

# observed, out of, status
EXPECTED_CHECKS = {
    "same_id_after_transfer": (1, 2, "review"),
    "on_both_rosters": (5, 7, "review"),
    "name_changed": (2, 7, "review"),  # one name differs, one is missing
    "same_route_max": (5, None, "ok"),  # Beta to Alpha 2022, every role
    "unknown_position": (1, 9, "review"),
    # rb-switch, rb-dup, rb-dupstats, rb-db, rb-cross, rb-dupcross
    "dropped_for_position": (6, 16, "info"),
    "unknown_level": (1, 8, "review"),
    "fewest_p4_teams": (0, None, "review"),  # no games before 2021
    "most_p4_teams": (3, None, "review"),
    "fcs_team_seasons_with_epa": (1, 4, "review"),
    "two_teams_in_one_season": (1, 42, "info"),
    "moves_with_a_missed_season": (1, None, "info"),
    "last_season_in_mart": (2024, None, "ok"),
}


@pytest.fixture
def empty_db(warehouse_db):  # noqa: F811
    conn, _ = warehouse_db
    manifest = load_manifest(ROOT / "src/schemas/warehouse-manifest.json", ROOT)
    apply_manifest(conn, manifest, mode="bootstrap")
    return conn


def load(conn, sql):
    query(conn, sql)
    for mart in ("player_game_epa", "player_season_epa", "player_wepa_season"):
        query(conn, f"REFRESH MATERIALIZED VIEW marts.{mart}")


@pytest.fixture
def seeded_db(empty_db):
    load(empty_db, fixture_sql())
    return empty_db


def records(conn, action, through_season=THROUGH):
    with conn.cursor() as cur:
        cur.execute(transfer_pairs.render(action, through_season))
        names = [column[0] for column in cur.description]
        rows = [dict(zip(names, row, strict=True)) for row in cur.fetchall()]
    conn.rollback()
    return rows


def check_pairs(rows):
    keys = ("pair_type", "from_team", "to_team", "from_level", "to_level")
    keys += ("usable_low", "usable", "usable_high")
    assert len(rows) == len(EXPECTED_PAIRS)  # the duplicate roster row adds nothing
    found = {(r["athlete_id"], r["from_season"]): tuple(r[key] for key in keys) for r in rows}
    assert found == EXPECTED_PAIRS

    by_athlete = {row["athlete_id"]: row for row in rows}
    up = by_athlete["qb-up"]
    assert (up["from_plays"], up["to_plays"]) == (200, 300)
    assert (float(up["from_epa_per_play"]), float(up["to_epa_per_play"])) == (0.1, 0.15)
    assert (up["from_wepa"], up["to_wepa"]) == (0.05, 0.2)
    assert (up["names_match"], up["on_both_rosters"]) == (True, True)
    renamed = by_athlete["rb-name"]
    assert (renamed["names_match"], renamed["on_both_rosters"]) == (False, False)
    assert renamed["from_wepa"] is None  # unavailable stays NULL
    assert by_athlete["rb-stats"]["names_match"] is None


def check_readiness(rows):
    keys = ("transfers_low", "usable_transfers", "transfers_high", "distinct_players")
    keys += ("usable_with_wepa", "usable_stayers", "recent_transfers", "verdict")
    positions = {
        r["position_group"]: tuple(r[key] for key in keys)
        for r in rows
        if r["section"] == "1 position"
    }
    assert positions == EXPECTED_POSITIONS

    moves = {
        (r["position_group"], r["detail"]): (r["usable_transfers"], r["verdict"])
        for r in rows
        if r["section"] == "2 level move"
    }
    assert moves == {
        ("QB", "FCS to G5"): (0, "THIN"),
        ("QB", "G5 to P4"): (2, "THIN"),
        ("QB", "P4 to G5"): (1, "THIN"),
        ("QB", "P4 to P4"): (1, "THIN"),
        ("RB", "FCS to G5"): (1, "THIN"),
        ("RB", "G5 to P4"): (2, "THIN"),
        ("RB", "UNKNOWN to P4"): (0, "THIN"),
        ("WR_TE", "G5 to P4"): (1, "THIN"),
    }
    seasons = {
        r["detail"]: r["usable_transfers"]
        for r in rows
        if r["section"] == "3 arrival season" and r["position_group"] == "QB"
    }
    assert seasons == {"2022": 2, "2023": 1, "2024": 1}
    [program] = [r for r in rows if r["section"] == "4 program"]
    assert (program["usable_transfers"], program["distinct_players"]) == (7, 6)
    assert (program["teams_ready"], program["verdict"]) == (0, "STOP")


def check_checks(rows):
    found = {r["check_name"]: (r["observed"], r["out_of"], r["status"]) for r in rows}
    assert found == EXPECTED_CHECKS
    shares = {r["check_name"]: r["share"] for r in rows}
    assert float(shares["same_id_after_transfer"]) == 0.5
    assert shares["same_route_max"] is None


def verdicts(rows):
    return {
        r["position_group"]: r["verdict"]
        for r in rows
        if r["section"] in ("1 position", "4 program")
    }


def test_pairs_readiness_and_checks(seeded_db):
    check_pairs(records(seeded_db, "pairs"))
    check_readiness(records(seeded_db, "readiness"))
    check_checks(records(seeded_db, "checks"))


# Two more P4 to P4 quarterbacks, so a sideways move outnumbers the best upward one.
SIDEWAYS = tuple(
    (athlete, "passing", name, season, team, 200, 20, "QB", NO_ROW)
    for athlete, name in (("qb-side-a", "Abe Side"), ("qb-side-b", "Ben Side"))
    for season, team in ((2021, "Alpha"), (2022, "Notre Dame"))
)
# Each limit set to exactly what those quarterbacks reach.
MET_LIMITS = {
    "MIN_POSITION_TRANSFERS": 6,
    "MIN_MOVE_TRANSFERS": 2,  # G5 to P4; P4 to P4 has 3
    "MIN_RECENT_TRANSFERS": 2,
    "MIN_TEAM_MOVES": 3,
    "MIN_PROGRAM_TEAMS": 3,
}


def test_go_needs_every_condition(seeded_db, monkeypatch):
    load(seeded_db, stint_sql(SIDEWAYS, batch="sideways"))
    for name, value in MET_LIMITS.items():
        monkeypatch.setattr(transfer_pairs, name, value)
    met = {"QB": "GO", "RB": "STOP", "WR_TE": "CONTEXT", "QB+RB": "GO"}
    assert verdicts(records(seeded_db, "readiness")) == met

    stops = {
        "MIN_POSITION_TRANSFERS": "QB",
        "MIN_MOVE_TRANSFERS": "QB",
        "MIN_RECENT_TRANSFERS": "QB",
        "MIN_TEAM_MOVES": "QB+RB",
        "MIN_PROGRAM_TEAMS": "QB+RB",
    }
    for name, stopped in stops.items():
        with monkeypatch.context() as patch:
            patch.setattr(transfer_pairs, name, MET_LIMITS[name] + 1)
            found = verdicts(records(seeded_db, "readiness"))
        assert found == {**met, stopped: "STOP"}, name


def test_pairs_without_a_usable_transfer_stop(empty_db):
    stayer = tuple(
        ("qb-only", "passing", "Only Stay", season, "Alpha", 300, 30, "QB", NO_ROW)
        for season in (2021, 2022)
    )
    load(empty_db, stint_sql(stayer))

    assert verdicts(records(empty_db, "readiness")) == {
        "QB": "STOP",
        "RB": "UNTESTABLE",
        "WR_TE": "UNTESTABLE",
        "QB+RB": "STOP",
    }


def test_renamed_school_needs_review(seeded_db):
    # Six players change "school" together; only one has enough plays to count.
    squad = (("passing", "QB", 200), ("rushing", "RB", 30), ("rushing", "RB", 25))
    squad += (("receiving", "WR", 40), ("receiving", "WR", 22), ("receiving", "TE", 20))
    stints = tuple(
        (f"ren-{index}", role, "Same Player", season, team, plays, 2, position, NO_ROW)
        for index, (role, position, plays) in enumerate(squad)
        for season, team in ((2021, "Old State"), (2022, "New State"))
    )
    load(seeded_db, stint_sql(stints, batch="renamed"))

    checks = {r["check_name"]: r for r in records(seeded_db, "checks")}
    route = checks["same_route_max"]
    assert (route["observed"], route["status"]) == (6, "review")


def test_mart_behind_the_through_season_needs_review(seeded_db):
    checks = {r["check_name"]: r for r in records(seeded_db, "checks", THROUGH + 1)}
    last = checks["last_season_in_mart"]

    assert (last["observed"], last["status"]) == (THROUGH, "review")


def test_empty_sources_are_untestable_not_a_stop(empty_db):
    assert records(empty_db, "pairs") == []
    assert verdicts(records(empty_db, "readiness")) == {
        "QB": "UNTESTABLE",
        "RB": "UNTESTABLE",
        "WR_TE": "UNTESTABLE",
        "QB+RB": "UNTESTABLE",
    }
    statuses = {r["check_name"]: r["status"] for r in records(empty_db, "checks")}
    assert statuses.pop("moves_with_a_missed_season") == "info"  # a real count of zero
    assert set(statuses.values()) == {"untestable"}


def test_cli_reads_the_database_and_cannot_write(seeded_db, monkeypatch, capsys):
    for name in ("PGDATABASE", "PGHOST", "PGHOSTADDR", "PGPASSFILE", "PGPASSWORD"):
        monkeypatch.delenv(name, raising=False)
    for name in ("PGPORT", "PGSERVICE", "PGSERVICEFILE", "PGUSER"):
        monkeypatch.delenv(name, raising=False)
    base = urlsplit(os.environ["F06_TEST_DB_URL"])
    url = base._replace(path="/" + seeded_db.info.dbname).geturl()
    monkeypatch.setenv("WAREHOUSE_DB_URL", url)

    assert transfer_pairs.main(["readiness", "--through-season", str(THROUGH)]) == 0
    rows = list(csv.DictReader(io.StringIO(capsys.readouterr().out)))
    assert [r["verdict"] for r in rows if r["section"] == "1 position"] == [
        "STOP",
        "STOP",
        "CONTEXT",
    ]

    conn = transfer_pairs.connect_database(url)
    try:
        with pytest.raises(errors.ReadOnlySqlTransaction):
            transfer_pairs.fetch(conn, "CREATE TABLE public.should_not_exist (id int)")
    finally:
        conn.close()
