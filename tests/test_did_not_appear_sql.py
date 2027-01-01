"""scripts/did_not_appear.py against the managed warehouse on disposable Postgres.

Runs only on the loopback cluster selected by F06_TEST_DB_URL. Rows go into the
source tables the queries read, so they meet the same column types as production.
"""

import csv
import io
import os
from collections import Counter
from datetime import UTC, date, datetime, timedelta
from itertools import count
from pathlib import Path
from typing import NamedTuple
from urllib.parse import urlsplit

import pytest
from psycopg2 import errors
from psycopg2.extras import execute_values

from scripts import did_not_appear
from scripts.warehouse_migrations import apply_manifest, load_manifest
from tests.test_warehouse_migrations_sql import query, warehouse_db  # noqa: F401

ROOT = Path(__file__).resolve().parents[1]
KICKOFF = datetime(2023, 9, 2, 17, tzinfo=UTC)
LATER_COLUMNS = ("later_return_game_id", "later_return_led", "full_season_usage_pass")


class Game(NamedTuple):
    """One team game. qbs maps a quarterback's name to his dropbacks."""

    qbs: dict[str, int]
    margin: int = 7
    sources: tuple[str, ...] = ("play_stats", "box_score")
    season_type: str = "regular"
    week: int | None = None  # defaults to the game number
    day: int | None = None  # days after September 2; defaults to weekly games
    rushed: tuple[str, ...] = ()  # quarterbacks with one rush and no dropback
    espn: tuple[str, ...] = ()  # seen only by ESPN
    success: tuple[str, ...] = ()  # seen only in the success-rate rows
    away: bool = False  # the assessed team is the visitor
    hours: int = 0  # hours after the usual 17:00 UTC kickoff
    spelled: tuple[tuple[str, str], ...] = ()  # (name, how this game's sources spell it)


SEASON = 2023
OPPONENT = "Filler State"  # FCS, so it is never assessed

SCENARIOS = {
    # Bye in week 4, one missed game, then a return.
    "Steady": [
        *[Game({"Stan Steady": 30})] * 3,
        Game({"Stan Steady": 30}, week=5, day=28),
        Game({"Stan Steady": 30}, week=6, day=35),
        Game({"Ben Steady": 30}, week=7, day=42),
        Game({"Stan Steady": 30}, week=8, day=49),
    ],
    "Season End": [*[Game({"Sam End": 30})] * 3, *[Game({"Bob End": 30})] * 4],
    # Leaves game 4 early, then misses game 5.
    "Early Exit": [
        *[Game({"Cameron Exit": 30})] * 3,
        Game({"Cameron Exit": 5, "Bill Exit": 30}),
        Game({"Bill Exit": 30}),
    ],
    "Backup": [Game({"Abe Backup": 30, "Bo Backup": 3}), *[Game({"Abe Backup": 30})] * 4],
    "Fill In": [
        *[Game({"Al Fill": 30})] * 3,
        *[Game({"Bo Fill": 30})] * 2,
        Game({"Al Fill": 30}),
    ],
    # Loses the job, mops up for four games, then does not play.
    "Benched": [
        *[Game({"Ace Bench": 30})] * 3,
        *[Game({"New Bench": 30, "Ace Bench": 3})] * 4,
        Game({"New Bench": 30}),
    ],
    "Big Win": [*[Game({"Wes Win": 30})] * 3, Game({"Bo Win": 30}, margin=35)],
    "Big Loss": [*[Game({"Lou Loss": 30})] * 3, Game({"Bo Loss": 30}, margin=-35)],
    # Two playoff games that share week 1.
    "Bowl": [
        *[Game({"Opie Out": 30})] * 4,
        Game({"Bo Out": 30}, season_type="postseason", week=1, day=110),
        Game({"Bo Out": 30}, season_type="postseason", week=1, day=121),
    ],
    "No Data": [
        *[Game({"Gil Gap": 30})] * 3,
        Game({}, sources=()),
        Game({"Gil Gap": 30}),
    ],
    "One Source": [
        *[Game({"Olly One": 30})] * 3,
        Game({"Bo One": 30}, sources=("play_stats",)),
    ],
    "Box Only": [
        *[Game({"Xavi Box": 30}, sources=("box_score",))] * 3,
        Game({"Bo Box": 30}, sources=("box_score",)),
    ],
    "Seen Elsewhere": [
        *[Game({"Ed Seen": 30})] * 3,
        Game({"Bo Seen": 30}, espn=("Ed Seen",)),
        Game({"Bo Seen": 30}, success=("Ed Seen",)),
        Game({"Bo Seen": 30}, rushed=("Ed Seen",)),
    ],
    "Two Starts": [*[Game({"Tim Two": 30})] * 2, Game({"Bo Two": 30})],
    "One Start": [Game({"Uno One": 30}), Game({"Bo Uno": 30})],
    "Rotation": [*[Game({"Ray Rot": 18, "Roy Rot": 14})] * 4, Game({"Ray Rot": 30})],
    # Marv Moved rushes once for New Home on the day of game 5.
    "Moved": [*[Game({"Marv Moved": 30})] * 3, *[Game({"Bo Moved": 30})] * 3],
    "New Home": [
        *[Game({"Nat Home": 30})] * 4,
        Game({"Nat Home": 30}, rushed=("Marv Moved",)),
        Game({"Nat Home": 30}),
    ],
    # Al Arrived has a play for Old Home before ever playing for Arrived.
    "Old Home": [
        Game({"Otto Old": 30}, day=-7, rushed=("Al Arrived",)),
        Game({"Otto Old": 30}),
    ],
    "Arrived": [*[Game({"Al Arrived": 30})] * 3, Game({"Bo Arrived": 30})],
    # Game 5 spells the name differently.
    "Renamed": [
        *[Game({"Nate Name": 30})] * 3,
        Game({"Bo Name": 30}),
        Game({"Nate Name": 30}, spelled=(("Nate Name", "Nathaniel Name"),)),
    ],
    # Led twice with 55% of the dropbacks, so only the two sources score a point.
    "Split": [*[Game({"Hal Split": 22, "Ian Split": 18})] * 2, Game({"Ian Split": 30})],
    # Always the visitor. Game 4 kicks off at 00:00 UTC, the evening before in US Eastern.
    "Road": [
        *[Game({"Rex Road": 30}, away=True)] * 3,
        Game({"Bo Road": 30}, margin=35, away=True, day=29, hours=7),
    ],
}

# team, player, game number: confidence, games missed in a row
EXPECTED_FLAGS = {
    ("Steady", "Stan Steady", 6): ("high", 1),
    ("Season End", "Sam End", 4): ("high", 1),
    ("Season End", "Sam End", 5): ("high", 2),
    ("Season End", "Sam End", 6): ("high", 3),
    ("Season End", "Sam End", 7): ("high", 4),
    ("Early Exit", "Cameron Exit", 5): ("high", 1),
    ("Fill In", "Al Fill", 4): ("high", 1),
    ("Fill In", "Al Fill", 5): ("high", 2),
    ("Fill In", "Bo Fill", 6): ("low", 1),
    ("Big Win", "Wes Win", 4): ("medium", 1),
    ("Big Loss", "Lou Loss", 4): ("high", 1),
    ("Bowl", "Opie Out", 5): ("high", 1),
    ("Bowl", "Opie Out", 6): ("high", 2),
    ("One Source", "Olly One", 4): ("medium", 1),
    ("Box Only", "Xavi Box", 4): ("medium", 1),
    ("Two Starts", "Tim Two", 3): ("medium", 1),
    ("Moved", "Marv Moved", 4): ("high", 1),
    ("Arrived", "Al Arrived", 4): ("high", 1),
    ("Renamed", "Nate Name", 4): ("high", 1),
    ("Split", "Hal Split", 3): ("low", 1),
    ("Road", "Rex Road", 4): ("medium", 1),
}


def _quarterback_ids():
    """One numeric string ID per name, in order of first use."""
    ids = {}
    for games in SCENARIOS.values():
        for game in games:
            for name in (*game.qbs, *game.rushed, *game.espn, *game.success):
                ids.setdefault(name, str(5001 + len(ids)))
    return ids


QB_IDS = _quarterback_ids()


def _home_teams():
    """The team whose roster lists each quarterback: the first that gave him dropbacks."""
    homes = {}
    for team, games in SCENARIOS.items():
        for game in games:
            for name in game.qbs:
                homes.setdefault(name, team)
    return homes


def fixture_rows():
    """Rows per table, games first."""
    rows = {}
    serial = count(1)

    def add(table, **values):
        values.setdefault("_dlt_id", f"row-{next(serial)}")
        rows.setdefault(table, []).append(values)
        return values.get("_dlt_id")

    def loaded(table, **values):
        return add(table, _dlt_load_id="fixture", **values)

    def child(table, root, parent, **values):
        return add(table, _dlt_root_id=root, _dlt_parent_id=parent, _dlt_list_idx=0, **values)

    def play(game_id, team, athlete_id, name, stat_type):
        loaded(
            "stats.play_stats",
            game_id=game_id,
            season=SEASON,
            team=team,
            play_id=str(next(serial)),
            athlete_id=athlete_id,
            athlete_name=name,
            stat_type=stat_type,
            stat=1,
        )

    def box_score(game_id, team, categories):
        root = loaded("core.game_player_stats", id=game_id)
        teams = "core.game_player_stats__teams"
        team_row = child(teams, root, root, team=team)
        for category, stat_type, athletes in categories:
            category_row = child(f"{teams}__categories", root, team_row, name=category)
            type_row = child(f"{teams}__categories__types", root, category_row, name=stat_type)
            for athlete_id, name, stat in athletes:
                child(
                    f"{teams}__categories__types__athletes",
                    root,
                    type_row,
                    id=athlete_id,
                    name=name,
                    stat=stat,
                )

    for t, (team, games) in enumerate(SCENARIOS.items(), start=1):
        fillers = [(str(t * 1000 + 90000 + i), f"Filler {i}") for i in range(1, 6)]
        for n, game in enumerate(games, start=1):
            game_id = t * 100 + n
            day = 7 * (n - 1) if game.day is None else game.day
            us, them = ("away", "home") if game.away else ("home", "away")
            sides = {
                f"{us}_team": team,
                f"{us}_conference": "Big Ten",
                f"{us}_classification": "fbs",
                f"{us}_points": 50 + game.margin,
                f"{them}_team": OPPONENT,
                f"{them}_conference": None,
                f"{them}_classification": "fcs",
                f"{them}_points": 50,
            }
            loaded(
                "core.games",
                id=game_id,
                season=SEASON,
                week=n if game.week is None else game.week,
                season_type=game.season_type,
                start_date=KICKOFF + timedelta(days=day, hours=game.hours),
                completed=True,
                **sides,
            )
            spelled = dict(game.spelled)
            if "play_stats" in game.sources:
                for name, dropbacks in game.qbs.items():
                    for _ in range(dropbacks):
                        play(game_id, team, QB_IDS[name], spelled.get(name, name), "Completion")
                for _ in range(30):
                    play(game_id, team, *fillers[0], "Rush")
                for name in game.rushed:
                    play(game_id, team, QB_IDS[name], name, "Rush")
            if "box_score" in game.sources:
                passing = [
                    (QB_IDS[qb], spelled.get(qb, qb), f"{d // 2}/{d}") for qb, d in game.qbs.items()
                ]
                rushing = [(athlete_id, name, "6") for athlete_id, name in fillers]
                rushing += [(QB_IDS[name], name, "1") for name in game.rushed]
                box_score(
                    game_id,
                    team,
                    (("passing", "C/ATT", passing), ("rushing", "CAR", rushing)),
                )
            for name in game.espn:
                loaded(
                    "stats.espn_play_participants",
                    season=SEASON,
                    game_id=game_id,
                    play_id=next(serial),
                    rusher_player_id=int(QB_IDS[name]),
                )
            for name in game.success:
                loaded(
                    "stats.player_success_game",
                    season=SEASON,
                    game_id=game_id,
                    id=QB_IDS[name],
                    team=team,
                    rushing__plays=1,
                )

    for name, team in _home_teams().items():
        first, last = name.split()
        loaded(
            "core.roster",
            id=QB_IDS[name],
            first_name=first,
            last_name=last,
            team=team,
            year=SEASON,
            position="QB",
        )
    loaded(
        "stats.player_usage",
        season=SEASON,
        id=QB_IDS["Sam End"],
        name="Sam End",
        team="Season End",
        usage__pass__v_double=0.4,
    )
    # A team row, not a person: it would lead the game if it were counted.
    season_end = list(SCENARIOS).index("Season End") + 1
    for _ in range(40):
        play(season_end * 100 + 5, "Season End", "-5", "Team", "Sack Taken")
    return rows


def insert(conn, rows):
    with conn.cursor() as cur:
        for table, records_ in rows.items():
            columns = list(records_[0])
            names = ", ".join(f'"{column}"' for column in columns)
            values = [tuple(record[column] for column in columns) for record in records_]
            execute_values(cur, f"INSERT INTO {table} ({names}) VALUES %s", values)
    conn.commit()


@pytest.fixture
def empty_db(warehouse_db):  # noqa: F811
    conn, _ = warehouse_db
    manifest = load_manifest(ROOT / "src/schemas/warehouse-manifest.json", ROOT)
    apply_manifest(conn, manifest, mode="bootstrap")
    query(conn, "REFRESH MATERIALIZED VIEW marts.player_usage")
    return conn


@pytest.fixture
def seeded_db(empty_db):
    insert(empty_db, fixture_rows())
    query(empty_db, "REFRESH MATERIALIZED VIEW marts.player_usage")
    return empty_db


def records(conn, action, reports=None):
    with conn.cursor() as cur:
        cur.execute(did_not_appear.render(action, SEASON, reports))
        names = [column[0] for column in cur.description]
        rows = [dict(zip(names, row, strict=True)) for row in cur.fetchall()]
    conn.rollback()
    return rows


def summary(rows):
    return {r["check_name"]: (r["observed"], r["out_of"], r["status"]) for r in rows}


def by_key(rows):
    return {(r["team"], r["player_name"], r["game_id"] % 100): r for r in rows}


def test_flags_for_every_scenario(seeded_db):
    rows = records(seeded_db, "flags")
    flags = by_key(rows)

    assert len(rows) == len(flags)
    assert {
        key: (row["confidence"], row["games_missed_in_a_row"]) for key, row in flags.items()
    } == EXPECTED_FLAGS
    assert {row["finding"] for row in rows} == {"did not appear"}

    steady = flags[("Steady", "Stan Steady", 6)]
    assert steady["later_return_game_id"] % 100 == 7
    assert steady["later_return_led"] is True
    assert (steady["led_by_name"], steady["week"]) == ("Ben Steady", 7)

    ended = [row for key, row in flags.items() if key[0] == "Season End"]
    assert {row["later_return_game_id"] for row in ended} == {None}
    assert {float(row["full_season_usage_pass"]) for row in ended} == {0.4}

    early = flags[("Early Exit", "Cameron Exit", 5)]
    assert (float(early["window_share"]), early["window_led"]) == (0.76, 3)  # 95 of 125

    assert flags[("Fill In", "Bo Fill", 6)]["starter_returned"] is True
    assert flags[("Big Win", "Wes Win", 4)]["blowout_win"] is True
    assert flags[("Big Loss", "Lou Loss", 4)]["blowout_win"] is False
    assert [flags[("Bowl", "Opie Out", n)]["week_index"] for n in (5, 6)] == [101, 101]
    assert flags[("One Source", "Olly One", 4)]["box_covers"] is False
    assert flags[("Box Only", "Xavi Box", 4)]["play_stats_cover"] is False

    renamed = flags[("Renamed", "Nate Name", 4)]
    assert renamed["later_return_game_id"] % 100 == 5

    split = flags[("Split", "Hal Split", 3)]
    assert (split["confidence_points"], split["starter_returned"]) == (1, False)
    assert float(split["window_share"]) == 0.55

    road = flags[("Road", "Rex Road", 4)]
    assert road["game_date"] == date(2023, 10, 1)  # kickoff is 2023-10-02 00:00 UTC
    assert (road["opponent"], road["conference"]) == (OPPONENT, "Big Ten")
    assert (road["team_margin"], road["blowout_win"]) == (35, True)


def test_flags_do_not_use_later_games(seeded_db):
    cutoff = date(2023, 9, 24)  # game 4 is normally September 23

    def up_to_cutoff():
        return [
            {name: value for name, value in row.items() if name not in LATER_COLUMNS}
            for row in records(seeded_db, "flags")
            if row["game_date"] <= cutoff
        ]

    full_season = up_to_cutoff()
    query(seeded_db, "UPDATE core.games SET completed = false WHERE start_date > %s", (cutoff,))

    assert full_season
    assert up_to_cutoff() == full_season


def test_checks(seeded_db):
    checks = summary(records(seeded_db, "checks"))
    games = sum(len(team_games) for team_games in SCENARIOS.values())
    levels = Counter(confidence for confidence, _ in EXPECTED_FLAGS.values())

    assert checks["fbs_games_without_kickoff"] == (0, None, "ok")
    assert checks["fbs_teams"][0] == len(SCENARIOS)
    assert checks["team_games_assessable"] == (games - 1, games, "ok")
    observed, out_of, status = checks["leaders_in_box_score"]
    assert (observed, status) == (out_of, "ok")
    for level in ("high", "medium", "low"):
        assert checks[f"{level}_confidence_flags"][0] == levels[level], level
    assert checks["regulars_in_player_usage"][2] == "review"  # usage is loaded for one player


REPORT_CSV = """game_date,team,player_name,status
2023-09-23,Season End,Sam End,out
2023-10-14,Steady,,none_listed
2023-09-30,Early Exit,Cam Exit,questionable
2023-09-16,Backup,Bo Backup,out
2023-09-16,Backup,Nobody Here,out
2023-09-16,Steady,Stan Steady,out
2023-09-23,No Data,Gil Gap,out
2023-09-30,No Such Team,Ann Other,out
"""


def transcribed(tmp_path, text):
    path = tmp_path / "reports.csv"
    path.write_text(text, encoding="utf-8")
    return did_not_appear.load_reports(path, SEASON)


def report_outcomes(rows):
    return {(r["team"], r["player_name"]): r["outcome"] for r in rows if r["side"] == "report"}


def test_agreement_with_transcribed_reports(seeded_db, tmp_path):
    reports = transcribed(tmp_path, REPORT_CSV)
    detail = records(seeded_db, "agreement-detail", reports)

    assert report_outcomes(detail) == {
        ("Season End", "Sam End"): "flagged",
        ("Steady", None): "reviewed",
        ("Early Exit", "Cam Exit"): "flagged",  # matched by initial and last name
        ("Backup", "Bo Backup"): "not_a_regular",
        ("Backup", "Nobody Here"): "name_not_found",
        ("Steady", "Stan Steady"): "regular_but_appeared",
        ("No Data", "Gil Gap"): "game_not_assessable",
        ("No Such Team", "Ann Other"): "game_not_found",
    }
    assert {r["player_name"]: r["outcome"] for r in detail if r["side"] == "flag"} == {
        "Sam End": "listed_out",
        "Cameron Exit": "listed_other",
        "Stan Steady": "not_listed",
    }

    checks = summary(records(seeded_db, "agreement", reports))
    expected = {
        "report_rows_to_fix": (2, None, "review"),
        "team_games_reviewed": (6, None, "info"),
        "high_listed_out": (1, 3, "too few"),
        "high_listed_at_all": (2, 3, "info"),
        "medium_listed_out": (0, 0, "untestable"),
        "low_listed_out": (0, 0, "untestable"),
        "out_but_appeared": (1, 2, "review"),
        "out_not_a_regular": (1, 6, "info"),
        "out_not_assessable": (1, 6, "info"),
    }
    assert {name: checks[name] for name in expected} == expected

    add_quarterback(seeded_db, "5999", "Brad", "Backup", "Backup")
    ambiguous = transcribed(
        tmp_path, "game_date,team,player_name,status\n2023-09-16,Backup,B Backup,out\n"
    )

    detail = records(seeded_db, "agreement-detail", ambiguous)
    assert report_outcomes(detail) == {("Backup", "B Backup"): "name_ambiguous"}


def add_quarterback(conn, athlete_id, first_name, last_name, team):
    insert(
        conn,
        {
            "core.roster": [
                {
                    "id": athlete_id,
                    "first_name": first_name,
                    "last_name": last_name,
                    "team": team,
                    "year": SEASON,
                    "position": "QB",
                    "_dlt_load_id": "fixture",
                    "_dlt_id": f"row-roster-{athlete_id}",
                }
            ]
        },
    )


def test_report_names_match_whole_words(seeded_db, tmp_path):
    add_quarterback(seeded_db, "5998", "JR", "Passer", "Backup")
    reports = transcribed(
        tmp_path,
        "game_date,team,player_name,status\n"
        "2023-09-23,Season End,S Bend,out\n"  # ends in "end", Sam End's last name
        "2023-09-16,Steady,Steady,out\n"  # starts and ends like Stan Steady
        "2023-09-23,Season End,S. End Jr.,out\n"
        "2023-09-16,Backup,J Passer,out\n"
        "2023-09-16,Backup,JR Passer,probable\n",
    )

    detail = records(seeded_db, "agreement-detail", reports)

    assert report_outcomes(detail) == {
        ("Season End", "S Bend"): "name_not_found",
        ("Steady", "Steady"): "name_not_found",
        ("Season End", "S. End Jr."): "flagged",
        ("Backup", "J Passer"): "not_a_regular",
        ("Backup", "JR Passer"): "not_a_regular",
    }
    assert {r["athlete_id"] for r in detail if r["team"] == "Backup"} == {"5998"}


def test_ambiguous_name_takes_no_confidence(seeded_db, tmp_path):
    add_quarterback(seeded_db, "5999", "Sid", "End", "Season End")
    assert QB_IDS["Sam End"] < "5999"  # the flagged player sorts first
    reports = transcribed(
        tmp_path, "game_date,team,player_name,status\n2023-09-23,Season End,S End,out\n"
    )

    detail = records(seeded_db, "agreement-detail", reports)

    (report,) = [r for r in detail if r["side"] == "report"]
    assert (report["outcome"], report["athlete_id"], report["confidence"]) == (
        "name_ambiguous",
        None,
        None,
    )
    assert [r["outcome"] for r in detail if r["side"] == "flag"] == ["not_listed"]


def test_report_with_no_player_listed(seeded_db, tmp_path):
    reports = transcribed(
        tmp_path, "game_date,team,player_name,status\n2023-09-23,Season End,,none_listed\n"
    )

    detail = records(seeded_db, "agreement-detail", reports)
    assert report_outcomes(detail) == {("Season End", None): "reviewed"}
    assert [(r["player_name"], r["outcome"]) for r in detail if r["side"] == "flag"] == [
        ("Sam End", "not_listed")
    ]

    checks = summary(records(seeded_db, "agreement", reports))
    assert checks["report_rows_to_fix"] == (0, None, "ok")
    assert checks["team_games_reviewed"] == (1, None, "info")


def test_missing_kickoffs_count_only_scored_games(empty_db):
    game = {
        "season": SEASON,
        "week": 1,
        "season_type": "regular",
        "start_date": None,
        "completed": True,
        "home_team": "Example State",
        "home_classification": "fbs",
        "away_team": OPPONENT,
        "away_classification": "fcs",
        "_dlt_load_id": "fixture",
    }
    insert(
        empty_db,
        {
            "core.games": [
                {**game, "id": 1, "home_points": 7, "away_points": 3, "_dlt_id": "row-scored"},
                {**game, "id": 2, "home_points": None, "away_points": None, "_dlt_id": "row-none"},
            ]
        },
    )

    checks = summary(records(empty_db, "checks"))

    assert checks["fbs_games_without_kickoff"] == (1, None, "review")


def test_reports_lists_the_archive(empty_db):
    with empty_db.cursor() as cur:
        execute_values(
            cur,
            "INSERT INTO raw.availability_reports "
            "(sha256, conference, source_url, report_hint, report_date, pdf) VALUES %s",
            [
                ("a", "B1G", "https://example.test/bowls.pdf", "Bowls", "2024-01-01", b"%PDF-a"),
                ("b", "B1G", "https://example.test/week.pdf", "Week 5", None, b"%PDF-bb"),
            ],
        )
    empty_db.commit()

    dated, undated = records(empty_db, "reports")

    assert (dated["report_hint"], dated["season"], dated["is_requested_season"]) == (
        "Bowls",
        2023,
        True,
    )
    assert (undated["season"], undated["is_requested_season"]) == (None, False)
    assert (dated["pdf_bytes"], undated["pdf_bytes"]) == (6, 7)
    assert "pdf" not in dated
    assert not any(isinstance(value, (bytes, memoryview)) for value in dated.values())


def test_empty_sources_are_untestable(empty_db):
    assert records(empty_db, "flags") == []
    checks = summary(records(empty_db, "checks"))

    for name in ("team_games_assessable", "leaders_in_box_score", "high_confidence_flags"):
        assert checks[name][2] == "untestable", name


def test_cli_reads_the_database_and_cannot_write(seeded_db, monkeypatch, capsys):
    for name in ("PGDATABASE", "PGHOST", "PGHOSTADDR", "PGPASSFILE", "PGPASSWORD"):
        monkeypatch.delenv(name, raising=False)
    for name in ("PGPORT", "PGSERVICE", "PGSERVICEFILE", "PGUSER"):
        monkeypatch.delenv(name, raising=False)
    base = urlsplit(os.environ["F06_TEST_DB_URL"])
    url = base._replace(path="/" + seeded_db.info.dbname).geturl()
    monkeypatch.setenv("WAREHOUSE_DB_URL", url)

    assert did_not_appear.main(["flags"]) == 0
    rows = list(csv.DictReader(io.StringIO(capsys.readouterr().out)))
    assert len(rows) == len(EXPECTED_FLAGS)
    assert {row["finding"] for row in rows} == {"did not appear"}

    conn = did_not_appear.connect_database(url)
    try:
        with pytest.raises(errors.ReadOnlySqlTransaction):
            did_not_appear.fetch(conn, "CREATE TABLE public.should_not_exist (id int)")
    finally:
        conn.close()
