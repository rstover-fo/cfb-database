"""The current-season arm of marts.player_game_epa names players with a window.

Also covers the mart release for that rewrite and the managed-build migration
that keeps the catalog drift check in step with it.

The behavior tests run the mart's live arm in SQLite (standard library), next to
the self-join it replaced, on synthetic rows. SQLite groups NULLs in PARTITION BY
and never matches NULL = NULL in a join, as Postgres does, so they exercise the
name semantics. They say nothing about Postgres types or query plans.
"""

import re
import sqlite3
from pathlib import Path

import pytest

from scripts.mart_release import load_release
from scripts.warehouse_migrations import load_manifest

ROOT = Path(__file__).resolve().parents[1]
MART = ROOT / "src/schemas/marts/011_player_game_epa.sql"
SEASON_MART = ROOT / "src/schemas/marts/012_player_season_epa.sql"
MIGRATION = ROOT / "src/schemas/migrations/074_player_game_epa_window.sql"
RELEASE = ROOT / "deploys/mart-releases/player-game-epa-window.json"


def _code(sql: str) -> str:
    """SQL without line comments, whitespace collapsed."""
    return " ".join(re.sub(r"--[^\n]*", "", sql).split())


def _live_arm() -> str:
    match = re.search(r"FROM \( (WITH .*) \) AS live_current_season;", _code(MART.read_text()))
    assert match, "live current-season arm not found in 011_player_game_epa.sql"
    return match.group(1)


def test_live_arm_has_no_athlete_name_self_join():
    live = _live_arm()
    assert "athlete_names" not in live
    assert "LEFT JOIN" not in live
    assert live.count("stats.play_stats") == 1


def test_names_are_windowed_before_the_role_filter_and_guarded_for_null_ids():
    live = _live_arm()
    scan = live[live.index("current_play_stats AS (") : live.index("role_athletes AS (")]
    assert (
        "CASE WHEN athlete_id IS NOT NULL "
        "THEN MAX(athlete_name) OVER (PARTITION BY game_id, athlete_id) END AS player_name" in scan
    )
    assert "JOIN" not in scan
    assert "MAX(rp.player_name) AS player_name" in live


def test_output_columns_and_grain_are_unchanged():
    live = _live_arm()
    select = live[live.rindex("SELECT rp.game_id") : live.index("FROM role_plays rp")]
    assert re.findall(r"(?:AS |rp\.)(\w+),", select.rstrip() + ",") == [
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
    assert "GROUP BY rp.game_id, rp.season, rp.team, rp.athlete_id, rp.play_category" in live
    assert "HAVING COUNT(*) >= 3" in live


# The statement the rewrite replaced, reduced to what decides rows and names.
PREVIOUS_LIVE_ARM = """
WITH stat_type_roles (stat_type, play_category) AS (
    VALUES ('Completion','passing'), ('Incompletion','passing'),
           ('Interception Thrown','passing'), ('Sack Taken','passing'),
           ('Rush','rushing'), ('Reception','receiving'), ('Target','receiving')
),
role_athletes AS (
    SELECT DISTINCT ps.game_id, ps.play_id, ps.athlete_id, ps.team, r.play_category
    FROM stats.play_stats ps
    JOIN stat_type_roles r ON r.stat_type = ps.stat_type
    WHERE ps.season >= 2026
),
role_plays AS (
    SELECT pe.game_id, pe.season, pe.offense AS team, ra.athlete_id, ra.play_category,
           ra.play_id, pe.epa, pe.success, pe.explosive, pe.yards_gained
    FROM role_athletes ra
    JOIN marts.play_epa pe ON pe.game_id = ra.game_id AND pe.play_id = ra.play_id
    WHERE ra.team = pe.offense AND NOT pe.is_garbage_time AND pe.season >= 2026
),
athlete_names AS (
    SELECT game_id, athlete_id, MAX(athlete_name) AS player_name
    FROM stats.play_stats
    WHERE season >= 2026
    GROUP BY game_id, athlete_id
)
SELECT rp.game_id, rp.season, rp.team, MAX(an.player_name) AS player_name, rp.athlete_id,
       rp.play_category, COUNT(*) AS plays, SUM(rp.epa) AS total_epa,
       AVG(rp.epa) AS epa_per_play, AVG(rp.success) AS success_rate,
       SUM(rp.explosive) AS explosive_plays, SUM(rp.yards_gained) AS total_yards
FROM role_plays rp
LEFT JOIN athlete_names an ON an.game_id = rp.game_id AND an.athlete_id = rp.athlete_id
GROUP BY rp.game_id, rp.season, rp.team, rp.athlete_id, rp.play_category
HAVING COUNT(*) >= 3
"""


@pytest.fixture
def warehouse():
    conn = sqlite3.connect(":memory:")
    conn.executescript(
        """
        ATTACH DATABASE ':memory:' AS stats;
        ATTACH DATABASE ':memory:' AS marts;
        CREATE TABLE stats.play_stats (
            game_id INTEGER, season INTEGER, play_id TEXT, athlete_id TEXT,
            athlete_name TEXT, stat_type TEXT, team TEXT);
        CREATE TABLE marts.play_epa (
            game_id INTEGER, season INTEGER, play_id TEXT, offense TEXT, epa REAL,
            success INTEGER, explosive INTEGER, yards_gained INTEGER,
            is_garbage_time INTEGER);
        """
    )

    def play(play_id, game=1, season=2026, offense="Home", garbage=0):
        conn.execute(
            "INSERT INTO marts.play_epa VALUES (?,?,?,?,0.5,1,0,7,?)",
            (game, season, play_id, offense, garbage),
        )

    def stat(play_id, athlete, name, stat_type, game=1, season=2026, team="Home"):
        conn.execute(
            "INSERT INTO stats.play_stats VALUES (?,?,?,?,?,?,?)",
            (game, season, play_id, athlete, name, stat_type, team),
        )

    for index in range(4):
        play(f"p{index}")
        # Two spellings: MAX() picks one for the game.
        stat(f"p{index}", "qb", "A. Passer" if index else "Al Passer", "Completion")
        # Two receiving-role rows on one play count once.
        stat(f"p{index}", "wr", "Wide Out", "Reception")
        stat(f"p{index}", "wr", "Wide Out", "Target")
        # NULL athlete_id rows carry names, which must not spread between rows.
        stat(f"p{index}", None, "Zed Unknown" if index else None, "Rush")
        # Named only on a row no role maps.
        stat(f"p{index}", "rb", None, "Rush")
    stat("p0", "rb", "Run Back", "Touchdown")
    for index in range(3):
        play(f"g2-{index}", game=2)
        stat(f"g2-{index}", "qb", "Alan Passer", "Completion", game=2)
        stat(f"g2-{index}", "qb", "Alan Passer", "Rush", game=2)
    # Rows that must not count: prior season, defense, garbage time, too few plays.
    for index in range(3):
        play(f"old{index}", game=3, season=2025)
        stat(f"old{index}", "qb", "Zz Prior", "Completion", game=3, season=2025)
        play(f"gt{index}", garbage=1)
        stat(f"gt{index}", "bench", "Ben Ch", "Rush")
        stat(f"p{index}", "lb", "Line Backer", "Rush", team="Away")
    play("lone")
    stat("lone", "one", "One Play", "Rush")
    yield conn
    conn.close()


def _rows(conn, sql):
    return sorted(conn.execute(sql).fetchall(), key=repr)


def test_live_arm_matches_the_self_join_it_replaced(warehouse):
    rewritten = re.sub(r"::NUMERIC\(\d+, \d+\)", "", _live_arm())

    rows = _rows(warehouse, rewritten)

    assert rows == _rows(warehouse, PREVIOUS_LIVE_ARM)
    names = {(row[0], row[4], row[5]): row[3] for row in rows}
    assert names == {
        (1, "qb", "passing"): "Al Passer",
        (1, "wr", "receiving"): "Wide Out",
        (1, "rb", "rushing"): "Run Back",
        (1, None, "rushing"): None,
        (2, "qb", "passing"): "Alan Passer",
        (2, "qb", "rushing"): "Alan Passer",
    }
    assert {row[6] for row in rows if row[0] == 1} == {4}


def test_release_manifest_matches_the_reviewed_files():
    release = load_release(RELEASE, ROOT)  # verifies checksums and release-safe SQL

    assert [file.path for file in release.files] == [
        "src/schemas/marts/011_player_game_epa.sql",
        "src/schemas/marts/012_player_season_epa.sql",
    ]
    assert release.roots == ("marts.player_game_epa",)
    assert {item.identity for item in release.restores} == {
        "marts.player_game_epa",
        "marts.player_season_epa",
    }
    consumer = "public.get_player_game_log(p_player_id text, p_season integer)"
    assert release.consumers == (consumer,)
    assert {v.role for v in release.validations if consumer in v.covers} == {
        "anon",
        "authenticated",
    }


def _view_statements(sql: str) -> list[str]:
    return [
        statement
        for statement in (part.strip() for part in _code(sql).split(";"))
        if statement.startswith(("CREATE MATERIALIZED VIEW", "CREATE UNIQUE INDEX ON marts."))
        or statement.startswith("CREATE INDEX ON marts.")
    ]


def test_managed_build_reproduces_the_released_definitions():
    """The drift check builds from the warehouse manifest, not from mart files."""
    released = _view_statements(MART.read_text()) + _view_statements(SEASON_MART.read_text())

    assert len(released) == 10
    assert _view_statements(MIGRATION.read_text()) == released
    migration = _code(MIGRATION.read_text())
    for view in ("marts.player_game_epa", "marts.player_season_epa"):
        assert f"GRANT SELECT ON {view} TO anon, authenticated;" in migration


def test_only_the_managed_build_applies_the_forward_migration():
    relative = MIGRATION.relative_to(ROOT).as_posix()
    managed = load_manifest(ROOT / "src/schemas/warehouse-manifest.json", ROOT)
    production = load_manifest(ROOT / "src/schemas/production-manifest.json", ROOT)

    assert relative in [migration.path for migration in managed.migrations]
    assert relative not in [migration.path for migration in production.migrations]
