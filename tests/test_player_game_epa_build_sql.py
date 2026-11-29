"""Executed SQL for the bounded player_game_epa staging maintainer.

Runs against a disposable loopback PostgreSQL cluster selected with
F06_TEST_DB_URL (see docs/warehouse-bootstrap.md); skipped when unset unless
F06_REQUIRE_DB=1. Each test gets its own database, dropped afterward.

The correctness gate for the staged build is
test_maintainer_equals_legacy_live_arm: the maintainer's rows for a season
must equal what the legacy live arm of marts/011 (copied verbatim below from
ed7b73d) computed for it.
"""

from __future__ import annotations

import os
import uuid
from pathlib import Path
from urllib.parse import urlparse

import psycopg2
import pytest
from psycopg2 import sql
from psycopg2.extensions import make_dsn

from src.pipelines import player_game_epa_build as build

ROOT = Path(__file__).resolve().parent.parent
MART_011 = ROOT / "src/schemas/marts/011_player_game_epa.sql"

COLUMNS = (
    "game_id, season, team, player_name, athlete_id, play_category, "
    "plays, total_epa, epa_per_play, success_rate, explosive_plays, total_yards"
)

# Verbatim live arm of src/schemas/marts/011_player_game_epa.sql at ed7b73d
# (lines 123-214), the definition the maintainer replaces. Do not edit.
LEGACY_LIVE_ARM = """
SELECT
    game_id, season, team, player_name, athlete_id, play_category,
    plays, total_epa, epa_per_play, success_rate, explosive_plays, total_yards
FROM (
WITH stat_type_roles (stat_type, play_category) AS (
    VALUES
        -- Passer roles -> 'passing' (live-verified 2026-07-20; excludes the
        -- defender-side 'Interception'/'Sack' stat_types -- see header)
        ('Completion',           'passing'),
        ('Incompletion',         'passing'),
        ('Interception Thrown',  'passing'),
        ('Sack Taken',           'passing'),
        -- Rusher roles -> 'rushing'
        ('Rush',                 'rushing'),
        -- Receiver roles -> 'receiving'
        ('Reception',            'receiving'),
        ('Target',               'receiving')
),
role_athletes AS (
    -- One row per (game, play, athlete, team, role), deduped BEFORE the EPA
    -- join. The multiple play_stats rows a single athlete gets for ONE role on
    -- ONE play (e.g. a completed pass fires both 'Reception' and 'Target' --
    -- both receiving-role) collapse here over a narrow all-text/int key, which
    -- is far cheaper than deduping the joined set with its float metric
    -- columns. A player may still earn credit in TWO categories on the same
    -- play (passer + rusher on a trick play): distinct roles, intended.
    SELECT DISTINCT
        ps.game_id,
        ps.play_id,
        ps.athlete_id,
        ps.team,
        r.play_category
    FROM stats.play_stats ps
    JOIN stat_type_roles r ON r.stat_type = ps.stat_type
    WHERE ps.season >= 2026         -- live arm: current season only (history horizon)
),
role_plays AS (
    -- marts.play_epa is unique per play_id, so joining the pre-deduped
    -- role_athletes cannot re-introduce duplicates -- no DISTINCT needed here.
    -- The season floor matches stats.play_stats coverage (~2014+) and prunes
    -- the play_epa scan for the planner.
    SELECT
        pe.game_id,
        pe.season,
        pe.offense AS team,
        ra.athlete_id,
        ra.play_category,
        ra.play_id,
        pe.epa,
        pe.success,
        pe.explosive,
        pe.yards_gained
    FROM role_athletes ra
    JOIN marts.play_epa pe
        ON pe.game_id = ra.game_id
       AND pe.play_id = ra.play_id
    WHERE ra.team = pe.offense      -- credit only the offense (see header)
      AND NOT pe.is_garbage_time
      AND pe.season >= 2026         -- live arm: current season only (history horizon)
),
athlete_names AS (
    -- One display name per (game, athlete). play_stats.athlete_name repeats
    -- across a game; MAX() yields a single stable value and keeps this a strict
    -- 1:1 join against role_plays so it can never fan out the play counts.
    SELECT
        game_id,
        athlete_id,
        MAX(athlete_name) AS player_name
    FROM stats.play_stats
    WHERE season >= 2026            -- live arm: current season only
    GROUP BY game_id, athlete_id
)
SELECT
    rp.game_id,
    rp.season,
    rp.team,
    MAX(an.player_name) AS player_name,
    rp.athlete_id,
    rp.play_category,
    COUNT(*) AS plays,
    SUM(rp.epa)::NUMERIC(8, 2) AS total_epa,
    AVG(rp.epa)::NUMERIC(6, 4) AS epa_per_play,
    AVG(rp.success)::NUMERIC(5, 3) AS success_rate,
    SUM(rp.explosive) AS explosive_plays,
    SUM(rp.yards_gained) AS total_yards
FROM role_plays rp
LEFT JOIN athlete_names an
    ON an.game_id = rp.game_id
   AND an.athlete_id = rp.athlete_id
GROUP BY rp.game_id, rp.season, rp.team, rp.athlete_id, rp.play_category
HAVING COUNT(*) >= 3   -- Minimum 3 plays per player/game/category
) AS live_current_season
"""

STAND_IN_DDL = """
CREATE SCHEMA stats;
CREATE SCHEMA marts;
CREATE SCHEMA analytics;
CREATE TABLE stats.play_stats (
    game_id bigint NOT NULL,
    season bigint,
    week bigint,
    team character varying,
    play_id character varying NOT NULL,
    athlete_id character varying NOT NULL,
    athlete_name character varying,
    stat_type character varying NOT NULL,
    stat bigint
);
CREATE INDEX idx_play_stats_game_season ON stats.play_stats (game_id, season);
CREATE INDEX idx_play_stats_season ON stats.play_stats (season);
-- A table stand-in for the matview: the maintainer only reads these columns.
CREATE TABLE marts.play_epa (
    play_id character varying NOT NULL,
    game_id bigint,
    season bigint,
    offense character varying,
    epa double precision,
    success integer,
    explosive integer,
    yards_gained bigint,
    is_garbage_time boolean
);
CREATE UNIQUE INDEX play_epa_play_id_idx ON marts.play_epa (play_id);
CREATE INDEX play_epa_game_id_idx ON marts.play_epa (game_id);
CREATE TABLE analytics.player_game_epa_build (
    game_id BIGINT NOT NULL,
    season BIGINT,
    team VARCHAR NOT NULL,
    player_name VARCHAR,
    athlete_id VARCHAR NOT NULL,
    play_category TEXT NOT NULL,
    plays BIGINT,
    total_epa NUMERIC(8, 2),
    epa_per_play NUMERIC(6, 4),
    success_rate NUMERIC(5, 3),
    explosive_plays BIGINT,
    total_yards BIGINT
);
CREATE UNIQUE INDEX player_game_epa_build_key
    ON analytics.player_game_epa_build (game_id, team, athlete_id, play_category);
"""


@pytest.fixture
def epa_db():
    """Isolated database on the explicitly selected disposable cluster."""

    dsn = os.environ.get("F06_TEST_DB_URL")
    if not dsn:
        if os.environ.get("F06_REQUIRE_DB") == "1":
            pytest.fail("F06_TEST_DB_URL is required for mandatory player EPA integration")
        pytest.skip("set F06_TEST_DB_URL to a disposable loopback PostgreSQL cluster")
    parsed = urlparse(dsn)
    if parsed.scheme not in {"postgres", "postgresql"} or parsed.hostname not in {
        "localhost",
        "127.0.0.1",
        "::1",
    }:
        pytest.fail("F06_TEST_DB_URL must select a disposable loopback PostgreSQL cluster")
    name = "pgepa_test_" + uuid.uuid4().hex
    admin = psycopg2.connect(dsn)
    admin.autocommit = True
    with admin.cursor() as cur:
        cur.execute(sql.SQL("CREATE DATABASE {} TEMPLATE template0").format(sql.Identifier(name)))
    conn = psycopg2.connect(make_dsn(dsn, dbname=name))
    try:
        with conn.cursor() as cur:
            cur.execute(STAND_IN_DDL)
        conn.commit()
        yield conn
    finally:
        conn.close()
        with admin.cursor() as cur:
            cur.execute(sql.SQL("DROP DATABASE {} WITH (FORCE)").format(sql.Identifier(name)))
        admin.close()


def _play(game, season, play, offense, epa, *, yards=5, garbage=False):
    return (play, game, season, offense, epa, int(epa > 0), int(epa > 0.5), yards, garbage)


def _stat(game, season, play, team, athlete, name, stat_type, week=1):
    return (game, season, week, team, play, athlete, name, stat_type, 1)


def _seed(conn) -> None:
    plays = []
    stats = []
    # Game 1001 (2026 regular): Alabama offense against Georgia.
    g, s = 1001, 2026
    for n, epa in enumerate([0.8, -0.2, 0.3, 1.1], start=1):
        pid = f"1001{n:02d}"
        plays.append(_play(g, s, pid, "Alabama", epa, yards=n * 3))
        # Passer: Completion on every play.
        stats.append(_stat(g, s, pid, "Alabama", "QB1", "Quinn Back", "Completion"))
        # Receiver: Reception + Target on the same play (two rows, one role),
        # with a name-spelling variant across rows.
        variant = "R. One" if n % 2 else "Rob One"
        stats.append(_stat(g, s, pid, "Alabama", "WR1", variant, "Reception"))
        stats.append(_stat(g, s, pid, "Alabama", "WR1", variant, "Target"))
        # Trick-play athlete: passer and rusher roles on the same plays.
        if n <= 3:
            stats.append(_stat(g, s, pid, "Alabama", "ATH1", "Trick Player", "Rush"))
            stats.append(_stat(g, s, pid, "Alabama", "ATH1", "Trick Player", "Incompletion"))
        # Defender-side rows: not mapped, and team <> offense anyway.
        stats.append(_stat(g, s, pid, "Georgia", "DEF1", "Def End", "Sack"))
        stats.append(_stat(g, s, pid, "Georgia", "DEF1", "Def End", "Interception"))
        # A mapped stat_type on a defender: excluded only by team = offense.
        stats.append(_stat(g, s, pid, "Georgia", "DEF2", "Def Back", "Rush"))
        # Fewer than 3 plays: excluded by the HAVING.
        if n <= 2:
            stats.append(_stat(g, s, pid, "Alabama", "RB9", "Short Back", "Rush"))
    # Garbage-time plays for the same passer: excluded.
    for n in range(5, 9):
        pid = f"1001{n:02d}"
        plays.append(_play(g, s, pid, "Alabama", 2.0, garbage=True))
        stats.append(_stat(g, s, pid, "Alabama", "QB1", "Quinn Back", "Completion"))
        stats.append(_stat(g, s, pid, "Alabama", "RB8", "Garbage Back", "Rush"))
    # Game 1002 (2026 postseason): Georgia offense.
    g = 1002
    for n, epa in enumerate([0.1, 0.6, -0.4, 0.2, 0.9], start=1):
        pid = f"1002{n:02d}"
        plays.append(_play(g, s, pid, "Georgia", epa, yards=n))
        stats.append(_stat(g, s, pid, "Georgia", "RB2", "Gee Back", "Rush", week=101))
        stats.append(_stat(g, s, pid, "Georgia", "QB2", "Gee Quarter", "Sack Taken", week=101))
    # Game 901 (2025): history the 2026 maintainer must not touch.
    g, s = 901, 2025
    for n, epa in enumerate([0.4, 0.5, 0.6], start=1):
        pid = f"0901{n:02d}"
        plays.append(_play(g, s, pid, "Texas", epa))
        stats.append(_stat(g, s, pid, "Texas", "QB3", "Tex Arm", "Completion"))
    with conn.cursor() as cur:
        cur.executemany("INSERT INTO marts.play_epa VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s)", plays)
        cur.executemany("INSERT INTO stats.play_stats VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s)", stats)
    conn.commit()


def _scalar(conn, query, params=None):
    with conn.cursor() as cur:
        cur.execute(query, params)
        value = cur.fetchone()[0]
    conn.commit()
    return value


def _rows(conn, query, params=None):
    with conn.cursor() as cur:
        cur.execute(query, params)
        rows = cur.fetchall()
    conn.commit()
    return sorted(rows, key=repr)


def _staged(conn, season):
    return _rows(
        conn, f"SELECT {COLUMNS} FROM analytics.player_game_epa_build WHERE season = %s", (season,)
    )


def _assert_equals_legacy(conn, season=2026):
    staged = f"SELECT {COLUMNS} FROM analytics.player_game_epa_build WHERE season = {season}"
    legacy = f"SELECT {COLUMNS} FROM ({LEGACY_LIVE_ARM}) legacy WHERE season = {season}"
    assert _scalar(conn, f"SELECT count(*) FROM ({staged} EXCEPT {legacy}) d") == 0
    assert _scalar(conn, f"SELECT count(*) FROM ({legacy} EXCEPT {staged}) d") == 0
    assert _scalar(conn, f"SELECT count(*) FROM ({legacy}) l") == _scalar(
        conn, f"SELECT count(*) FROM ({staged}) s"
    )


@pytest.mark.parametrize("batch_size", [1, 100])
def test_maintainer_equals_legacy_live_arm(epa_db, batch_size):
    _seed(epa_db)

    result = build.maintain_season(epa_db, 2026, batch_size=batch_size)

    assert result.games == 2
    _assert_equals_legacy(epa_db)
    staged = _staged(epa_db, 2026)
    athletes = {(row[0], row[4], row[5]) for row in staged}
    assert (1001, "QB1", "passing") in athletes
    assert (1001, "WR1", "receiving") in athletes
    assert {(1001, "ATH1", "passing"), (1001, "ATH1", "rushing")} <= athletes
    assert (1002, "RB2", "rushing") in athletes
    assert (1002, "QB2", "passing") in athletes
    assert not any(a in {"DEF1", "DEF2", "RB9", "RB8"} for _g, a, _c in athletes)
    qb = next(row for row in staged if row[4] == "QB1")
    assert qb[6] == 4  # garbage-time plays excluded
    wr = next(row for row in staged if row[4] == "WR1")
    assert wr[6] == 4  # Reception + Target counted once per play
    # MAX over the spelling variants, under this database's collation (not Python's ordering).
    expected_name = _scalar(
        epa_db,
        "SELECT max(athlete_name) FROM stats.play_stats "
        "WHERE game_id = 1001 AND athlete_id = 'WR1'",
    )
    assert expected_name in {"R. One", "Rob One"}
    assert wr[3] == expected_name
    assert _rows(epa_db, "SELECT DISTINCT season FROM analytics.player_game_epa_build") == [(2026,)]


def test_maintainer_is_idempotent(epa_db):
    _seed(epa_db)
    build.maintain_season(epa_db, 2026, batch_size=1)
    first = _staged(epa_db, 2026)

    build.maintain_season(epa_db, 2026, batch_size=1)

    assert _staged(epa_db, 2026) == first
    _assert_equals_legacy(epa_db)


def test_upstream_correction_in_old_week_propagates(epa_db):
    _seed(epa_db)
    build.maintain_season(epa_db, 2026)
    with epa_db.cursor() as cur:
        # CFBD re-credits game 1001's third play: RB9 reaches three plays and
        # the passer's display name is corrected.
        cur.execute(
            "INSERT INTO stats.play_stats VALUES (1001, 2026, 1, 'Alabama', '100103', "
            "'RB9', 'Short Back', 'Rush', 1)"
        )
        cur.execute(
            "UPDATE stats.play_stats SET athlete_name = 'Quinn Backe' WHERE athlete_id = 'QB1'"
        )
        cur.execute("UPDATE marts.play_epa SET epa = 2.5 WHERE play_id = '100101'")
    epa_db.commit()

    build.maintain_season(epa_db, 2026)

    staged = _staged(epa_db, 2026)
    assert any(row[4] == "RB9" and row[6] == 3 for row in staged)
    assert next(row for row in staged if row[4] == "QB1")[3] == "Quinn Backe"
    _assert_equals_legacy(epa_db)


def test_game_removed_upstream_is_deleted_from_staging(epa_db):
    _seed(epa_db)
    build.maintain_season(epa_db, 2026, batch_size=1)
    assert _scalar(
        epa_db, "SELECT count(*) FROM analytics.player_game_epa_build WHERE game_id = 1002"
    )
    with epa_db.cursor() as cur:
        cur.execute("DELETE FROM stats.play_stats WHERE game_id = 1002")
    epa_db.commit()

    result = build.maintain_season(epa_db, 2026, batch_size=1)

    assert result.games == 2  # 1002 still visited through the staging half
    assert (
        _scalar(epa_db, "SELECT count(*) FROM analytics.player_game_epa_build WHERE game_id = 1002")
        == 0
    )
    _assert_equals_legacy(epa_db)


def test_maintainer_leaves_other_seasons_alone(epa_db):
    _seed(epa_db)
    with epa_db.cursor() as cur:
        cur.execute(
            "INSERT INTO analytics.player_game_epa_build VALUES "
            "(901, 2025, 'Texas', 'Tex Arm', 'QB3', 'passing', 3, 1.50, 0.5000, 1.000, 1, 15)"
        )
    epa_db.commit()
    before = _staged(epa_db, 2025)

    build.maintain_season(epa_db, 2026)

    assert len(before) == 1
    assert _staged(epa_db, 2025) == before


def test_batch_timeout_is_transaction_local(epa_db):
    _seed(epa_db)
    with epa_db.cursor() as cur:
        cur.execute("SELECT set_config('statement_timeout', '123000', false)")
    epa_db.commit()

    build.maintain_season(epa_db, 2026, batch_timeout_seconds=7)

    assert _scalar(epa_db, "SHOW statement_timeout") == "123s"


MART_012 = ROOT / "src/schemas/marts/012_player_season_epa.sql"


def _apply(conn, path: Path) -> None:
    with conn.cursor() as cur:
        cur.execute(path.read_text())
    conn.commit()


def _column_types(conn, relation: str) -> list[tuple[str, str]]:
    with conn.cursor() as cur:
        cur.execute(
            "SELECT attname::text, format_type(atttypid, atttypmod) FROM pg_attribute "
            "WHERE attrelid = %s::regclass AND attnum > 0 AND NOT attisdropped ORDER BY attnum",
            (relation,),
        )
        rows = cur.fetchall()
    conn.commit()
    return rows


def _stage_history(conn) -> None:
    """Stand-in for migration 022: stage 2025 with the same pipeline."""
    build.maintain_season(conn, 2025)


def test_new_definition_preserves_the_legacy_row_type(epa_db):
    _seed(epa_db)
    _stage_history(epa_db)
    build.maintain_season(epa_db, 2026)
    with epa_db.cursor() as cur:
        cur.execute(
            f"CREATE MATERIALIZED VIEW marts.legacy_player_game_epa AS SELECT {COLUMNS} "
            "FROM analytics.player_game_epa_build WHERE season <= 2025 "
            f"UNION ALL {LEGACY_LIVE_ARM}"
        )
    epa_db.commit()

    _apply(epa_db, MART_011)

    legacy = _column_types(epa_db, "marts.legacy_player_game_epa")
    assert _column_types(epa_db, "marts.player_game_epa") == legacy
    assert ("total_yards", "numeric") in legacy
    # Same rows as well: history from staging, current season from the old arm.
    new = f"SELECT {COLUMNS} FROM marts.player_game_epa"
    old = f"SELECT {COLUMNS} FROM marts.legacy_player_game_epa"
    assert _scalar(epa_db, f"SELECT count(*) FROM ({new} EXCEPT {old}) d") == 0
    assert _scalar(epa_db, f"SELECT count(*) FROM ({old} EXCEPT {new}) d") == 0


def test_new_definition_refreshes_concurrently_and_serves_all_seasons(epa_db):
    _seed(epa_db)
    _stage_history(epa_db)
    build.maintain_season(epa_db, 2026)
    _apply(epa_db, MART_011)
    _apply(epa_db, MART_012)

    # A correction lands, the maintainer runs, then the daily refresh.
    with epa_db.cursor() as cur:
        cur.execute("UPDATE marts.play_epa SET epa = 3.0 WHERE play_id = '100102'")
    epa_db.commit()
    build.maintain_season(epa_db, 2026)
    epa_db.autocommit = True
    try:
        with epa_db.cursor() as cur:
            cur.execute("REFRESH MATERIALIZED VIEW CONCURRENTLY marts.player_game_epa")
            cur.execute("REFRESH MATERIALIZED VIEW CONCURRENTLY marts.player_season_epa")
    finally:
        epa_db.autocommit = False

    staged = f"SELECT {COLUMNS} FROM analytics.player_game_epa_build"
    mart = f"SELECT {COLUMNS} FROM marts.player_game_epa"
    assert _scalar(epa_db, f"SELECT count(*) FROM ({staged} EXCEPT {mart}) d") == 0
    assert _scalar(epa_db, f"SELECT count(*) FROM ({mart} EXCEPT {staged}) d") == 0
    assert _rows(epa_db, "SELECT DISTINCT season FROM marts.player_game_epa") == [
        (2025,),
        (2026,),
    ]
    _assert_equals_legacy(epa_db)


def test_release_guard_rejects_unfolded_current_season(epa_db):
    _seed(epa_db)
    _stage_history(epa_db)  # 2025 staged, 2026 never folded in

    with pytest.raises(psycopg2.Error, match=r"no rows for season\(s\) \{2026\}"):
        _apply(epa_db, MART_011)
    epa_db.rollback()
    assert _scalar(epa_db, "SELECT to_regclass('marts.player_game_epa') IS NULL")


class _CancelAfter:
    """A cancel event that reports set after ``calls`` checks."""

    def __init__(self, calls: int):
        self.calls = calls

    def is_set(self) -> bool:
        self.calls -= 1
        return self.calls < 0


def _receipt(conn, season):
    with conn.cursor() as cur:
        cur.execute(
            "SELECT completed_at IS NOT NULL, games, batches "
            "FROM analytics.player_game_epa_build_seasons WHERE season = %s",
            (season,),
        )
        row = cur.fetchone()
    conn.commit()
    return row


def _interrupt_after_first_batch(conn, season=2026) -> None:
    with pytest.raises(build.PlayerGameEpaBuildCancelled, match="before batch 2/2"):
        build.maintain_season(conn, season, batch_size=1, cancel_event=_CancelAfter(1))


def _assert_guard_rejects_incomplete(conn, seasons: str) -> None:
    with pytest.raises(
        psycopg2.Error, match=rf"no completed maintenance for season\(s\) \{{{seasons}\}}"
    ):
        _apply(conn, MART_011)
    conn.rollback()
    assert _scalar(conn, "SELECT to_regclass('marts.player_game_epa') IS NULL")


def test_completed_run_records_its_receipt(epa_db):
    _seed(epa_db)
    build.maintain_season(epa_db, 2026, batch_size=1)
    assert _receipt(epa_db, 2026) == (True, 2, 2)


def test_release_guard_rejects_an_interrupted_initial_build(epa_db):
    _seed(epa_db)
    _stage_history(epa_db)
    _interrupt_after_first_batch(epa_db)

    # Game 1001 committed, so a rows-per-season check alone would pass.
    assert _rows(
        epa_db,
        "SELECT DISTINCT game_id FROM analytics.player_game_epa_build WHERE season = 2026",
    ) == [(1001,)]
    assert _receipt(epa_db, 2026) == (False, None, None)
    _assert_guard_rejects_incomplete(epa_db, "2026")

    # Completing the season is what the guard asks for.
    build.maintain_season(epa_db, 2026, batch_size=1)
    _apply(epa_db, MART_011)
    _assert_equals_legacy(epa_db)


def test_release_guard_rejects_an_interrupted_rerun(epa_db):
    _seed(epa_db)
    _stage_history(epa_db)
    build.maintain_season(epa_db, 2026, batch_size=1)
    assert _receipt(epa_db, 2026)[0]

    _interrupt_after_first_batch(epa_db)

    assert _receipt(epa_db, 2026) == (False, None, None)
    _assert_guard_rejects_incomplete(epa_db, "2026")


def test_release_guard_accepts_migration_022_history_without_a_receipt(epa_db):
    _seed(epa_db)
    with epa_db.cursor() as cur:
        # Stand-in for 022's atomic build: rows, no receipt.
        cur.execute(
            "INSERT INTO analytics.player_game_epa_build VALUES "
            "(901, 2025, 'Texas', 'Tex Arm', 'QB3', 'passing', 3, 1.50, 0.5000, 1.000, 1, 15), "
            "(1001, 2026, 'Alabama', 'Quinn Back', 'QB1', 'passing', "
            "4, 2.00, 0.5000, 0.750, 2, 30)"
        )
    epa_db.commit()

    # 2026 is outside 022's range, so rows without a receipt are not enough.
    build_receipts = "SELECT to_regclass('analytics.player_game_epa_build_seasons') IS NULL"
    assert _scalar(epa_db, build_receipts)
    _assert_guard_rejects_incomplete(epa_db, "2026")

    build.maintain_season(epa_db, 2026)
    _apply(epa_db, MART_011)

    assert _rows(epa_db, "SELECT DISTINCT season FROM marts.player_game_epa") == [
        (2025,),
        (2026,),
    ]
    assert _rows(epa_db, "SELECT season FROM analytics.player_game_epa_build_seasons") == [(2026,)]


def test_new_definition_builds_on_an_empty_fixture(epa_db):
    _apply(epa_db, MART_011)
    _apply(epa_db, MART_012)

    assert _scalar(epa_db, "SELECT count(*) FROM marts.player_game_epa") == 0
