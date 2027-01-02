"""Drift guard + unit tests for src/pipelines/utils/variant_twins.py (KTD7).

Three independent places encode "which __v_double twins are expected":
Python (EXPECTED_VARIANT_TWINS), the deploy-time SQL validation
(src/schemas/api/validation_rushing_views.sql group (e)), and the marts'
own COALESCE calls (005/031/032/045/050/051/052 -- the rushing/passing
charting family plus the three non-charting marts that also COALESCE a
twin: defensive_havoc, returning_production, player_usage -- plus
scripts/build_features.py, a non-mart consumer that COALESCEs one more
stats.game_havoc twin for features.team_week). This file asserts all of
them agree, so a change to one that isn't mirrored in the others fails a
fast, DB-free unit test instead of surfacing as a silent NULL in
production. Plus unit tests for find_unexpected_twins/find_missing_twins
against a fake cursor. No DB, no network -- pure text parsing and
in-memory fakes.

Only 045/050/051/052 are cross-checked against validation_rushing_views.sql
(TestAllowListsMatchSql) -- that SQL file's allow-lists only cover the
rushing/passing charting tables. 005/031/032 and build_features.py have no
deploy-time SQL counterpart, so they're covered only by the marts-vs-Python
drift guard below (TestAllowListsMatchMarts) and by MART_TABLE_MAP's
exhaustiveness check against EXPECTED_VARIANT_TWINS.
"""

import json
import re
from pathlib import Path

import pytest

from src.pipelines.utils.variant_twins import (
    EXPECTED_VARIANT_TWINS,
    REVIEWED_RAW_ONLY_VARIANT_TWINS,
    find_missing_twins,
    find_unexpected_twins,
)

PROJECT_ROOT = Path(__file__).resolve().parent.parent
VALIDATION_SQL = (
    PROJECT_ROOT / "src" / "schemas" / "api" / "validation_rushing_views.sql"
).read_text()
PASSING_VARIANT_COLUMN_NAMES = json.loads(
    (PROJECT_ROOT / "tests" / "fixtures" / "passing_variant_columns.json").read_text()
)
PASSING_VARIANT_COLUMNS = set(PASSING_VARIANT_COLUMN_NAMES)

# Rushing/passing charting family -- cross-checked against the deploy-time
# SQL validation allow-lists (TestAllowListsMatchSql) as well as the
# marts-vs-Python drift guard below.
MART_FILES = [
    PROJECT_ROOT / "src" / "schemas" / "marts" / "045_passing_charting_player_season.sql",
    PROJECT_ROOT / "src" / "schemas" / "marts" / "050_rushing_charting_player_season.sql",
    PROJECT_ROOT / "src" / "schemas" / "marts" / "051_rushing_charting_team_season.sql",
    PROJECT_ROOT / "src" / "schemas" / "marts" / "052_rushing_charting_direction_season.sql",
]

# Every mart (or other consumer with the same COALESCE obligation) that
# COALESCEs a __v_double twin, mapped to the source table(s) it reads -- the
# full set the marts-vs-Python drift guard walks. Includes MART_FILES (the
# charting family) plus the three non-charting marts Finding 1 (KTD7
# follow-up, 2026-09-03) added: defensive_havoc reads stats.game_havoc,
# returning_production reads stats.player_returning, player_usage reads
# stats.player_usage. scripts/build_features.py was added 2026-09-05 (KTD7
# follow-up 2) as a second mapped consumer of stats.game_havoc: it already
# COALESCEd offense__total_havoc_events__v_double for features.team_week's
# havoc_rate_offense_allowed before this table was tracked here, so that
# twin was live but unaccounted for until the 2026-09-04 daily's first run
# of the tripwire caught it (alongside two genuinely unused twins on the
# same table) as "unexpected".
MART_TABLE_MAP: dict[Path, list[str]] = {
    PROJECT_ROOT / "src" / "schemas" / "marts" / "045_passing_charting_player_season.sql": [
        "stats.passing_player_season"
    ],
    PROJECT_ROOT / "src" / "schemas" / "marts" / "050_rushing_charting_player_season.sql": [
        "stats.rushing_player_season"
    ],
    PROJECT_ROOT / "src" / "schemas" / "marts" / "051_rushing_charting_team_season.sql": [
        "stats.rushing_team_season"
    ],
    PROJECT_ROOT / "src" / "schemas" / "marts" / "052_rushing_charting_direction_season.sql": [
        "stats.rushing_player_season",
        "stats.rushing_team_season",
    ],
    PROJECT_ROOT / "src" / "schemas" / "marts" / "005_defensive_havoc.sql": ["stats.game_havoc"],
    PROJECT_ROOT / "scripts" / "build_features.py": ["stats.game_havoc"],
    PROJECT_ROOT / "src" / "schemas" / "marts" / "031_returning_production.sql": [
        "stats.player_returning"
    ],
    PROJECT_ROOT / "src" / "schemas" / "marts" / "032_player_usage.sql": ["stats.player_usage"],
    PROJECT_ROOT / "src" / "schemas" / "api" / "024_line_movement.sql": ["betting.line_snapshots"],
    PROJECT_ROOT / "scripts" / "compute_predictions.py": ["betting.line_snapshots"],
    PROJECT_ROOT / "docs" / "arena" / "forecasts.sql": ["betting.line_snapshots"],
}


def _parse_sql_array(var_name: str) -> set[str]:
    """Extract the quoted string literals out of `<var_name> := ARRAY[...]`."""
    match = re.search(rf"{var_name}\s*:=\s*ARRAY\[(.*?)\];", VALIDATION_SQL, re.S)
    assert match, f"could not find `{var_name} := ARRAY[...]` in validation_rushing_views.sql"
    return set(re.findall(r"'([^']+)'", match.group(1)))


class TestAllowListsMatchSql:
    """Python and the deploy-time SQL validation must carry the identical
    allow-list for each rushing table -- KTD7's whole point is that these
    cannot drift apart silently."""

    def test_player_season_matches(self):
        sql_twins = _parse_sql_array("allowed_player_twins")
        assert sql_twins == EXPECTED_VARIANT_TWINS["stats.rushing_player_season"]

    def test_team_season_matches(self):
        sql_twins = _parse_sql_array("allowed_team_twins")
        assert sql_twins == EXPECTED_VARIANT_TWINS["stats.rushing_team_season"]

    def test_player_season_count_is_17(self):
        assert len(EXPECTED_VARIANT_TWINS["stats.rushing_player_season"]) == 17

    def test_team_season_count_is_8(self):
        assert len(EXPECTED_VARIANT_TWINS["stats.rushing_team_season"]) == 8


class TestReviewedRawOnlyClassification:
    """The passing exception is exact, independently inventoried, and cannot
    overlap with supported consumer handling or widen to another table."""

    def test_passing_fixture_is_58_unique_column_names(self):
        assert len(PASSING_VARIANT_COLUMN_NAMES) == 58
        assert len(PASSING_VARIANT_COLUMNS) == 58
        assert all(
            isinstance(name, str) and name.endswith("__v_double")
            for name in PASSING_VARIANT_COLUMN_NAMES
        )

    def test_raw_only_registry_matches_independent_fixture(self):
        supported = EXPECTED_VARIANT_TWINS["stats.passing_player_season"]
        assert REVIEWED_RAW_ONLY_VARIANT_TWINS == {
            "stats.passing_player_season": frozenset(PASSING_VARIANT_COLUMNS - supported)
        }
        assert len(REVIEWED_RAW_ONLY_VARIANT_TWINS["stats.passing_player_season"]) == 57

    def test_cpoe_and_unknown_yac_twins_are_raw_only(self):
        raw_only = REVIEWED_RAW_ONLY_VARIANT_TWINS["stats.passing_player_season"]
        supported = EXPECTED_VARIANT_TWINS["stats.passing_player_season"]
        reviewed = {
            "cpoe__v_double",
            "locations__unknown__average_yards_after_catch__v_double",
        }
        assert reviewed <= raw_only
        assert reviewed.isdisjoint(supported)

    def test_supported_and_raw_only_scopes_are_disjoint_and_known(self):
        assert set(REVIEWED_RAW_ONLY_VARIANT_TWINS) <= set(EXPECTED_VARIANT_TWINS)
        for table_key, raw_only in REVIEWED_RAW_ONLY_VARIANT_TWINS.items():
            assert raw_only.isdisjoint(EXPECTED_VARIANT_TWINS[table_key])


def _v_double_tokens(path: Path) -> set[str]:
    return set(re.findall(r"\b[a-z][a-z_]*__v_double\b", path.read_text()))


class TestAllowListsMatchMarts:
    """Every twin the Python allow-lists know about must actually be
    COALESCEd by one of the files in MART_TABLE_MAP (the
    rushing/passing charting family plus defensive_havoc/
    returning_production/player_usage, plus scripts/build_features.py as a
    second mapped consumer of stats.game_havoc), and vice versa -- a twin
    referenced by a mart but missing from EXPECTED_VARIANT_TWINS would mean
    the daily check doesn't actually cover it."""

    def test_each_marts_v_double_tokens_belong_to_a_table_it_reads(self):
        """Attribution direction of the drift guard: every twin a mart
        COALESCEs must be an expected twin of one of the source tables that
        mart reads (per MART_TABLE_MAP). A global union of all marts against
        all tables would still pass if a twin's COALESCE moved from the mart
        that needs it to a mart that never reads that table; comparing per
        mart, against only that mart's own tables, catches the move."""
        for path, tables in MART_TABLE_MAP.items():
            allowed: set[str] = set()
            for table_key in tables:
                allowed |= EXPECTED_VARIANT_TWINS[table_key]
            found = _v_double_tokens(path)
            assert found <= allowed, (
                f"{path.name} COALESCEs twin(s) that are not expected on any table it "
                f"reads ({tables}): {found - allowed} -- either the twin belongs to a "
                f"different mart, or EXPECTED_VARIANT_TWINS is missing it"
            )

    def test_every_expected_table_is_covered_by_a_mapped_mart(self):
        """MART_TABLE_MAP itself must not silently drop a tracked table --
        every key in EXPECTED_VARIANT_TWINS must appear as a value somewhere
        in the map, or the per-table check below would vacuously pass it."""
        mapped_tables: set[str] = set()
        for tables in MART_TABLE_MAP.values():
            mapped_tables |= set(tables)

        assert mapped_tables == set(EXPECTED_VARIANT_TWINS), (
            f"MART_TABLE_MAP and EXPECTED_VARIANT_TWINS track different tables -- "
            f"mapped but not expected: {mapped_tables - set(EXPECTED_VARIANT_TWINS)}; "
            f"expected but not mapped: {set(EXPECTED_VARIANT_TWINS) - mapped_tables}"
        )

    def test_each_tables_twins_come_from_its_own_mapped_marts(self):
        """Per-table version of the drift guard: the tokens found in the
        mart(s) mapped to a given source table must exactly match that
        table's entry in EXPECTED_VARIANT_TWINS -- catches a twin correctly
        spelled but attributed to the wrong table (e.g. copy-paste between
        005/031/032), which the pooled union check above cannot see."""
        tokens_by_table: dict[str, set[str]] = {key: set() for key in EXPECTED_VARIANT_TWINS}
        for path, tables in MART_TABLE_MAP.items():
            tokens = _v_double_tokens(path)
            for table_key in tables:
                tokens_by_table[table_key] |= tokens

        for table_key, expected_cols in EXPECTED_VARIANT_TWINS.items():
            found = tokens_by_table[table_key]
            # 052 shares its file (and hence its token pool) between two
            # tables (player-season and team-season), so require the
            # table's expected columns to be a subset of what its mapped
            # mart(s) contain rather than an exact match.
            assert expected_cols <= found, (
                f"{table_key}: EXPECTED_VARIANT_TWINS has columns not found in its "
                f"mapped mart(s): {expected_cols - found}"
            )


BUILD_FEATURES_PATH = PROJECT_ROOT / "scripts" / "build_features.py"

_PY_COMMENT_RE = re.compile(r"#.*")


def _strip_python_comments(text: str) -> str:
    """Strip `#`-to-end-of-line Python comments, line by line.

    Line-based rather than a full tokenizer: sufficient here because the
    COALESCE this test pins lives inside a triple-quoted SQL string, where
    `#` has no special meaning and never appears anywhere near it (verified
    by grep) -- the mutation this guards against is a SQL-level edit to
    that string, not a Python comment. Stripping `#` comments first is
    still defense-in-depth against a future Python-level comment reciting
    the token, mirroring the "don't trust comments" posture this whole
    test exists to enforce.
    """
    return "\n".join(_PY_COMMENT_RE.sub("", line) for line in text.splitlines())


class TestBuildFeaturesHavocFallbackIsPinned:
    """Greptile P2 on PR #117, mutation-verified: TestAllowListsMatchMarts
    above pools __v_double tokens across every file MART_TABLE_MAP maps to
    a table, and _v_double_tokens() scans each file's raw text -- comments
    included. stats.game_havoc is mapped to both
    marts/005_defensive_havoc.sql and scripts/build_features.py, and mart
    005's header documents `offense__total_havoc_events__v_double` in a
    `--` comment (around line 44) purely as data-dictionary prose. That
    keeps the token in the pooled set even if build_features.py's own
    COALESCE is deleted -- proven by mutation: removing the fallback from
    build_features.py (~line 497-500) left the full suite, including
    TestAllowListsMatchMarts, green.

    build_features.py is the only Python (non-mart) consumer in
    MART_TABLE_MAP, so the generic pooled/per-table checks above can never
    see it in isolation -- they only ever see the union with mart 005.
    This test reads *only* build_features.py, strips comments, and asserts
    the executable COALESCE is actually there. It intentionally does not
    touch `_v_double_tokens` or the pooled test -- that generalization (if
    any) belongs to the tripwire's owners, not to this one consumer's pin.
    """

    _COALESCE_PATTERN = re.compile(
        r"COALESCE\(\s*"
        r"\w+\.offense__total_havoc_events(?:::[\w\s]+)?\s*,\s*"
        r"\w+\.offense__total_havoc_events__v_double\s*"
        r"\)"
    )

    def test_offense_total_havoc_events_coalesce_is_present(self):
        source = _strip_python_comments(BUILD_FEATURES_PATH.read_text())
        assert self._COALESCE_PATTERN.search(source), (
            "scripts/build_features.py no longer COALESCEs "
            "offense__total_havoc_events with its __v_double twin -- "
            "features.team_week.havoc_rate_offense_allowed would go NULL "
            "for any row whose value lives only in the twin. The pooled "
            "marts-vs-Python drift guard (TestAllowListsMatchMarts) cannot "
            "catch this on its own: mart 005's header comment mentions the "
            "same token, so the pooled token set stays non-empty even "
            "after this file's fallback is removed (Greptile P2 on PR "
            "#117, mutation-verified)"
        )


class _FakeCursor:
    """Cursor stub for find_unexpected_twins/find_missing_twins: records the
    single query issued and returns canned (schema, table, column) rows for
    fetchall(), the shape information_schema.columns yields."""

    def __init__(self, rows: list[tuple[str, str, str]]):
        self._rows = rows
        self.queries: list[tuple[str, tuple]] = []

    def execute(self, sql, params=None):
        self.queries.append((sql, params))

    def fetchall(self):
        return self._rows


def _all_expected_rows() -> list[tuple[str, str, str]]:
    rows = []
    for table_key, cols in EXPECTED_VARIANT_TWINS.items():
        schema, table = table_key.split(".")
        for col in cols:
            rows.append((schema, table, col))
    return rows


class TestFindUnexpectedTwins:
    def test_all_expected_returns_empty(self):
        cur = _FakeCursor(_all_expected_rows())
        assert find_unexpected_twins(cur) == {}

    def test_one_extra_column_is_reported_under_its_table(self):
        rows = _all_expected_rows()
        rows.append(("stats", "rushing_player_season", "totally_new__v_double"))
        cur = _FakeCursor(rows)

        result = find_unexpected_twins(cur)

        assert result == {"stats.rushing_player_season": ["totally_new__v_double"]}

    def test_extra_on_a_table_with_no_prior_twins_is_still_reported(self):
        rows = _all_expected_rows()
        rows.append(("stats", "passing_player_season", "some_other_metric__v_double"))
        cur = _FakeCursor(rows)

        result = find_unexpected_twins(cur)

        assert result == {"stats.passing_player_season": ["some_other_metric__v_double"]}

    def test_full_observed_passing_catalog_is_reviewed(self):
        rows = [
            row for row in _all_expected_rows() if row[:2] != ("stats", "passing_player_season")
        ]
        rows.extend(
            ("stats", "passing_player_season", column) for column in PASSING_VARIANT_COLUMN_NAMES
        )
        cur = _FakeCursor(rows)

        assert find_unexpected_twins(cur) == {}
        assert find_missing_twins(cur) == {}

    @pytest.mark.parametrize(
        "column",
        [
            "locations__deep_middle__air_yards_per_attempt__v_double",
            "attempts__v_double",
        ],
    )
    def test_new_passing_variant_still_fails_review(self, column):
        rows = _all_expected_rows()
        rows.extend(
            ("stats", "passing_player_season", reviewed)
            for reviewed in PASSING_VARIANT_COLUMN_NAMES
            if reviewed != "average_yards_after_catch__v_double"
        )
        rows.append(("stats", "passing_player_season", column))
        cur = _FakeCursor(rows)

        assert find_unexpected_twins(cur) == {"stats.passing_player_season": [column]}

    def test_single_query_issued(self):
        cur = _FakeCursor(_all_expected_rows())
        find_unexpected_twins(cur)
        assert len(cur.queries) == 1
        sql, params = cur.queries[0]
        assert "information_schema.columns" in sql
        assert "v\\_double" in sql
        assert "ESCAPE" in sql
        assert len(params[0]) == len(EXPECTED_VARIANT_TWINS)


class TestFindMissingTwins:
    def test_nothing_missing_returns_empty(self):
        cur = _FakeCursor(_all_expected_rows())
        assert find_missing_twins(cur) == {}

    def test_expected_but_absent_column_is_reported(self):
        rows = [
            row
            for row in _all_expected_rows()
            if row != ("stats", "passing_player_season", "average_yards_after_catch__v_double")
        ]
        cur = _FakeCursor(rows)

        result = find_missing_twins(cur)

        assert result == {"stats.passing_player_season": ["average_yards_after_catch__v_double"]}

    def test_absent_raw_only_columns_do_not_warn(self):
        cur = _FakeCursor(_all_expected_rows())

        assert find_missing_twins(cur) == {}

    def test_unexpected_and_missing_are_independent(self):
        """A table can simultaneously have an unexpected twin AND be missing
        a different expected one -- e.g. after a partial re-load."""
        rows = [
            row
            for row in _all_expected_rows()
            if row != ("stats", "rushing_player_season", "power_success__v_double")
        ]
        rows.append(("stats", "rushing_player_season", "brand_new__v_double"))
        cur = _FakeCursor(rows)

        assert find_unexpected_twins(cur) == {
            "stats.rushing_player_season": ["brand_new__v_double"]
        }
        assert find_missing_twins(cur) == {
            "stats.rushing_player_season": ["power_success__v_double"]
        }


class TestNoGameGrainTables:
    """The game-grain rushing tables carry far more twins than the season
    tables but no mart reads them -- they must stay out of
    EXPECTED_VARIANT_TWINS (module docstring explains why)."""

    def test_game_grain_tables_are_not_tracked(self):
        tracked = set(EXPECTED_VARIANT_TWINS)
        assert "stats.rushing_player_games" not in tracked
        assert "stats.rushing_team_games" not in tracked


if __name__ == "__main__":
    pytest.main([__file__, "-v"])
