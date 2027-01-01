"""Executed catalog and access checks for the managed F06 warehouse bootstrap."""

import json
from collections import Counter
from datetime import datetime
from pathlib import Path

import psycopg2
import pytest
from psycopg2 import sql

from scripts.warehouse_migrations import apply_manifest, load_manifest
from tests.test_warehouse_migrations_sql import query, warehouse_db  # noqa: F401

ROOT = Path(__file__).parents[1]
MANIFEST_PATH = ROOT / "src" / "schemas" / "warehouse-manifest.json"
CATALOG_PATH = ROOT / "src" / "schemas" / "baseline" / "20260907_catalog.json"
ROWS_PATH = ROOT / "tests" / "fixtures" / "warehouse" / "representative_rows.sql"
CFP_ROWS_PATH = ROOT / "tests" / "fixtures" / "warehouse" / "cfp_bracket_rows.sql"
CFP_MIGRATION_PATH = ROOT / "src" / "schemas" / "migrations" / "085_cfp_bracket_api.sql"
CFP_VIEWS = ("api.cfp_bracket", "api.cfp_participants")
CFP_BRACKET_COLUMNS = """
    season bracket_format team_count provider_format matchup_id bracket_slot round round_name
    round_order matchup_order bowl_name start_date venue game_id home_team_id completed
    team1_seed team1_id team1 team1_conference team1_points team1_from_matchup_id team1_from_slot
    team2_seed team2_id team2 team2_conference team2_points team2_from_matchup_id team2_from_slot
    winner_team_id winner advances_to_matchup_id advances_to_slot advances_to_position
""".split()
CFP_PARTICIPANT_COLUMNS = """
    season bracket_format team_count provider_format team_id team conference seed committee_rank
    bid_type qualification_reason conference_champion qualifying_conference first_round_bye
    outcome eliminated_round is_champion
""".split()
BASELINE_TARGET = "warehouse.baseline.ready.20260907"
CALLER_ROLES = ("anon", "authenticated", "analyst_ro")
PUBLIC_CALLER_ROLES = ("anon", "authenticated")
REGISTRY_TABLES = (
    "features.training_fits",
    "features.model_deployments",
    "features.model_deployment_history",
)
EXPECTED_LINE_SCORES = [
    (999900000001, 2099, 7, 0, 14, 3, 8, 0, 10, 7, 7, 3),
    (999900000002, 2099, None, 0, None, None, None, None, None, None, None, None),
]


def _query_as(conn, role, statement, values=None):
    try:
        with conn.cursor() as cur:
            cur.execute(sql.SQL("SET LOCAL ROLE {}").format(sql.Identifier(role)))
            cur.execute(statement, values)
            return cur.fetchall() if cur.description else None
    finally:
        conn.rollback()


def _assert_denied(
    conn,
    role,
    statement,
    values=None,
    error=psycopg2.errors.InsufficientPrivilege,
):
    try:
        with conn.cursor() as cur:
            cur.execute(sql.SQL("SET LOCAL ROLE {}").format(sql.Identifier(role)))
            with pytest.raises(error):
                cur.execute(statement, values)
    finally:
        conn.rollback()


def _assert_relations_queryable(conn, roles, relations):
    failures = []
    for role in roles:
        for schema_name, relation_name in relations:
            statement = sql.SQL("SELECT * FROM {}.{} LIMIT 1").format(
                sql.Identifier(schema_name), sql.Identifier(relation_name)
            )
            try:
                _query_as(conn, role, statement)
            except psycopg2.Error as exc:
                failures.append(f"{role}:{schema_name}.{relation_name}: {exc.diag.message_primary}")
    assert not failures, "caller relation checks failed:\n" + "\n".join(failures)


def _insert_representative_rows(conn):
    query(conn, ROWS_PATH.read_text())
    query(
        conn,
        """
        INSERT INTO features.model_metadata (
            model_version, train_through_season, ridge_alpha, winprob_ridge_alpha,
            platt_a, platt_b, train_seasons, n_train_games, feature_means,
            feature_diff_means, feature_diff_stds
        ) VALUES (
            'fixture-legacy-v0', 2098, 1.250, 2.500, 1.100000, -0.200000,
            ARRAY[2096, 2097, 2098]::bigint[], 42,
            '{"tempo": 1.5}'::jsonb, '{"d_tempo": 0.25}'::jsonb,
            '{"d_tempo": 2.0}'::jsonb
        );
        INSERT INTO features.model_coefficients (
            model_version, train_through_season, model_component,
            feature_order, feature_name, coefficient
        ) VALUES ('fixture-legacy-v0', 2098, 'margin', 0, 'intercept', 1.250000);
        """,
    )


def _fixture_snapshot(conn):
    return {
        "games": query(
            conn,
            "SELECT to_jsonb(g) FROM core.games g "
            "WHERE id BETWEEN 999900000001 AND 999900000002 ORDER BY id",
        ),
        "home_scores": query(
            conn,
            "SELECT to_jsonb(s) FROM core.games__home_line_scores s "
            "WHERE _dlt_root_id LIKE 'fixture-game-%' ORDER BY _dlt_parent_id, _dlt_list_idx",
        ),
        "away_scores": query(
            conn,
            "SELECT to_jsonb(s) FROM core.games__away_line_scores s "
            "WHERE _dlt_root_id LIKE 'fixture-game-%' ORDER BY _dlt_parent_id, _dlt_list_idx",
        ),
        "metadata": query(
            conn,
            "SELECT to_jsonb(m) FROM features.model_metadata m "
            "WHERE model_version='fixture-legacy-v0'",
        ),
        "coefficients": query(
            conn,
            "SELECT to_jsonb(c) FROM features.model_coefficients c "
            "WHERE model_version='fixture-legacy-v0'",
        ),
    }


def _assert_catalog_shape(conn):
    catalog = json.loads(CATALOG_PATH.read_text())
    expected_counts = {tuple(row[:2]): row[2] for row in catalog["object_counts"]}
    # F14 adds three private tables and six indexes; keep baseline evidence immutable.
    expected_counts[("meta", "r")] += 3
    expected_counts[("meta", "i")] += 6
    # The bounded house-Elo publication ledger adds four tables and nine indexes.
    expected_counts[("meta", "r")] += 4
    expected_counts[("meta", "i")] += 9
    # F19 policy plus two receipt lookup indexes and the ordinary public projection.
    expected_counts[("meta", "r")] += 1
    expected_counts[("meta", "i")] += 3
    expected_counts[("marts", "v")] = expected_counts.get(("marts", "v"), 0) + 1
    # 085 adds api.cfp_bracket and api.cfp_participants.
    expected_counts[("api", "v")] += 2
    # 087 adds the two append-only portal history tables.
    expected_counts[("recruiting", "r")] += 2
    expected_counts[("recruiting", "i")] += 6
    expected_counts[("recruiting", "S")] = expected_counts.get(("recruiting", "S"), 0) + 2
    assert query(
        conn,
        """
        SELECT n.nspname, c.relkind, count(*)
        FROM pg_class c
        JOIN pg_namespace n ON n.oid = c.relnamespace
        WHERE n.nspname = ANY(%s)
        GROUP BY 1, 2
        ORDER BY 1, 2
        """,
        (catalog["schemas"],),
    ) == [(*key, count) for key, count in sorted(expected_counts.items())]

    assert query(
        conn,
        "SELECT count(*), bool_and(ispopulated) FROM pg_matviews WHERE schemaname = ANY(%s)",
        (catalog["schemas"],),
    ) == [(60, True)]
    assert query(
        conn,
        "SELECT extname FROM pg_extension e JOIN pg_namespace n ON n.oid=e.extnamespace "
        "WHERE n.nspname='public' ORDER BY extname",
    ) == [("btree_gist",), ("fuzzystrmatch",), ("pg_trgm",), ("vector",)]
    assert query(
        conn,
        """
        SELECT parent_ns.nspname, parent.relname, child_ns.nspname, child.relname,
               pg_get_expr(child.relpartbound, child.oid)
        FROM pg_inherits
        JOIN pg_class parent ON parent.oid = inhparent
        JOIN pg_namespace parent_ns ON parent_ns.oid = parent.relnamespace
        JOIN pg_class child ON child.oid = inhrelid
        JOIN pg_namespace child_ns ON child_ns.oid = child.relnamespace
        WHERE parent_ns.nspname='core' AND parent.relname='plays'
          AND child_ns.nspname='core' AND child.relname='plays_y2026'
        """,
    ) == [("core", "plays", "core", "plays_y2026", "FOR VALUES IN ('2026')")]


def _assert_dlt_shape_and_static_seeds(conn):
    expected_columns = [
        ("betting", "lines", "spread", "double precision", "YES"),
        ("core", "games", "id", "bigint", "NO"),
        ("core", "games__home_line_scores", "_dlt_id", "character varying", "NO"),
        (
            "core",
            "games__home_line_scores",
            "_dlt_list_idx",
            "bigint",
            "NO",
        ),
        (
            "core",
            "games__home_line_scores",
            "_dlt_parent_id",
            "character varying",
            "NO",
        ),
        (
            "core",
            "games__home_line_scores",
            "_dlt_root_id",
            "character varying",
            "NO",
        ),
        ("core", "games__home_line_scores", "value", "bigint", "YES"),
        (
            "metrics",
            "ppa_teams",
            "defense__first_down",
            "bigint",
            "YES",
        ),
        (
            "metrics",
            "ppa_teams",
            "defense__first_down__v_double",
            "double precision",
            "YES",
        ),
        (
            "metrics",
            "pregame_win_probability",
            "spread__v_double",
            "double precision",
            "YES",
        ),
        ("recruiting", "recruits", "height", "bigint", "YES"),
        (
            "recruiting",
            "recruits",
            "height__v_double",
            "double precision",
            "YES",
        ),
    ]
    assert (
        query(
            conn,
            """
        SELECT table_schema, table_name, column_name, data_type, is_nullable
        FROM information_schema.columns
        WHERE (table_schema, table_name, column_name) IN (
            ('betting','lines','spread'),
            ('core','games','id'),
            ('core','games__home_line_scores','value'),
            ('core','games__home_line_scores','_dlt_root_id'),
            ('core','games__home_line_scores','_dlt_parent_id'),
            ('core','games__home_line_scores','_dlt_list_idx'),
            ('core','games__home_line_scores','_dlt_id'),
            ('metrics','ppa_teams','defense__first_down'),
            ('metrics','ppa_teams','defense__first_down__v_double'),
            ('metrics','pregame_win_probability','spread__v_double'),
            ('recruiting','recruits','height'),
            ('recruiting','recruits','height__v_double')
        )
        ORDER BY 1, 2, 3
        """,
        )
        == expected_columns
    )

    xwalk_seed_count = sum(
        line.startswith("INSERT INTO ref.team_name_xwalk")
        for line in (ROOT / "src/schemas/baseline/20260907_static_seeds.sql")
        .read_text()
        .splitlines()
    )
    assert query(
        conn,
        "SELECT (SELECT count(*) FROM ref.eras), "
        "(SELECT count(*) FROM pff.team_map), "
        "(SELECT count(*) FROM ref.team_name_xwalk)",
    ) == [(4, 137, xwalk_seed_count)]
    assert query(conn, "SELECT * FROM ref.get_era(2024) ORDER BY era_code") == [
        ("PLAYOFF_V2", "Playoff V2"),
        ("PORTAL_NIL", "Portal/NIL Era"),
    ]


def _assert_fixture_and_access(conn):
    assert (
        query(
            conn,
            """
        SELECT game_id, season, home_q1, home_q2, home_q3, home_q4, home_ot,
               away_q1, away_q2, away_q3, away_q4, away_ot
        FROM api.game_line_scores
        WHERE game_id BETWEEN 999900000001 AND 999900000002
        ORDER BY game_id
        """,
        )
        == EXPECTED_LINE_SCORES
    )
    assert query(
        conn,
        """
        SELECT count(*), count(DISTINCT (child_table, _dlt_parent_id, _dlt_list_idx)),
               bool_and(_dlt_root_id = _dlt_parent_id)
        FROM (
            SELECT 'home' AS child_table, _dlt_root_id, _dlt_parent_id, _dlt_list_idx
            FROM core.games__home_line_scores WHERE _dlt_root_id LIKE 'fixture-game-%'
            UNION ALL
            SELECT 'away' AS child_table, _dlt_root_id, _dlt_parent_id, _dlt_list_idx
            FROM core.games__away_line_scores WHERE _dlt_root_id LIKE 'fixture-game-%'
        ) nested
        """,
    ) == [(14, 14, True)]

    api_views = query(
        conn,
        "SELECT n.nspname, c.relname FROM pg_class c JOIN pg_namespace n "
        "ON n.oid=c.relnamespace WHERE n.nspname='api' AND c.relkind='v' ORDER BY 2",
    )
    public_views = query(
        conn,
        "SELECT n.nspname, c.relname FROM pg_class c JOIN pg_namespace n "
        "ON n.oid=c.relnamespace WHERE n.nspname='public' AND c.relkind='v' "
        "AND c.reloptions @> ARRAY['security_invoker=true'] ORDER BY 2",
    )
    assert len(api_views) == 56
    assert len(public_views) == 13
    _assert_relations_queryable(conn, CALLER_ROLES, api_views)
    _assert_relations_queryable(conn, PUBLIC_CALLER_ROLES, public_views)

    for role in CALLER_ROLES:
        _assert_denied(conn, role, "SELECT * FROM warehouse_control.schema_migrations")
        _assert_denied(conn, role, "SELECT * FROM scouting.players")
        _assert_denied(conn, role, "SELECT * FROM recruiting.transfer_portal_checks")
        _assert_denied(conn, role, "SELECT * FROM recruiting.transfer_portal_changes")
    for role in (*CALLER_ROLES, "warehouse_ingest"):
        for table in ("operation_runs", "api_quota_periods", "api_request_attempts"):
            _assert_denied(conn, role, f"SELECT * FROM meta.{table}")
    for role in ("anon", "authenticated"):
        assert _query_as(conn, role, "SELECT count(*) FROM features.training_fits") == [(0,)]
        assert _query_as(conn, role, "SELECT count(*) FROM marts.team_season_trajectory") == [(0,)]
        _assert_denied(conn, role, "DELETE FROM features.training_fits")
        _assert_denied(conn, role, "TRUNCATE features.training_fits CASCADE")
        analyst_result = _query_as(
            conn,
            role,
            "SELECT public.run_analyst_query(%s)",
            ("SELECT game_id, home_q2 FROM api.game_line_scores WHERE game_id=999900000001",),
        )
        assert analyst_result == [([{"game_id": 999900000001, "home_q2": 0}],)]
        assert (
            _query_as(
                conn,
                role,
                "SELECT * FROM public.get_player_detail('fixture-missing', 2099)",
            )
            == []
        )
    _assert_denied(conn, "analyst_ro", "SELECT * FROM features.training_fits")
    _assert_denied(conn, "analyst_ro", "SELECT * FROM marts.team_season_trajectory")
    _assert_denied(conn, "analyst_ro", "SELECT public.run_analyst_query('SELECT 1')")
    for role in PUBLIC_CALLER_ROLES:
        _assert_denied(
            conn,
            role,
            "SELECT public.run_analyst_query('SELECT * FROM scouting.players')",
            error=psycopg2.errors.InsufficientPrivilege,
        )
        _assert_denied(
            conn,
            role,
            "SELECT public.run_analyst_query('DELETE FROM api.game_line_scores')",
            error=psycopg2.errors.RaiseException,
        )


@pytest.mark.parametrize("bootstrap_path", ["fresh", "prior-baseline-upgrade"])
def test_managed_warehouse_catalog_data_and_access(
    warehouse_db,  # noqa: F811
    bootstrap_path,
):
    conn, _ = warehouse_db
    manifest = load_manifest(MANIFEST_PATH, ROOT)
    initial_search_path = query(conn, "SHOW search_path")

    if bootstrap_path == "fresh":
        plan = apply_manifest(conn, manifest, mode="bootstrap")
        assert [step.id for step in plan.pending] == [m.id for m in manifest.migrations]
        _insert_representative_rows(conn)
    else:
        baseline = apply_manifest(conn, manifest, mode="bootstrap", target=BASELINE_TARGET)
        assert [step.id for step in baseline.pending] == [
            migration.id for migration in manifest.migrations[:4]
        ]
        assert query(
            conn,
            "SELECT to_regclass('features.training_fits'), "
            "to_regclass('features.model_deployments'), "
            "to_regclass('features.model_deployment_history')",
        ) == [(None, None, None)]
        _insert_representative_rows(conn)
        before_upgrade = _fixture_snapshot(conn)
        upgrade = apply_manifest(conn, manifest, mode="upgrade")
        assert len(upgrade.pending) == len(manifest.migrations) - 4
        assert [step.id for step in upgrade.pending] == [
            migration.id for migration in manifest.migrations[4:]
        ]
        assert _fixture_snapshot(conn) == before_upgrade

    assert query(conn, "SHOW search_path") == initial_search_path
    assert query(conn, "SHOW row_security") == [("on",)]
    assert query(
        conn,
        "SELECT to_regclass('features.training_fits'), "
        "to_regclass('features.model_deployments'), "
        "to_regclass('features.model_deployment_history')",
    ) == [
        (
            "features.training_fits",
            "features.model_deployments",
            "features.model_deployment_history",
        )
    ]

    second = apply_manifest(conn, manifest, mode="upgrade")
    assert not second.pending
    assert [step.action for step in second.steps] == ["skip"] * len(manifest.migrations)

    _assert_catalog_shape(conn)
    _assert_dlt_shape_and_static_seeds(conn)
    _assert_fixture_and_access(conn)


def _cfp_rows(conn, view, key):
    """Every row of a CFP view, keyed by (season, key) and checked for duplicates."""
    rows = [row for (row,) in query(conn, f"SELECT to_jsonb(v) FROM {view} v")]
    keyed = {(row["season"], row[key]): row for row in rows}
    assert len(keyed) == len(rows), f"{view}: duplicate (season, {key})"
    return keyed


def _view_columns(conn, view):
    return [
        name
        for (name,) in query(
            conn,
            "SELECT attname FROM pg_attribute WHERE attrelid = %s::regclass AND attnum > 0 "
            "ORDER BY attnum",
            (view,),
        )
    ]


def _view_grants(conn, view):
    return query(
        conn,
        "SELECT pg_get_userbyid(a.grantee), a.privilege_type FROM pg_class c, "
        "aclexplode(c.relacl) a WHERE c.oid = %s::regclass ORDER BY 1, 2",
        (view,),
    )


def test_cfp_views_cover_four_and_twelve_team_seasons(warehouse_db):  # noqa: F811
    conn, _ = warehouse_db
    apply_manifest(conn, load_manifest(MANIFEST_PATH, ROOT), mode="bootstrap")
    query(conn, CFP_ROWS_PATH.read_text())

    assert _view_columns(conn, "api.cfp_bracket") == CFP_BRACKET_COLUMNS
    assert _view_columns(conn, "api.cfp_participants") == CFP_PARTICIPANT_COLUMNS
    bracket = _cfp_rows(conn, "api.cfp_bracket", "matchup_id")
    field = _cfp_rows(conn, "api.cfp_participants", "team_id")
    assert Counter(season for season, _ in bracket) == {2091: 3, 2092: 11, 2093: 1, 2094: 1}
    assert Counter(season for season, _ in field) == {2091: 4, 2092: 12, 2093: 1, 2094: 2}
    assert {(r["season"], r["bracket_format"], r["team_count"]) for r in bracket.values()} == {
        (2091, "4-team", 4),
        (2092, "12-team", 12),
        (2093, None, None),
        (2094, "12-team", 12),
    }
    assert {(r["season"], r["bracket_format"]) for r in field.values()} == {
        (2091, "4-team"),
        (2092, "12-team"),
        (2093, None),
        (2094, "12-team"),
    }

    def sides(season, matchup_id, *suffixes):
        row = bracket[(season, matchup_id)]
        return [[row[f"team{side}{suffix}"] for suffix in suffixes] for side in (1, 2)]

    # 4-team: scores follow team ids even when the slot 2 team is at home.
    assert bracket[(2091, 2)]["home_team_id"] == 103
    assert sides(2091, 2, "_id", "_points") == [[102, 24], [103, 17]]
    assert bracket[(2091, 2)]["winner_team_id"] == 102
    final = bracket[(2091, 3)]
    assert sides(2091, 3, "_id", "_points") == [[101, 27], [102, 20]]
    assert (final["winner_team_id"], final["winner"]) == (101, "Fixture Team 101")
    assert final["advances_to_matchup_id"] is None
    assert final["advances_to_slot"] is None
    assert final["advances_to_position"] is None
    assert [t for (s, t), row in field.items() if s == 2091 and row["is_champion"]] == [101]
    assert [field[(2091, team)]["is_champion"] for team in (102, 103, 104)] == [False] * 3

    # 12-team: completed, in progress, both known, one side known, undecided.
    upset = bracket[(2092, 1)]
    assert (upset["completed"], upset["winner_team_id"]) == (True, 209)
    live = bracket[(2092, 2)]
    assert sides(2092, 2, "_points") == [[14], [10]]
    assert (live["completed"], live["winner_team_id"], live["winner"]) == (False, None, None)
    not_played = bracket[(2092, 5)]
    assert sides(2092, 5, "_id", "_points") == [[201, None], [209, None]]
    assert (not_played["completed"], not_played["winner_team_id"]) == (False, None)
    assert sides(2092, 6, "_id", "_seed", "_from_matchup_id", "_from_slot") == [
        [204, 4, None, None],
        [None, None, 2, "FR2"],
    ]
    undecided = bracket[(2092, 11)]
    assert sides(2092, 11, "_seed", "_id", "", "_conference", "_points") == [[None] * 5] * 2
    assert sides(2092, 11, "_from_slot") == [["SF1"], ["SF2"]]
    assert (undecided["game_id"], undecided["completed"]) == (None, None)

    # A matchup with no slot rows or bracket document is still listed.
    assert sides(2093, 1, "_id", "_points") == [[None, None], [None, None]]

    # Every advancement target is in the same season and points back.
    for (season, matchup_id), row in bracket.items():
        if row["advances_to_matchup_id"] is None:
            continue
        target = bracket[(season, row["advances_to_matchup_id"])]
        assert target[f"team{row['advances_to_position']}_from_matchup_id"] == matchup_id

    byes = {
        team for (season, team), row in field.items() if season == 2092 and row["first_round_bye"]
    }
    first_round = {
        row[f"team{side}_id"]
        for (season, _), row in bracket.items()
        if season == 2092 and row["round"] == "first_round"
        for side in (1, 2)
    }
    assert byes == {201, 202, 203, 204}
    assert not byes & first_round
    assert (field[(2092, 203)]["seed"], field[(2092, 203)]["committee_rank"]) == (3, 9)
    assert {row["is_champion"] for (season, _), row in field.items() if season == 2092} == {None}

    # A season without a bracket document still lists its field, metadata intact.
    assert field[(2093, 301)] == {
        "season": 2093,
        "bracket_format": None,
        "team_count": None,
        "provider_format": None,
        "team_id": 301,
        "team": "Fixture Team 301",
        "conference": "Fixture Conference",
        "seed": 2,
        "committee_rank": 3,
        "bid_type": "fixture_automatic",
        "qualification_reason": "fixture_conference_champion",
        "conference_champion": True,
        "qualifying_conference": "Fixture Conference",
        "first_round_bye": True,
        "outcome": "eliminated",
        "eliminated_round": "quarterfinal",
        "is_champion": None,
    }

    # Two bracket documents: the later load supplies format and champion.
    tied = bracket[(2094, 1)]
    assert tied["provider_format"] == field[(2094, 401)]["provider_format"] == "fixture_latest"
    assert [field[(2094, team)]["is_champion"] for team in (401, 402)] == [True, False]

    # A repeated slot position is read from one row, NULLs included.
    assert sides(2094, 1, "_seed", "_id", "", "_conference", "_from_matchup_id", "_from_slot") == [
        [1, 401, "Fixture Team 401", "Fixture Conference", None, None],
        [4, 402, "Fixture Team 402", "Fixture Conference", None, None],
    ]

    # Equal scores in a completed game leave the winner unset.
    assert sides(2094, 1, "_points") == [[20], [20]]
    assert (tied["completed"], tied["winner_team_id"], tied["winner"]) == (True, None, None)
    assert (tied["round_name"], tied["bowl_name"], tied["venue"]) == (
        "Fixture Semifinal",
        "Fixture Bowl",
        "Fixture Stadium",
    )
    # The game's start date wins over the scheduled one, which is the fallback.
    assert datetime.fromisoformat(tied["start_date"]) == datetime.fromisoformat(
        "2095-01-02T01:30:00+00:00"
    )
    assert datetime.fromisoformat(undecided["start_date"]) == datetime.fromisoformat(
        "2092-01-29T00:00:00+00:00"
    )

    # Applying the file again changes neither the rows nor the grants.
    grants = {view: _view_grants(conn, view) for view in CFP_VIEWS}
    query(conn, CFP_MIGRATION_PATH.read_text())
    assert _cfp_rows(conn, "api.cfp_bracket", "matchup_id") == bracket
    assert _cfp_rows(conn, "api.cfp_participants", "team_id") == field
    sibling_grants = _view_grants(conn, "api.game_line_scores")
    for view, row_count in zip(CFP_VIEWS, (len(bracket), len(field)), strict=True):
        assert _view_grants(conn, view) == grants[view] == sibling_grants
        for role in CALLER_ROLES:
            assert _query_as(conn, role, f"SELECT count(*) FROM {view}") == [(row_count,)]
            assert query(
                conn,
                "SELECT has_table_privilege(%s, %s, 'INSERT, UPDATE, DELETE, TRUNCATE')",
                (role, view),
            ) == [(False,)]
        # Owner-rights, like every other api view.
        assert query(conn, "SELECT reloptions FROM pg_class WHERE oid = %s::regclass", (view,)) == [
            (None,)
        ]
