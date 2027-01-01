"""Static checks for the College Football Playoff views (migration 085).

The api grant guard (test_api_grants.py) scans src/schemas/api/ only, and these
views ship as a managed migration, so their grants and rollout path are pinned
here. Executed behavior is covered in test_warehouse_bootstrap_sql.py.
"""

from pathlib import Path

import pytest

from scripts.warehouse_migrations import load_manifest

ROOT = Path(__file__).resolve().parents[1]
MIGRATION = ROOT / "src/schemas/migrations/085_cfp_bracket_api.sql"
VIEWS = ("api.cfp_bracket", "api.cfp_participants")


def _code() -> str:
    return "\n".join(line.split("--", 1)[0] for line in MIGRATION.read_text().splitlines())


@pytest.mark.parametrize("name", ["warehouse-manifest.json", "production-manifest.json"])
def test_manifest_lists_the_migration(name):
    manifest = load_manifest(ROOT / "src/schemas" / name, ROOT)
    entries = [
        (migration.id, migration.kind)
        for migration in manifest.migrations
        if migration.path == MIGRATION.relative_to(ROOT).as_posix()
    ]
    assert entries == [("warehouse.api.085", "immutable")]


@pytest.mark.parametrize("view", VIEWS)
def test_view_grants_the_caller_roles(view):
    assert f"CREATE OR REPLACE VIEW {view} AS" in _code()
    assert f"GRANT SELECT ON {view} TO anon, authenticated, analyst_ro;" in _code()


def test_views_keep_owner_rights():
    assert "security_invoker" not in _code().lower()
