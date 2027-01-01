"""Transfer portal history recorder (migration 087). No database is used."""

import re
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from unittest.mock import MagicMock

import psycopg2
import pytest
from psycopg2.extensions import TRANSACTION_STATUS_IDLE

from scripts.warehouse_migrations import load_manifest
from src.pipelines import run
from src.pipelines.sources import recruiting
from src.pipelines.utils import portal_history
from src.pipelines.utils.portal_history import (
    TRACKED_FIELDS,
    KnownEntry,
    PortalResponse,
    PortalResponseCollector,
    PortalShapeError,
    absence_rule,
    build_entries,
    canonical_values,
    entry_key,
    plan_check,
    record_portal_responses,
)

ROOT = Path(__file__).resolve().parents[1]
SCHEMAS = ROOT / "src" / "schemas"
MIGRATION = SCHEMAS / "migrations" / "087_transfer_portal_history.sql"
SEASON = 2027
T0 = datetime(2027, 1, 2, 9, tzinfo=UTC)
NOTHING = ({}, {})


@pytest.fixture(autouse=True)
def _no_database(monkeypatch):
    # CI's test job has the production URL in its environment.
    def refuse(*args, **kwargs):
        raise AssertionError("unit tests must not open a database connection")

    monkeypatch.setattr(psycopg2, "connect", refuse)


def hours(count):
    return T0 + timedelta(hours=count)


def portal_row(first="Jane", last="Doe", origin="Baylor", season=SEASON, **overrides):
    row = {
        "season": season,
        "firstName": first,
        "lastName": last,
        "position": "QB",
        "origin": origin,
        "destination": None,
        "transferDate": "2027-01-01T12:00:00.000Z",
        "rating": 0.9,
        "stars": 4,
        "eligibility": "Immediate",
    }
    row.update(overrides)
    return row


def players(count, start=0):
    return [portal_row(first=f"Player{number}") for number in range(start, start + count)]


def key_of(row):
    return entry_key(canonical_values(row))


def step(state, rows, at):
    """Plan one response and apply it to the saved state, as the database would."""
    known, pending = state
    plan = plan_check(PortalResponse(SEASON, at, rows), known, pending)
    known = dict(known)
    for change in plan.changes:
        known[change.entry.key] = KnownEntry(
            change.entry, change.version, change.change_type == "removed"
        )
    return (known, plan.pending), plan


def only_entry(rows):
    entries, invalid = build_entries(rows, SEASON)
    assert invalid == 0
    (entry,) = entries.values()
    return entry


# -- canonical values and identity ---------------------------------------------


def test_provider_fields_map_to_all_tracked_fields():
    values = canonical_values(portal_row(destination="Texas"))

    assert tuple(values) == TRACKED_FIELDS
    assert values == {
        "first_name": "Jane",
        "last_name": "Doe",
        "origin": "Baylor",
        "position": "QB",
        "destination": "Texas",
        "transfer_date": datetime(2027, 1, 1, 12, tzinfo=UTC),
        "rating": Decimal("0.9"),
        "stars": 4,
        "eligibility": "Immediate",
    }


def test_equivalent_ratings_and_dates_have_the_same_hash():
    hashes = {
        only_entry([portal_row(rating=rating, transferDate=date)]).entry_hash
        for rating, date in [
            (0.9, "2027-01-01T12:00:00Z"),
            (0.90, "2027-01-01T12:00:00+00:00"),
            ("0.9000", "2027-01-01T12:00:00.000Z"),
        ]
    }

    assert len(hashes) == 1


def test_blank_strings_become_none():
    values = canonical_values(
        portal_row(
            position="  ",
            destination="",
            eligibility=" ",
            transferDate="",
            rating="",
            stars=" ",
            origin="",
        )
    )

    for field in (
        "position",
        "destination",
        "eligibility",
        "transfer_date",
        "rating",
        "stars",
        "origin",
    ):
        assert values[field] is None, field


@pytest.mark.parametrize(
    "overrides",
    [{"rating": True}, {"stars": 3.5}, {"transferDate": "soon"}, {"rating": "high"}],
    ids=["boolean_rating", "fractional_stars", "unparsable_date", "unparsable_rating"],
)
def test_bad_values_raise(overrides):
    with pytest.raises(ValueError):
        canonical_values(portal_row(**overrides))


def test_key_normalization():
    base = key_of(portal_row(first="Jane", last="Van Dyke", origin="Ohio State"))

    assert key_of(portal_row(first=" JANE ", last="van   dyke", origin="OHIO  STATE")) == base
    assert key_of(portal_row(first="Ｊａｎｅ", last="Van Dyke", origin="Ohio State")) == base
    assert key_of(portal_row(first="J.D.")) != key_of(portal_row(first="JD"))
    assert re.fullmatch(r"[0-9a-f]{64}", key_of(portal_row(origin=None)))


# -- entries -------------------------------------------------------------------


def test_identical_duplicates_collapse():
    entry = only_entry([portal_row(), portal_row(rating="0.900")])

    assert entry.colliding is None


def test_colliding_rows_do_not_depend_on_response_order():
    older = portal_row(destination="Texas", transferDate="2027-01-01T00:00:00Z")
    newer = portal_row(destination="Oregon", transferDate="2027-01-03T00:00:00Z")

    forward = only_entry([older, newer])
    backward = only_entry([newer, older])

    assert forward == backward
    assert forward.values["destination"] == "Oregon"
    assert sorted(member["destination"] for member in forward.colliding) == ["Oregon", "Texas"]


@pytest.mark.parametrize(
    "bad",
    [
        portal_row(season=2026),
        portal_row(firstName="  "),
        portal_row(lastName=None),
        "not a row",
    ],
    ids=["wrong_season", "missing_first_name", "missing_last_name", "not_an_object"],
)
def test_invalid_rows_are_counted(bad):
    entries, invalid = build_entries([bad, portal_row(first="Good")], SEASON)

    assert invalid == 1
    assert len(entries) == 1


# -- planning ------------------------------------------------------------------


def test_first_response_is_all_baseline():
    _, plan = step(NOTHING, players(3), T0)

    assert [(c.change_type, c.version) for c in plan.changes] == [("baseline", 1)] * 3
    assert plan.absence_rule == "standard"
    assert (plan.distinct_entries, plan.known_entries, plan.absent_entries) == (3, 0, 0)


def test_new_entry_later_is_entered():
    state, _ = step(NOTHING, players(2), T0)

    _, plan = step(state, players(3), hours(24))

    assert [(c.change_type, c.version) for c in plan.changes] == [("entered", 1)]


def test_changed_values_name_the_fields():
    state, _ = step(NOTHING, [portal_row()], T0)

    _, plan = step(state, [portal_row(destination="Texas", rating=0.95)], hours(24))

    (change,) = plan.changes
    assert (change.change_type, change.version) == ("changed", 2)
    assert change.changed_fields == ("destination", "rating")


def test_unchanged_data_writes_no_changes():
    state, _ = step(NOTHING, players(3), T0)

    _, plan = step(state, players(3), hours(24))

    assert plan.changes == ()


def test_different_hash_with_equal_fields_is_not_a_change():
    (known, pending), _ = step(NOTHING, [portal_row()], T0)
    known = {
        key: replace(value, entry=replace(value.entry, entry_hash="0" * 64))
        for key, value in known.items()
    }

    _, plan = step((known, pending), [portal_row()], hours(24))

    assert plan.changes == ()


def test_one_absence_is_pending():
    state, _ = step(NOTHING, players(2), T0)

    _, plan = step(state, players(1), hours(24))

    assert plan.changes == ()
    ((key, absence),) = plan.pending.items()
    assert key == key_of(players(2)[1])
    assert (absence.since, absence.checks) == (hours(24), 1)


def test_second_absence_after_a_day_removes_and_keeps_last_values():
    state, _ = step(NOTHING, players(2), T0)
    state, _ = step(state, players(1), hours(24))

    _, plan = step(state, players(1), hours(48))

    (change,) = plan.changes
    assert (change.change_type, change.version) == ("removed", 2)
    assert change.absent_since == hours(24)
    assert change.entry.values["first_name"] == "Player1"
    assert change.entry.values["rating"] == Decimal("0.9")
    assert plan.pending == {}


def test_second_absence_after_two_hours_is_still_pending():
    state, _ = step(NOTHING, players(2), T0)
    state, _ = step(state, players(1), hours(24))

    _, plan = step(state, players(1), hours(26))

    assert plan.changes == ()
    (absence,) = plan.pending.values()
    assert (absence.since, absence.checks) == (hours(24), 2)


def test_sighting_restarts_the_counter():
    state, _ = step(NOTHING, players(2), T0)
    state, _ = step(state, players(1), hours(24))
    state, _ = step(state, players(2), hours(48))

    _, plan = step(state, players(1), hours(72))

    assert plan.changes == ()
    (absence,) = plan.pending.values()
    assert (absence.since, absence.checks) == (hours(72), 1)


def test_removed_entry_that_returns():
    state, _ = step(NOTHING, players(2), T0)
    state, _ = step(state, players(1), hours(24))
    state, _ = step(state, players(1), hours(48))
    back = portal_row(first="Player1", destination="Texas")

    _, plan = step(state, [*players(1), back], hours(72))

    (change,) = plan.changes
    assert (change.change_type, change.version) == ("returned", 3)
    assert change.changed_fields == ("destination",)


def test_still_absent_after_removal_writes_nothing():
    state, _ = step(NOTHING, players(2), T0)
    state, _ = step(state, players(1), hours(24))
    state, _ = step(state, players(1), hours(48))

    _, plan = step(state, players(1), hours(72))

    assert plan.changes == ()
    assert plan.pending == {}
    assert plan.absent_entries == 0


# -- incomplete responses ------------------------------------------------------


def test_empty_response_moves_no_counter():
    state, _ = step(NOTHING, players(2), T0)
    state, first = step(state, players(1), hours(24))

    _, plan = step(state, [], hours(48))

    assert plan.absence_rule == "not_counted"
    assert plan.changes == ()
    assert plan.pending == first.pending


def test_invalid_row_records_good_rows_but_not_absences():
    state, _ = step(NOTHING, players(2), T0)

    _, plan = step(state, [players(1)[0], portal_row(first="New"), "junk"], hours(24))

    assert plan.absence_rule == "not_counted"
    assert plan.invalid_rows == 1
    assert [c.change_type for c in plan.changes] == ["entered"]
    assert plan.pending == {}


@pytest.mark.parametrize(
    "absent,expected",
    [(50, "standard"), (51, "mass"), (500, "mass"), (501, "not_counted")],
)
def test_absence_thresholds(absent, expected):
    rule = absence_rule(distinct=1000 - absent, invalid=0, absent=absent, active=1000)

    assert rule == expected


def test_small_feed_uses_the_absolute_floor():
    state, _ = step(NOTHING, players(20), T0)

    _, plan = step(state, players(5), hours(24))

    assert (plan.absent_entries, plan.absence_rule) == (15, "standard")


def test_mass_absence_needs_longer_confirmation():
    state, _ = step(NOTHING, players(100), T0)
    for elapsed in (0, 24, 48):
        state, plan = step(state, players(60), hours(24 + elapsed))
        assert plan.absence_rule == "mass"
        assert plan.changes == ()
        assert len(plan.pending) == 40

    _, plan = step(state, players(60), hours(24 + 72))

    assert [c.change_type for c in plan.changes] == ["removed"] * 40


def test_not_counted_check_neither_clears_nor_advances_the_counter():
    state, _ = step(NOTHING, players(2), T0)
    state, first = step(state, players(1), hours(24))
    state, skipped = step(state, [], hours(36))
    assert skipped.pending == first.pending

    _, plan = step(state, players(1), hours(48))

    (change,) = plan.changes
    assert (change.change_type, change.absent_since) == ("removed", hours(24))


def test_sighting_in_a_not_counted_check_clears_the_counter():
    state, _ = step(NOTHING, players(2), T0)
    state, _ = step(state, players(1), hours(24))

    _, plan = step(state, [*players(2), "junk"], hours(36))

    assert plan.absence_rule == "not_counted"
    assert plan.pending == {}


def test_response_with_no_valid_rows_raises():
    with pytest.raises(PortalShapeError):
        step(NOTHING, [portal_row(season=2026)], T0)


def test_field_missing_from_every_row_raises():
    state, _ = step(NOTHING, players(2), T0)
    renamed = players(2)
    for row in renamed:
        row["score"] = row.pop("rating")

    with pytest.raises(PortalShapeError, match="rating"):
        step(state, renamed, hours(24))


def test_missing_field_is_accepted_when_no_entry_has_a_value():
    state, _ = step(NOTHING, [portal_row(destination=None)], T0)
    without = portal_row()
    del without["destination"]

    _, plan = step(state, [without], hours(24))

    assert plan.changes == ()


# -- wiring --------------------------------------------------------------------


@pytest.fixture
def portal_api(monkeypatch):
    """Serve the portal from a dict of year -> rows through the real source."""
    responses = {2027: [portal_row()], 2028: []}

    def serve(client, endpoint, params=None):
        assert endpoint == "/player/portal"
        payload = responses[params["year"]]
        return [dict(row) for row in payload] if isinstance(payload, list) else payload

    monkeypatch.setattr(recruiting, "get_client", MagicMock())
    monkeypatch.setattr(recruiting, "make_request", serve)
    return responses


def fake_pipeline(monkeypatch, error=None):
    def load(source):
        list(source.resources["transfer_portal"])
        if error is not None:
            raise error
        return "loaded"

    pipeline = MagicMock()
    pipeline.run.side_effect = load
    monkeypatch.setattr(run.dlt, "pipeline", lambda **kwargs: pipeline)


def test_collector_receives_one_response_per_year(portal_api):
    collector = PortalResponseCollector()
    source = recruiting.recruiting_source(years=[2027, 2028], on_portal_response=collector)

    yielded = list(source.resources["transfer_portal"])

    assert yielded == portal_api[2027]
    assert [(r.season, r.rows) for r in collector.responses] == [
        (2027, portal_api[2027]),
        (2028, []),
    ]
    assert all(r.fetched_at.tzinfo is not None for r in collector.responses)


def test_source_works_without_the_callback(portal_api):
    source = recruiting.recruiting_source(years=[2027])

    assert list(source.resources["transfer_portal"]) == portal_api[2027]


def test_pipeline_records_after_a_successful_run(portal_api, monkeypatch):
    fake_pipeline(monkeypatch)
    record = MagicMock()
    monkeypatch.setattr(run, "record_portal_responses", record)

    assert run.run_recruiting_pipeline(years=[2027]) == "loaded"

    (responses,) = record.call_args.args
    assert [(r.season, r.rows) for r in responses] == [(2027, portal_api[2027])]
    record.assert_called_once()


@pytest.mark.parametrize("recorder_error", [None, RuntimeError("recorder failed")])
def test_load_error_survives_and_the_response_is_recorded(portal_api, monkeypatch, recorder_error):
    fake_pipeline(monkeypatch, error=RuntimeError("load failed"))
    record = MagicMock(side_effect=recorder_error)
    monkeypatch.setattr(run, "record_portal_responses", record)

    with pytest.raises(RuntimeError, match="load failed"):
        run.run_recruiting_pipeline(years=[2027])

    (responses,) = record.call_args.args
    assert [r.season for r in responses] == [2027]


def test_recorder_error_after_a_successful_run_propagates(portal_api, monkeypatch):
    fake_pipeline(monkeypatch)
    monkeypatch.setattr(
        run, "record_portal_responses", MagicMock(side_effect=RuntimeError("recorder failed"))
    )

    with pytest.raises(RuntimeError, match="recorder failed"):
        run.run_recruiting_pipeline(years=[2027])


def test_seasons_before_2027_open_no_connection(portal_api, monkeypatch):
    assert record_portal_responses([PortalResponse(2026, T0, [portal_row(season=2026)])]) == []
    portal_api[2026] = [portal_row(season=2026)]
    fake_pipeline(monkeypatch)

    assert run.run_recruiting_pipeline(years=[2026]) == "loaded"


# -- static --------------------------------------------------------------------


@pytest.mark.parametrize("name", ["warehouse-manifest.json", "production-manifest.json"])
def test_manifests_list_the_migration_after_086(name):
    migrations = load_manifest(SCHEMAS / name, ROOT).migrations
    ids = [migration.id for migration in migrations]
    position = ids.index("warehouse.recruiting.087")

    assert position == ids.index("warehouse.access.086") + 1
    assert migrations[position].kind == "immutable"
    assert migrations[position].path == MIGRATION.relative_to(ROOT).as_posix()


def test_migration_grants_nothing():
    code = re.sub(r"--[^\n]*", "", MIGRATION.read_text())

    assert not re.search(r"\bgrant\b", code, re.IGNORECASE)


# -- invalid rows --------------------------------------------------------------


@pytest.mark.parametrize(
    "field", ["firstName", "lastName", "origin", "position", "destination", "eligibility"]
)
def test_nul_character_makes_the_row_invalid(field):
    bad = portal_row(**{field: "a\x00b"})

    with pytest.raises(ValueError, match="NUL"):
        canonical_values(bad)
    entries, invalid = build_entries([bad, portal_row(first="Good")], SEASON)
    assert (len(entries), invalid) == (1, 1)


def test_invalid_rows_log_a_bounded_sample_without_names(caplog):
    rows = [
        portal_row(first="Zebulon"),
        "junk",
        portal_row(first="Zebulon", season=2026),
        portal_row(first="Zebulon", transferDate="Zebulon"),
        portal_row(first="Zebulon", lastName=None),
        portal_row(first="Zebulon", stars=3.5),
        portal_row(first="Zebulon", rating=True),
    ]

    _, invalid = build_entries(rows, SEASON)

    assert invalid == 6
    (logged,) = caplog.records
    assert logged.levelname == "WARNING"
    assert logged.args == (
        SEASON,
        6,
        [
            (1, "not an object"),
            (2, "season is not the requested year"),
            (3, "transfer_date is not an ISO date"),
            (4, "first and last name are required"),
            (5, "stars must be a whole number"),
        ],
    )
    assert "Zebulon" not in caplog.text


def test_valid_rows_log_nothing(caplog):
    build_entries(players(2), SEASON)

    assert caplog.records == []


# -- failing responses and seasons ---------------------------------------------


def fake_connection(monkeypatch):
    """A connection to installed, empty history tables."""
    cur = MagicMock()
    cur.fetchone.side_effect = [("checks", "changes"), None]
    cur.fetchall.return_value = []
    conn = MagicMock(autocommit=False, closed=0)
    conn.get_transaction_status.return_value = TRANSACTION_STATUS_IDLE
    conn.cursor.return_value.__enter__.return_value = cur
    monkeypatch.setattr(psycopg2, "connect", lambda *args, **kwargs: conn)
    monkeypatch.setattr(portal_history, "get_db_url", lambda: "unused")
    return conn, cur


@pytest.mark.parametrize("payload", [{}, {"data": []}], ids=["empty_object", "wrapped_list"])
def test_non_list_response_fails_the_recruiting_load(portal_api, monkeypatch, payload):
    portal_api[2027] = payload
    fake_pipeline(monkeypatch)
    conn, cur = fake_connection(monkeypatch)

    with pytest.raises(PortalShapeError, match="not a list"):
        run.run_recruiting_pipeline(years=[2027])

    assert not any("INSERT" in call.args[0] for call in cur.execute.call_args_list)
    conn.commit.assert_not_called()
    conn.rollback.assert_called_once()
    conn.close.assert_called_once()


@pytest.mark.parametrize("closed", [0, 2], ids=["connection_open", "connection_closed"])
def test_one_failed_season_does_not_stop_the_others(monkeypatch, closed):
    conn, _ = fake_connection(monkeypatch)
    first_error = RuntimeError("2027 failed")
    attempted = []

    def record_one(connection, response):
        attempted.append(response.season)
        if response.season == 2027:
            connection.closed = closed
            raise first_error
        if response.season == 2029:
            raise RuntimeError("2029 failed")

    monkeypatch.setattr(portal_history, "record_portal_response", record_one)
    responses = [PortalResponse(season, T0, []) for season in (2027, 2028, 2029)]

    with pytest.raises(RuntimeError) as raised:
        record_portal_responses(responses)

    assert raised.value is first_error
    assert attempted == ([2027] if closed else [2027, 2028, 2029])
    conn.close.assert_called_once()
