"""Unit coverage for generic receipt-backed flat-file publication."""

from __future__ import annotations

import hashlib
import io
import logging
import uuid
from dataclasses import replace
from datetime import UTC, date, datetime

import psycopg2
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from src.pipelines.config.source_publication_assets import (
    SDV_FPI_PUBLICATION,
    SDV_GAME_XWALK_PUBLICATION,
    SDV_RATINGS_PUBLICATION,
    SDV_TEAM_XWALK_PUBLICATION,
    SOURCE_PUBLICATION_ASSETS,
)
from src.pipelines.sources.flat_files import REGISTRY, ParseContext
from src.pipelines.sources.flatfile_parsers.sportsdataverse import parse_game_xwalk
from src.pipelines.utils import flat_file_publication as publication
from src.pipelines.utils.file_fetcher import FetchedFile

RUN_ID = "11111111-1111-4111-8111-111111111111"
GENERATION_ID = "22222222-2222-4222-8222-222222222222"


def fpi_row(**overrides):
    row = {column: None for column in SDV_FPI_PUBLICATION.columns}
    row.update(
        season=2025,
        season_type=2,
        week=0,
        team_id=333,
        last_updated=datetime(2025, 8, 1, tzinfo=UTC),
        run_date_time_key=20250801000000,
        snapshot_out_of_sequence=False,
        fpi=1.25,
        snapshot_is_contemporaneous=True,
    )
    row.update(overrides)
    return row


def team_row(**overrides):
    row = {
        "season": 2025,
        "norm_key": "example owls",
        "xwalk_key": "example owls#None",
        "espn_team_id": None,
        "espn_team": None,
        "espn_abbreviation": None,
        "fox_team_id": None,
        "fox_team": None,
        "fox_abbreviation": None,
        "yahoo_team_id": None,
        "yahoo_team": None,
        "yahoo_abbreviation": None,
        "matched_sources": "fox",
    }
    row.update(overrides)
    return row


def game_row(**overrides):
    row = {
        "season": 2025,
        "matchup_key": "away|home",
        "yahoo_date": date(2025, 9, 1),
        "espn_game_id": None,
        "fox_game_id": None,
        "yahoo_game_id": "123",
        "yahoo_global_game_id": "global-123",
        "home_team": "Home Owls",
        "away_team": "Away Bears",
        "espn_date": None,
        "fox_date": None,
        "matched_sources": "yahoo",
    }
    row.update(overrides)
    return row


def plan(asset, season=2025):
    return {
        "protocol": "sdv-season-file-v1",
        "source_name": asset.source_name,
        "asset_key": asset.asset_key,
        "coverage_key": f"season:{season}",
        "season": season,
        "expected_generation_id": None,
        "parser_contract": asset.parser_contract,
    }


def install_ids(monkeypatch):
    values = iter((uuid.UUID(RUN_ID), uuid.UUID(GENERATION_ID)))
    monkeypatch.setattr(publication.uuid, "uuid4", lambda: next(values))


def test_assets_enroll_all_sources_with_stable_season_evidence():
    assert tuple(SOURCE_PUBLICATION_ASSETS) == (
        "sdv_ratings_weekly",
        "sdv_fpi_weekly",
        "sdv_team_xwalk",
        "sdv_game_xwalk",
    )
    assert SDV_RATINGS_PUBLICATION.season_basis("local_file") == "artifact_field"
    assert SDV_FPI_PUBLICATION.season_basis("registered_url") == "artifact_field"
    assert SDV_TEAM_XWALK_PUBLICATION.season_basis("registered_url") == ("registered_artifact_name")
    assert SDV_GAME_XWALK_PUBLICATION.season_basis("local_file") == "caller_declared"
    with pytest.raises(ValueError, match="artifact origin"):
        SDV_FPI_PUBLICATION.season_basis("unknown")


@pytest.mark.parametrize(
    "source,asset",
    [
        ("sdv_fpi_weekly", SDV_FPI_PUBLICATION),
        ("sdv_team_xwalk", SDV_TEAM_XWALK_PUBLICATION),
        ("sdv_game_xwalk", SDV_GAME_XWALK_PUBLICATION),
    ],
)
def test_only_exact_canonical_specs_are_accepted(source, asset):
    assert publication._asset_for(REGISTRY[source], 2025) is asset
    with pytest.raises(ValueError, match="canonical"):
        publication._asset_for(replace(REGISTRY[source]), 2025)


@pytest.mark.parametrize(
    "spec,season",
    [
        (replace(REGISTRY["sdv_fpi_weekly"]), 2025),
        (REGISTRY["sdv_game_xwalk"], 2201),
        (REGISTRY["massey"], 2025),
    ],
)
def test_run_returns_failed_result_when_generic_preflight_rejects(monkeypatch, spec, season):
    install_ids(monkeypatch)
    monkeypatch.setattr(
        publication,
        "get_db_url",
        lambda: pytest.fail("preflight must run before database configuration"),
    )
    result = publication.run_source_publication(spec, season=season)
    assert result["source"] == spec.name
    assert result["status"] == "failed"
    assert result["run_id"] == RUN_ID
    assert result["generation_id"] == GENERATION_ID


def test_plan_requires_exact_source_protocol_and_generation():
    expected = plan(SDV_FPI_PUBLICATION)
    assert publication._validated_plan(expected, SDV_FPI_PUBLICATION, 2025) == expected
    with pytest.raises(publication.SourcePublicationError, match="invalid source plan"):
        publication._validated_plan({**expected, "extra": True}, SDV_FPI_PUBLICATION, 2025)
    with pytest.raises(publication.SourcePublicationError, match="mismatched"):
        publication._validated_plan(
            {**expected, "source_name": "sdv_game_xwalk"}, SDV_FPI_PUBLICATION, 2025
        )
    with pytest.raises(publication.SourcePublicationError, match="invalid expected"):
        publication._validated_plan(
            {**expected, "expected_generation_id": "bad"}, SDV_FPI_PUBLICATION, 2025
        )


def test_team_rows_preserve_all_null_provider_ids_and_verify_derived_key():
    publication._validate_parsed_rows([team_row()], 1, SDV_TEAM_XWALK_PUBLICATION, 2025)
    publication._validate_parsed_rows(
        [team_row(fox_team_id="fox-1", xwalk_key="example owls#fox-1")],
        1,
        SDV_TEAM_XWALK_PUBLICATION,
        2025,
    )
    with pytest.raises(publication.SourcePublicationError, match="derived xwalk_key"):
        publication._validate_parsed_rows(
            [team_row(xwalk_key="wrong")], 1, SDV_TEAM_XWALK_PUBLICATION, 2025
        )


@pytest.mark.parametrize(
    "row,message",
    [
        (fpi_row(last_updated=datetime(2025, 8, 1)), "timezone-aware"),
        (fpi_row(season_type=1), "season_type"),
        (fpi_row(week=-1), "nonnegative"),
        (fpi_row(team_id=0), "positive"),
    ],
)
def test_fpi_domain_and_timezone_validation(row, message):
    with pytest.raises(publication.SourcePublicationError, match=message):
        publication._validate_parsed_rows([row], 1, SDV_FPI_PUBLICATION, 2025)


def _parquet_bytes(row):
    buffer = io.BytesIO()
    pq.write_table(pa.Table.from_pylist([row]), buffer)
    return buffer.getvalue()


@pytest.mark.parametrize("added_column", ["season", "xwalk_key"])
def test_team_raw_schema_rejects_conflicting_parser_derived_columns(added_column):
    raw_row = team_row()
    raw_row.pop("season")
    raw_row.pop("xwalk_key")
    raw_row[added_column] = 2024 if added_column == "season" else "upstream#key"
    with pytest.raises(publication.SourcePublicationError, match="raw columns"):
        publication._raw_row_count(_parquet_bytes(raw_row), SDV_TEAM_XWALK_PUBLICATION, 2025)


def test_raw_schema_rejects_duplicate_column_names(monkeypatch):
    class Schema:
        names = [*SDV_GAME_XWALK_PUBLICATION.columns[1:], "matchup_key"]

    class Parquet:
        schema_arrow = Schema()

    monkeypatch.setattr(publication.pyarrow.parquet, "ParquetFile", lambda stream: Parquet())
    with pytest.raises(publication.SourcePublicationError, match="raw columns"):
        publication._raw_row_count(b"unused", SDV_GAME_XWALK_PUBLICATION, 2025)


@pytest.mark.parametrize(
    "column,value,message",
    [
        ("season_type", 2.5, "non-integer"),
        ("snapshot_out_of_sequence", "false", "non-boolean"),
    ],
)
def test_fpi_raw_values_are_checked_before_lossy_parser_coercion(column, value, message):
    raw = fpi_row()
    raw["last_updated"] = "2025-08-01T00:00:00Z"
    raw[column] = value
    with pytest.raises(publication.SourcePublicationError, match=message):
        publication._raw_row_count(_parquet_bytes(raw), SDV_FPI_PUBLICATION, 2025)


@pytest.mark.parametrize("column", ["fpi", "projectedt", "totefficiencyrank"])
@pytest.mark.parametrize("value", [True, "1.25", float("nan"), float("inf"), 2**53 + 1])
def test_fpi_raw_metrics_reject_type_drift_and_lossy_values(column, value):
    raw = fpi_row(**{column: value})
    with pytest.raises(publication.SourcePublicationError, match=f"raw column {column}"):
        publication._raw_row_count(_parquet_bytes(raw), SDV_FPI_PUBLICATION, 2025)


@pytest.mark.parametrize("value", [None, 0, 2**53, -1.25, 0.0, 1.25])
def test_fpi_raw_metrics_accept_null_and_lossless_finite_numbers(value):
    raw = fpi_row(fpi=value)
    assert publication._raw_row_count(_parquet_bytes(raw), SDV_FPI_PUBLICATION, 2025) == 1


@pytest.mark.parametrize("value", [True, "1.25"])
def test_bad_raw_fpi_metric_fails_before_parser_staging_or_publication(
    monkeypatch, tmp_path, value
):
    install_ids(monkeypatch)
    raw = _parquet_bytes(fpi_row(fpi=value))
    sha = hashlib.sha256(raw).hexdigest()
    path = tmp_path / "fpi.parquet"
    path.write_bytes(raw)
    failures = []
    reached = []
    monkeypatch.setattr(publication, "get_db_url", lambda: "postgres://fixture")
    monkeypatch.setattr(publication, "_get_plan", lambda dsn, asset, season: plan(asset))

    def start(dsn, run_id, selected_plan, state):
        state.started = True

    def forbidden(*args, **kwargs):
        reached.append("parser_or_publication")
        raise AssertionError("invalid raw metrics must not reach the parser or publication")

    monkeypatch.setattr(publication, "_start_run", start)
    monkeypatch.setattr(
        publication,
        "fetch_file",
        lambda target: FetchedFile(content=raw, sha256=sha, source_url=str(path)),
    )
    for name in ("resolve_parser", "_stage_rows", "_publish"):
        monkeypatch.setattr(publication, name, forbidden)
    monkeypatch.setattr(
        publication,
        "_fail_run",
        lambda dsn, run_id, generation_id, outcome, state: failures.append(outcome),
    )

    result = publication.run_source_publication(
        REGISTRY["sdv_fpi_weekly"], file_path=str(path), season=2025
    )

    assert result["status"] == "failed"
    assert "raw column fpi" in result["error"]
    assert result["sha"] == sha
    assert failures == ["failed"]
    assert reached == []


def test_fpi_raw_season_must_match_selected_season():
    raw = fpi_row(season=2024)
    raw["last_updated"] = "2024-08-01T00:00:00Z"
    with pytest.raises(publication.SourcePublicationError, match="raw season"):
        publication._raw_row_count(_parquet_bytes(raw), SDV_FPI_PUBLICATION, 2025)


@pytest.mark.parametrize(
    "rows,count,asset,message",
    [
        ([], 0, SDV_FPI_PUBLICATION, "nonempty"),
        ([fpi_row()], 2, SDV_FPI_PUBLICATION, "dropped or added"),
        ([fpi_row(season=2024)], 1, SDV_FPI_PUBLICATION, "requested season"),
        ([fpi_row(team_id=None)], 1, SDV_FPI_PUBLICATION, "null primary-key"),
        ([fpi_row(), fpi_row()], 2, SDV_FPI_PUBLICATION, "duplicate primary key"),
        ([fpi_row(fpi=float("nan"))], 1, SDV_FPI_PUBLICATION, "not finite"),
        ([fpi_row(season_type=2.5)], 1, SDV_FPI_PUBLICATION, "not an integer"),
        ([game_row(yahoo_date="2025-09-01")], 1, SDV_GAME_XWALK_PUBLICATION, "not a date"),
    ],
)
def test_snapshot_validation_rejects_incomplete_or_unsafe_rows(rows, count, asset, message):
    with pytest.raises(publication.SourcePublicationError, match=message):
        publication._validate_parsed_rows(rows, count, asset, 2025)


def test_snapshot_contract_rejects_missing_and_extra_columns():
    missing = game_row()
    missing.pop("fox_date")
    with pytest.raises(publication.SourcePublicationError, match="12-column"):
        publication._validate_parsed_rows([missing], 1, SDV_GAME_XWALK_PUBLICATION, 2025)
    with pytest.raises(publication.SourcePublicationError, match="12-column"):
        publication._validate_parsed_rows(
            [game_row(unexpected=True)], 1, SDV_GAME_XWALK_PUBLICATION, 2025
        )


def test_explicit_hints_cover_each_business_column_and_nullable_ids():
    fpi = {hint["name"]: hint for hint in publication._column_hints(SDV_FPI_PUBLICATION)}
    team = {hint["name"]: hint for hint in publication._column_hints(SDV_TEAM_XWALK_PUBLICATION)}
    game = {hint["name"]: hint for hint in publication._column_hints(SDV_GAME_XWALK_PUBLICATION)}
    assert (len(fpi), len(team), len(game)) == (51, 13, 12)
    assert fpi["last_updated"]["data_type"] == "timestamp"
    assert fpi["snapshot_is_contemporaneous"]["data_type"] == "bool"
    assert team["espn_team_id"] == {
        "name": "espn_team_id",
        "data_type": "bigint",
        "nullable": True,
    }
    assert team["norm_key"]["nullable"] is False
    assert game["yahoo_date"]["data_type"] == "date"
    assert game["espn_game_id"]["nullable"] is True


def test_json_encoding_preserves_dates_timestamps_and_booleans():
    encoded = publication._json_dumps(
        {
            "date": date(2025, 9, 1),
            "timestamp": datetime(2025, 9, 1, tzinfo=UTC),
            "flag": False,
        }
    )
    assert '"date": "2025-09-01"' in encoded
    assert '"timestamp": "2025-09-01T00:00:00+00:00"' in encoded
    assert '"flag": false' in encoded


@pytest.mark.parametrize(
    "source,row,origin,basis",
    [
        ("sdv_fpi_weekly", fpi_row(), "local_file", "artifact_field"),
        ("sdv_team_xwalk", team_row(), "local_file", "caller_declared"),
        (
            "sdv_game_xwalk",
            game_row(),
            "registered_url",
            "registered_artifact_name",
        ),
    ],
)
def test_success_lifecycle_stages_evidence_and_cleans_up(
    monkeypatch, tmp_path, source, row, origin, basis
):
    install_ids(monkeypatch)
    raw = b"parquet fixture"
    sha = hashlib.sha256(raw).hexdigest()
    path = tmp_path / f"{source}.parquet"
    path.write_bytes(raw)
    events = []
    monkeypatch.setattr(publication, "get_db_url", lambda: "postgres://fixture")
    monkeypatch.setattr(publication, "_get_plan", lambda dsn, asset, season: plan(asset))

    def start(dsn, run_id, selected_plan, state):
        state.started = True
        events.append(("start", selected_plan["source_name"]))

    monkeypatch.setattr(publication, "_start_run", start)
    source_url = str(path) if origin == "local_file" else f"https://example/{source}_2025.parquet"
    monkeypatch.setattr(
        publication,
        "fetch_file",
        lambda target: FetchedFile(content=raw, sha256=sha, source_url=source_url),
    )
    monkeypatch.setattr(publication, "_expected_row_count", lambda raw, asset, season: 1)
    monkeypatch.setattr(publication, "resolve_parser", lambda ref: lambda raw, ctx: [row])

    def stage(dsn, spec, asset, raw, ctx, run_id, count, artifact_origin, season_basis):
        events.append(("stage", artifact_origin, season_basis))
        return publication._StageResult(
            table=publication._stage_table_name(source, run_id),
            rows=[{**row, "_dlt_id": "row", "_dlt_load_id": "load"}],
            evidence={
                "stage_schema": publication.STAGE_SCHEMA,
                "parser_contract": asset.parser_contract,
                "dlt_load_ids": ["load"],
                "source_rows": 1,
                "artifact_origin": artifact_origin,
                "season_basis": season_basis,
            },
        )

    monkeypatch.setattr(publication, "_stage_rows", stage)

    def publish(dsn, run_id, generation_id, fetched_sha, staged, state):
        events.append(("publish", staged.evidence))
        return generation_id, False, 1

    monkeypatch.setattr(publication, "_publish", publish)
    monkeypatch.setattr(
        publication,
        "_drop_stage_table",
        lambda dsn, table: events.append(("drop", table)),
    )

    result = publication.run_source_publication(
        REGISTRY[source],
        file_path=str(path) if origin == "local_file" else None,
        season=2025,
    )

    assert result["status"] == "loaded"
    assert result["source"] == source
    assert result["rows"] == 1
    assert result["sha"] == sha
    assert result["run_id"] == RUN_ID
    assert result["generation_id"] == GENERATION_ID
    assert [event[0] for event in events] == ["start", "stage", "publish", "drop"]
    assert events[1] == ("stage", origin, basis)
    assert events[2][1]["season_basis"] == basis


def test_generic_entrypoint_delegates_legacy_ratings(monkeypatch):
    expected = {"source": "sdv_ratings_weekly", "status": "loaded"}
    from src.pipelines.utils import sdv_ratings_publication

    monkeypatch.setattr(
        sdv_ratings_publication,
        "run_sdv_ratings_publication",
        lambda spec, file_path, season: expected,
    )
    assert (
        publication.run_source_publication(
            REGISTRY["sdv_ratings_weekly"], file_path=None, season=2025
        )
        is expected
    )


def test_failure_after_start_records_failed_generation(monkeypatch, tmp_path):
    install_ids(monkeypatch)
    path = tmp_path / "team.parquet"
    path.write_bytes(b"bad")
    failures = []
    monkeypatch.setattr(publication, "get_db_url", lambda: "postgres://fixture")
    monkeypatch.setattr(
        publication,
        "_get_plan",
        lambda dsn, asset, season: plan(SDV_TEAM_XWALK_PUBLICATION),
    )

    def start(dsn, run_id, selected_plan, state):
        state.started = True

    monkeypatch.setattr(publication, "_start_run", start)
    monkeypatch.setattr(
        publication,
        "fetch_file",
        lambda target: FetchedFile(content=b"bad", sha256="0" * 64, source_url=str(path)),
    )
    monkeypatch.setattr(
        publication,
        "_fail_run",
        lambda dsn, run_id, generation_id, outcome, state: failures.append(outcome),
    )
    result = publication.run_source_publication(
        REGISTRY["sdv_team_xwalk"], file_path=str(path), season=2025
    )
    assert result["status"] == "failed"
    assert "SHA-256" in result["error"]
    assert failures == ["failed"]


RAW_GAME_SCHEMA = pa.schema(
    [
        (column, pa.int64() if column == "espn_game_id" else pa.large_string())
        for column in (
            "matchup_key",
            "espn_game_id",
            "fox_game_id",
            "yahoo_game_id",
            "yahoo_global_game_id",
            "home_team",
            "away_team",
            "espn_date",
            "fox_date",
            "yahoo_date",
            "matched_sources",
        )
    ]
)


def raw_game_row(index, **overrides):
    row = {
        "matchup_key": f"away {index}|home {index}",
        "espn_game_id": 401000000 + index,
        "fox_game_id": f"fox-{index}",
        "yahoo_game_id": f"ncaaf.g.{index}",
        "yahoo_global_game_id": f"ncaaf.global.{index}",
        "home_team": f"Home {index}",
        "away_team": f"Away {index}",
        "espn_date": "2025-09-06",
        "fox_date": "2025-09-06",
        "yahoo_date": "2025-09-06",
        "matched_sources": "espn+fox+yahoo",
    }
    row.update(overrides)
    return row


def no_yahoo_row(index, **overrides):
    row = raw_game_row(
        index,
        yahoo_date=None,
        yahoo_game_id=None,
        yahoo_global_game_id=None,
        matched_sources="espn+fox",
    )
    row.update(overrides)
    return row


def game_parquet(rows):
    buffer = io.BytesIO()
    pq.write_table(pa.Table.from_pylist(rows, schema=RAW_GAME_SCHEMA), buffer)
    return buffer.getvalue()


def live_shaped_game_parquet():
    """1,691 rows, two of them ESPN+Fox only, like the reviewed 2025 file."""
    return game_parquet(
        [raw_game_row(index) for index in range(1689)]
        + [no_yahoo_row(index) for index in (1689, 1690)]
    )


def parse_game(raw):
    context = ParseContext(source="sdv_game_xwalk", snapshot_date=date.today(), season=2025)
    return list(parse_game_xwalk(raw, context))


def expected_game_rows(raw):
    return publication._expected_row_count(raw, SDV_GAME_XWALK_PUBLICATION, 2025)


def publisher_warnings(caplog):
    return [
        record
        for record in caplog.records
        if record.name == publication.logger.name and record.levelno == logging.WARNING
    ]


def test_live_shaped_game_file_excludes_reviewed_rows_and_names_them(caplog):
    raw = live_shaped_game_parquet()
    expected = expected_game_rows(raw)
    rows = parse_game(raw)

    assert expected == 1689
    assert len(rows) == 1689
    publication._validate_parsed_rows(rows, expected, SDV_GAME_XWALK_PUBLICATION, 2025)

    (warning,) = publisher_warnings(caplog)
    message = warning.getMessage()
    assert "excluded 2 reviewed" in message
    for index in (1689, 1690):
        assert f"away {index}|home {index}" in message
        assert str(401000000 + index) in message


def test_game_file_without_exclusions_keeps_raw_count_silently(caplog):
    raw = game_parquet([raw_game_row(index) for index in range(3)])
    assert expected_game_rows(raw) == 3
    assert publisher_warnings(caplog) == []


def test_game_exclusions_are_capped():
    limit = publication.MAX_GAME_XWALK_NO_YAHOO_ROWS
    assert limit == 10
    at_limit = [raw_game_row(0)] + [no_yahoo_row(index) for index in range(1, limit + 1)]
    assert expected_game_rows(game_parquet(at_limit)) == 1

    over_limit = [*at_limit, no_yahoo_row(limit + 1)]
    with pytest.raises(publication.SourcePublicationError, match=r"has 11 .* limit is 10"):
        expected_game_rows(game_parquet(over_limit))


@pytest.mark.parametrize(
    "overrides",
    [
        {"yahoo_game_id": "ncaaf.g.1"},
        {"yahoo_global_game_id": "ncaaf.global.1"},
        {"yahoo_date": "2025-09-06", "matchup_key": None},
        {"matchup_key": None},
        {"matchup_key": " "},
        {"espn_game_id": None},
        {"espn_date": None},
        {"fox_game_id": None},
        {"fox_date": None},
        {"home_team": ""},
        {"away_team": "   "},
        {"matched_sources": "espn+fox+yahoo"},
        {"matched_sources": "espn"},
        {"matched_sources": None},
    ],
)
def test_unreviewed_null_key_game_row_is_rejected(overrides):
    raw = game_parquet([raw_game_row(0), no_yahoo_row(1, **overrides)])
    with pytest.raises(publication.SourcePublicationError, match="outside the reviewed"):
        expected_game_rows(raw)


def test_parser_losing_more_than_the_reviewed_rows_still_fails():
    raw = game_parquet([raw_game_row(0), raw_game_row(1), no_yahoo_row(2)])
    expected = expected_game_rows(raw)
    with pytest.raises(
        publication.SourcePublicationError,
        match=r"dropped or added source rows \(expected 2, parsed 1\)",
    ):
        publication._validate_parsed_rows(
            parse_game(raw)[:-1], expected, SDV_GAME_XWALK_PUBLICATION, 2025
        )


def test_game_file_with_every_row_excluded_is_empty():
    raw = game_parquet([no_yahoo_row(0), no_yahoo_row(1)])
    expected = expected_game_rows(raw)
    assert expected == 0
    with pytest.raises(publication.SourcePublicationError, match="nonempty"):
        publication._validate_parsed_rows(
            parse_game(raw), expected, SDV_GAME_XWALK_PUBLICATION, 2025
        )


@pytest.mark.parametrize(
    "asset,raw_row",
    [
        (SDV_FPI_PUBLICATION, fpi_row(last_updated="2025-08-01T00:00:00Z")),
        (
            SDV_TEAM_XWALK_PUBLICATION,
            {k: v for k, v in team_row().items() if k not in {"season", "xwalk_key"}},
        ),
    ],
)
def test_other_sources_expect_every_raw_row(monkeypatch, asset, raw_row):
    monkeypatch.setattr(
        publication,
        "_reviewed_game_xwalk_exclusions",
        lambda raw: pytest.fail("only the game crosswalk has reviewed exclusions"),
    )
    assert publication._expected_row_count(_parquet_bytes(raw_row), asset, 2025) == 1


def run_game_publication(monkeypatch, tmp_path, raw):
    """Run the real lifecycle and parser with the database boundary faked."""
    install_ids(monkeypatch)
    path = tmp_path / "game.parquet"
    path.write_bytes(raw)
    events = []
    monkeypatch.setattr(publication, "get_db_url", lambda: "postgres://fixture")
    monkeypatch.setattr(publication, "_get_plan", lambda dsn, asset, season: plan(asset))

    def start(dsn, run_id, selected_plan, state):
        state.started = True

    def stage(dsn, spec, asset, content, ctx, run_id, count, artifact_origin, season_basis):
        events.append(("stage", count))
        return publication._StageResult(
            table=publication._stage_table_name(asset.source_name, run_id),
            rows=parse_game(content),
            evidence={"source_rows": count},
        )

    def publish(dsn, run_id, generation_id, sha, staged, state):
        events.append(("publish", len(staged.rows)))
        return generation_id, False, len(staged.rows)

    monkeypatch.setattr(publication, "_start_run", start)
    monkeypatch.setattr(publication, "_stage_rows", stage)
    monkeypatch.setattr(publication, "_publish", publish)
    monkeypatch.setattr(publication, "_drop_stage_table", lambda dsn, table: None)
    monkeypatch.setattr(
        publication,
        "_fail_run",
        lambda dsn, run_id, generation_id, outcome, state: events.append(("fail", outcome)),
    )
    result = publication.run_source_publication(
        REGISTRY["sdv_game_xwalk"], file_path=str(path), season=2025
    )
    return result, events


def test_live_shaped_game_file_publishes_keyable_rows(monkeypatch, tmp_path):
    result, events = run_game_publication(monkeypatch, tmp_path, live_shaped_game_parquet())

    assert result["status"] == "loaded"
    assert result["rows"] == 1689
    assert events == [("stage", 1689), ("publish", 1689)]


def test_unreviewed_game_row_fails_before_staging_and_logs_reason(monkeypatch, tmp_path, caplog):
    raw = game_parquet([raw_game_row(0), no_yahoo_row(1, matched_sources="espn")])

    result, events = run_game_publication(monkeypatch, tmp_path, raw)

    assert result["status"] == "failed"
    assert events == [("fail", "failed")]
    (record,) = [record for record in caplog.records if record.levelno == logging.ERROR]
    message = record.getMessage()
    assert "source=sdv_game_xwalk status=failed" in message
    assert "error_type=SourcePublicationError pgcode=none" in message
    assert "outside the reviewed ESPN+Fox-only shape" in message


def test_publication_failure_log_omits_driver_message(monkeypatch, caplog):
    install_ids(monkeypatch)
    monkeypatch.setattr(publication, "get_db_url", lambda: "postgres://fixture")

    def fail_plan(dsn, asset, season):
        raise psycopg2.OperationalError("password=do-not-print host=private-host")

    monkeypatch.setattr(publication, "_get_plan", fail_plan)

    result = publication.run_source_publication(REGISTRY["sdv_game_xwalk"], season=2025)

    assert result["status"] == "failed"
    assert "error_type=OperationalError pgcode=none" in caplog.text
    assert "do-not-print" not in caplog.text
    assert "private-host" not in caplog.text
    assert all(record.exc_info is None for record in caplog.records)
