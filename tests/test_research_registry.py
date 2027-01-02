"""Hypothesis registry, test gate and 2026 holdout lock (no database, no network).

Every test that calls a script's ``main`` patches both ``psycopg2.connect`` and that
module's ``get_db_url``, so nothing here reads credentials or opens a connection.
"""

from __future__ import annotations

import copy
import json
import os
import random
import re
import subprocess
import sys
from datetime import UTC, datetime, timedelta
from pathlib import Path
from unittest.mock import MagicMock

import psycopg2
import pytest
import yaml

from scripts import (
    backtest_preseason,
    calibrate_live_wp,
    committee_model,
    screen_preseason_features,
    screen_week_features,
    tune_params,
)
from scripts import research_registry as registry
from scripts.research_registry import (
    CLAIM_ENV,
    COMMITTEE_FLOOR,
    REGISTRY_PATH,
    REPO_ROOT,
    NotAuthorized,
    RegistryError,
    append,
    check,
    claim_name,
    record_hash,
    require_test,
    validate,
)
from src.pipelines.season_lifecycle import season_close_floor

NOW = datetime(2027, 3, 1, tzinfo=UTC)
EARLY = datetime(2027, 1, 5, tzinfo=UTC)  # after the seed, before the holdout can open
SCRIPT = REPO_ROOT / "scripts" / "research_registry.py"
WORKFLOWS = REPO_ROOT / ".github" / "workflows"

# The records this registry started with. Append-only, so these lines never change.
SEED_RECORDS = 44
SEED = "".join(
    (REPO_ROOT / REGISTRY_PATH).read_text(encoding="utf-8").splitlines(keepends=True)[:SEED_RECORDS]
)
EXPOSURES = ["E-0001", "E-0002", "E-0003", "E-0004", "E-0005"]


# --- Entries ----------------------------------------------------------------


def rules(floor) -> list[dict]:
    return [{"metric": metric, "op": op, "value": value} for metric, op, value in floor]


def screen_mark() -> dict:
    return {"min_n": 500, "rules": rules(registry.SCREEN_FLOOR)}


def adoption_mark() -> dict:
    return {"min_n": 500, "rules": rules(registry.ADOPTION_FLOOR)}


def candidate(name: str) -> dict:
    return {"name": name, "definition": f"Exact calculation, grain and NULL rule for {name}."}


def registration(name: str = "rest_days_diff", **changes) -> dict:
    body = {
        "title": "Rest advantage and home margin",
        "kind": "feature",
        "runner": "screen",
        "hypothesis": "Teams with more days of rest beat the margin the model expects.",
        "candidates": [candidate(name)],
        "concepts": ["schedule"],
        "seasons": {"from": 2015, "to": 2025},
        "population": "Completed games with at least one FBS team.",
        "controls": "Home-minus-away elo_pregame and adj_epa_net.",
        "baseline": "Zero incremental partial correlation.",
        "leakage_exclusions": "Uses only earlier games in the same season.",
        "pass_mark": screen_mark(),
        "holdout_pass_mark": None,
        "follows": None,
        "reopens": [],
        "reopen_basis": None,
        "reopen_reason": None,
        "related": [],
        "how_different": None,
    }
    body.update(copy.deepcopy(changes))
    return {"type": "registration", "body": body}


def walk(name: str = "blend_margin_change", **changes) -> dict:
    """A walk-forward registration of a model change."""
    defaults = {
        "kind": "model",
        "runner": "walk-forward",
        "concepts": ["model-architecture"],
        "pass_mark": adoption_mark(),
        "holdout_pass_mark": adoption_mark(),
    }
    return registration(name, **(defaults | changes))


def measurement(unit: str = "rest_days_diff", n: int = 8000, **values) -> dict:
    size = values.get("abs_partial_r", 0.1)
    defaults = {"partial_r": size, "abs_partial_r": size, "p_value": 0.001, "bh_q": 0.001}
    return {"unit": unit, "n": n, "values": defaults | values}


def model_measurement(margin: float = -0.2, n: int = 900) -> dict:
    values = {"margin_mae_delta": margin, "brier_delta": -0.001, "ats_hit_rate_delta": 0.01}
    return {"unit": "candidate_model", "n": n, "values": values}


def result(**changes) -> dict:
    body = {
        "registration": "H-0001",
        "evaluation": "development",
        "outcome": "measured",
        "measurements": [measurement()],
        "run_url": "https://github.com/rstover-fo/cfb-database/actions/runs/1",
        "commit": "0123456789abcdef0123456789abcdef01234567",
        "notes": None,
    }
    body.update(copy.deepcopy(changes))
    return {"type": "result", "body": body}


def walk_result(hypothesis: str = "H-0001", margin: float = -0.2, **changes) -> dict:
    return result(registration=hypothesis, measurements=[model_measurement(margin)], **changes)


def unlock(*hypotheses: str, **changes) -> dict:
    body = {
        "season": 2026,
        "hypotheses": list(hypotheses or ("H-0001",)),
        "approved_by": "Rob Stover",
        "reason": "It passed walk-forward on seasons through 2025.",
        "season_final_evidence": "Daily load run showing season_finality PASS for 2026",
        "exposures_reviewed": list(EXPOSURES),
    }
    body.update(copy.deepcopy(changes))
    return {"type": "holdout_unlock", "body": body}


def note(text: str = "Extra context for a reader.", about: str = "P-0001") -> dict:
    return {"type": "note", "body": {"about": about, "text": text}}


# --- Registry and git helpers -----------------------------------------------


def path_of(root: Path) -> Path:
    return root / REGISTRY_PATH


def write(root: Path, text: str) -> None:
    path_of(root).parent.mkdir(parents=True, exist_ok=True)
    path_of(root).write_bytes(text.encode("utf-8"))


def add(root: Path, *entries, now: datetime = NOW) -> list[dict]:
    return append(root, list(entries), by="test", now=now)


def refused(root: Path, entry: dict, message: str, *, now: datetime = NOW) -> None:
    before = path_of(root).read_bytes()
    with pytest.raises(RegistryError, match=message):
        add(root, entry, now=now)
    assert path_of(root).read_bytes() == before


def records_of(root: Path) -> list[dict]:
    return registry.parse(path_of(root).read_text(encoding="utf-8"))


def dump(records: list[dict]) -> str:
    return "".join(registry.canonical_json(record) + "\n" for record in records)


def rechain(records: list[dict]) -> list[dict]:
    """Recompute every hash, as someone forging history would."""
    previous = registry.GENESIS
    for record in records:
        record["prev"] = previous
        record["hash"] = record_hash(record)
        previous = record["hash"]
    return records


def git(root: Path, *args: str) -> None:
    subprocess.run(["git", "-C", str(root), *args], check=True, capture_output=True)


def init_repo(root: Path) -> None:
    git(root, "init", "-b", "main")
    git(root, "config", "user.name", "Registry Test")
    git(root, "config", "user.email", "registry-test@example.invalid")
    git(root, "config", "commit.gpgsign", "false")
    git(root, "config", "core.hooksPath", os.devnull)


def commit(root: Path, *, publish: bool = True) -> None:
    git(root, "add", "-A")
    git(root, "commit", "--allow-empty", "-m", "registry")
    if publish:
        git(root, "update-ref", "refs/remotes/origin/main", "HEAD")


@pytest.fixture
def root(tmp_path: Path) -> Path:
    write(tmp_path, SEED)
    return tmp_path


@pytest.fixture
def repo(root: Path) -> Path:
    init_repo(root)
    commit(root)
    return root


# --- Committed registry -----------------------------------------------------


def committed() -> list[dict]:
    records, _ = check(REPO_ROOT)
    return records


def past_statuses(records: list[dict]) -> dict[str, str]:
    return {
        r["body"]["candidate"]: r["body"]["status"] for r in records if r["type"] == "past_verdict"
    }


def registered_names(records: list[dict]) -> set[str]:
    return {
        c["name"] for r in records if r["type"] == "registration" for c in r["body"]["candidates"]
    }


def test_committed_registry_is_valid_and_holds_the_history():
    ids = {record["id"] for record in committed()}
    assert {f"P-{number:04d}" for number in range(1, 40)} <= ids
    assert set(EXPOSURES) <= ids


def test_every_verdict_source_exists():
    for record in committed():
        if record["type"] == "past_verdict":
            for source in record["body"]["sources"]:
                assert (REPO_ROOT / source).is_file(), f"{record['id']}: {source}"


@pytest.mark.parametrize(
    ("columns", "status"),
    [
        ("SHIPPED_COLUMNS", "adopted"),
        ("SHIPPED_BY_DECISION", "adopted_by_override"),
        ("REJECTED_COLUMNS", "rejected"),
        ("UNTESTABLE_COLUMNS", "untestable"),
        ("SUPERSEDED_COLUMNS", "superseded"),
    ],
)
def test_preseason_verdicts_match_the_screen_lists(columns, status):
    records = committed()
    statuses, registered = past_statuses(records), registered_names(records)
    names = getattr(screen_preseason_features, columns)
    assert names
    for name in names:
        if name not in registered:
            assert statuses.get(name) == status, name


def test_every_weekly_candidate_has_a_verdict():
    records = committed()
    known = set(past_statuses(records)) | registered_names(records)
    assert set(screen_week_features.CANDIDATE_COLUMNS) <= known


def test_constants_match_the_code_they_repeat():
    assert registry.HOLDOUT_EARLIEST_OPEN == season_close_floor(2026).date()
    assert registry.SCREEN_FLOOR == (
        ("abs_partial_r", ">=", screen_preseason_features.MIN_PARTIAL_R),
        ("bh_q", "<=", screen_preseason_features.FDR_ALPHA),
    )


@pytest.mark.parametrize("kind", sorted(set(registry.TEMPLATES) - {"result", "holdout_unlock"}))
def test_templates_are_accepted(root, kind):
    (record,) = add(root, {"type": kind, "body": registry.TEMPLATES[kind]})
    assert record["type"] == kind


# --- Append-only ------------------------------------------------------------


def test_adding_a_record_passes_and_is_reported(repo):
    add(repo, note())
    records, added = check(repo, "HEAD", now=NOW)
    assert len(records) == SEED_RECORDS + 1
    assert [record["id"] for record in added] == ["N-0001"]


def test_changing_one_character_fails(repo):
    text = SEED.replace("Screen v1, 2015-2025", "Screen v2, 2015-2025", 1)
    assert text != SEED
    write(repo, text)
    with pytest.raises(RegistryError):
        check(repo, "HEAD", now=NOW)


def test_rewriting_history_with_new_hashes_fails(repo):
    records = records_of(repo)
    records[1]["body"]["summary"] = "A rewritten verdict that reads more kindly than before."
    write(repo, dump(rechain(records)))
    check(repo)  # the chain alone cannot see it
    with pytest.raises(RegistryError, match="changed, removed or reordered"):
        check(repo, "HEAD", now=NOW)


@pytest.mark.parametrize("damage", ["last_line", "middle_line", "whole_file"])
def test_deleting_merged_records_fails(repo, damage):
    lines = SEED.splitlines(keepends=True)
    if damage == "whole_file":
        path_of(repo).unlink()
    else:
        del lines[-1 if damage == "last_line" else 10]
        write(repo, "".join(lines))
    with pytest.raises(RegistryError):
        check(repo, "HEAD", now=NOW)


def test_swapping_merged_lines_fails(repo):
    lines = SEED.splitlines(keepends=True)
    lines[3], lines[4] = lines[4], lines[3]
    write(repo, "".join(lines))
    with pytest.raises(RegistryError):
        check(repo, "HEAD", now=NOW)


def test_unknown_base_fails(repo):
    with pytest.raises(RegistryError, match="cannot read"):
        check(repo, "origin/nowhere", now=NOW)


def test_base_without_a_registry_passes(tmp_path):
    init_repo(tmp_path)
    commit(tmp_path)
    write(tmp_path, SEED)
    records, added = check(tmp_path, "HEAD", now=NOW)
    assert len(records) == len(added) == SEED_RECORDS


def _wrong_prev(records):
    records[-1]["prev"] = registry.GENESIS
    records[-1]["hash"] = record_hash(records[-1])
    return dump(records)


def _wrong_hash(records):
    records[-1]["hash"] = "f" * 64
    return dump(records)


def _skipped_seq(records):
    records[-1]["seq"] += 1
    records[-1]["hash"] = record_hash(records[-1])
    return dump(records)


@pytest.mark.parametrize(
    ("damage", "message"),
    [
        (_wrong_prev, "prev does not match"),
        (_wrong_hash, "hash does not match"),
        (_skipped_seq, "seq is out of order"),
        (lambda records: dump(records).replace('{"body":', '{"body": ', 1), "not written by"),
        (lambda records: dump(records).replace('{"body":', '{"body":{},"body":', 1), "not written"),
        (lambda records: dump(records)[:-1], "incomplete"),
    ],
    ids=["prev", "hash", "seq", "whitespace", "duplicate_key", "no_final_newline"],
)
def test_damaged_files_fail_without_a_base(root, damage, message):
    write(root, damage(records_of(root)))
    with pytest.raises(RegistryError, match=message):
        check(root)


def test_history_is_only_loaded_once(repo):
    (seed,) = [r for r in records_of(repo) if r["id"] == "P-0001"]
    body = seed["body"] | {"candidate": "locally_tested_idea", "status": "adopted"}
    add(repo, {"type": "past_verdict", "body": body})
    with pytest.raises(RegistryError, match="past_verdict only loads the starting history"):
        check(repo, "HEAD", now=NOW)

    write(repo, SEED)
    add(repo, note("Missed history: an idea tested before the registry existed."))
    check(repo, "HEAD", now=NOW)


def test_records_cannot_be_backdated(root):
    add(root, note(), now=NOW)
    refused(root, note(), "before the previous record", now=NOW - timedelta(seconds=1))


@pytest.mark.parametrize(
    "stamp", ["2027-03-01T9:0:0Z", "2027-3-1T00:00:00Z", "2027-03-1T00:00:00Z"]
)
def test_unpadded_timestamps_fail(root, stamp):
    # "T9" sorts after "T21" as text, so this could backdate and then block appends.
    add(root, note(), now=NOW)
    records = records_of(root)
    records[-1]["recorded_at"] = stamp
    write(root, dump(rechain(records)))
    with pytest.raises(RegistryError, match="must look like"):
        check(root)


def test_records_cannot_be_dated_ahead(repo):
    add(repo, note(), now=NOW + timedelta(hours=1))
    with pytest.raises(RegistryError, match="in the future"):
        check(repo, "HEAD", now=NOW)
    check(repo, "HEAD", now=NOW + timedelta(minutes=56))  # within the clock tolerance


# --- Registration -----------------------------------------------------------


def _drop_baseline(body):
    del body["baseline"]


@pytest.mark.parametrize(
    ("change", "message"),
    [
        (_drop_baseline, "missing"),
        (lambda body: body.update(budget=10), "unknown fields"),
        (
            lambda body: body.update(candidates=[candidate(f"feature_{i}") for i in range(7)]),
            "1 to 6 candidates",
        ),
        (lambda body: body.update(candidates=[candidate("rest_days_diff")] * 2), "listed twice"),
        (lambda body: body.update(candidates=[candidate("Rest Days")]), "lowercase"),
        (lambda body: body.update(concepts=["vibes"]), "unknown concepts"),
        (lambda body: body.update(runner="notebook"), "unknown runner"),
    ],
    ids=["missing", "unknown", "too_many", "duplicate", "bad_name", "concept", "runner"],
)
def test_malformed_registrations_fail(root, change, message):
    entry = registration()
    change(entry["body"])
    refused(root, entry, message)


def test_development_cannot_use_2026(root):
    refused(root, registration(seasons={"from": 2015, "to": 2026}), "holdout")


def mark_with(min_n: int = 500, **rule_changes) -> dict:
    mark = screen_mark()
    mark["min_n"] = min_n
    for rule in mark["rules"]:
        rule.update(rule_changes.get(rule["metric"], {}))
    return mark


@pytest.mark.parametrize(
    ("mark", "message"),
    [
        (mark_with(abs_partial_r={"value": 0.07}), "looser than"),
        (mark_with(abs_partial_r={"op": ">"}), "looser than"),
        (mark_with(bh_q={"value": 0.2}), "looser than"),
        ({"min_n": 500, "rules": rules(registry.SCREEN_FLOOR[:1])}, "must include bh_q"),
        (mark_with(min_n=399), "400 or more"),
    ],
    ids=["effect", "operator", "q", "missing_metric", "min_n"],
)
def test_looser_pass_marks_fail(root, mark, message):
    refused(root, registration(pass_mark=mark), message)


@pytest.mark.parametrize("runner", sorted(registry.SCREEN_RUNNERS))
def test_a_screen_pass_mark_names_only_reported_metrics(root, runner):
    mark = screen_mark()
    mark["rules"] += rules([("sign_stable_seasons", ">=", 8)])
    refused(root, registration(runner=runner, pass_mark=mark), "a screen reports only")

    mark = screen_mark()
    mark["rules"] += rules([("partial_r", ">", 0.0), ("p_value", "<=", 0.05)])
    add(root, registration(runner=runner, pass_mark=mark))


def test_screens_report_the_allowed_metrics():
    weekly = screen_week_features.result_measurements(
        [{"candidate": "x", "n_games": 1, "partial_r": 0.1, "p_value": 0.1, "bh_q": 0.1}]
    )
    preseason = screen_preseason_features.result_measurements(
        [{"feature": "x", "n": 1, "untestable": False, "partial_r": 0.1, "p": 0.1, "q": 0.1}]
    )
    for measurements in (weekly, preseason):
        assert set(measurements[0]["values"]) == set(registry.SCREEN_METRICS)


def test_a_stricter_pass_mark_passes(root):
    mark = mark_with(min_n=600, abs_partial_r={"value": 0.1}, bh_q={"value": 0.05})
    add(root, registration(pass_mark=mark))


def test_holdout_pass_mark_belongs_to_walk_forward_only(root):
    refused(root, walk(holdout_pass_mark=None), "holdout_pass_mark")
    refused(root, registration(holdout_pass_mark=adoption_mark()), "screen cannot set")


def test_an_old_candidate_needs_a_reason_to_reopen(root):
    again = {"name": "vol_net_epa", "concepts": ["volatility"]}
    reason = "Since that screen the weekly EPA boundaries were repaired, changing the inputs used."
    assert len(reason) >= 80
    refused(root, registration(**again), "already judged")
    refused(root, registration(**again, reopens=["P-0006"]), "reopen_basis")
    refused(
        root,
        registration(
            **again, reopens=["P-0006"], reopen_basis="disappointing", reopen_reason=reason
        ),
        "a poor result is not a reason",
    )
    add(
        root,
        registration(**again, reopens=["P-0006"], reopen_basis="new_data", reopen_reason=reason),
    )


def test_an_alias_is_the_same_idea(root):
    entry = registration("ol_continuity", concepts=["roster-continuity"])
    refused(root, entry, r"already judged: list \['P-0031'\]")


def test_a_renamed_idea_is_caught_by_its_concept(root):
    renamed = {"name": "epa_swinginess", "concepts": ["volatility"]}
    refused(root, registration(**renamed), r"share a concept: list \['P-0006'\]")
    refused(root, registration(**renamed, related=["P-0006"]), "how_different")
    how = "Uses play-level variance inside one game instead of week-to-week spread."
    add(root, registration(**renamed, related=["P-0006"], how_different=how))


def test_the_same_candidate_cannot_be_registered_twice_without_a_result(root):
    add(root, registration())
    refused(root, registration(), "already registered")


def test_three_registrations_a_week(root):
    for number in range(3):
        add(root, registration(f"rest_idea_{number}"))
    refused(root, registration("rest_idea_3"), "last 7 days", now=NOW + timedelta(days=1))
    add(root, registration("rest_idea_3"), now=NOW + timedelta(days=8))


def test_a_feature_needs_a_passed_screen_before_walk_forward(root):
    feature = {"name": "rest_days_diff", "kind": "feature", "concepts": ["schedule"]}
    refused(root, walk(**feature), "set follows")
    add(root, registration(), result(measurements=[measurement(abs_partial_r=0.01)]))
    refused(root, walk(**feature, follows="H-0001"), "no PASS for every candidate")


def test_walk_forward_can_follow_a_passed_screen(root):
    add(root, registration(), result())
    add(root, walk("rest_days_diff", kind="feature", concepts=["schedule"], follows="H-0001"))


@pytest.mark.parametrize("kind", sorted(registry.KINDS - {"feature"}))
@pytest.mark.parametrize(
    ("name", "reopens"),
    [("off_field_pos", "P-0003"), ("ol_continuity", "P-0031")],
    ids=["weekly_feature", "preseason_alias"],
)
def test_a_known_feature_cannot_be_relabelled(root, kind, name, reopens):
    entry = walk(
        name,
        kind=kind,
        reopens=[reopens],
        reopen_basis="new_data",
        reopen_reason="The inputs were rebuilt after that screen, so its numbers no longer apply "
        "to this column.",
    )
    refused(root, entry, "is a feature")


def test_a_registered_feature_cannot_be_relabelled(root):
    add(root, registration(), result())
    entry = walk("rest_days_diff", concepts=["schedule"], follows="H-0001")
    refused(root, entry, "is a feature")


# --- The committee runner ---------------------------------------------------


def committee_mark(min_n: int = 8, extra=(), **values) -> dict:
    floor = [(metric, op, values.get(metric, limit)) for metric, op, limit in COMMITTEE_FLOOR]
    return {"min_n": min_n, "rules": rules([*floor, *extra])}


def committee_entry(name: str = "committee_idea", **changes) -> dict:
    defaults = {
        "kind": "model",
        "runner": "committee",
        "concepts": ["playoff-selection"],
        "pass_mark": committee_mark(),
    }
    return registration(name, **(defaults | changes))


def committee_result(n: int = 8, **values) -> dict:
    defaults = {
        "top12_overlap_mean": 10.5,
        "top12_overlap_delta": 0.5,
        "rank_error_mean": 2.5,
        "rank_error_delta": -0.4,
        "top4_overlap_mean": 3.25,
        "top12_brier": 0.03,
    }
    return result(measurements=[{"unit": "candidate_model", "n": n, "values": defaults | values}])


@pytest.mark.parametrize(
    ("entry", "verdict"),
    [
        (committee_result(), "PASS"),
        (committee_result(top12_overlap_mean=10.0, top12_overlap_delta=0.0), "PASS"),
        (committee_result(top12_overlap_mean=9.9), "FAIL"),
        (committee_result(top12_overlap_delta=-0.1), "FAIL"),
        (committee_result(rank_error_delta=0.0), "FAIL"),
        (committee_result(n=7), "UNTESTABLE"),
    ],
    ids=["above", "at_floor", "overlap", "overlap_delta", "rank_error", "too_few_seasons"],
)
def test_a_committee_result_is_judged_by_season(root, entry, verdict):
    _, record = add(root, committee_entry(), entry)
    assert record["body"]["verdict"] == verdict


@pytest.mark.parametrize(
    ("changes", "message"),
    [
        ({"pass_mark": committee_mark(min_n=7)}, "min_n must be 8 or more"),
        ({"pass_mark": committee_mark(top12_overlap_mean=9.0)}, "looser than"),
        ({"pass_mark": committee_mark(extra=[("margin_mae_delta", "<", 0.0)])}, "reports only"),
        ({"pass_mark": screen_mark()}, "must include top12_overlap_mean"),
        ({"kind": "parameter"}, "needs kind model"),
        ({"holdout_pass_mark": adoption_mark()}, "committee test cannot set holdout_pass_mark"),
        ({"seasons": {"from": 2014, "to": 2026}}, "holdout"),
        ({"follows": "H-0001"}, "only a walk-forward test can follow"),
    ],
    ids=["min_n", "looser", "metric", "screen_mark", "kind", "holdout_mark", "2026", "follows"],
)
def test_malformed_committee_registrations_fail(root, changes, message):
    refused(root, committee_entry(**changes), message)


def test_a_known_feature_cannot_become_a_committee_model(root):
    entry = committee_entry(
        "off_field_pos",
        reopens=["P-0003"],
        reopen_basis="new_data",
        reopen_reason="The inputs were rebuilt after that screen, so its numbers no longer apply "
        "to this column.",
    )
    refused(root, entry, "is a feature")


def test_a_committee_pass_opens_nothing(root):
    add(root, committee_entry(), committee_result())
    refused(root, unlock(), "no walk-forward PASS")
    feature = {"name": "committee_idea", "kind": "feature", "concepts": ["schedule"]}
    refused(root, walk(**feature, follows="H-0001"), "not a registered screen")


@pytest.mark.parametrize("metric", registry.COMMITTEE_METRICS)
def test_a_null_committee_metric_cannot_hide_a_failure(root, metric):
    add(root, committee_entry())
    failing = {"rank_error_delta": 0.1, metric: None}
    refused(root, committee_result(**failing), "cannot be null")


@pytest.mark.parametrize("metric", registry.COMMITTEE_METRICS)
@pytest.mark.parametrize("n", [8, 7], ids=["enough", "too_few"])
def test_a_committee_test_reports_all_six_metrics(root, metric, n):
    add(root, committee_entry())
    incomplete = committee_result(n=n)
    del incomplete["body"]["measurements"][0]["values"][metric]
    refused(root, incomplete, f"does not report {metric}")


@pytest.mark.parametrize(
    ("values", "message"),
    [
        ({"top12_overlap_mean": 12.5}, "top12_overlap_mean must be between"),
        ({"top12_overlap_mean": -1.0}, "top12_overlap_mean must be between"),
        ({"top12_overlap_delta": 12.5}, "top12_overlap_delta must be between"),
        ({"top12_overlap_delta": -12.5}, "top12_overlap_delta must be between"),
        ({"top4_overlap_mean": 4.5}, "top4_overlap_mean must be between"),
        ({"top4_overlap_mean": -0.5}, "top4_overlap_mean must be between"),
        ({"rank_error_mean": -0.1}, "rank_error_mean must be at least"),
        ({"top12_brier": 1.1}, "top12_brier must be between"),
        ({"top12_brier": -0.1}, "top12_brier must be between"),
        ({"top12_overlap_delta": 11.0}, "baseline top12 overlap"),
        ({"top12_overlap_delta": -2.0}, "baseline top12 overlap"),
        ({"rank_error_delta": 2.6}, "baseline rank error"),
    ],
    ids=[
        "overlap_high",
        "overlap_low",
        "delta_high",
        "delta_low",
        "top4_high",
        "top4_low",
        "error_negative",
        "brier_high",
        "brier_low",
        "baseline_below_0",
        "baseline_above_12",
        "baseline_error_negative",
    ],
)
@pytest.mark.parametrize("n", [8, 7], ids=["enough", "too_few"])
def test_impossible_committee_numbers_are_refused(root, values, message, n):
    add(root, committee_entry())
    refused(root, committee_result(n=n, **values), message)


def test_an_untestable_committee_test_needs_no_measurements(root):
    _, record = add(root, committee_entry(), result(outcome="untestable", measurements=[]))
    assert record["body"]["verdict"] == "UNTESTABLE"


def test_other_runners_still_need_400(root):
    small = adoption_mark() | {"min_n": 8}
    refused(root, walk(pass_mark=small), "min_n must be 400 or more")
    refused(root, registration(pass_mark=mark_with(min_n=8)), "min_n must be 400 or more")


# --- Results ----------------------------------------------------------------


@pytest.mark.parametrize(
    ("measured", "verdict"),
    [
        (measurement(), "PASS"),
        (measurement(partial_r=-0.08, abs_partial_r=0.08, bh_q=0.1), "PASS"),
        (measurement(abs_partial_r=0.079), "FAIL"),
        (measurement(bh_q=0.11), "FAIL"),
        (measurement(n=499), "UNTESTABLE"),
        (measurement(n=499, abs_partial_r=None, p_value=None, bh_q=None), "UNTESTABLE"),
    ],
    ids=["above", "at_floor", "small_effect", "high_q", "too_few", "too_few_null"],
)
def test_the_verdict_is_computed(root, measured, verdict):
    _, record = add(root, registration(), result(measurements=[measured]))
    assert record["body"]["verdict"] == verdict
    assert record["body"]["units"] == {"rest_days_diff": verdict}


@pytest.mark.parametrize("metric", registry.SCREEN_METRICS)
def test_a_null_metric_cannot_hide_a_failure(root, metric):
    add(root, registration())
    refused(root, result(measurements=[measurement(n=500, **{metric: None})]), "cannot be null")


@pytest.mark.parametrize(
    ("values", "message"),
    [
        ({"partial_r": 0.01, "abs_partial_r": 0.09}, "not the size of partial_r"),
        ({"partial_r": -0.09, "abs_partial_r": -0.09}, "abs_partial_r must be between"),
        ({"abs_partial_r": 1.5}, "abs_partial_r must be between"),
        ({"p_value": 0.5, "bh_q": 0.01}, "bh_q cannot be below p_value"),
        ({"p_value": -0.1}, "p_value must be between"),
        ({"bh_q": 1.1}, "bh_q must be between"),
    ],
    ids=["size", "negative_size", "big_size", "q_below_p", "p_range", "q_range"],
)
@pytest.mark.parametrize("n", [8000, 10], ids=["enough", "too_few"])
def test_impossible_screen_numbers_are_refused(root, values, message, n):
    add(root, registration())
    refused(root, result(measurements=[measurement(n=n, **values)]), message)


def test_a_q_value_rounded_below_its_p_value_is_accepted(root):
    p_value = 0.0027
    bh_q = screen_preseason_features.benjamini_hochberg([p_value] * 3)[0]
    assert bh_q < p_value  # by one unit in the last place, as the screens would print it
    add(root, registration(), result(measurements=[measurement(p_value=p_value, bh_q=bh_q)]))


def test_a_screen_reports_all_four_metrics(root):
    # A pass mark need not name partial_r, so only the screen rule asks for it.
    add(root, registration())
    incomplete = measurement()
    del incomplete["values"]["partial_r"]
    refused(root, result(measurements=[incomplete]), "does not report partial_r")


@pytest.mark.parametrize(
    ("changes", "message"),
    [
        ({"run_url": "https://github.com/rstover-fo/cfb-database/actions/runs/0"}, "run_url"),
        ({"commit": "0" * 40}, "commit must be"),
    ],
    ids=["run_zero", "zero_commit"],
)
def test_template_placeholders_are_refused(root, changes, message):
    add(root, registration())
    refused(root, result(**changes), message)


def test_a_chosen_verdict_is_refused(root):
    add(root, registration())
    failing = [measurement(abs_partial_r=0.01)]
    refused(root, result(measurements=failing, verdict="PASS"), "verdict should be 'FAIL'")

    add(root, result(measurements=failing))
    records = records_of(root)
    records[-1]["body"].update(verdict="PASS", units={"rest_days_diff": "PASS"})
    write(root, dump(rechain(records)))
    with pytest.raises(RegistryError, match="does not follow"):
        check(root)


def test_every_candidate_and_metric_must_be_reported(root):
    two = [candidate("rest_days_diff"), candidate("short_week_diff")]
    add(root, registration(candidates=two))
    refused(root, result(), "missing \\['short_week_diff'\\]")
    incomplete = measurement("short_week_diff")
    del incomplete["values"]["bh_q"]
    refused(root, result(measurements=[measurement(), incomplete]), "does not report bh_q")


def test_one_result_per_hypothesis(root):
    add(root, registration(), result(measurements=[measurement(abs_partial_r=0.01)]))
    refused(root, result(), "already has its one development result")


@pytest.mark.parametrize("hypothesis", ["H-0009", "P-0001", None])
def test_a_result_needs_a_registration(root, hypothesis):
    refused(root, result(registration=hypothesis), "not a registered hypothesis")


def test_a_result_cannot_be_merged_with_its_registration(repo):
    add(repo, registration(), result())
    with pytest.raises(RegistryError, match="merge the registration before"):
        check(repo, "HEAD", now=NOW)

    write(repo, SEED)
    add(repo, registration())
    commit(repo)
    add(repo, result())
    _, added = check(repo, "HEAD", now=NOW)
    assert [record["id"] for record in added] == ["R-0001"]


def test_errors_and_withdrawals_use_up_the_test(root):
    add(root, registration(), registration("short_week_diff"))
    add(root, result(outcome="error", measurements=[]))
    add(
        root,
        result(
            registration="H-0002",
            outcome="withdrawn",
            measurements=[],
            run_url=None,
            commit=None,
            notes="Dropped before any run because the definition was wrong.",
        ),
    )
    refused(root, result(), "already has its one")
    second = result(registration="H-0002", measurements=[measurement("short_week_diff")])
    refused(root, second, "already has its one")
    state = validate(records_of(root))
    for hypothesis in ("H-0001", "H-0002"):
        with pytest.raises(NotAuthorized, match="already used"):
            registry.authorize(state, hypothesis, "screen")


def test_a_failure_retires_the_concept(root):
    add(root, registration(), result(measurements=[measurement(abs_partial_r=0.01)]))
    follow_up = registration("short_week_diff")
    refused(root, follow_up, r"share a concept: list \['H-0001'\]")
    how = "Counts only games on short rest rather than the difference in days."
    add(root, registration("short_week_diff", related=["H-0001"], how_different=how))


def test_a_failed_candidate_is_retired_when_its_sibling_passes(root):
    two = [candidate("rest_days_diff"), candidate("short_week_diff")]
    failing = measurement("short_week_diff", abs_partial_r=0.01)
    add(root, registration(candidates=two))
    (record,) = add(root, result(measurements=[measurement(), failing]))
    assert record["body"]["verdict"] == "PASS"

    refused(root, registration("brief_rest_diff"), r"share a concept: list \['H-0001'\]")
    how = "Counts only games on short rest rather than the difference in days."
    add(root, registration("brief_rest_diff", related=["H-0001"], how_different=how))


# --- list and show ----------------------------------------------------------


def command(root: Path, capsys, *arguments: str) -> str:
    assert registry.main(["--root", str(root), *arguments]) == 0
    return capsys.readouterr().out


def listed(root: Path, capsys, *arguments: str) -> dict[str, str]:
    """The lines `list` prints, by record id, in the order printed."""
    lines = command(root, capsys, "list", *arguments).splitlines()
    return {line.split()[0]: line for line in lines}


def documents(output: str) -> list[dict]:
    """The JSON documents printed one after another."""
    decoder, found, rest = json.JSONDecoder(), [], output.strip()
    while rest:
        document, end = decoder.raw_decode(rest)
        found.append(document)
        rest = rest[end:].lstrip()
    return found


def test_a_concept_search_shows_the_verdicts_of_each_candidate(root, capsys):
    two = [candidate("rest_days_diff"), candidate("short_week_diff")]
    failing = measurement("short_week_diff", abs_partial_r=0.01)
    before = list(listed(root, capsys, "--concept", "schedule"))
    add(root, registration(candidates=two))
    line = listed(root, capsys, "--concept", "schedule")["H-0001"]
    assert "OPEN  screen  rest_days_diff, short_week_diff  " in line

    add(
        root,
        result(measurements=[measurement(), failing]),
        note("About the registration itself.", about="H-0001"),
        note("About the result of that registration.", about="R-0001"),
        note("A follow-up to the note on the result.", about="N-0002"),
        note("About an unrelated seed verdict.", about="P-0001"),
    )
    lines = listed(root, capsys, "--concept", "schedule")
    assert list(lines) == [*before, "H-0001", "R-0001", "N-0001", "N-0002", "N-0003"]
    assert "PASS  screen  rest_days_diff=PASS, short_week_diff=FAIL  " in lines["H-0001"]
    assert "PASS  H-0001 development" in lines["R-0001"]
    assert list(listed(root, capsys, "--concept", "schedule", "--type", "result")) == ["R-0001"]
    assert "R-0001" not in listed(root, capsys, "--concept", "weather")


def test_a_concept_search_shows_the_holdout_result(root, capsys):
    passed_walk_forwards(root, 1)
    add(root, unlock(), walk_result(evaluation="holdout", margin=0.1))
    lines = listed(root, capsys, "--concept", "model-architecture")
    assert "PASS  H-0001 development" in lines["R-0001"]
    assert "FAIL  H-0001 holdout" in lines["R-0002"]
    assert "PASS  walk-forward  model_change_0  " in lines["H-0001"]


def test_show_prints_a_registration_with_its_results(root, capsys):
    add(root, registration())
    (only,) = documents(command(root, capsys, "show", "H-0001"))
    assert only["id"] == "H-0001"

    add(root, registration("short_week_diff"), result())
    add(root, result(registration="H-0002", measurements=[measurement("short_week_diff")]))
    shown = documents(command(root, capsys, "show", "H-0001"))
    assert [record["id"] for record in shown] == ["H-0001", "R-0001"]
    (alone,) = documents(command(root, capsys, "show", "R-0001"))
    assert alone["id"] == "R-0001"


# --- Claim tags -------------------------------------------------------------


def ls_remote(*claims: str) -> list[str]:
    return [f"{'a' * 40}\trefs/tags/{claim}" for claim in claims]


WITHDRAWN = {
    "outcome": "withdrawn",
    "measurements": [],
    "run_url": None,
    "commit": None,
    "notes": "Dropped before any run because the definition was wrong.",
}


@pytest.fixture
def merged(repo: Path) -> Path:
    """H-0001 merged, with no result yet."""
    add(repo, registration())
    commit(repo)
    return repo


def test_a_started_test_cannot_be_withdrawn(merged):
    add(merged, result(**WITHDRAWN))
    with pytest.raises(RegistryError, match="cannot be withdrawn"):
        check(merged, "HEAD", claims=ls_remote(claim_name("H-0001")), now=NOW)
    check(merged, "HEAD", claims=ls_remote(claim_name("H-0002")), now=NOW)
    check(merged, "HEAD", now=NOW)  # without a tag list, as before


@pytest.mark.parametrize(
    "changes",
    [{}, {"outcome": "error", "measurements": []}, {"outcome": "untestable", "measurements": []}],
    ids=["measured", "error", "untestable"],
)
def test_a_result_needs_a_claimed_test(merged, changes):
    add(merged, result(commit="a" * 40, **changes))  # the commit ls_remote reports
    wrong_evaluation = ls_remote(claim_name("H-0001", "holdout"))
    for claims in ([], wrong_evaluation):
        with pytest.raises(RegistryError, match="no claim tag"):
            check(merged, "HEAD", claims=claims, now=NOW)
    check(merged, "HEAD", claims=ls_remote(claim_name("H-0001")), now=NOW)
    check(merged, "HEAD", now=NOW)


def test_merged_results_are_not_rechecked_against_tags(merged):
    add(merged, result())
    commit(merged)
    check(merged, "HEAD", claims=[], now=NOW)


def test_check_command_reads_the_tag_list(repo, tmp_path, capsys):
    # The command uses the real clock, so these records cannot be dated at NOW.
    add(repo, registration(), now=datetime.now(UTC))
    commit(repo)
    add(repo, result(commit="a" * 40), now=datetime.now(UTC))
    claims = tmp_path / "claims.txt"
    arguments = ["--root", str(repo), "check", "--base", "HEAD", "--claims-file", str(claims)]

    assert registry.main(arguments) == 1  # a missing file is an error, not an empty list
    claims.write_text("", encoding="utf-8")
    assert registry.main(arguments) == 1
    assert "no claim tag" in capsys.readouterr().err
    claim = claim_name("H-0001")
    claims.write_text(f"{'b' * 40}\trefs/tags/{claim}\n", encoding="utf-8")
    assert registry.main(arguments) == 1
    assert f"commit must be {'b' * 40}" in capsys.readouterr().err
    claims.write_text("\n".join(ls_remote(claim)) + "\n", encoding="utf-8")
    assert registry.main(arguments) == 0


@pytest.mark.parametrize("peeled_first", [False, True], ids=["tag_first", "peeled_first"])
def test_an_annotated_claim_tag_is_read_by_its_commit(merged, peeled_first):
    add(merged, result(commit="a" * 40))
    ref = f"refs/tags/{claim_name('H-0001')}"
    lines = [f"{'b' * 40}\t{ref}", f"{'a' * 40}\t{ref}^{{}}"]
    if peeled_first:
        lines.reverse()
    check(merged, "HEAD", claims=lines, now=NOW)
    with pytest.raises(RegistryError, match="commit must be"):
        check(merged, "HEAD", claims=[f"{'b' * 40}\t{ref}"], now=NOW)


def test_a_bare_claim_name_has_no_commit_to_compare(merged):
    add(merged, result())
    check(merged, "HEAD", claims=[f"refs/tags/{claim_name('H-0001')}"], now=NOW)


# --- Holdout ----------------------------------------------------------------


def passed_walk_forwards(root: Path, count: int) -> None:
    """Register and pass `count` model changes, spaced to respect the weekly limit."""
    for number in range(count):
        when = EARLY + timedelta(days=8 * number)
        add(root, walk(f"model_change_{number}"), now=when)
        add(root, walk_result(f"H-{number + 1:04d}"), now=when)


def test_the_holdout_is_locked_without_an_unlock(root):
    passed_walk_forwards(root, 1)
    refused(root, walk_result(evaluation="holdout"), "holdout is locked")


def test_the_holdout_cannot_open_before_february(root):
    passed_walk_forwards(root, 1)
    refused(root, unlock(), "cannot open before", now=datetime(2027, 1, 31, 23, tzinfo=UTC))
    add(root, unlock(), now=datetime(2027, 2, 1, tzinfo=UTC))


def test_a_screen_pass_does_not_open_the_holdout(root):
    add(root, registration(), result())
    refused(root, unlock(), "no walk-forward PASS")


def test_a_walk_forward_failure_does_not_open_the_holdout(root):
    add(root, walk(), walk_result(margin=0.1))
    refused(root, unlock(), "no walk-forward PASS")


def test_the_holdout_opens_for_at_most_three(root):
    passed_walk_forwards(root, 4)
    refused(root, unlock("H-0001", "H-0002", "H-0003", "H-0004"), "at most 3")
    add(root, unlock("H-0001", "H-0002", "H-0003"))


def test_every_exposure_must_be_reviewed(root):
    passed_walk_forwards(root, 1)
    refused(root, unlock(exposures_reviewed=EXPOSURES[:-1]), r"missing \['E-0005'\]")


def test_the_holdout_opens_once_for_one_result_each(root):
    passed_walk_forwards(root, 2)
    add(root, registration())
    add(root, unlock("H-0001"))
    (record,) = add(root, walk_result(evaluation="holdout"))
    assert record["body"]["verdict"] == "PASS"
    refused(root, walk_result(evaluation="holdout"), "already has its one holdout result")
    refused(root, walk_result("H-0002", evaluation="holdout"), "holdout is locked")
    refused(root, unlock("H-0002"), "opens once")
    refused(root, result(registration="H-0003", evaluation="holdout"), "no holdout pass mark")


def test_unlock_and_results_must_be_merged_in_order(repo):
    add(repo, walk(), now=EARLY)
    commit(repo)
    add(repo, walk_result(), unlock())
    with pytest.raises(RegistryError, match="merge the walk-forward results before the unlock"):
        check(repo, "HEAD", now=NOW)

    write(repo, dump(records_of(repo)[: SEED_RECORDS + 1]))
    add(repo, walk_result())
    commit(repo)
    add(repo, unlock(), walk_result(evaluation="holdout"))
    with pytest.raises(RegistryError, match="merge the holdout unlock before"):
        check(repo, "HEAD", now=NOW)

    write(repo, dump(records_of(repo)[: SEED_RECORDS + 2]))
    add(repo, unlock())
    commit(repo)
    add(repo, walk_result(evaluation="holdout"))
    check(repo, "HEAD", now=NOW)


def test_development_seasons_stop_at_2025():
    registry.require_development_season(2025)
    for season in (2026, 2027):
        with pytest.raises(NotAuthorized, match="holdout"):
            registry.require_development_season(season)


# --- Permission to run ------------------------------------------------------


def permit(root: Path, **changes) -> dict:
    arguments = {"runner": "screen", "window": (2015, 2025), "available": ["rest_days_diff"]}
    return require_test("H-0001", root=root, **(arguments | changes))


@pytest.fixture
def claimed(repo: Path, monkeypatch) -> Path:
    """H-0001 merged, with the workflow's claim in the environment."""
    add(repo, registration())
    commit(repo)
    monkeypatch.setenv(CLAIM_ENV, claim_name("H-0001"))
    return repo


def test_only_a_merged_registration_may_run(repo, monkeypatch):
    monkeypatch.setenv(CLAIM_ENV, claim_name("H-0001"))
    add(repo, registration())
    with pytest.raises(NotAuthorized, match="not registered on main"):
        permit(repo)
    commit(repo, publish=False)
    with pytest.raises(NotAuthorized, match="not registered on main"):
        permit(repo)
    commit(repo)
    assert permit(repo)["id"] == "H-0001"


@pytest.mark.parametrize(
    ("changes", "message"),
    [
        ({"runner": "screen-v2"}, "is registered for screen"),
        ({"window": (2016, 2025)}, "is registered for 2015-2025"),
        ({"available": ["off_ppd"]}, "does not compute"),
    ],
)
def test_the_run_must_match_the_registration(claimed, changes, message):
    with pytest.raises(NotAuthorized, match=message):
        permit(claimed, **changes)


@pytest.mark.parametrize("claim", [None, "", claim_name("H-0002")])
def test_the_run_must_hold_the_claim(claimed, monkeypatch, claim):
    if claim is None:
        monkeypatch.delenv(CLAIM_ENV)
    else:
        monkeypatch.setenv(CLAIM_ENV, claim)
    with pytest.raises(NotAuthorized, match="model-experiments.yml"):
        permit(claimed)


def test_a_used_test_cannot_run_again(claimed):
    add(claimed, result())
    commit(claimed)
    with pytest.raises(NotAuthorized, match="already used"):
        permit(claimed)


def test_without_main_nothing_runs(tmp_path):
    init_repo(tmp_path)
    write(tmp_path, SEED)
    commit(tmp_path, publish=False)
    with pytest.raises(NotAuthorized, match="cannot read origin/main"):
        permit(tmp_path)
    path_of(tmp_path).unlink()
    commit(tmp_path)
    with pytest.raises(NotAuthorized, match="has no registry"):
        permit(tmp_path)


def test_claims_block_repeats_and_hidden_results(root):
    add(root, registration(), registration("short_week_diff"))
    state = validate(records_of(root))
    own = f"refs/tags/{claim_name('H-0001')}"
    other = f"refs/tags/{claim_name('H-0002')}"
    with pytest.raises(NotAuthorized, match="already used"):
        registry.check_claims(state, "H-0001", [own])
    with pytest.raises(NotAuthorized, match="record the result for"):
        registry.check_claims(state, "H-0001", [other])

    add(root, result(registration="H-0002", measurements=[measurement("short_week_diff")]))
    registry.check_claims(validate(records_of(root)), "H-0001", [other, ""])


def test_claims_ignore_other_tags_and_read_ls_remote_lines(root):
    add(root, registration(), registration("short_week_diff"))
    add(root, result(registration="H-0002", measurements=[measurement("short_week_diff")]))
    state = validate(records_of(root))
    unrelated = ls_remote("research-test-notes", "v1.0.0", "v1.0.0^{}", "research-testing/x")
    recorded = ls_remote(claim_name("H-0002"), f"{claim_name('H-0002')}^{{}}")
    registry.check_claims(state, "H-0001", unrelated + recorded)
    with pytest.raises(NotAuthorized, match="already used"):
        registry.check_claims(state, "H-0001", ls_remote(claim_name("H-0001")))
    for stray in ("research-test/notes", "research-test/H-0009-development"):
        with pytest.raises(NotAuthorized, match="record the result for"):
            registry.check_claims(state, "H-0001", ls_remote(stray))


def test_authorize_command(claimed, tmp_path, capsys):
    claims = tmp_path / "claims.txt"
    claims.write_text("", encoding="utf-8")
    arguments = ["--root", str(claimed), "authorize", "--runner", "screen"]
    arguments += ["--claims-file", str(claims), "--hypothesis"]

    assert registry.main([*arguments, "H-0001"]) == 0
    assert capsys.readouterr().out == (
        "claim=research-test/H-0001-development\nfrom_season=2015\nto_season=2025\n"
    )

    assert registry.main([*arguments, "H-0002"]) == 3
    refusal = capsys.readouterr()
    assert refusal.out == ""
    assert "NOT AUTHORIZED" in refusal.err

    claims.write_text(f"refs/tags/{claim_name('H-0001')}\n", encoding="utf-8")
    assert registry.main([*arguments, "H-0001"]) == 3
    assert capsys.readouterr().out == ""


# --- The scripts ------------------------------------------------------------


class ReachedDatabase(Exception):
    """Raised by the patched ``psycopg2.connect``."""


def guard_database(monkeypatch, module, argv: list[str]) -> None:
    monkeypatch.setattr(psycopg2, "connect", MagicMock(side_effect=ReachedDatabase))
    monkeypatch.setattr(module, "get_db_url", lambda: "postgresql://unused.invalid/none")
    monkeypatch.setattr(sys, "argv", [f"{module.__name__}.py", *argv])


def exit_code(module) -> int:
    with pytest.raises(SystemExit) as exit_info:
        module.main()
    return exit_info.value.code


@pytest.mark.parametrize(
    ("module", "argv"),
    [
        (screen_week_features, []),
        (screen_week_features, ["--control-mode", "model-margin"]),
        (screen_week_features, ["--hypothesis", "H-9999"]),
        (screen_preseason_features, []),
        (screen_preseason_features, ["--hypothesis", "H-9999"]),
    ],
)
def test_screens_refuse_before_connecting(monkeypatch, module, argv):
    monkeypatch.delenv(CLAIM_ENV, raising=False)
    guard_database(monkeypatch, module, argv)
    assert exit_code(module) == 3
    psycopg2.connect.assert_not_called()


@pytest.mark.parametrize(
    "argv",
    [["--check-schema"], ["--probe", "stats.advanced_team_stats"], ["--audit-imputation"]],
)
def test_preseason_diagnostics_need_no_hypothesis(monkeypatch, argv):
    guard_database(monkeypatch, screen_preseason_features, argv)
    with pytest.raises(ReachedDatabase):
        screen_preseason_features.main()


@pytest.mark.parametrize(
    ("module", "argv"),
    [
        (tune_params, ["--end-season", "2026"]),
        (backtest_preseason, ["--end", "2026"]),
        (calibrate_live_wp, ["--through-season", "2026"]),
    ],
)
def test_scripts_refuse_the_holdout_season(monkeypatch, module, argv):
    guard_database(monkeypatch, module, argv)
    assert exit_code(module) == 3
    psycopg2.connect.assert_not_called()


@pytest.mark.parametrize("module", [tune_params, backtest_preseason, calibrate_live_wp])
def test_scripts_run_as_before_by_default(monkeypatch, module):
    guard_database(monkeypatch, module, [])
    with pytest.raises(ReachedDatabase):
        module.main()


def test_live_wp_query_filters_by_season():
    conn = MagicMock()
    cursor = conn.cursor.return_value.__enter__.return_value
    cursor.fetchall.return_value = []
    columns = {
        "game_id": "game_id",
        "home_score": "home_score",
        "away_score": "away_score",
        "home_win_prob": "home_win_probability",
        "order_col": "play_number",
    }
    assert calibrate_live_wp.fetch_wp_rows(conn, columns, 2025) == []
    query, params = cursor.execute.call_args.args
    assert "AND g.season <= %(through_season)s" in query
    assert query.count("%") == 1
    assert params == {"through_season": 2025}


def weekly_frame(size: int) -> list[dict]:
    randomness = random.Random(7)
    columns = ["home_margin", "elo_diff", "adj_epa_net_diff", "model_margin"]
    columns += screen_week_features.CANDIDATE_COLUMNS
    return [
        {"season": 2015 + i % 11, **{column: randomness.gauss(0, 1) for column in columns}}
        for i in range(size)
    ]


def preseason_frame(size: int) -> list[dict]:
    randomness = random.Random(7)
    columns = ["sp_rating", "prior_sp_rating", "recruiting_points_3yr"]
    return [
        {column: randomness.gauss(0, 1) for column in columns} | {"hc_career_prior": None}
        for _ in range(size)
    ]


@pytest.mark.parametrize("control_mode", screen_week_features.CONTROL_MODES)
def test_screen_frame_corrects_over_registered_candidates_only(control_mode):
    (row,) = screen_week_features.screen_frame(weekly_frame(300), control_mode, ["off_ppd"])
    assert row["candidate"] == "off_ppd"
    assert row["bh_q"] == row["p_value"] is not None


@pytest.fixture
def run_environment(monkeypatch):
    for key, value in {
        "GITHUB_SERVER_URL": "https://github.com",
        "GITHUB_REPOSITORY": "rstover-fo/cfb-database",
        "GITHUB_RUN_ID": "123",
        "GITHUB_SHA": "a" * 40,
    }.items():
        monkeypatch.setenv(key, value)


def append_result_line(root: Path, output: str) -> dict:
    (line,) = [line for line in output.splitlines() if line.startswith("RESEARCH_RESULT ")]
    (record,) = add(root, json.loads(line.removeprefix("RESEARCH_RESULT ")))
    return record["body"]


def preseason_registration() -> dict:
    return registration(
        runner="screen-preseason",
        concepts=["recruiting"],
        candidates=[candidate("recruiting_points_3yr"), candidate("hc_career_prior")],
    )


def test_result_line_is_a_valid_result(tmp_path, run_environment):
    (record,) = add(tmp_path, preseason_registration())
    results = screen_preseason_features.screen(
        preseason_frame(500), registry.registered_candidates(record)
    )
    line = registry.result_line(
        record, "measured", screen_preseason_features.result_measurements(results)
    )
    body = append_result_line(tmp_path, line)
    assert body["units"]["hc_career_prior"] == "UNTESTABLE"
    untestable = next(m for m in body["measurements"] if m["unit"] == "hc_career_prior")
    assert untestable["values"]["partial_r"] is None
    assert untestable["values"]["abs_partial_r"] is None


def run_screen(monkeypatch, module, record: dict, **fakes) -> None:
    """Run a screen's ``main`` past the gate, with every database read faked."""
    monkeypatch.setattr(psycopg2, "connect", MagicMock())
    monkeypatch.setattr(module, "get_db_url", lambda: "postgresql://unused.invalid/none")
    monkeypatch.setattr(module, "require_test", lambda *args, **kwargs: record)
    monkeypatch.setattr(sys, "argv", [f"{module.__name__}.py"])
    for name, value in fakes.items():
        monkeypatch.setattr(module, name, value)
    module.main()


@pytest.mark.parametrize(("games", "outcome"), [(1200, "measured"), (10, "untestable")])
def test_weekly_screen_prints_its_result(
    tmp_path, monkeypatch, capsys, run_environment, games, outcome
):
    (record,) = add(tmp_path, registration("off_ppd"))
    fakes = {
        "fetch_screen_inputs": lambda *args: ([], [], []),
        "build_screen_frame": lambda *args: weekly_frame(games),
    }
    if outcome == "untestable":
        with pytest.raises(RuntimeError, match="UNTESTABLE"):
            run_screen(monkeypatch, screen_week_features, record, **fakes)
    else:
        run_screen(monkeypatch, screen_week_features, record, **fakes)
    body = append_result_line(tmp_path, capsys.readouterr().out)
    assert body["outcome"] == outcome
    assert [m["unit"] for m in body["measurements"]] == (
        ["off_ppd"] if outcome == "measured" else []
    )


@pytest.mark.parametrize(("teams", "outcome"), [(500, "measured"), (10, "untestable")])
def test_preseason_screen_prints_its_result(
    tmp_path, monkeypatch, capsys, run_environment, teams, outcome
):
    (record,) = add(tmp_path, preseason_registration())
    fakes = {
        "check_schema": lambda conn: [],
        "fetch_frame": lambda *args: preseason_frame(teams),
    }
    if outcome == "untestable":
        with pytest.raises(SystemExit):
            run_screen(monkeypatch, screen_preseason_features, record, **fakes)
    else:
        run_screen(monkeypatch, screen_preseason_features, record, **fakes)
    body = append_result_line(tmp_path, capsys.readouterr().out)
    assert body["outcome"] == outcome
    assert len(body["measurements"]) == (2 if outcome == "measured" else 0)


# Runs a script the way `python scripts/x.py` does where nothing installed the project:
# only scripts/ is added, and every way of importing from the repository root is removed.
WITHOUT_REPO_ROOT = """
import importlib.util, runpy, sys
from pathlib import Path

root, script = Path(sys.argv[1]), Path(sys.argv[2])
sys.path[:] = [p for p in sys.path if Path(p or ".").resolve() != root]
assert importlib.util.find_spec("scripts") is None, "the repository root is still importable"
sys.path.insert(0, str(script.parent))
sys.argv = [str(script), "--help"]
runpy.run_path(str(script), run_name="__main__")
"""


@pytest.mark.parametrize(
    "module",
    [
        screen_preseason_features,
        screen_week_features,
        tune_params,
        backtest_preseason,
        calibrate_live_wp,
        committee_model,
    ],
)
def test_a_script_starts_without_an_installed_project(tmp_path, module):
    environment = {key: value for key, value in os.environ.items() if key != "PYTHONPATH"}
    arguments = [sys.executable, "-c", WITHOUT_REPO_ROOT, str(REPO_ROOT), module.__file__]
    completed = subprocess.run(
        arguments, cwd=tmp_path, env=environment, capture_output=True, timeout=60, check=False
    )
    assert completed.returncode == 0, completed.stderr.decode()
    assert b"usage:" in completed.stdout


# --- Concurrency and wiring -------------------------------------------------


def test_concurrent_appends_both_land(root):
    processes = []
    for name in ("one", "two"):
        entry = root / f"{name}.json"
        entry.write_text(json.dumps([note(f"Note from writer {name}.")] * 5), encoding="utf-8")
        command = [sys.executable, str(SCRIPT), "--root", str(root)]
        command += ["append", "--file", str(entry), "--by", name]
        processes.append(subprocess.Popen(command, stdout=subprocess.PIPE, stderr=subprocess.PIPE))
    for process in processes:
        _, errors = process.communicate(timeout=60)
        assert process.returncode == 0, errors.decode()
    records, _ = check(root)
    assert len(records) == SEED_RECORDS + 10


def test_a_batch_is_all_or_nothing(root):
    before = path_of(root).read_bytes()
    with pytest.raises(RegistryError):
        add(root, note(), note(about="P-9999"))
    assert path_of(root).read_bytes() == before


def workflow(name: str) -> dict:
    return yaml.safe_load((WORKFLOWS / name).read_text(encoding="utf-8"))


def test_experiment_workflow_wiring():
    experiments = workflow("model-experiments.yml")
    jobs = experiments["jobs"]
    assert "SUPABASE_DB_URL" not in json.dumps(jobs["authorize"])
    assert "SUPABASE_DB_URL" not in json.dumps(experiments["env"])

    writers = [
        name
        for name, job in jobs.items()
        if job.get("permissions", experiments["permissions"]).get("contents") == "write"
    ]
    assert writers == ["authorize"]
    assert experiments["permissions"] == {"contents": "read"}

    scripts = [step["run"] for job in jobs.values() for step in job["steps"] if "run" in step]
    screens = [script for script in scripts if "scripts/screen_" in script]
    assert len(screens) == 3
    assert all('--hypothesis "$HYPOTHESIS"' in script for script in screens)
    (committee,) = [script for script in scripts if "scripts/committee_model.py" in script]
    assert '--hypothesis "$HYPOTHESIS"' in committee
    options = experiments[True]["workflow_dispatch"]["inputs"]["task"]["options"]
    assert registry.RUNNERS - {registry.WALK_FORWARD} <= set(options)
    assert not any(re.search(r"\$\{\{\s*inputs", script) for script in scripts)


@pytest.mark.parametrize(
    ("job", "task", "ref", "attempt", "allowed"),
    [
        ("authorize", "screen", "refs/heads/main", "1", True),
        ("authorize", "screen", "refs/heads/feature", "1", False),
        ("authorize", "screen", "refs/heads/main", "2", False),
        ("run", "screen", "refs/heads/main", "1", True),
        ("run", "screen", "refs/heads/feature", "1", False),
        ("run", "screen", "refs/heads/main", "2", False),
        ("run", "backfill", "refs/heads/main", "2", True),
        ("run", "backfill", "refs/heads/feature", "1", False),
    ],
)
def test_workflow_runs_from_main_once(job, task, ref, attempt, allowed):
    guard = workflow("model-experiments.yml")["jobs"][job]["steps"][0]["run"]
    environment = {"PATH": os.environ["PATH"], "TASK": task}
    environment |= {"GITHUB_REF": ref, "GITHUB_RUN_ATTEMPT": attempt}
    completed = subprocess.run(
        ["bash", "-c", guard], env=environment, capture_output=True, check=False
    )
    assert (completed.returncode == 0) is allowed


def test_experiment_workflow_header_states_its_limit():
    text = (WORKFLOWS / "model-experiments.yml").read_text(encoding="utf-8")
    header = " ".join(
        line.lstrip("# ") for line in text.split("\non:\n")[0].splitlines() if line.startswith("#")
    )
    assert (
        "workflow_dispatch only. Both jobs refuse any ref except main. "
        "This stops mistakes, not a branch that edits this file."
    ) in header
    assert "never runs with the database secret" not in header


def ci_registry_step() -> dict:
    steps = workflow("ci.yml")["jobs"]["lint"]["steps"]
    checkout = next(s for s in steps if s.get("uses", "").startswith("actions/checkout@"))
    assert checkout["with"]["fetch-depth"] == 2  # a pull request needs HEAD^1
    return next(s for s in steps if s.get("name") == "Hypothesis registry is append-only")


def run_ci_step(tmp_path: Path, event: str, before: str, failing: str = "none"):
    """Run the step with fake git and python. Returns (exit code, commands run)."""
    log = tmp_path / "commands.log"
    log.write_text("", encoding="utf-8")
    for tool in ("git", "python"):
        fake = tmp_path / tool
        fake.write_text(
            f'#!/bin/sh\necho "{tool} $*" >> "$LOG"\n[ "{tool} $1" != "$FAILING" ]\n',
            encoding="utf-8",
        )
        fake.chmod(0o755)
    environment = {
        "PATH": f"{tmp_path}{os.pathsep}{os.environ['PATH']}",
        "LOG": str(log),
        "FAILING": failing,
        "RUNNER_TEMP": str(tmp_path),
        "GITHUB_EVENT_NAME": event,
        "BEFORE": before,
    }
    # GitHub runs `run` steps with `bash -e`.
    completed = subprocess.run(
        ["bash", "-e", "-c", ci_registry_step()["run"]],
        env=environment,
        capture_output=True,
        check=False,
    )
    return completed.returncode, log.read_text(encoding="utf-8").splitlines()


def ci_check(base: str, tmp_path: Path) -> str:
    claims = tmp_path / "claims.txt"
    return f"python scripts/research_registry.py check --base {base} --claims-file {claims}"


def test_ci_passes_event_values_through_the_environment():
    step = ci_registry_step()
    assert step["env"] == {"BEFORE": "${{ github.event.before }}"}
    assert "${{" not in step["run"]


def test_ci_checks_a_pull_request_against_its_first_parent(tmp_path):
    code, commands = run_ci_step(tmp_path, "pull_request", "")
    assert code == 0
    assert commands == ["git ls-remote --tags origin", ci_check("HEAD^1", tmp_path)]


def test_ci_checks_a_push_against_the_tip_before_it(tmp_path):
    before = "b" * 40
    code, commands = run_ci_step(tmp_path, "push", before)
    assert code == 0
    assert commands == [
        f"git fetch --no-tags --depth=1 origin {before}",
        "git ls-remote --tags origin",
        ci_check(before, tmp_path),
    ]


@pytest.mark.parametrize("before", ["", "0" * 40], ids=["missing", "new_branch"])
def test_ci_fails_a_push_with_nothing_to_compare(tmp_path, before):
    code, commands = run_ci_step(tmp_path, "push", before)
    assert code != 0
    assert commands == []


@pytest.mark.parametrize("failing", ["git fetch", "git ls-remote"])
def test_ci_stops_when_git_fails(tmp_path, failing):
    code, commands = run_ci_step(tmp_path, "push", "b" * 40, failing)
    assert code != 0
    assert not any(command.startswith("python") for command in commands)
