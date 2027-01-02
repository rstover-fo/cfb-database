#!/usr/bin/env python3
"""Append-only registry of modeling hypotheses, results and the 2026 holdout.

Rules: docs/modeling-contract.md. How to use it: docs/research/README.md.

    python scripts/research_registry.py list --concept recruiting
    python scripts/research_registry.py template registration
    python scripts/research_registry.py append --file h.json --by "agent name"
    python scripts/research_registry.py check --base origin/main

Standard library only, so CI can run it before installing anything. Never edit the
registry file by hand: every line is hashed, and CI rejects changes to merged lines.
"""

from __future__ import annotations

import argparse
import fcntl
import json
import math
import operator
import os
import re
import subprocess
import sys
from collections import Counter
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from scripts.prediction_provenance import canonical_hash, canonical_json  # noqa: E402

REGISTRY_PATH = "docs/research/hypothesis-registry.jsonl"
MAIN_REF = "origin/main"
CLAIM_ENV = "RESEARCH_TEST_CLAIM"
CLAIM_PREFIX = "research-test/"

HOLDOUT_SEASON = 2026
LAST_DEVELOPMENT_SEASON = HOLDOUT_SEASON - 1
# season_lifecycle.season_close_floor(2026); repeated to keep this file stdlib-only.
HOLDOUT_EARLIEST_OPEN = date(2027, 2, 1)
MAX_HOLDOUT_HYPOTHESES = 3
FIRST_SEASON = 2004
MAX_CANDIDATES = 6
MAX_REGISTRATIONS_PER_WEEK = 3
CLOCK_TOLERANCE = timedelta(minutes=5)

ID_PREFIX = {
    "past_verdict": "P",
    "registration": "H",
    "result": "R",
    "holdout_unlock": "U",
    "exposure": "E",
    "note": "N",
}
RECORD_FIELDS = {"seq", "type", "id", "recorded_at", "recorded_by", "body", "prev", "hash"}
GENESIS = "0" * 64

PAST_STATUSES = {
    "adopted",
    "adopted_by_override",
    "rejected",
    "superseded",
    "untestable",
    "void",
    "inconclusive",
    "not_run",
}
RETIRED_STATUSES = {"rejected", "superseded"}
CONCEPTS = {
    "availability",
    "betting-market",
    "calibration",
    "coaching-change",
    "defensive-front",
    "draft",
    "drive-efficiency",
    "expected-points",
    "field-position",
    "havoc",
    "model-architecture",
    "offensive-line",
    "other",
    "penalties",
    "play-calling",
    "player-value",
    "playoff-selection",
    "portal",
    "quarterback",
    "ratings-parameters",
    "recent-form",
    "recruiting",
    "roster-continuity",
    "schedule",
    "season-simulation",
    "special-teams",
    "tempo",
    "turnovers",
    "volatility",
    "weather",
}
KINDS = {"feature", "parameter", "calibration", "model"}
WALK_FORWARD = "walk-forward"
COMMITTEE = "committee"
SCREEN_RUNNERS = {"screen", "screen-v2", "screen-preseason"}
RUNNERS = SCREEN_RUNNERS | {WALK_FORWARD, COMMITTEE}
REOPEN_BASES = {"design_flaw", "new_data", "new_frame_or_controls"}
MODEL_UNIT = "candidate_model"
# What the three screen runners report, and the past-verdict scopes that name a feature.
SCREEN_METRICS = ("partial_r", "abs_partial_r", "p_value", "bh_q")
# What scripts/committee_model.py reports.
COMMITTEE_METRICS = (
    "top12_overlap_mean",
    "top12_overlap_delta",
    "rank_error_mean",
    "rank_error_delta",
    "top4_overlap_mean",
    "top12_brier",
)
FEATURE_SCOPES = {"fitted_v1 feature", "fitted_v1 preseason feature"}
OPS = {"<": operator.lt, "<=": operator.le, ">": operator.gt, ">=": operator.ge}

# The loosest pass mark allowed: (metric, operator, limit).
SCREEN_FLOOR = (("abs_partial_r", ">=", 0.08), ("bh_q", "<=", 0.10))
ADOPTION_FLOOR = (
    ("margin_mae_delta", "<", 0.0),
    ("brier_delta", "<=", 0.0),
    ("ats_hit_rate_delta", ">=", 0.0),
)
COMMITTEE_FLOOR = (
    ("top12_overlap_mean", ">=", 10.0),
    ("top12_overlap_delta", ">=", 0.0),
    ("rank_error_delta", "<", 0.0),
)
# Smallest sample: games or team-seasons, but held-out seasons for the committee model.
MIN_N = 400
COMMITTEE_MIN_N = 8

PASS, FAIL, UNTESTABLE = "PASS", "FAIL", "UNTESTABLE"
OUTCOME_VERDICTS = {"untestable": UNTESTABLE, "error": "ERROR", "withdrawn": "WITHDRAWN"}

NAME = re.compile(r"[a-z][a-z0-9_]{2,62}")
RUN_URL = re.compile(r"https://github\.com/rstover-fo/cfb-database/actions/runs/[1-9][0-9]*")
COMMIT = re.compile(r"[0-9a-f]{40}")
NO_COMMIT = "0" * 40  # the template's placeholder, not a real commit
TIMESTAMP_FORMAT = "%Y-%m-%dT%H:%M:%SZ"


class RegistryError(Exception):
    """The registry, or a proposed record, breaks a rule."""


class NotAuthorized(Exception):
    """This test may not run."""


@dataclass
class State:
    """What the records read so far allow."""

    records: dict[str, dict] = field(default_factory=dict)
    counts: Counter = field(default_factory=Counter)
    last_at: datetime | None = None
    last_hash: str = GENESIS
    names: dict[str, set[str]] = field(default_factory=dict)  # candidate -> record ids
    retired: dict[str, set[str]] = field(default_factory=dict)  # record id -> concepts
    results: dict[tuple[str, str], dict] = field(default_factory=dict)
    unlocked: tuple[str, ...] = ()


# --- Small checks -----------------------------------------------------------


def _require(condition: bool, message: str) -> None:
    if not condition:
        raise RegistryError(message)


def _fields(body: Any, expected: Iterable[str], where: str = "body") -> None:
    _require(isinstance(body, Mapping), f"{where} must be an object")
    missing, extra = set(expected) - set(body), set(body) - set(expected)
    _require(not missing, f"{where} is missing {sorted(missing)}")
    _require(not extra, f"{where} has unknown fields {sorted(extra)}")


def _text(body: Mapping, key: str, minimum: int = 1) -> None:
    value = body[key]
    _require(
        isinstance(value, str) and len(value.strip()) >= minimum,
        f"{key} must be text of at least {minimum} characters",
    )


def _number(value: Any) -> bool:
    return isinstance(value, (int, float)) and not isinstance(value, bool)


def _integer(value: Any) -> bool:
    return isinstance(value, int) and not isinstance(value, bool)


def _strings(body: Mapping, key: str, *, minimum: int = 0) -> list[str]:
    value = body[key]
    _require(
        isinstance(value, list) and all(isinstance(v, str) and v for v in value),
        f"{key} must be a list of text",
    )
    _require(len(value) == len(set(value)), f"{key} repeats a value")
    _require(len(value) >= minimum, f"{key} needs at least {minimum}")
    return value


def _concepts(body: Mapping) -> set[str]:
    concepts = set(_strings(body, "concepts", minimum=1))
    _require(concepts <= CONCEPTS, f"unknown concepts {sorted(concepts - CONCEPTS)}")
    return concepts


def _name(value: Any) -> None:
    _require(
        isinstance(value, str) and NAME.fullmatch(value) is not None,
        f"candidate name {value!r} must be lowercase letters, digits and underscores",
    )


def _timestamp(value: Any) -> datetime:
    message = f"recorded_at {value!r} must look like 2027-01-02T15:04:05Z"
    try:
        parsed = datetime.strptime(value, TIMESTAMP_FORMAT).replace(tzinfo=UTC)
    except (TypeError, ValueError):
        raise RegistryError(message) from None
    # strptime also takes unpadded fields, such as T9:0:0Z.
    _require(parsed.strftime(TIMESTAMP_FORMAT) == value, message)
    return parsed


def _floor(runner: str, evaluation: str = "development"):
    if runner == WALK_FORWARD or evaluation == "holdout":
        return ADOPTION_FLOOR
    return COMMITTEE_FLOOR if runner == COMMITTEE else SCREEN_FLOOR


def _check_pass_mark(
    mark: Any, floor: Sequence[tuple[str, str, float]], where: str, min_n: int = MIN_N
) -> None:
    _fields(mark, ("min_n", "rules"), where)
    _require(
        _integer(mark["min_n"]) and mark["min_n"] >= min_n,
        f"{where}.min_n must be {min_n} or more",
    )
    _require(isinstance(mark["rules"], list) and mark["rules"], f"{where}.rules must be a list")
    rules: dict[str, tuple[str, float]] = {}
    for rule in mark["rules"]:
        _fields(rule, ("metric", "op", "value"), f"{where} rule")
        _text(rule, "metric")
        _require(rule["op"] in OPS, f"{where}: unknown operator {rule['op']!r}")
        _require(_number(rule["value"]), f"{where}: {rule['metric']} needs a number")
        _require(rule["metric"] not in rules, f"{where} repeats {rule['metric']}")
        rules[rule["metric"]] = (rule["op"], rule["value"])
    for metric, op, limit in floor:
        _require(metric in rules, f"{where} must include {metric} {op} {limit}")
        found_op, value = rules[metric]
        tight = value >= limit if op.startswith(">") else value <= limit
        _require(
            found_op == op and tight,
            f"{where}: {metric} {found_op} {value} is looser than {op} {limit}",
        )


def _known_feature(state: State, name: str) -> bool:
    """Whether an earlier verdict or hypothesis treats this name or alias as a feature."""
    return any(
        (record["type"] == "past_verdict" and record["body"]["scope"] in FEATURE_SCOPES)
        or (record["type"] == "registration" and record["body"]["kind"] == "feature")
        for record in (state.records[i] for i in state.names.get(name, ()))
    )


# --- One check per record type ----------------------------------------------


def _check_past_verdict(state: State, record: dict) -> None:
    body = record["body"]
    _fields(
        body,
        (
            "candidate",
            "aliases",
            "scope",
            "concepts",
            "status",
            "summary",
            "seasons",
            "n",
            "metrics",
            "decided_on",
            "sources",
            "retest_when",
            "earlier_results",
        ),
    )
    _name(body["candidate"])
    names = [body["candidate"], *_strings(body, "aliases")]
    for name in names:
        _name(name)
        _require(name not in state.names, f"{name} already has a verdict")
    _text(body, "scope")
    _text(body, "summary", 20)
    concepts = _concepts(body)
    _require(body["status"] in PAST_STATUSES, f"unknown status {body['status']!r}")
    _require(body["n"] is None or _integer(body["n"]), "n must be a whole number or null")
    _require(
        isinstance(body["metrics"], Mapping) and all(map(_number, body["metrics"].values())),
        "metrics must map names to numbers",
    )
    _strings(body, "sources", minimum=1)
    _strings(body, "earlier_results")
    for name in names:
        state.names.setdefault(name, set()).add(record["id"])
    if body["status"] in RETIRED_STATUSES:
        state.retired[record["id"]] = concepts


def _passed_screen(state: State, follows: str, names: set[str]) -> set[str]:
    """Record ids already answered by the screen this test follows."""
    parent = state.records.get(follows)
    _require(
        parent is not None
        and parent["type"] == "registration"
        and parent["body"]["runner"] in SCREEN_RUNNERS,
        f"follows {follows!r} is not a registered screen",
    )
    result = state.results.get((follows, "development"))
    _require(
        result is not None and all(result["units"].get(name) == PASS for name in names),
        f"{follows} has no PASS for every candidate",
    )
    return {follows, *parent["body"]["reopens"], *parent["body"]["related"]}


def _check_registration(state: State, record: dict) -> None:
    body = record["body"]
    _fields(
        body,
        (
            "title",
            "kind",
            "runner",
            "hypothesis",
            "candidates",
            "concepts",
            "seasons",
            "population",
            "controls",
            "baseline",
            "leakage_exclusions",
            "pass_mark",
            "holdout_pass_mark",
            "follows",
            "reopens",
            "reopen_basis",
            "reopen_reason",
            "related",
            "how_different",
        ),
    )
    for key in ("title", "population", "controls", "baseline", "leakage_exclusions"):
        _text(body, key, 5)
    _text(body, "hypothesis", 20)
    _require(body["kind"] in KINDS, f"unknown kind {body['kind']!r}")
    _require(body["runner"] in RUNNERS, f"unknown runner {body['runner']!r}")
    walk_forward = body["runner"] == WALK_FORWARD
    committee = body["runner"] == COMMITTEE
    screen = body["runner"] in SCREEN_RUNNERS
    _require(not screen or body["kind"] == "feature", "only features are screened")
    _require(not committee or body["kind"] == "model", "a committee test needs kind model")

    candidates = body["candidates"]
    _require(
        isinstance(candidates, list) and 1 <= len(candidates) <= MAX_CANDIDATES,
        f"register 1 to {MAX_CANDIDATES} candidates",
    )
    for candidate in candidates:
        _fields(candidate, ("name", "definition"), "candidate")
        _name(candidate["name"])
        _text(candidate, "definition", 20)
    names = {candidate["name"] for candidate in candidates}
    _require(len(names) == len(candidates), "a candidate is listed twice")
    concepts = _concepts(body)

    seasons = body["seasons"]
    _fields(seasons, ("from", "to"), "seasons")
    _require(all(map(_integer, seasons.values())), "seasons must be whole numbers")
    _require(
        FIRST_SEASON <= seasons["from"] <= seasons["to"] <= LAST_DEVELOPMENT_SEASON,
        f"seasons must fall within {FIRST_SEASON}-{LAST_DEVELOPMENT_SEASON}; "
        f"{HOLDOUT_SEASON} is the holdout",
    )

    min_n = COMMITTEE_MIN_N if committee else MIN_N
    _check_pass_mark(body["pass_mark"], _floor(body["runner"]), "pass_mark", min_n)
    if walk_forward:
        _check_pass_mark(body["holdout_pass_mark"], ADOPTION_FLOOR, "holdout_pass_mark")
    else:
        test = "a screen" if screen else "a committee test"
        metrics = SCREEN_METRICS if screen else COMMITTEE_METRICS
        _require(body["holdout_pass_mark"] is None, f"{test} cannot set holdout_pass_mark")
        unreported = sorted({rule["metric"] for rule in body["pass_mark"]["rules"]} - set(metrics))
        _require(
            not unreported,
            f"pass_mark: {test} reports only {list(metrics)}; remove {unreported}",
        )

    answered: set[str] = set()
    if body["follows"] is not None:
        _require(walk_forward, "only a walk-forward test can follow a screen")
        answered = _passed_screen(state, body["follows"], names)
    _require(
        body["follows"] is not None or not (walk_forward and body["kind"] == "feature"),
        "a feature needs a screen that passed: set follows",
    )
    if not screen and body["kind"] != "feature":
        relabelled = sorted(name for name in names if _known_feature(state, name))
        _require(
            not relabelled,
            f"{relabelled} is a feature: use kind feature and follow a screen that passed",
        )

    reopens = set(_strings(body, "reopens"))
    related = set(_strings(body, "related"))
    for reference in reopens | related:
        earlier_record = state.records.get(reference)
        _require(
            earlier_record is not None
            and earlier_record["type"] in ("past_verdict", "registration"),
            f"{reference} is not an earlier verdict or hypothesis",
        )
    for name in sorted(names):
        earlier = state.names.get(name, set())
        pending = sorted(
            i for i in earlier if i.startswith("H-") and (i, "development") not in state.results
        )
        _require(not pending, f"{name} is already registered in {pending} with no result")
        missing = sorted(earlier - answered - reopens)
        _require(not missing, f"{name} was already judged: list {missing} in reopens")
    sharing = {i for i, shared in state.retired.items() if shared & concepts}
    unacknowledged = sorted(sharing - answered - reopens - related)
    _require(
        not unacknowledged,
        f"retired ideas share a concept: list {unacknowledged} in related, or reopens",
    )
    if reopens:
        _require(
            body["reopen_basis"] in REOPEN_BASES,
            f"reopen_basis must be one of {sorted(REOPEN_BASES)}; a poor result is not a reason",
        )
        _text(body, "reopen_reason", 80)
    else:
        _require(
            body["reopen_basis"] is None and body["reopen_reason"] is None,
            "reopen_basis and reopen_reason need reopens",
        )
    if related:
        _text(body, "how_different", 40)
    else:
        _require(body["how_different"] is None, "how_different needs related")

    week_ago = _timestamp(record["recorded_at"]) - timedelta(days=7)
    recent = sum(
        1
        for other in state.records.values()
        if other["type"] == "registration" and _timestamp(other["recorded_at"]) > week_ago
    )
    _require(
        recent < MAX_REGISTRATIONS_PER_WEEK,
        f"{MAX_REGISTRATIONS_PER_WEEK} hypotheses were already registered in the last 7 days",
    )
    for name in names:
        state.names.setdefault(name, set()).add(record["id"])


def _check_screen_values(unit: str, values: Mapping) -> None:
    """Refuse screen numbers that no screen could have produced."""
    partial_r, magnitude = values["partial_r"], values["abs_partial_r"]
    p_value, bh_q = values["p_value"], values["bh_q"]
    for metric, value in (("abs_partial_r", magnitude), ("p_value", p_value), ("bh_q", bh_q)):
        _require(value is None or 0 <= value <= 1, f"{unit}: {metric} must be between 0 and 1")
    if partial_r is not None and magnitude is not None:
        _require(
            math.isclose(magnitude, abs(partial_r), rel_tol=0.0, abs_tol=1e-9),
            f"{unit}: abs_partial_r is not the size of partial_r",
        )
    if p_value is not None and bh_q is not None:
        # Benjamini-Hochberg computes p * m / rank, which can round to just under p.
        _require(
            p_value <= bh_q or math.isclose(p_value, bh_q, rel_tol=1e-12, abs_tol=0.0),
            f"{unit}: bh_q cannot be below p_value",
        )


def _check_committee_values(unit: str, values: Mapping) -> None:
    """Refuse committee numbers that no walk-forward could have produced."""

    def bound(name: str, value: float | None, low: float, high: float = math.inf) -> None:
        # The tolerance covers rounding in the derived baselines.
        limits = f"at least {low}" if high == math.inf else f"between {low} and {high}"
        _require(
            value is None or low - 1e-9 <= value <= high + 1e-9,
            f"{unit}: {name} must be {limits}",
        )

    hits, hits_delta = values["top12_overlap_mean"], values["top12_overlap_delta"]
    error, error_delta = values["rank_error_mean"], values["rank_error_delta"]
    bound("top12_overlap_mean", hits, 0, 12)
    bound("top12_overlap_delta", hits_delta, -12, 12)
    bound("top4_overlap_mean", values["top4_overlap_mean"], 0, 4)
    bound("rank_error_mean", error, 0)
    bound("top12_brier", values["top12_brier"], 0, 1)
    if hits is not None and hits_delta is not None:
        bound("baseline top12 overlap (mean - delta)", hits - hits_delta, 0, 12)
    if error is not None and error_delta is not None:
        bound("baseline rank error (mean - delta)", error - error_delta, 0)


def judge(registration: Mapping, evaluation: str, outcome: str, measurements: Any) -> dict:
    """Verdicts for a result, computed from the registered pass mark."""
    if outcome != "measured":
        _require(outcome in OUTCOME_VERDICTS, f"unknown outcome {outcome!r}")
        _require(measurements == [], f"outcome {outcome} takes no measurements")
        return {"units": {}, "verdict": OUTCOME_VERDICTS[outcome]}

    holdout = evaluation == "holdout"
    mark = registration["holdout_pass_mark" if holdout else "pass_mark"]
    _require(mark is not None, "this hypothesis registered no holdout pass mark")
    screen = registration["runner"] in SCREEN_RUNNERS
    committee = registration["runner"] == COMMITTEE
    # Metrics these runners always report, whatever the pass mark names.
    required = SCREEN_METRICS if screen else COMMITTEE_METRICS if committee else ()
    if not screen:
        expected = {MODEL_UNIT}
    else:
        expected = {candidate["name"] for candidate in registration["candidates"]}
    _require(isinstance(measurements, list), "measurements must be a list")
    units: dict[str, str] = {}
    for measurement in measurements:
        _fields(measurement, ("unit", "n", "values"), "measurement")
        unit, n, values = measurement["unit"], measurement["n"], measurement["values"]
        _require(unit in expected and unit not in units, f"unexpected measurement for {unit!r}")
        _require(_integer(n) and n >= 0, f"{unit}: n must be a whole number")
        _require(isinstance(values, Mapping), f"{unit}: values must be an object")
        _require(
            all(value is None or _number(value) for value in values.values()),
            f"{unit}: values must be numbers or null",
        )
        reported = [rule["metric"] for rule in mark["rules"]]
        for metric in [*reported, *required]:
            _require(metric in values, f"{unit} does not report {metric}")
        # With a large enough sample these runners always have every number. A null
        # there would turn a failure into UNTESTABLE and keep the concept open.
        if n >= mark["min_n"]:
            empty = [metric for metric in required if values[metric] is None]
            _require(not empty, f"{unit}: n={n} is enough to measure; {empty} cannot be null")
        if screen:
            _check_screen_values(unit, values)
        elif committee:
            _check_committee_values(unit, values)
        tested = [(values[r["metric"]], r["op"], r["value"]) for r in mark["rules"]]
        if n < mark["min_n"] or any(value is None for value, _, _ in tested):
            units[unit] = UNTESTABLE
        else:
            passed = all(OPS[op](value, limit) for value, op, limit in tested)
            units[unit] = PASS if passed else FAIL
    missing = sorted(expected - set(units))
    _require(not missing, f"every registered candidate needs a measurement; missing {missing}")
    found = set(units.values())
    verdict = PASS if PASS in found else FAIL if FAIL in found else UNTESTABLE
    return {"units": units, "verdict": verdict}


def _registration(state: State, hypothesis: Any) -> dict:
    record = state.records.get(hypothesis) if isinstance(hypothesis, str) else None
    _require(
        record is not None and record["type"] == "registration",
        f"{hypothesis!r} is not a registered hypothesis",
    )
    return record


def _check_result(state: State, record: dict) -> None:
    body = record["body"]
    _fields(
        body,
        (
            "registration",
            "registration_hash",
            "evaluation",
            "outcome",
            "measurements",
            "units",
            "verdict",
            "run_url",
            "commit",
            "notes",
        ),
    )
    registration = _registration(state, body["registration"])
    hypothesis, evaluation = registration["id"], body["evaluation"]
    _require(evaluation in ("development", "holdout"), f"unknown evaluation {evaluation!r}")
    _require(body["registration_hash"] == registration["hash"], "registration_hash is wrong")
    _require(
        (hypothesis, evaluation) not in state.results,
        f"{hypothesis} already has its one {evaluation} result",
    )
    if evaluation == "holdout":
        _require(hypothesis in state.unlocked, f"the holdout is locked for {hypothesis}")
    judged = judge(registration["body"], evaluation, body["outcome"], body["measurements"])
    _require(
        body["units"] == judged["units"] and body["verdict"] == judged["verdict"],
        f"verdict does not follow from the registered pass mark: expected {judged['verdict']}",
    )
    if body["outcome"] == "withdrawn":
        _require(body["run_url"] is None and body["commit"] is None, "a withdrawn test has no run")
        _text(body, "notes", 20)
    else:
        _require(
            isinstance(body["run_url"], str) and RUN_URL.fullmatch(body["run_url"]) is not None,
            "run_url must be a workflow run in this repository",
        )
        _require(
            isinstance(body["commit"], str)
            and COMMIT.fullmatch(body["commit"]) is not None
            and body["commit"] != NO_COMMIT,
            "commit must be the full SHA the run used",
        )
        _require(body["notes"] is None or isinstance(body["notes"], str), "notes must be text")
    state.results[(hypothesis, evaluation)] = body
    # One failed candidate is enough, even when a sibling passed.
    if FAIL in judged["units"].values():
        state.retired[hypothesis] = set(registration["body"]["concepts"])


def _check_unlock(state: State, record: dict) -> None:
    body = record["body"]
    _fields(
        body,
        (
            "season",
            "hypotheses",
            "approved_by",
            "reason",
            "season_final_evidence",
            "exposures_reviewed",
        ),
    )
    _require(body["season"] == HOLDOUT_SEASON, f"the holdout season is {HOLDOUT_SEASON}")
    _require(not state.unlocked, "the holdout was already opened; it opens once")
    _require(
        _timestamp(record["recorded_at"]).date() >= HOLDOUT_EARLIEST_OPEN,
        f"the holdout cannot open before {HOLDOUT_EARLIEST_OPEN}",
    )
    hypotheses = _strings(body, "hypotheses", minimum=1)
    _require(
        len(hypotheses) <= MAX_HOLDOUT_HYPOTHESES,
        f"the holdout opens for at most {MAX_HOLDOUT_HYPOTHESES} hypotheses",
    )
    for hypothesis in hypotheses:
        registration = _registration(state, hypothesis)
        result = state.results.get((hypothesis, "development"))
        _require(
            registration["body"]["runner"] == WALK_FORWARD
            and result is not None
            and result["verdict"] == PASS,
            f"{hypothesis} has no walk-forward PASS on earlier seasons",
        )
    _text(body, "approved_by")
    _text(body, "reason", 20)
    _text(body, "season_final_evidence", 20)
    exposures = {i for i, other in state.records.items() if other["type"] == "exposure"}
    missing = sorted(exposures - set(_strings(body, "exposures_reviewed")))
    _require(not missing, f"review every exposure first; missing {missing}")
    state.unlocked = tuple(hypotheses)


def _check_exposure(state: State, record: dict) -> None:
    body = record["body"]
    _fields(body, ("season", "what", "who", "when", "informed_choice", "evidence"))
    _require(
        _integer(body["season"]) and body["season"] >= HOLDOUT_SEASON,
        f"exposures are for {HOLDOUT_SEASON} or later",
    )
    for key in ("what", "who", "when", "evidence"):
        _text(body, key)
    _require(
        body["informed_choice"] in ("none_known", "unknown", "yes"),
        "informed_choice must be none_known, unknown or yes",
    )


def _check_note(state: State, record: dict) -> None:
    body = record["body"]
    _fields(body, ("about", "text"))
    _require(body["about"] in state.records, f"{body['about']!r} is not an earlier record")
    _text(body, "text", 10)


CHECKS = {
    "past_verdict": _check_past_verdict,
    "registration": _check_registration,
    "result": _check_result,
    "holdout_unlock": _check_unlock,
    "exposure": _check_exposure,
    "note": _check_note,
}


# --- Whole registry ---------------------------------------------------------


def record_hash(record: Mapping) -> str:
    return canonical_hash({key: value for key, value in record.items() if key != "hash"})


def advance(state: State, record: Any) -> None:
    """Check one record against everything before it, then add it to the state."""
    _fields(record, RECORD_FIELDS, "record")
    _require(record["type"] in ID_PREFIX, f"unknown type {record['type']!r}")
    _require(record["seq"] == len(state.records) + 1, "seq is out of order")
    number = state.counts[record["type"]] + 1
    expected_id = f"{ID_PREFIX[record['type']]}-{number:04d}"
    _require(record["id"] == expected_id, f"id should be {expected_id}")
    _require(record["prev"] == state.last_hash, "prev does not match the record before it")
    _require(record["hash"] == record_hash(record), "hash does not match the content")
    _text(record, "recorded_by")
    recorded_at = _timestamp(record["recorded_at"])
    _require(
        state.last_at is None or recorded_at >= state.last_at,
        "recorded_at is before the previous record",
    )
    CHECKS[record["type"]](state, record)
    state.records[record["id"]] = record
    state.counts[record["type"]] = number
    state.last_at = recorded_at
    state.last_hash = record["hash"]


def validate(records: Iterable[Any]) -> State:
    state = State()
    for position, record in enumerate(records, start=1):
        try:
            advance(state, record)
        except RegistryError as exc:
            raise RegistryError(f"record {position}: {exc}") from None
    return state


def parse(text: str) -> list[dict]:
    """Records in the file. Each line must be exactly what this script would write."""
    _require(text == "" or text.endswith("\n"), "the last line is incomplete")
    records = []
    for number, line in enumerate(text.split("\n")[:-1], start=1):
        try:
            record = json.loads(line)
            same = canonical_json(record) == line
        except (ValueError, TypeError) as exc:
            raise RegistryError(f"line {number}: {exc}") from None
        _require(same, f"line {number} was not written by this script")
        records.append(record)
    return records


def build(state: State, entry: Any, *, by: str, now: datetime) -> dict:
    """A complete record from an entry holding only type and body."""
    _fields(entry, ("type", "body"), "entry")
    _require(entry["type"] in ID_PREFIX, f"unknown type {entry['type']!r}")
    _require(isinstance(entry["body"], Mapping), "body must be an object")
    body = dict(entry["body"])
    if entry["type"] == "result":
        registration = _registration(state, body.get("registration"))
        judged = judge(
            registration["body"],
            body.get("evaluation"),
            body.get("outcome"),
            body.get("measurements"),
        )
        for key, value in {"registration_hash": registration["hash"], **judged}.items():
            _require(body.setdefault(key, value) == value, f"{key} should be {value!r}")
    record = {
        "seq": len(state.records) + 1,
        "type": entry["type"],
        "id": f"{ID_PREFIX[entry['type']]}-{state.counts[entry['type']] + 1:04d}",
        "recorded_at": now.astimezone(UTC).strftime(TIMESTAMP_FORMAT),
        "recorded_by": by,
        "body": body,
        "prev": state.last_hash,
    }
    record["hash"] = record_hash(record)
    return record


def append(root: Path, entries: Sequence[Any], *, by: str, now: datetime | None = None):
    """Validate and add entries. If any entry is refused, nothing is written."""
    path = root / REGISTRY_PATH
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a+", encoding="utf-8", newline="") as handle:
        fcntl.flock(handle, fcntl.LOCK_EX)
        handle.seek(0)
        state = validate(parse(handle.read()))
        added = []
        for entry in entries:
            record = build(state, entry, by=by, now=now or datetime.now(UTC))
            advance(state, record)
            added.append(record)
        handle.write("".join(canonical_json(record) + "\n" for record in added))
        handle.flush()
        os.fsync(handle.fileno())
    return added


# --- Git --------------------------------------------------------------------


def _git(root: Path, *args: str) -> subprocess.CompletedProcess:
    return subprocess.run(["git", "-C", str(root), *args], capture_output=True, check=False)


def committed_text(root: Path, ref: str) -> str | None:
    """The registry at a commit, or None if that commit has no registry."""
    commit = _git(root, "rev-parse", "--verify", "--quiet", "--end-of-options", f"{ref}^{{commit}}")
    _require(commit.returncode == 0, f"cannot read {ref}")
    sha = commit.stdout.decode().strip()
    listed = _git(root, "ls-tree", "--name-only", sha, "--", REGISTRY_PATH)
    _require(listed.returncode == 0, f"cannot list files at {ref}")
    if not listed.stdout.strip():
        return None
    shown = _git(root, "show", f"{sha}:{REGISTRY_PATH}")
    _require(shown.returncode == 0, f"cannot read the registry at {ref}")
    return shown.stdout.decode("utf-8")


def claim_refs(lines: Iterable[str]) -> dict[str, str | None]:
    """Each tag and its commit, from `git ls-remote --tags` output or bare ref names.

    A bare name has no commit (None). An annotated tag is listed twice, and the
    dereferenced `^{}` line holds the commit.
    """
    tags: dict[str, str | None] = {}
    peeled: set[str] = set()
    for line in lines:
        parts = line.split()
        if not parts:
            continue
        ref = parts[-1].removeprefix("refs/tags/")
        name = ref.removesuffix("^{}")
        sha = parts[0] if len(parts) > 1 else None
        if ref != name:
            peeled.add(name)
            tags[name] = sha
        elif name not in peeled:
            tags[name] = sha or tags.get(name)
    return tags


def _check_claimed(record: Mapping, claims: Mapping[str, str | None]) -> None:
    """A new result must agree with whether its test was ever started."""
    claim = claim_name(record["body"]["registration"], record["body"]["evaluation"])
    if record["body"]["outcome"] == "withdrawn":
        _require(
            claim not in claims,
            f"{record['id']}: {claim} exists, so the test was started and cannot be withdrawn",
        )
    else:
        _require(claim in claims, f"{record['id']}: no claim tag {claim}, so no test was started")
        _require(
            claims[claim] is None or record["body"]["commit"] == claims[claim],
            f"{record['id']}: commit must be {claims[claim]}, the commit {claim} points to",
        )


def check(
    root: Path,
    base: str | None = None,
    *,
    claims: Iterable[str] | None = None,
    now: datetime | None = None,
):
    """Validate the registry. Returns (all records, records added since base).

    With claims, each added result is also checked against the claim tags.
    """
    path = root / REGISTRY_PATH
    _require(path.is_file(), f"{REGISTRY_PATH} is missing")
    text = path.read_bytes().decode("utf-8")
    records = parse(text)
    validate(records)
    if base is None:
        return records, []

    committed = committed_text(root, base)
    base_text = committed or ""
    _require(
        text.startswith(base_text),
        f"records already in {base} were changed, removed or reordered. Restore that "
        "version of the file, then run append again",
    )
    merged = parse(base_text)
    merged_ids = {record["id"] for record in merged}
    added = records[len(merged) :]
    latest = (now or datetime.now(UTC)) + CLOCK_TOLERANCE
    tags = None if claims is None else claim_refs(claims)
    for record in added:
        _require(_timestamp(record["recorded_at"]) <= latest, f"{record['id']} is in the future")
        _require(
            record["type"] != "past_verdict" or committed is None,
            f"{record['id']}: past_verdict only loads the starting history; add a note instead",
        )
        if record["type"] == "result":
            if tags is not None:
                _check_claimed(record, tags)
            _require(
                record["body"]["registration"] in merged_ids,
                f"{record['id']}: merge the registration before recording its result",
            )
            _require(
                record["body"]["evaluation"] != "holdout"
                or any(earlier["type"] == "holdout_unlock" for earlier in merged),
                f"{record['id']}: merge the holdout unlock before recording its result",
            )
        if record["type"] == "holdout_unlock":
            passed = {r["body"]["registration"] for r in merged if r["type"] == "result"}
            _require(
                set(record["body"]["hypotheses"]) <= passed,
                f"{record['id']}: merge the walk-forward results before the unlock",
            )
    return records, added


# --- Permission to run a test -----------------------------------------------


def claim_name(hypothesis: str, evaluation: str = "development") -> str:
    return f"{CLAIM_PREFIX}{hypothesis}-{evaluation}"


def authorize(state: State, hypothesis: str | None, runner: str) -> dict:
    """The registration, if its development test may run. Raises NotAuthorized."""
    record = state.records.get(hypothesis or "")
    if record is None or record["type"] != "registration":
        raise NotAuthorized(f"{hypothesis!r} is not registered on main")
    if record["body"]["runner"] != runner:
        raise NotAuthorized(f"{hypothesis} is registered for {record['body']['runner']}")
    if (hypothesis, "development") in state.results:
        raise NotAuthorized(f"{hypothesis} already used its one test")
    return record


def check_claims(state: State, hypothesis: str, refs: Iterable[str]) -> None:
    """Refuse a second claim, or any new test while a claimed one has no result."""
    claims = claim_refs(refs)
    if claim_name(hypothesis) in claims:
        raise NotAuthorized(f"{hypothesis} already used its one test")
    for claim in sorted(claims):
        if not claim.startswith(CLAIM_PREFIX):
            continue
        claimed, _, evaluation = claim.removeprefix(CLAIM_PREFIX).rpartition("-")
        if (claimed, evaluation) not in state.results:
            raise NotAuthorized(f"record the result for {claim} before starting another test")


def merged_state(root: Path = REPO_ROOT, ref: str = MAIN_REF) -> State:
    try:
        text = committed_text(root, ref)
        if text is None:
            raise NotAuthorized(f"{ref} has no registry")
        return validate(parse(text))
    except RegistryError as exc:
        raise NotAuthorized(f"the registry on {ref} cannot be used: {exc}") from None


def require_test(
    hypothesis: str | None,
    *,
    runner: str,
    window: tuple[int, int],
    available: Iterable[str],
    root: Path = REPO_ROOT,
) -> dict:
    """Called by a screen before it connects to the database."""
    record = authorize(merged_state(root), hypothesis, runner)
    if os.environ.get(CLAIM_ENV) != claim_name(record["id"]):
        raise NotAuthorized("run this test through .github/workflows/model-experiments.yml")
    seasons = record["body"]["seasons"]
    if window != (seasons["from"], seasons["to"]):
        raise NotAuthorized(f"{hypothesis} is registered for {seasons['from']}-{seasons['to']}")
    unknown = sorted(set(registered_candidates(record)) - set(available))
    if unknown:
        raise NotAuthorized(f"this script does not compute {unknown}")
    return record


def registered_candidates(record: Mapping) -> list[str]:
    return [candidate["name"] for candidate in record["body"]["candidates"]]


def require_development_season(season: int) -> None:
    """Stop feature, parameter and calibration choices from using the holdout."""
    if season > LAST_DEVELOPMENT_SEASON:
        raise NotAuthorized(
            f"{HOLDOUT_SEASON} is the holdout: model choices may use seasons through "
            f"{LAST_DEVELOPMENT_SEASON} (docs/modeling-contract.md)"
        )


def result_line(record: Mapping, outcome: str, measurements: list[dict]) -> str:
    """The line a screen prints: a result entry, ready for append."""
    env = os.environ
    repository = f"{env.get('GITHUB_SERVER_URL')}/{env.get('GITHUB_REPOSITORY')}"
    entry = {
        "type": "result",
        "body": {
            "registration": record["id"],
            "evaluation": "development",
            "outcome": outcome,
            "measurements": measurements,
            "run_url": f"{repository}/actions/runs/{env.get('GITHUB_RUN_ID')}",
            "commit": env.get("GITHUB_SHA"),
            "notes": None,
        },
    }
    return f"RESEARCH_RESULT {canonical_json(entry)}"


# --- Command line -----------------------------------------------------------

_ADOPTION_RULES = [{"metric": m, "op": op, "value": v} for m, op, v in ADOPTION_FLOOR]
TEMPLATES: dict[str, dict] = {
    "registration": {
        "title": "Short name",
        "kind": "feature",
        "runner": "screen",
        "hypothesis": "What should be true, and why, in one or two sentences.",
        "candidates": [
            {"name": "feature_name", "definition": "Exact calculation, grain and NULL rule."}
        ],
        "concepts": ["other"],
        "seasons": {"from": 2015, "to": LAST_DEVELOPMENT_SEASON},
        "population": "Which games or team-seasons count.",
        "controls": "What is held constant.",
        "baseline": "What the result is compared with.",
        "leakage_exclusions": "What is left out so no future data is used.",
        "pass_mark": {
            "min_n": 500,
            "rules": [{"metric": m, "op": op, "value": v} for m, op, v in SCREEN_FLOOR],
        },
        "holdout_pass_mark": None,
        "follows": None,
        "reopens": [],
        "reopen_basis": None,
        "reopen_reason": None,
        "related": [],
        "how_different": None,
    },
    "result": {
        "registration": "H-0001",
        "evaluation": "development",
        "outcome": "measured",
        "measurements": [
            {
                "unit": MODEL_UNIT,
                "n": 0,
                "values": {rule["metric"]: None for rule in _ADOPTION_RULES},
            }
        ],
        "run_url": "https://github.com/rstover-fo/cfb-database/actions/runs/0",
        "commit": "0" * 40,
        "notes": None,
    },
    "holdout_unlock": {
        "season": HOLDOUT_SEASON,
        "hypotheses": ["H-0001"],
        "approved_by": "Rob Stover",
        "reason": "Why this idea has earned the holdout.",
        "season_final_evidence": "Link to the run that shows the season is final.",
        "exposures_reviewed": [],
    },
    "exposure": {
        "season": HOLDOUT_SEASON,
        "what": "What was seen or used.",
        "who": "Who, or which job.",
        "when": "2027-01-31",
        "informed_choice": "none_known",
        "evidence": "File, run or query.",
    },
    "note": {"about": "P-0001", "text": "What a reader should know."},
}


def describe(state: State, record: Mapping) -> str:
    body, kind = record["body"], record["type"]
    if kind == "past_verdict":
        detail = f"{body['status']}  {body['candidate']}  {body['summary']}"
    elif kind == "registration":
        result = state.results.get((record["id"], "development"))
        status = result["verdict"] if result else "OPEN"
        # A walk-forward or committee unit is the whole model, so its candidates get no verdict of
        # their own.
        units = result["units"] if result else {}
        names = ", ".join(
            f"{name}={units[name]}" if name in units else name
            for name in registered_candidates(record)
        )
        detail = f"{status}  {body['runner']}  {names}  {body['title']}"
        if body["reopens"]:
            detail += f"  [REOPENS {', '.join(body['reopens'])}: {body['reopen_basis']}]"
    elif kind == "result":
        detail = f"{body['verdict']}  {body['registration']} {body['evaluation']}"
    elif kind == "holdout_unlock":
        detail = f"OPENS {body['season']} for {', '.join(body['hypotheses'])}"
    elif kind == "exposure":
        detail = f"{body['season']}  informed a choice: {body['informed_choice']}  {body['what']}"
    else:
        detail = f"about {body['about']}: {body['text']}"
    return f"{record['id']}  {kind}  {detail}"


def results_of(records: Iterable[Mapping], hypothesis: str) -> list[Mapping]:
    return [r for r in records if r["type"] == "result" and r["body"]["registration"] == hypothesis]


def concept_records(records: Iterable[Mapping], concept: str) -> list[Mapping]:
    """Records tagged with a concept, plus what was later recorded about them.

    Results and notes carry no concepts of their own: a result belongs to its
    registration, and a note to the registration or result it is about.
    """
    tests: set[str] = set()  # the matching registrations, their results and notes on either
    matched = []
    for record in records:
        body, kind = record["body"], record["type"]
        tagged = concept in body.get("concepts", ())
        follows_test = (kind == "result" and body["registration"] in tests) or (
            kind == "note" and body["about"] in tests
        )
        if follows_test or (tagged and kind == "registration"):
            tests.add(record["id"])
        if tagged or follows_test:
            matched.append(record)
    return matched


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Append-only registry of modeling hypotheses")
    parser.add_argument("--root", type=Path, default=REPO_ROOT, help=argparse.SUPPRESS)
    commands = parser.add_subparsers(dest="command", required=True)
    command = commands.add_parser("template", help="print an example entry")
    command.add_argument("type", choices=sorted(TEMPLATES))
    command = commands.add_parser("append", help="validate and add entries")
    command.add_argument("--file", type=Path, required=True, help="one entry, or a list")
    command.add_argument("--by", required=True, help="your name, or agent and model")
    command = commands.add_parser("check", help="validate the registry")
    command.add_argument("--base", help="commit whose records must be unchanged")
    command.add_argument(
        "--claims-file",
        type=Path,
        help="`git ls-remote --tags origin` output; new results must agree with it",
    )
    command = commands.add_parser("list", help="one line per record")
    command.add_argument("--type", choices=sorted(ID_PREFIX))
    command.add_argument("--concept", choices=sorted(CONCEPTS))
    command = commands.add_parser("show", help="print one record, and a hypothesis's results")
    command.add_argument("id")
    command = commands.add_parser("authorize", help="may this test run? (used by the workflow)")
    command.add_argument("--hypothesis", required=True)
    command.add_argument("--runner", required=True)
    command.add_argument("--claims-file", type=Path, required=True)
    return parser


def run(args: argparse.Namespace) -> None:
    if args.command == "template":
        print(json.dumps({"type": args.type, "body": TEMPLATES[args.type]}, indent=2))
    elif args.command == "append":
        entries = json.loads(args.file.read_text(encoding="utf-8"))
        entries = entries if isinstance(entries, list) else [entries]
        for record in append(args.root, entries, by=args.by):
            print(f"Added {record['id']}")
    elif args.command == "check":
        claims = None
        if args.claims_file is not None:
            claims = args.claims_file.read_text(encoding="utf-8").splitlines()
        records, added = check(args.root, args.base, claims=claims)
        state = validate(records)
        for record in added:
            print(f"NEW  {describe(state, record)}")
        print(f"Registry OK: {len(records)} records, {len(added)} new.")
    elif args.command == "authorize":
        state = merged_state(args.root)
        record = authorize(state, args.hypothesis, args.runner)
        claims = args.claims_file.read_text(encoding="utf-8").splitlines()
        check_claims(state, record["id"], claims)
        print(f"claim={claim_name(record['id'])}")
        print(f"from_season={record['body']['seasons']['from']}")
        print(f"to_season={record['body']['seasons']['to']}")
    else:
        records, _ = check(args.root)
        state = validate(records)
        if args.command == "show":
            _require(args.id in state.records, f"no record {args.id}")
            # Only a registration has results. Each record is its own JSON document.
            for record in [state.records[args.id], *results_of(records, args.id)]:
                print(json.dumps(record, indent=2, ensure_ascii=False))
            return
        if args.concept is not None:
            records = concept_records(records, args.concept)
        for record in records:
            if args.type is None or record["type"] == args.type:
                print(describe(state, record))


def main(argv: Sequence[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        run(args)
    except NotAuthorized as exc:
        print(f"NOT AUTHORIZED: {exc}", file=sys.stderr)
        return 3
    except (RegistryError, OSError, ValueError) as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
