#!/usr/bin/env python3
"""Private forecast arena: forecasts that lock before kickoff, in one append-only file.

Steps and rules: docs/arena/README.md.

    python scripts/forecast_arena.py start
    python scripts/forecast_arena.py add games.csv
    python scripts/forecast_arena.py status
    python scripts/forecast_arena.py fingerprint

Standard library only. This script never opens a database or network connection and
never writes to the house prediction ledger. Do not edit the arena file by hand: each
line holds the hash of the line before it.
"""

from __future__ import annotations

import argparse
import csv
import fcntl
import json
import math
import os
import re
import secrets
import statistics
import sys
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from scripts.prediction_provenance import (  # noqa: E402
    canonical_hash,
    canonical_json,
    identify_model_artifact,
)

DEFAULT_FILE = REPO_ROOT / ".arena" / "cfp-2026-dry-run.jsonl"
DEFAULT_CONTEST = "cfp_2026_dry_run"
DEFAULT_SEASON = 2026

LOCK_MINUTES = 60
MARKET = "market"
MAX_MARGIN = 100
# Written into the first record. A file with other rules is refused, so changing a rule
# means a new rules_version and a new contest.
RULES = {
    "rules_version": 1,
    "lock_minutes": LOCK_MINUTES,
    "counted_forecast": "last one recorded before the lock",
    "primary_metric": "brier",
    "secondary_metric": "margin_mae",
    "tie_outcome": 0.5,
    "compared_with": MARKET,
    "winner_declared": False,
}
BASELINES = (
    {"name": "house_elo_v1", "kind": "house", "spec": {"model_version": "elo_v1"}},
    {
        "name": "house_elo_epa_blend_v1",
        "kind": "house",
        "spec": {"model_version": "elo_epa_blend_v1"},
    },
    {"name": "house_fitted_v1", "kind": "house", "spec": {"model_version": "fitted_v1"}},
    {
        "name": "cfbd",
        "kind": "cfbd",
        "spec": {"probability": "metrics.pregame_win_probability.home_win_probability"},
    },
    {
        "name": MARKET,
        "kind": "market",
        "spec": {
            "quote": (
                "latest capture in betting.line_snapshots; within it, both moneylines and a "
                "spread, then both moneylines, then a spread; then consensus, then provider name"
            ),
            "probability": "moneylines with the bookmaker margin removed proportionally",
            "margin": "the spread with its sign reversed",
        },
    },
)

RECORD_FIELDS = ("seq", "type", "recorded_at", "salt", "body", "prev", "hash")
USAGE_FIELDS = ("input_tokens", "output_tokens", "cost_usd", "seconds")
FINGERPRINT_FIELDS = ("at", "contest", "head", "records", "version")
FINGERPRINT_VERSION = 1
IMPORT_COLUMN = "import_json"
GENESIS = "0" * 64

NAME = re.compile(r"[a-z][a-z0-9_]{2,62}")
SALT = re.compile(r"[0-9a-f]{32}")
TIMESTAMP_FORMAT = "%Y-%m-%dT%H:%M:%SZ"


class ArenaError(Exception):
    """The file, or a proposed entry, breaks a rule."""


@dataclass
class State:
    """What the records read so far say."""

    contest: dict | None = None
    entrants: dict[str, dict] = field(default_factory=dict)
    games: dict[int, dict] = field(default_factory=dict)  # latest details
    forecasts: dict[tuple[int, str], list[dict]] = field(default_factory=dict)  # whole records
    results: dict[int, dict] = field(default_factory=dict)  # latest score
    count: int = 0
    last_at: datetime | None = None
    last_hash: str = GENESIS


# --- Small checks -----------------------------------------------------------


def _require(condition: bool, message: str) -> None:
    if not condition:
        raise ArenaError(message)


def _fields(value: Any, expected: Iterable[str], where: str) -> None:
    _require(isinstance(value, Mapping), f"{where} must be an object")
    missing, extra = set(expected) - set(value), set(value) - set(expected)
    _require(not missing, f"{where} is missing {sorted(missing)}")
    _require(not extra, f"{where} has unknown fields {sorted(extra)}")


def _text(body: Mapping, key: str) -> None:
    _require(isinstance(body[key], str) and body[key].strip() != "", f"{key} must be text")


def _integer(value: Any) -> bool:
    return isinstance(value, int) and not isinstance(value, bool)


def _number(value: Any) -> bool:
    return _integer(value) or (isinstance(value, float) and math.isfinite(value))


def _name(value: Any, what: str) -> None:
    _require(
        isinstance(value, str) and NAME.fullmatch(value) is not None,
        f"{what} {value!r} must be 3 to 63 lowercase letters, digits and underscores",
    )


def _time(value: Any, what: str) -> datetime:
    message = f"{what} {value!r} must look like 2027-01-08T18:00:00Z"
    try:
        parsed = datetime.strptime(value, TIMESTAMP_FORMAT).replace(tzinfo=UTC)
    except (TypeError, ValueError):
        raise ArenaError(message) from None
    # strptime also takes unpadded fields, such as T9:0:0Z.
    _require(parsed.strftime(TIMESTAMP_FORMAT) == value, message)
    return parsed


def _stamp(value: datetime) -> str:
    return value.astimezone(UTC).strftime(TIMESTAMP_FORMAT)


def lock_time(body: Mapping) -> datetime:
    """When forecasts close for a game or result body."""
    return _time(body["kickoff"], "kickoff") - timedelta(minutes=LOCK_MINUTES)


def _require_open(body: Mapping, at: datetime) -> None:
    lock = lock_time(body)
    _require(at < lock, f"game {body['game_id']} locked at {_stamp(lock)}")


# --- One check per record type ----------------------------------------------


def _check_contest(state: State, body: Mapping, at: datetime) -> None:
    _require(state.contest is None, "the file already has a contest")
    _fields(body, ("name", "season", "rules"), "contest")
    _name(body["name"], "contest name")
    _require(_integer(body["season"]) and body["season"] >= 2026, "season must be 2026 or later")
    _require(body["rules"] == RULES, "the contest rules differ from this script's rules")


def entrant_id(body: Mapping) -> str:
    """Identify an entrant the way the house ledger identifies a model."""
    return identify_model_artifact(body["name"], {"kind": body["kind"], "spec": body["spec"]})[0]


def _check_entrant(state: State, body: Mapping, at: datetime) -> None:
    _fields(body, ("name", "kind", "spec", "entrant_id"), "entrant")
    _name(body["name"], "entrant name")
    _require(
        body["name"] not in state.entrants,
        f"{body['name']} is already registered: give a changed entrant a new name",
    )
    if body["kind"] == "agent":
        spec = body["spec"]
        _fields(spec, ("model", "prompt", "tools", "settings"), "agent spec")
        _text(spec, "model")
        _text(spec, "prompt")
        _require(
            isinstance(spec["tools"], list)
            and all(isinstance(tool, str) and tool for tool in spec["tools"]),
            "tools must be a list of text",
        )
        _require(isinstance(spec["settings"], Mapping), "settings must be an object")
    else:
        described = {key: body[key] for key in ("name", "kind", "spec")}
        _require(described in BASELINES, "only an agent, or a built-in baseline, can enter")
    _require(body["entrant_id"] == entrant_id(body), "entrant_id does not match the entrant")


def _check_game(state: State, body: Mapping, at: datetime) -> None:
    _fields(
        body,
        (
            "game_id",
            "season",
            "season_type",
            "week",
            "round",
            "home_team",
            "away_team",
            "neutral_site",
            "kickoff",
            "kickoff_tbd",
        ),
        "game",
    )
    game_id = body["game_id"]
    _require(_integer(game_id), "game_id must be a whole number")
    _require(body["season"] == state.contest["season"], "the game is from another season")
    _require(body["season_type"] in ("regular", "postseason"), "unknown season_type")
    _require(_integer(body["week"]), "week must be a whole number")
    _require(body["round"] is None or isinstance(body["round"], str), "round must be text or null")
    _text(body, "home_team")
    _text(body, "away_team")
    _require(body["home_team"] != body["away_team"], "a team cannot play itself")
    _require(
        body["neutral_site"] is None or isinstance(body["neutral_site"], bool),
        "neutral_site must be true, false or null",
    )
    _require(isinstance(body["kickoff_tbd"], bool), "kickoff_tbd must be true or false")
    _time(body["kickoff"], "kickoff")

    _require(game_id not in state.results, f"game {game_id} already has a result")
    earlier = state.games.get(game_id)
    if earlier is not None:
        if not earlier["kickoff_tbd"]:
            _require_open(earlier, at)
        teams = ("home_team", "away_team")
        _require(
            all(earlier[key] == body[key] for key in teams)
            or not any(forecast_game == game_id for forecast_game, _ in state.forecasts),
            f"game {game_id} has forecasts, so its home and away teams cannot change",
        )
    if not body["kickoff_tbd"]:
        _require_open(body, at)


def _check_usage(usage: Any) -> None:
    _fields(usage, USAGE_FIELDS, "usage")
    for key in USAGE_FIELDS:
        value = usage[key]
        _require(
            value is None or (_number(value) and value >= 0), f"{key} must be 0 or more, or null"
        )


def _check_forecast(state: State, body: Mapping, at: datetime) -> None:
    _fields(
        body,
        (
            "game_id",
            "entrant",
            "home_team",
            "home_win_prob",
            "home_margin",
            "source",
            "usage",
            "note",
        ),
        "forecast",
    )
    game_id, name = body["game_id"], body["entrant"]
    _require(_integer(game_id) and game_id in state.games, f"game {game_id!r} is not in the file")
    _name(name, "entrant")
    _require(name in state.entrants, f"{name} is not registered")
    game = state.games[game_id]
    where = f"game {game_id}, {name}"
    _require(game_id not in state.results, f"game {game_id} already has a result")
    _require(not game["kickoff_tbd"], f"game {game_id} has no confirmed kickoff time")
    _require_open(game, at)
    _require(
        body["home_team"] == game["home_team"],
        f"{where}: the home team is {game['home_team']}, not {body['home_team']!r}",
    )

    probability, margin = body["home_win_prob"], body["home_margin"]
    _require(
        probability is None or (_number(probability) and 0 <= probability <= 1),
        f"{where}: home_win_prob must be between 0 and 1",
    )
    _require(
        margin is None or (_number(margin) and abs(margin) <= MAX_MARGIN),
        f"{where}: home_margin must be within {MAX_MARGIN} points",
    )
    _require(isinstance(body["source"], Mapping), "source must be an object")
    _require(body["note"] is None or isinstance(body["note"], str), "note must be text or null")
    if state.entrants[name]["kind"] == "agent":
        _require(
            probability is not None and margin is not None,
            f"{where}: an agent gives both home_win_prob and home_margin",
        )
        # Opposite signs almost always mean home and away were mixed up. The house blend
        # is exempt: its probability is Elo-only, so the two can honestly disagree.
        _require(
            (probability - 0.5) * margin >= 0,
            f"{where}: home_win_prob and home_margin favor different teams",
        )
        if body["usage"] is not None:
            _check_usage(body["usage"])
    else:
        _require(probability is not None or margin is not None, f"{where}: the forecast is empty")
        _require(body["usage"] is None, "only an agent reports usage")


def _check_result(state: State, body: Mapping, at: datetime) -> None:
    _fields(
        body,
        ("game_id", "home_team", "away_team", "home_points", "away_points", "kickoff"),
        "result",
    )
    game_id = body["game_id"]
    _require(_integer(game_id) and game_id in state.games, f"game {game_id!r} is not in the file")
    game = state.games[game_id]
    for key in ("home_team", "away_team"):
        _require(body[key] == game[key], f"game {game_id}: {key} is {game[key]}, not {body[key]!r}")
    for key in ("home_points", "away_points"):
        _require(_integer(body[key]) and body[key] >= 0, f"{key} must be a whole number")
    _require(
        at > _time(body["kickoff"], "kickoff"), f"game {game_id}: a result cannot precede kickoff"
    )


CHECKS = {
    "contest": _check_contest,
    "entrant": _check_entrant,
    "game": _check_game,
    "forecast": _check_forecast,
    "result": _check_result,
}


# --- The whole file ---------------------------------------------------------


def record_hash(record: Mapping) -> str:
    return canonical_hash({key: value for key, value in record.items() if key != "hash"})


def advance(state: State, record: Any) -> None:
    """Check one record against everything before it, then add it to the state."""
    _fields(record, RECORD_FIELDS, "record")
    kind, body = record["type"], record["body"]
    _require(isinstance(kind, str) and kind in CHECKS, f"unknown type {kind!r}")
    _require(record["seq"] == state.count + 1, "seq is out of order")
    _require(record["prev"] == state.last_hash, "prev does not match the record before it")
    _require(record["hash"] == record_hash(record), "hash does not match the content")
    _require(
        isinstance(record["salt"], str) and SALT.fullmatch(record["salt"]) is not None,
        "salt must be 32 hex characters",
    )
    at = _time(record["recorded_at"], "recorded_at")
    _require(
        state.last_at is None or at >= state.last_at,
        "recorded_at is before the previous record: check this computer's clock",
    )
    _require(state.contest is not None or kind == "contest", "the first record must be a contest")
    CHECKS[kind](state, body, at)

    if kind == "contest":
        state.contest = body
    elif kind == "entrant":
        state.entrants[body["name"]] = body
    elif kind == "game":
        state.games[body["game_id"]] = body
    elif kind == "forecast":
        state.forecasts.setdefault((body["game_id"], body["entrant"]), []).append(record)
    else:
        state.results[body["game_id"]] = body
    state.count += 1
    state.last_at = at
    state.last_hash = record["hash"]


def validate(records: Iterable[Any]) -> State:
    state = State()
    for position, record in enumerate(records, start=1):
        try:
            advance(state, record)
        except ArenaError as exc:
            raise ArenaError(f"record {position}: {exc}") from None
    _require(state.contest is not None, "the file is empty")
    return state


def parse(data: bytes) -> list[dict]:
    """Records in the file. Each line must be exactly what this script would write."""
    text = data.decode("utf-8")
    _require(text == "" or text.endswith("\n"), "the last line is incomplete")
    records = []
    for number, line in enumerate(text.split("\n")[:-1], start=1):
        try:
            record = json.loads(line)
            same = canonical_json(record) == line
        except (ValueError, TypeError) as exc:
            raise ArenaError(f"line {number}: {exc}") from None
        _require(same, f"line {number} was not written by this script")
        records.append(record)
    return records


def load(path: Path) -> tuple[list[dict], State]:
    _require(path.is_file(), f"{path} does not exist: run start first")
    records = parse(path.read_bytes())
    return records, validate(records)


def _current(state: State, kind: str, body: Mapping) -> Mapping | None:
    """The body an entry would replace, if the file has one."""
    try:
        if kind == "entrant":
            return state.entrants.get(body.get("name"))
        if kind == "game":
            return state.games.get(body.get("game_id"))
        if kind == "result":
            return state.results.get(body.get("game_id"))
        if kind == "forecast":
            made = state.forecasts.get((body.get("game_id"), body.get("entrant")))
            return made[-1]["body"] if made else None
    except TypeError:  # an unhashable key; the record check explains it
        pass
    return None


def extend(state: State, entries: Sequence[Any], now: datetime) -> tuple[list[dict], int]:
    """New records for the entries, and how many entries the file already had."""
    added, unchanged = [], 0
    for position, entry in enumerate(entries, start=1):
        try:
            _fields(entry, ("type", "body"), "entry")
            kind = entry["type"]
            _require(isinstance(kind, str) and kind in CHECKS, f"unknown type {kind!r}")
            _require(isinstance(entry["body"], Mapping), "body must be an object")
            body = dict(entry["body"])
            if kind == "entrant":
                _fields(body, {"name", "kind", "spec"} | (set(body) & {"entrant_id"}), "entrant")
                _name(body["name"], "entrant name")
                body.setdefault("entrant_id", entrant_id(body))
            if _current(state, kind, body) == body:
                unchanged += 1
                continue
            record = {
                "seq": state.count + 1,
                "type": kind,
                "recorded_at": _stamp(now),
                "salt": secrets.token_hex(16),
                "body": body,
                "prev": state.last_hash,
            }
            record["hash"] = record_hash(record)
            advance(state, record)
        except (ArenaError, TypeError, ValueError) as exc:
            # canonical JSON refuses NaN and unpaired surrogates with ValueError.
            raise ArenaError(f"entry {position}: {exc}") from None
        added.append(record)
    return added, unchanged


def _write(handle, records: Iterable[Mapping]) -> None:
    handle.write("".join(canonical_json(record) + "\n" for record in records).encode("utf-8"))
    handle.flush()
    os.fsync(handle.fileno())


def start(path: Path, contest: str, season: int, now: datetime | None = None) -> list[dict]:
    """Create the file. An existing file is never replaced."""
    entries = [
        {"type": "contest", "body": {"name": contest, "season": season, "rules": RULES}},
        *({"type": "entrant", "body": baseline} for baseline in BASELINES),
    ]
    records, _ = extend(State(), entries, now or datetime.now(UTC))
    path.parent.mkdir(parents=True, exist_ok=True)
    try:
        with path.open("xb") as handle:
            _write(handle, records)
    except FileExistsError:
        raise ArenaError(f"{path} already exists") from None
    return records


def _result_without_game(state: State, entry: Any) -> bool:
    if not isinstance(entry, Mapping) or entry.get("type") != "result":
        return False
    body = entry.get("body")
    if not isinstance(body, Mapping) or not _integer(body.get("game_id")):
        return False
    return body["game_id"] not in state.games


def append(
    path: Path,
    entries: Sequence[Any],
    now: datetime | None = None,
    *,
    from_export: bool = False,
) -> tuple[list[dict], int]:
    """Validate and add entries. If any entry is refused, nothing is written.

    An exported result list covers the whole playoff, so results for games that are not
    in the file are skipped when from_export is set.
    """
    _require(path.is_file(), f"{path} does not exist: run start first")
    with path.open("a+b") as handle:
        fcntl.flock(handle, fcntl.LOCK_EX)
        handle.seek(0)
        state = validate(parse(handle.read()))
        if from_export:
            entries = [entry for entry in entries if not _result_without_game(state, entry)]
        added, unchanged = extend(state, entries, now or datetime.now(UTC))
        if added:
            _write(handle, added)
    return added, unchanged


def read_entries(path: Path) -> list[Any]:
    """Entries from a JSON file, or from the import_json column of an exported CSV."""
    if path.suffix.lower() == ".csv":
        with path.open(newline="", encoding="utf-8-sig") as handle:
            reader = csv.DictReader(handle, strict=True)
            _require(
                IMPORT_COLUMN in (reader.fieldnames or ()), f"{path} has no {IMPORT_COLUMN} column"
            )
            cells = [(row[IMPORT_COLUMN] or "").strip() for row in reader]
        # Rows that cannot be added have no JSON. Some exports write the word null.
        entries = [json.loads(cell) for cell in cells if cell and cell.lower() != "null"]
    else:
        entries = json.loads(path.read_text(encoding="utf-8"))
        entries = entries if isinstance(entries, list) else [entries]
    _require(bool(entries), f"{path} has nothing to add")
    return entries


# --- Fingerprint ------------------------------------------------------------


def fingerprint(state: State, now: datetime) -> dict:
    """The last hash and the record count. Together they fix every record so far."""
    _require(
        state.last_at is None or now >= state.last_at,
        "the last record is later than now: check this computer's clock",
    )
    return {
        "version": FINGERPRINT_VERSION,
        "contest": state.contest["name"],
        "records": state.count,
        "head": state.last_hash,
        "at": _stamp(now),
    }


def check_fingerprints(state: State, records: Sequence[Mapping], lines: Iterable[str]) -> int:
    """Require every saved fingerprint to match the file. Returns how many did."""
    matched = 0
    for number, line in enumerate(lines, start=1):
        if not line.strip():
            continue
        where = f"fingerprint line {number}"
        try:
            saved = json.loads(line)
        except ValueError:
            raise ArenaError(f"{where} is not a fingerprint") from None
        _fields(saved, FINGERPRINT_FIELDS, where)
        version = saved["version"]
        _require(_integer(version) and version == FINGERPRINT_VERSION, f"{where}: unknown version")
        at = _time(saved["at"], f"{where}: at")
        _require(saved["contest"] == state.contest["name"], f"{where} is for another contest")
        count = saved["records"]
        _require(_integer(count) and count >= 1, f"{where}: records must be 1 or more")
        _require(
            count <= len(records),
            f"{where} covers {count} records but the file has {len(records)}: some were removed",
        )
        _require(
            records[count - 1]["hash"] == saved["head"],
            f"{where} does not match: something in records 1 to {count} was changed",
        )
        _require(
            _time(records[count - 1]["recorded_at"], "recorded_at") <= at,
            f"{where}: record {count} is dated after the fingerprint",
        )
        # Times never go backward, so only the first uncovered record needs checking.
        _require(
            count == len(records) or _time(records[count]["recorded_at"], "recorded_at") >= at,
            f"{where}: record {count + 1} was added later but is dated before the fingerprint",
        )
        matched += 1
    _require(matched > 0, "there are no fingerprints to check")
    return matched


# --- Scoring ----------------------------------------------------------------


def _mean(values: Sequence[float]) -> float | None:
    return round(statistics.fmean(values), 6) if values else None


def _usage(records: Iterable[Mapping]) -> dict:
    """Cost of every forecast made, including ones later replaced."""
    usages = [record["body"]["usage"] for record in records if record["body"]["usage"]]
    costs = [usage["cost_usd"] for usage in usages if usage["cost_usd"] is not None]
    seconds = [usage["seconds"] for usage in usages if usage["seconds"] is not None]
    return {
        "forecasts_with_cost": len(costs),
        "cost_usd_total": round(sum(costs), 6) if costs else None,
        "cost_usd_mean": _mean(costs),
        "seconds_mean": _mean(seconds),
    }


def score(state: State) -> dict:
    """Score every entrant the same way on games with a result."""
    brier: dict[str, dict[int, float]] = {name: {} for name in state.entrants}
    margin: dict[str, dict[int, float]] = {name: {} for name in state.entrants}
    counts = {name: {"scored": 0, "late": 0, "missing": 0} for name in state.entrants}
    for game_id, result in state.results.items():
        lock = lock_time(result)  # the final kickoff, which may differ from the recorded one
        actual = result["home_points"] - result["away_points"]
        outcome = 0.5 if actual == 0 else float(actual > 0)
        for name in state.entrants:
            made = state.forecasts.get((game_id, name), [])
            counted = [r for r in made if _time(r["recorded_at"], "recorded_at") < lock]
            if not counted:
                counts[name]["late" if made else "missing"] += 1
                continue
            counts[name]["scored"] += 1
            body = counted[-1]["body"]
            if body["home_win_prob"] is not None:
                brier[name][game_id] = (body["home_win_prob"] - outcome) ** 2
            if body["home_margin"] is not None:
                margin[name][game_id] = abs(body["home_margin"] - actual)

    entrants = []
    for name, entrant in state.entrants.items():
        shared = sorted(set(brier[name]) & set(brier.get(MARKET, {})))
        differences = [brier[name][game] - brier[MARKET][game] for game in shared]
        row = {
            "entrant": name,
            "kind": entrant["kind"],
            "entrant_id": entrant["entrant_id"],
            **counts[name],
            "brier_games": len(brier[name]),
            "brier": _mean(list(brier[name].values())),
            "margin_games": len(margin[name]),
            "margin_mae": _mean(list(margin[name].values())),
        }
        if name != MARKET:
            row["brier_minus_market"] = {
                "games": len(shared),
                "mean": _mean(differences),
                "standard_error": (
                    round(statistics.stdev(differences) / math.sqrt(len(differences)), 6)
                    if len(differences) > 1
                    else None
                ),
            }
        if entrant["kind"] == "agent":
            made = [r for (_, who), rs in state.forecasts.items() if who == name for r in rs]
            row["usage"] = _usage(made)
        entrants.append(row)
    return {
        "contest": state.contest["name"],
        "season": state.contest["season"],
        "games_scored": len(state.results),
        "games_pending": len(set(state.games) - set(state.results)),
        "records": state.count,
        "head": state.last_hash,
        "entrants": entrants,
    }


# --- Command line -----------------------------------------------------------

TEMPLATES = {
    "entrant": {
        "name": "agent_name_v1",
        "kind": "agent",
        "spec": {
            "model": "exact model ID",
            "prompt": "The full prompt, word for word.",
            "tools": ["each tool or data source the agent can use"],
            "settings": {},
        },
    },
    "forecast": {
        "game_id": 1,
        "entrant": "agent_name_v1",
        "home_team": "Home team, spelled as in status",
        "home_win_prob": 0.55,
        "home_margin": 1.5,
        "source": {},
        "usage": {"input_tokens": None, "output_tokens": None, "cost_usd": None, "seconds": None},
        "note": None,
    },
}


def status_lines(state: State, now: datetime) -> list[str]:
    lines = []
    for game_id, game in sorted(state.games.items(), key=lambda item: item[1]["kickoff"]):
        if game_id in state.results:
            result = state.results[game_id]
            phase = f"final, {result['away_points']}-{result['home_points']}"
        elif game["kickoff_tbd"]:
            phase = "waiting for a kickoff time"
        elif now < lock_time(game):
            phase = f"open until {_stamp(lock_time(game))}"
        else:
            phase = "locked"
        names = [name for name in state.entrants if (game_id, name) in state.forecasts]
        lines.append(f"{game_id}  {game['away_team']} at {game['home_team']}: {phase}")
        lines.append(f"    forecasts: {', '.join(names) or 'none'}")
    return lines or ["No games yet."]


def score_lines(report: Mapping) -> list[str]:
    def show(value: float | None, digits: int) -> str:
        return "-" if value is None else f"{value:.{digits}f}"

    lines = [
        f"{report['contest']}: {report['games_scored']} scored, {report['games_pending']} pending",
        f"{'entrant':<26}{'scored':>7}{'late':>6}{'missing':>9}{'brier':>8}{'margin':>8}"
        f"{'vs market':>11}",
    ]
    for row in report["entrants"]:
        versus = row.get("brier_minus_market", {}).get("mean")
        lines.append(
            f"{row['entrant']:<26}{row['scored']:>7}{row['late']:>6}{row['missing']:>9}"
            f"{show(row['brier'], 4):>8}{show(row['margin_mae'], 1):>8}{show(versus, 4):>11}"
        )
        if row.get("usage", {}).get("cost_usd_mean") is not None:
            lines.append(f"    cost per forecast: ${row['usage']['cost_usd_mean']:.4f}")
    lines.append("Lower is better. A few games cannot show who forecasts better.")
    lines.append("2026 results may not be used to choose or adjust a model or a prompt.")
    return lines


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Private forecast arena in one append-only file")
    parser.add_argument("--file", type=Path, default=DEFAULT_FILE, help="the arena file")
    commands = parser.add_subparsers(dest="command", required=True)
    command = commands.add_parser("start", help="create the file")
    command.add_argument("--contest", default=DEFAULT_CONTEST)
    command.add_argument("--season", type=int, default=DEFAULT_SEASON)
    command = commands.add_parser("template", help="print an example entry")
    command.add_argument("type", choices=sorted(TEMPLATES))
    command = commands.add_parser("add", help="add entries from a .json or .csv file")
    command.add_argument("input", type=Path)
    commands.add_parser("status", help="list games and who has forecast them")
    command = commands.add_parser("score", help="score finished games")
    command.add_argument("--json", action="store_true", help="print every number")
    commands.add_parser("fingerprint", help="print one line to publish")
    command = commands.add_parser("check", help="verify the file")
    command.add_argument("--fingerprints", type=Path, help="file of published fingerprints")
    return parser


def run(args: argparse.Namespace) -> None:
    if args.command == "template":
        print(json.dumps({"type": args.type, "body": TEMPLATES[args.type]}, indent=2))
        return
    if args.command == "start":
        records = start(args.file, args.contest, args.season)
        print(f"Created {args.file} with {len(records)} records.")
        return
    if args.command == "add":
        entries = read_entries(args.input)
        from_export = args.input.suffix.lower() == ".csv"
        added, unchanged = append(args.file, entries, from_export=from_export)
        print(f"Added {len(added)}. Already there: {unchanged}.")
        skipped = len(entries) - len(added) - unchanged
        if skipped:
            print(f"Skipped {skipped} results for games that are not in the file.")
        return
    records, state = load(args.file)
    if args.command == "status":
        print("\n".join(status_lines(state, datetime.now(UTC))))
    elif args.command == "score":
        report = score(state)
        print(json.dumps(report, indent=2) if args.json else "\n".join(score_lines(report)))
    elif args.command == "fingerprint":
        print(canonical_json(fingerprint(state, datetime.now(UTC))))
    else:
        print(f"File OK: {len(records)} records.")
        if args.fingerprints is not None:
            lines = args.fingerprints.read_text(encoding="utf-8").splitlines()
            print(f"Fingerprints OK: {check_fingerprints(state, records, lines)}.")


def main(argv: Sequence[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        run(args)
    except (ArenaError, OSError, ValueError, csv.Error) as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
