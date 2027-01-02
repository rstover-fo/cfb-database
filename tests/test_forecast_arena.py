"""Rules, scoring and command line of scripts/forecast_arena.py."""

import ast
import csv
import json
import sys
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from pglast import parser

from scripts import forecast_arena as arena
from scripts.prediction_provenance import canonical_json, identify_model_artifact

ROOT = Path(__file__).resolve().parents[1]
SQL_FILES = ("games.sql", "forecasts.sql", "results.sql")
START = datetime(2027, 1, 5, 12, tzinfo=UTC)
KICKOFF = datetime(2027, 1, 9, 0, 30, tzinfo=UTC)
LOCK = KICKOFF - timedelta(minutes=60)
AFTER = KICKOFF + timedelta(hours=5)
SECOND = timedelta(seconds=1)
AGENT = "agent_one_v1"


def stamp(value):
    return value.strftime(arena.TIMESTAMP_FORMAT)


def game(game_id=1, **changes):
    body = {
        "game_id": game_id,
        "season": 2026,
        "season_type": "postseason",
        "week": 1,
        "round": "Semifinal",
        "home_team": "Home State",
        "away_team": "Away Tech",
        "neutral_site": True,
        "kickoff": stamp(KICKOFF),
        "kickoff_tbd": False,
    }
    return {"type": "game", "body": body | changes}


def agent(name=AGENT, prompt="Forecast the game."):
    spec = {"model": "model-1", "prompt": prompt, "tools": ["web"], "settings": {}}
    return {"type": "entrant", "body": {"name": name, "kind": "agent", "spec": spec}}


def forecast(entrant=AGENT, probability=0.6, margin=3.5, game_id=1, **changes):
    body = {
        "game_id": game_id,
        "entrant": entrant,
        "home_team": "Home State",
        "home_win_prob": probability,
        "home_margin": margin,
        "source": {},
        "usage": None,
        "note": None,
    }
    return {"type": "forecast", "body": body | changes}


def result(home=27, away=20, game_id=1, **changes):
    body = {
        "game_id": game_id,
        "home_team": "Home State",
        "away_team": "Away Tech",
        "home_points": home,
        "away_points": away,
        "kickoff": stamp(KICKOFF),
    }
    return {"type": "result", "body": body | changes}


def usage(cost, seconds):
    return {"input_tokens": 900, "output_tokens": 100, "cost_usd": cost, "seconds": seconds}


@pytest.fixture
def path(tmp_path):
    """A contest with the baselines, one agent and one game."""
    file = tmp_path / "arena.jsonl"
    arena.start(file, "test_contest", 2026, START)
    arena.append(file, [agent(), game()], START)
    return file


def scores(file):
    return {row["entrant"]: row for row in arena.score(arena.load(file)[1])["entrants"]}


def rewrite(file, records):
    """Rebuild the chain so every hash is valid, as a careful forger would."""
    previous = arena.GENESIS
    for seq, record in enumerate(records, start=1):
        record |= {"seq": seq, "prev": previous}
        record["hash"] = previous = arena.record_hash(record)
    file.write_text("".join(canonical_json(record) + "\n" for record in records))


def saved_fingerprint(file, now=START):
    return canonical_json(arena.fingerprint(arena.load(file)[1], now))


def check_saved(file, line):
    records, state = arena.load(file)
    return arena.check_fingerprints(state, records, [line])


# --- Starting ---------------------------------------------------------------


def test_start_records_the_rules_and_baselines(tmp_path):
    file = tmp_path / "new" / "arena.jsonl"
    arena.start(file, "test_contest", 2026, START)
    records, state = arena.load(file)

    assert records[0]["body"] == {"name": "test_contest", "season": 2026, "rules": arena.RULES}
    assert list(state.entrants) == [baseline["name"] for baseline in arena.BASELINES]
    assert len({record["salt"] for record in records}) == len(records)


def test_start_never_replaces_a_file(path):
    before = path.read_bytes()
    with pytest.raises(arena.ArenaError, match="already exists"):
        arena.start(path, "test_contest", 2026, START)
    assert path.read_bytes() == before


def test_changed_rules_are_refused(path, monkeypatch):
    monkeypatch.setitem(arena.RULES, "lock_minutes", 5)
    with pytest.raises(arena.ArenaError, match="record 1: the contest rules differ"):
        arena.load(path)


def test_a_second_contest_is_refused(path):
    body = {"name": "another", "season": 2026, "rules": arena.RULES}
    with pytest.raises(arena.ArenaError, match="already has a contest"):
        arena.append(path, [{"type": "contest", "body": body}], START)


# --- Lock -------------------------------------------------------------------


def test_forecast_is_accepted_until_the_lock(path):
    added, _ = arena.append(path, [forecast()], LOCK - SECOND)
    assert [record["type"] for record in added] == ["forecast"]


@pytest.mark.parametrize("late", [LOCK, LOCK + SECOND, KICKOFF, AFTER])
def test_forecast_is_refused_from_the_lock_on(path, late):
    before = path.read_bytes()
    with pytest.raises(arena.ArenaError, match="locked at 2027-01-08T23:30:00Z"):
        arena.append(path, [forecast()], late)
    assert path.read_bytes() == before


def test_last_forecast_before_the_lock_counts(path):
    arena.append(path, [forecast(probability=0.6)], START)
    arena.append(path, [forecast(probability=0.9)], LOCK - SECOND)
    arena.append(path, [result()], AFTER)

    made = arena.load(path)[1].forecasts[(1, AGENT)]
    assert [record["body"]["home_win_prob"] for record in made] == [0.6, 0.9]
    assert scores(path)[AGENT]["brier"] == pytest.approx(0.01)


def test_forecast_cannot_change_after_the_lock(path):
    arena.append(path, [forecast(probability=0.6)], START)
    before = path.read_bytes()
    with pytest.raises(arena.ArenaError, match="locked at"):
        arena.append(path, [forecast(probability=0.9)], LOCK)
    assert arena.append(path, [forecast(probability=0.6)], LOCK) == ([], 1)
    assert path.read_bytes() == before


def test_unconfirmed_kickoff_takes_no_forecasts(path):
    arena.append(path, [game(2, kickoff_tbd=True)], START)
    with pytest.raises(arena.ArenaError, match="no confirmed kickoff time"):
        arena.append(path, [forecast(game_id=2)], START)
    arena.append(path, [game(2), forecast(game_id=2)], START)


def test_kickoff_can_move_before_the_lock(path):
    later = KICKOFF + timedelta(hours=3)
    arena.append(path, [game(kickoff=stamp(later))], LOCK - SECOND)
    arena.append(path, [forecast()], LOCK + SECOND)


def test_locked_game_cannot_reopen(path):
    later = KICKOFF + timedelta(days=1)
    with pytest.raises(arena.ArenaError, match="locked at"):
        arena.append(path, [game(kickoff=stamp(later))], LOCK)


def test_game_must_be_added_before_its_lock(path):
    with pytest.raises(arena.ArenaError, match="game 2 locked at"):
        arena.append(path, [game(2)], LOCK)


def test_entries_after_the_true_lock_do_not_count(path):
    arena.append(path, [forecast(probability=0.6)], LOCK - timedelta(hours=5))
    arena.append(path, [forecast("market", 0.7, 5)], LOCK - timedelta(hours=1))
    arena.append(path, [forecast(probability=0.9)], LOCK - timedelta(hours=1))
    actual = KICKOFF - timedelta(hours=2)
    arena.append(path, [result(kickoff=stamp(actual))], AFTER)

    rows = scores(path)
    assert rows[AGENT]["brier"] == pytest.approx(0.16)
    assert (rows["market"]["scored"], rows["market"]["late"]) == (0, 1)
    assert rows["cfbd"]["missing"] == 1


# --- Tampering --------------------------------------------------------------


@pytest.fixture
def played(path):
    arena.append(path, [forecast(probability=0.6), forecast("market", 0.7, 5)], START)
    return path


def edit_line(lines):
    lines[-2] = lines[-2].replace('"home_win_prob":0.6', '"home_win_prob":0.9')


def edit_and_rehash(lines):
    record = json.loads(lines[-2])
    record["body"]["home_win_prob"] = 0.9
    record["hash"] = arena.record_hash(record)
    lines[-2] = canonical_json(record)


def reformat(lines):
    lines[-1] = json.dumps(json.loads(lines[-1]))


def remove(lines):
    del lines[-2]


def swap(lines):
    lines[-2], lines[-1] = lines[-1], lines[-2]


@pytest.mark.parametrize(
    ("change", "message"),
    [
        (edit_line, "hash does not match"),
        (edit_and_rehash, "prev does not match"),
        (reformat, "was not written by this script"),
        (remove, "seq is out of order"),
        (swap, "seq is out of order"),
    ],
)
def test_edited_file_is_refused(played, change, message):
    original = played.read_text()
    lines = original.splitlines()
    change(lines)
    played.write_text("\n".join(lines) + "\n")
    assert played.read_text() != original
    with pytest.raises(arena.ArenaError, match=message):
        arena.load(played)
    with pytest.raises(arena.ArenaError, match=message):
        arena.append(played, [forecast("cfbd", 0.5, None)], START)


def test_cut_off_line_is_refused(played):
    played.write_bytes(played.read_bytes()[:-1])
    with pytest.raises(arena.ArenaError, match="last line is incomplete"):
        arena.load(played)


def test_late_entry_is_refused_even_with_valid_hashes(played):
    records = arena.load(played)[0]
    records[-1]["recorded_at"] = stamp(LOCK)
    rewrite(played, records)
    with pytest.raises(arena.ArenaError, match="locked at"):
        arena.load(played)


def test_fingerprint_still_matches_after_the_file_grows(played):
    line = saved_fingerprint(played)
    arena.append(played, [forecast(probability=0.8)], START)
    assert check_saved(played, line) == 1


def test_fingerprint_exposes_a_rewritten_file(played):
    line = saved_fingerprint(played)
    records = arena.load(played)[0]
    records[-2]["body"]["home_win_prob"] = 0.9
    rewrite(played, records)

    arena.load(played)  # the forged chain is valid by itself
    with pytest.raises(arena.ArenaError, match="was changed"):
        check_saved(played, line)


def test_fingerprint_exposes_removed_records(played):
    line = saved_fingerprint(played)
    rewrite(played, arena.load(played)[0][:-1])
    with pytest.raises(arena.ArenaError, match="some were removed"):
        check_saved(played, line)


def test_fingerprint_is_for_one_contest(played, tmp_path):
    other = tmp_path / "other.jsonl"
    arena.start(other, "other_contest", 2026, START)
    with pytest.raises(arena.ArenaError, match="another contest"):
        check_saved(played, saved_fingerprint(other))


def test_fingerprint_exposes_a_backdated_append(played):
    line = saved_fingerprint(played, LOCK)
    arena.append(played, [forecast(probability=0.9)], LOCK - SECOND)

    arena.load(played)  # the file alone cannot tell
    with pytest.raises(arena.ArenaError, match="added later but is dated before"):
        check_saved(played, line)


def test_fingerprint_time_cannot_precede_its_records(played):
    saved = json.loads(saved_fingerprint(played)) | {"at": stamp(START - SECOND)}
    with pytest.raises(arena.ArenaError, match="is dated after the fingerprint"):
        check_saved(played, canonical_json(saved))


def test_repeated_fingerprints_in_one_file_pass(played, tmp_path):
    published = tmp_path / "fingerprints.jsonl"
    for probability, at in ((0.7, START), (0.8, LOCK - SECOND), (0.9, LOCK - SECOND)):
        arena.append(played, [forecast(probability=probability)], at)
        with published.open("a") as handle:  # what tee -a does
            print(saved_fingerprint(played, at), file=handle)

    records, state = arena.load(played)
    assert arena.check_fingerprints(state, records, published.read_text().splitlines()) == 3


def test_fingerprint_refuses_a_clock_behind_the_file(played):
    with pytest.raises(arena.ArenaError, match="check this computer's clock"):
        saved_fingerprint(played, START - SECOND)


@pytest.mark.parametrize(
    ("changes", "message"),
    [
        ({"at": "soon"}, "at 'soon' must look like"),
        ({"at": "2027-01-05T9:0:0Z"}, "must look like"),
        ({"at": None}, "at None must look like"),
        ({"version": True}, "unknown version"),
        ({"version": 1.0}, "unknown version"),
    ],
)
def test_altered_fingerprint_fields_are_refused(played, changes, message):
    saved = json.loads(saved_fingerprint(played)) | changes
    with pytest.raises(arena.ArenaError, match=message):
        check_saved(played, json.dumps(saved))


@pytest.mark.parametrize("line", ["", "not json", "{}"])
def test_unusable_fingerprints_are_refused(played, line):
    with pytest.raises(arena.ArenaError, match="fingerprint"):
        check_saved(played, line)


# --- Entries ----------------------------------------------------------------


@pytest.mark.parametrize(
    ("changes", "message"),
    [
        ({"home_win_prob": 1.01}, "between 0 and 1"),
        ({"home_win_prob": -0.01}, "between 0 and 1"),
        ({"home_win_prob": "0.6"}, "between 0 and 1"),
        ({"home_win_prob": True}, "between 0 and 1"),
        ({"home_win_prob": float("nan")}, "non-finite"),
        ({"home_margin": 101}, "within 100 points"),
        ({"home_win_prob": None}, "gives both"),
        ({"home_margin": None}, "gives both"),
        ({"home_margin": -3.5}, "favor different teams"),
        ({"home_team": "Away Tech"}, "the home team is Home State"),
        ({"game_id": 99}, "game 99 is not in the file"),
        ({"game_id": [1]}, "is not in the file"),
        ({"entrant": "nobody_v1"}, "nobody_v1 is not registered"),
        ({"entrant": ["nobody_v1"]}, "must be 3 to 63"),
        ({"source": None}, "source must be an object"),
        ({"note": 5}, "note must be text"),
        ({"usage": {"cost_usd": 1}}, "usage is missing"),
        ({"usage": usage(-1, 1)}, "cost_usd must be 0 or more"),
        ({"extra": 1}, "unknown fields"),
    ],
)
def test_bad_forecasts_are_refused(path, changes, message):
    with pytest.raises(arena.ArenaError, match=message):
        arena.append(path, [forecast(**changes)], START)


def test_missing_field_is_refused(path):
    entry = forecast()
    del entry["body"]["note"]
    with pytest.raises(arena.ArenaError, match="forecast is missing"):
        arena.append(path, [entry], START)


def test_baselines_may_give_one_number_and_disagree(path):
    entries = [
        forecast("cfbd", 0.6, None),
        forecast("market", None, 3),
        forecast("house_elo_epa_blend_v1", 0.52, -1),
    ]
    assert len(arena.append(path, entries, START)[0]) == 3
    with pytest.raises(arena.ArenaError, match="the forecast is empty"):
        arena.append(path, [forecast("market", None, None)], START)
    with pytest.raises(arena.ArenaError, match="only an agent reports usage"):
        arena.append(path, [forecast("market", 0.6, 3, usage=usage(1, 1))], START)


def test_entrant_identity_covers_the_prompt(path):
    registered = arena.load(path)[1].entrants[AGENT]
    described = {"kind": "agent", "spec": registered["spec"]}
    assert registered["entrant_id"] == identify_model_artifact(AGENT, described)[0]

    assert arena.append(path, [agent()], START) == ([], 1)
    with pytest.raises(arena.ArenaError, match="give a changed entrant a new name"):
        arena.append(path, [agent(prompt="A better prompt.")], START)
    arena.append(path, [agent("agent_one_v2", "A better prompt.")], START)


def test_only_built_in_baselines_can_skip_the_agent_format(path):
    body = {"name": "house_secret", "kind": "house", "spec": {"model_version": "secret"}}
    with pytest.raises(arena.ArenaError, match="only an agent, or a built-in baseline"):
        arena.append(path, [{"type": "entrant", "body": body}], START)


def test_teams_are_fixed_once_forecast(path):
    swapped = game(home_team="Away Tech", away_team="Home State")
    arena.append(path, [swapped], START)
    arena.append(path, [game(), forecast()], START)
    with pytest.raises(arena.ArenaError, match="teams cannot change"):
        arena.append(path, [swapped], START)


def test_game_from_another_season_is_refused(path):
    with pytest.raises(arena.ArenaError, match="another season"):
        arena.append(path, [game(2, season=2025)], START)


def test_one_bad_entry_stops_the_batch(path):
    before = path.read_bytes()
    with pytest.raises(arena.ArenaError, match="entry 2: game 99"):
        arena.append(path, [forecast(), forecast(game_id=99)], START)
    assert path.read_bytes() == before


def test_clock_cannot_run_backward(path):
    with pytest.raises(arena.ArenaError, match="check this computer's clock"):
        arena.append(path, [forecast()], START - SECOND)


# --- Results and scoring ----------------------------------------------------


def test_scores_match_hand_calculation(path):
    arena.append(path, [game(2), game(3)], START)
    arena.append(
        path,
        [
            forecast(AGENT, 0.8, 10, 1),
            forecast(AGENT, 0.6, 2, 2),
            forecast(AGENT, 0.5, 0, 3),
            forecast("market", 0.7, 7, 1),
            forecast("market", 0.4, -3, 2),
        ],
        START,
    )
    # A 7-point home win, a 3-point away win and a tie.
    arena.append(path, [result(27, 20, 1), result(17, 20, 2), result(21, 21, 3)], AFTER)
    rows = scores(path)

    # Brier: 0.04, 0.36 and 0. Margin error: 3, 5 and 0.
    assert (rows[AGENT]["scored"], rows[AGENT]["brier_games"]) == (3, 3)
    assert rows[AGENT]["brier"] == pytest.approx(0.4 / 3, abs=1e-6)
    assert rows[AGENT]["margin_mae"] == pytest.approx(8 / 3, abs=1e-6)
    # Market Brier: 0.09 and 0.16. It has no forecast for game 3.
    assert rows["market"]["brier"] == pytest.approx(0.125)
    assert rows["market"]["missing"] == 1
    assert "brier_minus_market" not in rows["market"]
    # Differences on the two shared games: -0.05 and 0.20.
    versus = rows[AGENT]["brier_minus_market"]
    assert versus["games"] == 2
    assert versus["mean"] == pytest.approx(0.075)
    assert versus["standard_error"] == pytest.approx(0.125)


def test_one_shared_game_has_no_standard_error(path):
    arena.append(path, [forecast(), forecast("market", 0.7, 5)], START)
    arena.append(path, [result()], AFTER)
    assert scores(path)[AGENT]["brier_minus_market"] == {
        "games": 1,
        "mean": pytest.approx(0.07),
        "standard_error": None,
    }


def test_cost_includes_replaced_forecasts(path):
    arena.append(path, [forecast(usage=usage(0.10, 30))], START)
    arena.append(path, [forecast(probability=0.7, usage=usage(0.30, 50))], START)
    arena.append(path, [forecast(probability=0.8)], START)
    assert scores(path)[AGENT]["usage"] == {
        "forecasts_with_cost": 2,
        "cost_usd_total": pytest.approx(0.4),
        "cost_usd_mean": pytest.approx(0.2),
        "seconds_mean": 40,
    }


@pytest.mark.parametrize(
    ("changes", "message"),
    [
        ({"home_team": "Away Tech", "away_team": "Home State"}, "home_team is Home State"),
        ({"home_points": None}, "home_points must be a whole number"),
        ({"game_id": 99}, "game 99 is not in the file"),
    ],
)
def test_bad_results_are_refused(path, changes, message):
    with pytest.raises(arena.ArenaError, match=message):
        arena.append(path, [result(**changes)], AFTER)


def test_exported_results_skip_games_not_in_the_file(path):
    entries = [result(), result(game_id=99)]
    added, unchanged = arena.append(path, entries, AFTER, from_export=True)
    assert [record["body"]["game_id"] for record in added] == [1]
    assert unchanged == 0


def test_result_cannot_precede_kickoff(path):
    with pytest.raises(arena.ArenaError, match="cannot precede kickoff"):
        arena.append(path, [result()], KICKOFF)


def test_corrected_result_counts(path):
    arena.append(path, [forecast(probability=0.6)], START)
    arena.append(path, [result(27, 20)], AFTER)
    arena.append(path, [result(20, 27)], AFTER)
    assert scores(path)[AGENT]["brier"] == pytest.approx(0.36)
    assert sum(record["type"] == "result" for record in arena.load(path)[0]) == 2


def test_no_forecast_after_a_result(path):
    # The recorded kickoff is later than the real one, so the lock alone would not stop this.
    early = START + timedelta(hours=1)
    arena.append(path, [result(kickoff=stamp(early))], early + SECOND)
    with pytest.raises(arena.ArenaError, match="already has a result"):
        arena.append(path, [forecast()], early + SECOND)


# --- Input files and command line -------------------------------------------


def write_csv(file, entries):
    with file.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.writer(handle)
        writer.writerow(["status", "import_json"])
        writer.writerows(["x", json.dumps(e) if isinstance(e, dict) else e] for e in entries)


def test_csv_import_skips_rows_without_json(tmp_path):
    file = tmp_path / "games.csv"
    write_csv(file, [game(1), "", "null", game(2, home_team='A "quoted", name')])
    assert arena.read_entries(file) == [game(1), game(2, home_team='A "quoted", name')]


def test_unusable_input_is_refused(tmp_path):
    file = tmp_path / "games.csv"
    file.write_text("game_id\n1\n")
    with pytest.raises(arena.ArenaError, match="has no import_json column"):
        arena.read_entries(file)
    write_csv(file, [""])
    with pytest.raises(arena.ArenaError, match="has nothing to add"):
        arena.read_entries(file)


def test_command_line_from_start_to_score(tmp_path, capsys):
    file, entries = tmp_path / "arena.jsonl", tmp_path / "entries.json"
    saved = tmp_path / "fingerprints.jsonl"
    soon = stamp(datetime.now(UTC) + timedelta(days=1))

    def run(*argv):
        code = arena.main(["--file", str(file), *map(str, argv)])
        return code, *capsys.readouterr()

    assert run("status")[0] == 1  # nothing started yet
    assert run("start")[0] == 0
    assert run("start")[0] == 1

    _, text, _ = run("template", "entrant")
    registration = json.loads(text)
    _, text, _ = run("template", "forecast")
    first = json.loads(text)
    first["body"]["home_team"] = "Home State"
    entries.write_text(json.dumps([registration, game(kickoff=soon), first]))
    assert run("add", entries) == (0, "Added 3. Already there: 0.\n", "")
    assert run("add", entries) == (0, "Added 0. Already there: 3.\n", "")

    code, text, _ = run("status")
    assert code == 0
    assert "Away Tech at Home State: open until" in text
    assert "forecasts: agent_name_v1" in text

    code, text, _ = run("fingerprint")
    saved.write_text(text)
    assert code == 0
    assert run("check", "--fingerprints", saved) == (
        0,
        "File OK: 9 records.\nFingerprints OK: 1.\n",
        "",
    )

    code, text, _ = run("score")
    assert code == 0
    assert "0 scored, 1 pending" in text
    assert "2026 results may not be used" in text
    assert json.loads(run("score", "--json")[1])["games_pending"] == 1

    file.write_text(file.read_text().replace("Home State", "Home College"))
    code, text, error = run("check")
    assert (code, text) == (1, "")
    assert error.startswith("ERROR: record 8: hash does not match")


def test_bad_arguments_exit_2(tmp_path):
    with pytest.raises(SystemExit) as raised:
        arena.main(["--file", str(tmp_path / "x"), "publish"])
    assert raised.value.code == 2


# --- Safety -----------------------------------------------------------------


def test_script_cannot_reach_a_database_or_network():
    tree = ast.parse(Path(arena.__file__).read_text(encoding="utf-8"))
    names = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            names |= {alias.name for alias in node.names}
        elif isinstance(node, ast.ImportFrom):
            names.add(node.module)
    assert names - {"scripts.prediction_provenance"} <= set(sys.stdlib_module_names) | {
        "collections.abc"
    }
    assert not names & {"socket", "ssl", "http", "http.client", "urllib", "urllib.request"}
    assert not names & {"subprocess", "ftplib", "smtplib"}


@pytest.mark.parametrize("name", SQL_FILES)
def test_sql_is_one_select(name):
    sql = (ROOT / "docs" / "arena" / name).read_text(encoding="utf-8")
    statements = [type(item.stmt).__name__ for item in parser.parse_sql(sql)]
    assert statements == ["SelectStmt"]
    assert f"CAST({arena.DEFAULT_SEASON} AS bigint) AS season" in sql
    if name != "results.sql":
        assert f"CAST({arena.LOCK_MINUTES} AS integer) AS lock_minutes" in sql
        assert "points" not in sql


def test_sql_uses_the_built_in_baselines():
    sql = (ROOT / "docs" / "arena" / "forecasts.sql").read_text(encoding="utf-8")
    for baseline in arena.BASELINES:
        expected = baseline["spec"].get("model_version", baseline["name"])
        assert f"'{expected}'" in sql
