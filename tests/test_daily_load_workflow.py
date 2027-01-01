"""Daily load failure isolation: compute-input marts, gating and issue closing."""

from __future__ import annotations

import ast
import json
import os
import pathlib
import re
import shutil
import subprocess
import sys

import pytest
import yaml

from src.pipelines.utils.refresh_plan import REFRESH_GRAPH

ROOT = pathlib.Path(__file__).resolve().parents[1]
WORKFLOWS = ROOT / ".github" / "workflows"


def _workflow(name: str = "daily-load.yml") -> dict:
    return yaml.safe_load((WORKFLOWS / name).read_text())


def _load_steps() -> list[dict]:
    return _workflow()["jobs"]["load"]["steps"]


def _index(steps: list[dict], name: str) -> int:
    return next(i for i, step in enumerate(steps) if step.get("name") == name)


def _step(name: str, job: str = "load", workflow: str = "daily-load.yml") -> dict:
    steps = _workflow(workflow)["jobs"][job]["steps"]
    return steps[_index(steps, name)]


def _compute_input_marts() -> set[str]:
    return set(_workflow()["jobs"]["load"]["env"]["COMPUTE_INPUT_MARTS"].split(","))


# --- Compute scripts may only read the marts refreshed before them -----------


def _compute_steps() -> list[dict]:
    steps = _load_steps()
    return steps[
        _index(steps, "Require compute inputs") + 1 : _index(steps, "Refresh remaining marts")
    ]


def _compute_scripts() -> set[str]:
    return {
        module
        for step in _compute_steps()
        for module in re.findall(r"python scripts/(\w+)\.py", step.get("run", ""))
    }


def _module_path(module: str) -> pathlib.Path | None:
    base = ROOT.joinpath(*module.split("."))
    for candidate in (base.with_suffix(".py"), base / "__init__.py"):
        if candidate.is_file():
            return candidate
    return None


def _local_imports(source: str, package: list[str]) -> set[str]:
    """Modules under scripts/ and src/ imported anywhere in ``source``."""
    modules: set[str] = set()
    for node in ast.walk(ast.parse(source)):
        if isinstance(node, ast.Import):
            modules.update(alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom):
            parts = package[: len(package) - node.level + 1] if node.level else []
            base = ".".join(parts + ([node.module] if node.module else []))
            modules.add(base)
            modules.update(f"{base}.{alias.name}" for alias in node.names)
    return {m for m in modules if m.split(".")[0] in ("scripts", "src")}


def _normalize_sql(text: str) -> str:
    """Drop SQL comments and identifier quotes; unquoted names ignore case."""
    text = re.sub(r"--[^\n]*", "", re.sub(r"/\*.*?\*/", "", text, flags=re.DOTALL))
    return text.replace('"', "").lower()


def _sql_strings(tree: ast.AST) -> list[str]:
    """Normalized string constants (f-string parts included), docstrings left out."""
    bare = {
        id(node.value)
        for node in ast.walk(tree)
        if isinstance(node, ast.Expr) and isinstance(node.value, ast.Constant)
    }
    return [
        _normalize_sql(node.value)
        for node in ast.walk(tree)
        if isinstance(node, ast.Constant) and isinstance(node.value, str) and id(node) not in bare
    ]


def _marts_named(texts: list[str]) -> set[str]:
    return {
        name
        for name in REFRESH_GRAPH.assets
        if any(re.search(rf"(?<![\w.]){re.escape(name)}(?!\w)", text) for text in texts)
    }


def _marts_read(source: str) -> set[str]:
    return _marts_named(_sql_strings(ast.parse(source)))


def _opaque_reads(source: str) -> list[str]:
    """Strings that could reach a mart without naming it."""
    return [
        text
        for text in _sql_strings(ast.parse(source))
        if re.search(r"\b(?:from|join)\s+api\.", text)
        or re.search(r"\bmarts\.(?=$|\{|%)", text)
        or text == "marts"
    ]


def _script_sources(scripts: set[str]) -> dict[str, str]:
    """Source of each script and everything it imports from scripts/ and src/."""
    pending = {f"scripts.{name}" for name in scripts}
    sources: dict[str, str] = {}
    while pending:
        module = pending.pop()
        path = _module_path(module)
        if module in sources or path is None:
            continue
        sources[module] = path.read_text()
        parts = module.split(".")
        package = parts if path.name == "__init__.py" else parts[:-1]
        pending |= _local_imports(sources[module], package)
    return sources


def test_compute_scripts_read_only_the_compute_input_marts():
    assert "build_features" in _compute_scripts()
    sources = _script_sources(_compute_scripts())

    read = set().union(*(_marts_read(source) for source in sources.values()))
    # Equality catches a mart that is missing from the list and one no longer read.
    assert read == _compute_input_marts()
    opaque = {module: found for module, src in sources.items() if (found := _opaque_reads(src))}
    assert opaque == {}


def test_every_compute_step_runs_a_scanned_script():
    steps = _compute_steps()
    assert steps
    for step in steps:
        commands = [
            line.strip()
            for line in step["run"].splitlines()
            if line.strip() not in ("", "else", "fi")
            and not re.fullmatch(r"if \[ [^;]* \]; then", line.strip())
        ]
        assert commands, step["name"]
        for command in commands:
            assert re.match(r"python scripts/\w+\.py(\s|$)", command), command
            assert not set(";&|") & set(command), command


# Recaps run after the load job, so generate_recaps.py may not rely on a mart
# refreshed after compute. These are the api views it reads, reviewed for that.
RECAP_API_VIEWS = {
    "api.game_player_leaders": ("010_game_player_leaders.sql", set()),
    "api.game_detail": ("003_game_detail.sql", {"marts._game_epa_calc"}),
}


def test_recaps_read_only_the_compute_input_marts():
    from scripts.generate_recaps import GAME_DETAIL_SQL

    sources = _script_sources({"generate_recaps"})
    assert "scripts.generate_recaps" in sources
    assert set().union(*map(_marts_read, sources.values())) <= _compute_input_marts()

    opaque = [text for source in sources.values() for text in _opaque_reads(source)]
    assert all(re.search(r"\b(?:from|join)\s+api\.", text) for text in opaque), opaque
    views = {v for text in opaque for v in re.findall(r"\b(?:from|join)\s+(api\.\w+)", text)}
    assert views == set(RECAP_API_VIEWS)

    for view, (filename, marts) in RECAP_API_VIEWS.items():
        definition = (ROOT / "src" / "schemas" / "api" / filename).read_text()
        assert _marts_named([_normalize_sql(definition)]) == marts, view
    # game_detail's mart only supplies the EPA columns, which recaps does not select.
    assert not re.search(r"\*|(home|away)_(epa|success_rate)", GAME_DETAIL_SQL)


def _compute_output_marts() -> list[str]:
    return _workflow()["jobs"]["load"]["env"]["COMPUTE_OUTPUT_MARTS"].split(",")


def test_compute_output_marts_match_what_compute_writes():
    sources = _script_sources(_compute_scripts())
    written = {
        relation
        for source in sources.values()
        for text in _sql_strings(ast.parse(source))
        for relation in re.findall(
            r"\b(?:insert into|delete from|update|truncate)\s+(\w+\.\w+)", text
        )
    }
    assert "features.team_week" in written

    direct = {n for n, asset in REFRESH_GRAPH.assets.items() if written & set(asset.depends_on)}
    fed = {n for n in REFRESH_GRAPH.assets if n in direct or REFRESH_GRAPH.ancestors(n) & direct}
    assert sorted(_compute_output_marts()) == sorted(fed)


def test_holding_compute_output_marts_leaves_independent_marts_refreshing():
    held = _compute_output_marts()
    planned = set(REFRESH_GRAPH.plan(exclude=held).views)

    assert planned == set(REFRESH_GRAPH.assets) - set(held)
    assert "marts.team_epa_season" in planned


def test_compute_input_marts_are_independent_of_marts_and_compute_output():
    for mart in _compute_input_marts():
        ancestors = REFRESH_GRAPH.ancestors(mart)
        # Each is refreshed alone, before the other marts and before compute.
        assert ancestors.intersection(REFRESH_GRAPH.assets) == set(), mart
        produced = [
            parent
            for parent in ancestors
            if parent.split(".")[0] in ("analytics", "features", "predictions")
        ]
        assert produced == [], mart


def test_mart_scanner_reads_code_not_commentary():
    source = '''
"""Docstring naming marts.team_season_summary."""
TABLE = "play_epa"
def query(season):
    """Also marts.matchup_history."""
    return f"SELECT * FROM marts.play_epa -- not marts.scoring_opportunities\\n{season}"
'''
    assert _marts_read(source) == {"marts.play_epa"}
    assert _opaque_reads(source) == []
    assert _opaque_reads('q = f"SELECT 1 FROM marts.{name}"')
    assert _opaque_reads('q = "SELECT 1 FROM api.game_detail"')
    assert _marts_read("""q = 'SELECT 1 FROM "marts"."play_epa"'""") == {"marts.play_epa"}
    assert _marts_read('q = "SELECT 1 FROM Marts.Play_EPA"') == {"marts.play_epa"}
    assert _opaque_reads("""q = 'SELECT 1 FROM "marts".' + name""")


# --- Workflow behavior --------------------------------------------------------


def _run_bash(script: str, env: dict[str, str]) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        ["bash", "--noprofile", "--norc", "-eo", "pipefail", "-c", script],
        env={**os.environ, **env},
        capture_output=True,
        text=True,
        check=False,
    )


def _run_with_fake_python(
    tmp_path: pathlib.Path, script: str, env: dict[str, str], fail: str = ""
) -> tuple[int, list[list[str]], str]:
    """Run a step script with a python that records calls and fails on one argument."""
    calls = tmp_path / "calls.jsonl"
    outputs = tmp_path / "outputs"
    fake = tmp_path / "python"
    fake.write_text(
        f"#!{sys.executable}\n"
        "import json, os, sys\n"
        "with open(os.environ['TEST_CALLS'], 'a') as log:\n"
        "    log.write(json.dumps(sys.argv[1:]) + '\\n')\n"
        "sys.exit(17 if os.environ['TEST_FAIL'] in sys.argv[1:] else 0)\n"
    )
    fake.chmod(0o755)
    result = _run_bash(
        script,
        {
            **env,
            "PATH": f"{tmp_path}{os.pathsep}{os.environ['PATH']}",
            "TEST_CALLS": str(calls),
            "TEST_FAIL": fail,
            "GITHUB_OUTPUT": str(outputs),
        },
    )
    logged = calls.read_text().splitlines() if calls.exists() else []
    written = outputs.read_text() if outputs.exists() else ""
    return result.returncode, [json.loads(line) for line in logged], written


def test_load_job_step_order():
    names = [step.get("name") for step in _load_steps()]
    expected = [
        "Load season data",
        "Refresh compute-input marts",
        "Require compute inputs",
        "Update house Elo",
        "Backtest season projections",
        "Refresh remaining marts",
        "Report failed load stages",
        "Open or update failure issue",
    ]
    assert [name for name in names if name in expected] == expected


def test_both_load_branches_skip_the_mart_refresh():
    lines = _step("Load season data")["run"].splitlines()
    loads = [line for line in lines if "scripts/load_season.py" in line]
    assert len(loads) == 2
    assert all("--skip-refresh" in line for line in loads)


def test_every_tolerated_failure_is_reported_again():
    report = _step("Report failed load stages")["if"]
    tolerated = [step for step in _load_steps() if step.get("continue-on-error")]
    assert tolerated
    for step in tolerated:
        assert f"steps.{step['id']}.outcome == 'failure'" in report


@pytest.mark.parametrize(
    ("ready", "marts", "status"),
    [
        ("true", "success", 0),
        ("false", "success", 1),
        ("", "success", 1),
        ("true", "failure", 1),
    ],
)
def test_compute_gate(ready, marts, status):
    result = _run_bash(
        _step("Require compute inputs")["run"],
        {"COMPUTE_READY": ready, "INPUT_MARTS_OUTCOME": marts, "SOURCE_STATUS": "{}"},
    )
    assert result.returncode == status


@pytest.mark.parametrize(
    ("fail", "status", "refreshed"),
    [
        ("", 0, "marts.play_epa,marts.returning_production,marts.team_wepa_season"),
        ("marts.team_wepa_season", 1, "marts.play_epa,marts.returning_production"),
        ("marts.play_epa", 1, "marts.returning_production,marts.team_wepa_season"),
        ("--views", 1, ""),  # every call fails
    ],
)
def test_compute_input_refresh_reports_each_success(tmp_path, fail, status, refreshed):
    marts = _workflow()["jobs"]["load"]["env"]["COMPUTE_INPUT_MARTS"]

    code, calls, outputs = _run_with_fake_python(
        tmp_path,
        _step("Refresh compute-input marts")["run"],
        {"COMPUTE_INPUT_MARTS": marts},
        fail=fail,
    )

    assert code == status
    assert calls == [["scripts/refresh_marts.py", "--views", mart] for mart in marts.split(",")]
    assert outputs == f"refreshed={refreshed}\n"


@pytest.mark.parametrize(
    ("refreshed", "arguments"),
    [("marts.play_epa", ["--exclude", "marts.play_epa"]), ("", [])],
)
def test_remaining_refresh_excludes_only_what_already_succeeded(tmp_path, refreshed, arguments):
    code, calls, _ = _run_with_fake_python(
        tmp_path, _step("Refresh remaining marts")["run"], {"REFRESHED_INPUTS": refreshed}
    )

    assert code == 0
    assert calls == [["scripts/refresh_marts.py", *arguments]]


@pytest.mark.parametrize(
    ("failed", "refreshed", "excluded"),
    [
        ("true", "marts.play_epa", "marts.play_epa,marts.house_elo"),
        ("true", "", "marts.house_elo"),
        ("false", "marts.play_epa", "marts.play_epa"),
    ],
)
def test_failed_compute_holds_back_the_marts_it_feeds(tmp_path, failed, refreshed, excluded):
    code, calls, outputs = _run_with_fake_python(
        tmp_path,
        _step("Refresh remaining marts")["run"],
        {
            "REFRESHED_INPUTS": refreshed,
            "COMPUTE_FAILED": failed,
            "COMPUTE_OUTPUT_MARTS": "marts.house_elo",
        },
    )

    assert code == 0
    assert calls == [["scripts/refresh_marts.py", "--exclude", excluded]]
    # Held marts are stale, so the flat-file job must not build on them.
    assert outputs == ("" if failed == "true" else "all_current=true\n")


def test_compute_failure_means_the_gate_passed_and_the_job_is_red():
    step = _step("Refresh remaining marts")
    assert step["env"]["COMPUTE_FAILED"] == (
        "${{ steps.compute_gate.outcome == 'success' && job.status == 'failure' }}"
    )
    # A tolerated failure leaves job.status at success, so neither earlier
    # tolerated step can trigger the hold.
    gate = _index(_load_steps(), "Require compute inputs")
    assert not any(s.get("continue-on-error") for s in _load_steps()[gate:])


def test_flat_files_skip_the_consumer_refresh_unless_every_mart_refreshed():
    jobs = _workflow()["jobs"]
    assert _step("Refresh remaining marts")["id"] == "remaining_marts"
    assert jobs["load"]["outputs"]["marts_refreshed"] == (
        "${{ steps.remaining_marts.outputs.all_current == 'true' }}"
    )
    assert jobs["flat_files"]["with"] == {
        "skip_consumer_refresh": "${{ needs.load.outputs.marts_refreshed != 'true' }}"
    }


def test_remaining_refresh_failure_fails_the_step(tmp_path):
    code, _, outputs = _run_with_fake_python(
        tmp_path,
        _step("Refresh remaining marts")["run"],
        {"REFRESHED_INPUTS": ""},
        fail="scripts/refresh_marts.py",
    )

    assert code == 17
    assert outputs == ""


def test_remaining_refresh_runs_after_a_failed_load_or_compute_step():
    assert _step("Refresh remaining marts")["if"] == (
        "${{ !cancelled() && (steps.load_season.outcome == 'success' || "
        "steps.load_season.outcome == 'failure') }}"
    )


def test_failed_load_stages_keep_the_run_red():
    step = _step("Report failed load stages")
    assert step["if"] == (
        "${{ !cancelled() && (steps.load_season.outcome == 'failure' || "
        "steps.compute_inputs.outcome == 'failure') }}"
    )
    result = _run_bash(step["run"], {"LOAD_OUTCOME": "failure", "INPUT_MARTS_OUTCOME": "success"})
    assert result.returncode == 1


def test_downstream_jobs_run_unless_cancelled():
    jobs = _workflow()["jobs"]
    assert jobs["flat_files"]["if"] == "${{ !cancelled() && needs.load.result != 'skipped' }}"
    assert jobs["verify"]["needs"] == ["load", "flat_files"]
    assert jobs["verify"]["if"] == "${{ !cancelled() && needs.load.result != 'skipped' }}"
    assert jobs["recaps"]["needs"] == ["load", "verify"]
    assert jobs["recaps"]["if"] == (
        "${{ !cancelled() && needs.verify.result == 'success' && "
        "needs.load.outputs.recaps_ready == 'true' }}"
    )
    assert jobs["load"]["outputs"]["recaps_ready"] == (
        "${{ steps.load_season.outcome == 'success' && steps.compute_gate.outcome == 'success' }}"
    )


# --- Closing recovered issues -------------------------------------------------

# A dispatch on a feature branch must not close a production issue. Scheduled
# event payloads may lack the repository, hence the fallback.
ON_DEFAULT_BRANCH = (
    "github.ref == format('refs/heads/{0}', github.event.repository.default_branch || 'main')"
)


@pytest.mark.parametrize(
    ("workflow", "job", "title", "condition"),
    [
        (
            "daily-load.yml",
            "verify",
            "Daily season load failing",
            "needs.load.result == 'success' && !inputs.season",
        ),
        (
            "daily-load.yml",
            "recaps",
            "Nightly recap generation failing",
            "!inputs.recap_limit",
        ),
        (
            "flat-files.yml",
            "load",
            "Flat-file load failures",
            "inputs.receipt_canary_action == 'none' && !inputs.skip_consumer_refresh && "
            "!inputs.source && !inputs.seasons && "
            "steps.load_flat_files.outputs.checked_sources > 0",
        ),
        (
            "historical-refresh.yml",
            "refresh",
            "Historical refresh failing",
            "github.event_name == 'schedule' && steps.drain.outputs.drain_did_work == 'true' && "
            "steps.drain.outputs.partial_bad_data != 'true'",
        ),
    ],
)
def test_recovered_failure_issues_are_closed(workflow, job, title, condition):
    close = _workflow(workflow)["jobs"][job]["steps"][-1]
    assert close["name"] == "Close recovered failure issue"
    assert close["if"] == f"${{{{ success() && {ON_DEFAULT_BRANCH} && {condition} }}}}"
    assert close["continue-on-error"] is True
    assert "close_failure_issue.js" in close["with"]["script"]
    assert f'title: "{title}"' in close["with"]["script"]
    # The same title must be the one this job opens.
    opener = _step("Open or update failure issue", job, workflow)
    assert f'const title = "{title}";' in opener["with"]["script"]


def test_close_signals_are_wired_to_their_steps():
    flat = _step("Load flat-file sources", "load", "flat-files.yml")
    assert flat["id"] == "load_flat_files"
    assert flat["env"]["FLAT_FILE_REPORT_CHECKED"] == "1"
    assert _step("Drain backlog", "refresh", "historical-refresh.yml")["id"] == "drain"


@pytest.mark.skipif(shutil.which("node") is None, reason="Node is not installed")
@pytest.mark.parametrize(("marker", "closed"), [(None, [1, 4]), ("--requeue-no-data", [1])])
def test_close_helper(marker, closed):
    helper = ROOT / ".github" / "scripts" / "close_failure_issue.js"
    issues = [
        {"number": 1, "title": "Broken", "body": "Run failed"},
        {"number": 2, "title": "Other", "body": ""},
        {"number": 3, "title": "Broken", "body": "", "pull_request": {}},
        {"number": 4, "title": "Broken", "body": None},
    ]
    script = f"""
const close = require({json.dumps(str(helper))});
const events = [];
const listForRepo = () => {{}};
const listComments = () => {{}};
const github = {{
  paginate: async (method, args) => method === listForRepo
    ? {json.dumps(issues)}
    : args.issue_number === 4 ? [{{ body: "requeue with `--requeue-no-data`" }}] : [],
  rest: {{ issues: {{
    listForRepo,
    listComments,
    createComment: async (a) => events.push(["comment", a.issue_number]),
    update: async (a) => events.push([a.state, a.issue_number]),
  }} }},
}};
const context = {{ repo: {{ owner: "o", repo: "r" }}, serverUrl: "https://x", runId: 7 }};
close({{ github, context, title: "Broken", keepOpenMarker: {json.dumps(marker)} }})
  .then(() => console.log(JSON.stringify(events)));
"""
    result = subprocess.run(["node", "-e", script], capture_output=True, text=True, check=False)

    assert result.returncode == 0, result.stderr
    assert json.loads(result.stdout) == [
        event for number in closed for event in (["comment", number], ["closed", number])
    ]
