"""The daily load's fallback guard (no network, no database)."""

from __future__ import annotations

import io
import pathlib
import re
from datetime import UTC, datetime

import pytest
import yaml

from scripts import daily_load_guard as guard

ROOT = pathlib.Path(__file__).parents[1]
WORKFLOW = ROOT / ".github" / "workflows" / "daily-load.yml"

SINCE = datetime(2026, 10, 3, 9, 0, tzinfo=UTC)


def _run(**overrides) -> dict:
    return {
        "id": 1,
        "event": "workflow_dispatch",
        "head_branch": "main",
        "display_title": "Daily Season Load",
        "created_at": "2026-10-03T09:23:05Z",
        "status": "completed",
        "conclusion": "success",
    } | overrides


@pytest.mark.parametrize(
    ("now", "expected"),
    [
        (datetime(2026, 10, 3, 9, 0, tzinfo=UTC), datetime(2026, 10, 3, 9, 0, tzinfo=UTC)),
        (datetime(2026, 10, 3, 16, 30, tzinfo=UTC), datetime(2026, 10, 3, 9, 0, tzinfo=UTC)),
        (
            datetime(2026, 10, 3, 8, 59, 59, tzinfo=UTC),
            datetime(2026, 10, 2, 9, 0, tzinfo=UTC),
        ),
        (datetime(2026, 10, 1, 0, 0, tzinfo=UTC), datetime(2026, 9, 30, 9, 0, tzinfo=UTC)),
    ],
)
def test_window_starts_at_the_most_recent_0900_utc(now: datetime, expected: datetime) -> None:
    assert guard.window_start(now) == expected


@pytest.mark.parametrize(
    "overrides",
    [
        {},  # succeeded, or passed on rerun
        {"created_at": "2026-10-03T09:00:00Z"},
        {"status": "in_progress", "conclusion": None},
        {"status": "queued", "conclusion": None},
        {"status": "pending", "conclusion": None},
        {"status": "waiting", "conclusion": None},
        {"status": "requested", "conclusion": None},
    ],
)
def test_successful_or_active_dispatched_run_covers(overrides: dict) -> None:
    run = _run(**overrides)
    assert guard.covering_run([run], SINCE) == run


@pytest.mark.parametrize(
    "overrides",
    [
        {"conclusion": "failure"},
        {"conclusion": "cancelled"},
        {"conclusion": "timed_out"},
        {"status": None, "conclusion": None},
        {"status": "unknown", "conclusion": None},
        {"event": "schedule"},
        {"head_branch": "feat/other"},
        {"display_title": "Daily Season Load (season 2024)"},
        {"created_at": "2026-10-03T08:59:59Z"},
    ],
)
def test_other_runs_do_not_cover(overrides: dict) -> None:
    assert guard.covering_run([_run(**overrides)], SINCE) is None


def test_a_run_without_a_status_does_not_cover() -> None:
    run = _run(conclusion=None)
    del run["status"]

    assert guard.covering_run([run], SINCE) is None


def test_a_later_success_covers_despite_an_earlier_failure() -> None:
    runs = [_run(id=2, conclusion="failure"), _run(id=3)]
    assert guard.covering_run(runs, SINCE)["id"] == 3


@pytest.fixture
def actions_env(monkeypatch, tmp_path: pathlib.Path) -> pathlib.Path:
    output = tmp_path / "github-output"
    monkeypatch.setenv("GITHUB_API_URL", "https://api.example.test")
    monkeypatch.setenv("GITHUB_REPOSITORY", "example-owner/example-repo")
    monkeypatch.setenv("GITHUB_TOKEN", "test-token-value")
    monkeypatch.setenv("GITHUB_OUTPUT", str(output))

    class FrozenDatetime(datetime):
        @classmethod
        def now(cls, tz=None):
            return datetime(2026, 10, 3, 16, 0, tzinfo=UTC)

    monkeypatch.setattr(guard, "datetime", FrozenDatetime)
    return output


def _respond(monkeypatch, body: str) -> list:
    requests = []

    def urlopen(request, timeout):
        requests.append((request, timeout))
        return io.BytesIO(body.encode())

    monkeypatch.setattr(guard.urllib.request, "urlopen", urlopen)
    return requests


def test_main_skips_after_one_request(monkeypatch, actions_env, capsys) -> None:
    requests = _respond(
        monkeypatch,
        '{"workflow_runs": [{"id": 7, "event": "workflow_dispatch", "head_branch": "main",'
        ' "display_title": "Daily Season Load", "created_at": "2026-10-03T09:23:05Z",'
        ' "status": "completed", "conclusion": "success"}]}',
    )

    guard.main()

    assert actions_env.read_text() == "skip=true\n"
    [(request, timeout)] = requests
    assert request.full_url == (
        "https://api.example.test/repos/example-owner/example-repo/actions/workflows/"
        "daily-load.yml/runs?event=workflow_dispatch&branch=main&per_page=30"
    )
    assert request.get_method() == "GET"
    assert request.get_header("Authorization") == "Bearer test-token-value"
    assert timeout == 30
    assert "test-token-value" not in capsys.readouterr().out


def test_main_loads_and_warns_when_nothing_was_dispatched(monkeypatch, actions_env, capsys) -> None:
    _respond(monkeypatch, '{"workflow_runs": []}')

    guard.main()

    assert actions_env.read_text() == "skip=false\n"
    assert "external scheduler may be down" in capsys.readouterr().out


def test_main_warns_when_only_a_backfill_was_dispatched(monkeypatch, actions_env, capsys) -> None:
    _respond(
        monkeypatch,
        '{"workflow_runs": [{"id": 8, "event": "workflow_dispatch", "head_branch": "main",'
        ' "display_title": "Daily Season Load (season 2024)",'
        ' "created_at": "2026-10-03T09:23:05Z",'
        ' "status": "completed", "conclusion": "success"}]}',
    )

    guard.main()

    assert actions_env.read_text() == "skip=false\n"
    assert "external scheduler may be down" in capsys.readouterr().out


@pytest.mark.parametrize(
    "body",
    [
        "not json",
        '{"message": "Resource not accessible by integration"}',
        '{"workflow_runs": [{"event": "workflow_dispatch", "head_branch": "main",'
        ' "display_title": "Daily Season Load"}]}',
    ],
)
def test_main_fails_open_on_a_bad_response(monkeypatch, actions_env, capsys, body: str) -> None:
    _respond(monkeypatch, body)

    guard.main()

    assert actions_env.read_text() == "skip=false\n"
    assert "::warning::Guard check failed" in capsys.readouterr().out


def test_main_fails_open_when_the_request_raises(monkeypatch, actions_env) -> None:
    def urlopen(request, timeout):
        raise OSError("connection refused")

    monkeypatch.setattr(guard.urllib.request, "urlopen", urlopen)

    guard.main()

    assert actions_env.read_text() == "skip=false\n"


def test_main_fails_open_without_a_token(monkeypatch, actions_env) -> None:
    monkeypatch.delenv("GITHUB_TOKEN")

    guard.main()

    assert actions_env.read_text() == "skip=false\n"


def _workflow() -> dict:
    return yaml.safe_load(WORKFLOW.read_text())


def test_guard_job_only_checks_on_a_first_attempt_cron_run() -> None:
    job = _workflow()["jobs"]["guard"]

    # A job-level `if` would skip flat_files, verify and recaps on dispatched
    # runs through their implicit success() check.
    assert "if" not in job
    assert job["permissions"] == {"actions": "read", "contents": "read"}
    assert job["outputs"] == {"skip": "${{ steps.check.outputs.skip }}"}
    for step in job["steps"]:
        assert step["if"] == "github.event_name == 'schedule' && github.run_attempt == '1'"
        assert step["continue-on-error"] is True
    assert job["steps"][-1]["run"] == "python3 scripts/daily_load_guard.py"


def test_load_runs_unless_the_guard_says_skip() -> None:
    load = _workflow()["jobs"]["load"]

    assert load["needs"] == "guard"
    assert load["if"] == "${{ !cancelled() && needs.guard.outputs.skip != 'true' }}"


def test_run_name_matches_the_title_the_guard_looks_for() -> None:
    match = re.fullmatch(
        r"\$\{\{ inputs\.season && format\('(.+) \(season \{0\}\)', inputs\.season\) "
        r"\|\| '(.+)' \}\}",
        _workflow()["run-name"],
    )

    assert match is not None
    assert match.groups() == (guard.DAILY_TITLE, guard.DAILY_TITLE)
    assert guard.WORKFLOW_FILE == WORKFLOW.name
