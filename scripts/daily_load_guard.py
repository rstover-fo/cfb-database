#!/usr/bin/env python3
"""Let the fallback cron run of daily-load.yml skip a load that is already covered.

An external scheduler (infra/scheduler/) dispatches the daily load; the GitHub
cron stays as the fallback. The workflow's `guard` job runs this on schedule
events only and writes `skip=true` to GITHUB_OUTPUT when a dispatched daily
load has already succeeded, or is still queued or running, since the most recent
09:00 UTC. Any error writes `skip=false`: a duplicate load costs API calls,
while a wrong skip loses the day.

Standard library only, so the guard job needs no dependency install.

Environment (the runner sets all but GITHUB_TOKEN): GITHUB_API_URL,
GITHUB_REPOSITORY, GITHUB_TOKEN (needs actions: read), GITHUB_OUTPUT.
"""

import json
import os
import urllib.parse
import urllib.request
from datetime import UTC, datetime, timedelta

WORKFLOW_FILE = "daily-load.yml"
BRANCH = "main"
# daily-load.yml's run-name for a dispatch with no `season` input. The runs API
# does not return dispatch inputs, so the title is how a backfill is told apart.
DAILY_TITLE = "Daily Season Load"
# Not midnight: a 02:00 UTC manual run can precede the end of late games.
WINDOW_START_HOUR_UTC = 9
# An allowlist, so a missing or unrecognized status loads instead of skipping.
ACTIVE_STATUSES = frozenset({"queued", "in_progress", "pending", "waiting", "requested"})


def window_start(now: datetime) -> datetime:
    """The most recent 09:00 UTC at or before `now`."""
    start = now.astimezone(UTC).replace(
        hour=WINDOW_START_HOUR_UTC, minute=0, second=0, microsecond=0
    )
    return start if start <= now else start - timedelta(days=1)


def _is_daily_dispatch(run: dict, since: datetime) -> bool:
    """Whether `run` is a dispatched daily load (not a backfill) created since `since`."""
    return (
        run.get("event") == "workflow_dispatch"
        and run.get("head_branch") == BRANCH
        and run.get("display_title") == DAILY_TITLE
        and datetime.fromisoformat(run["created_at"]) >= since
    )


def covering_run(runs: list[dict], since: datetime) -> dict | None:
    """The first run that makes another daily load unnecessary, or None."""
    for run in runs:
        if _is_daily_dispatch(run, since) and (
            run.get("status") in ACTIVE_STATUSES or run.get("conclusion") == "success"
        ):
            return run
    return None


def fetch_dispatched_runs(api_url: str, repository: str, token: str) -> list[dict]:
    """Newest-first workflow_dispatch runs of the daily load on main (one GET)."""
    query = urllib.parse.urlencode({"event": "workflow_dispatch", "branch": BRANCH, "per_page": 30})
    request = urllib.request.Request(
        f"{api_url}/repos/{repository}/actions/workflows/{WORKFLOW_FILE}/runs?{query}",
        headers={
            "Authorization": f"Bearer {token}",
            "Accept": "application/vnd.github+json",
            "X-GitHub-Api-Version": "2022-11-28",
            "User-Agent": "daily-load-guard",
        },
    )
    with urllib.request.urlopen(request, timeout=30) as response:
        return json.load(response)["workflow_runs"]


def should_skip() -> bool:
    """Whether a dispatched run covers the current window. Never raises."""
    try:
        since = window_start(datetime.now(UTC))
        runs = fetch_dispatched_runs(
            os.environ["GITHUB_API_URL"],
            os.environ["GITHUB_REPOSITORY"],
            os.environ["GITHUB_TOKEN"],
        )
        run = covering_run(runs, since)
        if run is not None:
            print(
                f"Skipping: dispatched run {run.get('id')} "
                f"(status={run.get('status')}, conclusion={run.get('conclusion')}) "
                f"covers the window since {since.isoformat()}"
            )
            return True
        print(f"No dispatched run covers the window since {since.isoformat()}; loading")
        if not any(_is_daily_dispatch(r, since) for r in runs):
            print(
                "::warning::No dispatched daily load since "
                f"{since.isoformat()}; the external scheduler may be down"
            )
    except Exception as exc:
        print(f"::warning::Guard check failed, loading anyway: {type(exc).__name__}: {exc}")
    return False


def main() -> None:
    skip = should_skip()
    with open(os.environ["GITHUB_OUTPUT"], "a") as fh:
        fh.write(f"skip={'true' if skip else 'false'}\n")


if __name__ == "__main__":
    main()
