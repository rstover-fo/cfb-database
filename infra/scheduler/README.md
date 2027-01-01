# Daily load scheduler

GitHub's `schedule` event can start hours late. This Cloudflare Worker sends one
`workflow_dispatch` request for `daily-load.yml` on `main` every day at 09:23
UTC. It has only a scheduled handler, so there is no public endpoint.

The GitHub cron in `daily-load.yml` stays as the fallback.

## How the fallback behaves

On a cron run, the workflow's `guard` job (`scripts/daily_load_guard.py`) skips
the load when a dispatched daily load created since the most recent 09:00 UTC
has succeeded or is still queued or running.

| Case | Cron run |
|---|---|
| Dispatched run succeeded, or passed on a rerun | Skips |
| Dispatched run failed or was cancelled | Loads |
| Manual run on `main` with no `season` (any `recap_limit`) | Counts as the daily load |
| Manual run with a `season`, or from another branch | Does not count |
| "Re-run all jobs" on a skipped cron run | Loads |
| GitHub API error or missing permission | Loads |
| `guard` loses its runner | `load` runs, later jobs skip, and the run is red |

The Worker does not check for an existing run, because the workflow's
concurrency group already serializes them. It does not retry either: a timeout
can hide a dispatch that worked, and a retry would pay for a second load.

## Limits

- Any red dispatched run, including one where only `recaps` failed, causes a
  second full load from the cron. In season that is up to about 2,430 more CFBD
  calls.
- An expired token shows only in the Worker's logs and as a "scheduler may be
  down" warning on the fallback run.
- If the cron run skips because a dispatched run is still queued behind it, and
  that run then fails, nothing loads again until the next day.
- If the cron run's guard runs before the dispatch arrives, both loads run, one
  after the other.
- A dispatched run still waits behind a backfill or historical refresh.
- The concurrency group uses `queue: max`, so a cron run that arrives while
  another run is pending joins the queue without replacing it, and its `guard`
  checks only when its turn comes.
- The token's Actions write permission also allows starting this repository's
  other workflows, including `deploy-schema.yml`. GitHub has no per-workflow
  limit.

## Activate

**Merge to `main` first.** Otherwise the Worker and the unguarded cron each run
a full load. Wait for one fully green daily run as well, because a failing load
runs twice once the Worker is active.

1. In GitHub, under Settings → Developer settings, create a fine-grained token:
   - Resource owner: `rstover-fo`. Repository access: only `cfb-database`.
   - Permission: Actions, read and write. Metadata read is added automatically.
   - Set an expiry, and a reminder to rotate it.
2. Deploy. The output should list `23 9 * * *`.
   ```bash
   cd infra/scheduler
   pnpm dlx wrangler@4 login
   pnpm dlx wrangler@4 deploy
   ```
3. Set the secret, pasting the token at the prompt:
   ```bash
   pnpm dlx wrangler@4 secret put GITHUB_DISPATCH_TOKEN
   ```
4. After the next 09:23 UTC, check for a `workflow_dispatch` run created within
   a few minutes, and for `HTTP 204` in the Worker's logs:
   ```bash
   gh run list --repo rstover-fo/cfb-database --workflow daily-load.yml --limit 5
   ```
5. Later that day, after the dispatched run succeeded, the `schedule` run should
   show `load` and the jobs after it as skipped.

There is no harmless end-to-end test: every successful dispatch starts a real
production load.

## Rotate the token

Create a new token, repeat step 3, then revoke the old one.

## Turn off

```bash
cd infra/scheduler
pnpm dlx wrangler@4 delete
```

The GitHub cron then does the full load again.

## Test

```bash
node --test infra/scheduler/worker.test.mjs
```
