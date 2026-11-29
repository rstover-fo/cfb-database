# Warehouse operations and historical context

Use this document for operations and incident investigation. `AGENTS.md` is the
working agreement; this file is not a checklist to read before every edit.

## Architecture and sources of truth

The warehouse ingests CFBD API and flat-file data through `src/pipelines/` into
Supabase Postgres. `src/schemas/` contains domain tables, the private scouting
schema, analytics/marts, and the API/public consumer surfaces. dlt nested tables
use `_dlt_id`, `_dlt_parent_id`, and `_dlt_list_idx`; preserve their actual grains.

- Consumer behavior and ownership: `docs/SCHEMA_CONTRACT.md`.
- Endpoint-to-source mappings: `docs/pipeline-manifest.md`.
- Provider parameters and availability: `docs/cfbd-api-endpoints.md`.
- Pipeline patterns: the shared dlt/CFBD skills.
- As-of feature/model methodology: `docs/modeling-contract.md` and its design doc.
- Current schedules and command arguments: `.github/workflows/` and each script's
  CLI. Verify changing facts there rather than carrying counts in agent prompts.

## Operational entry points

These commands operate on an explicitly selected, authorized warehouse; use
`scripts/setup_dev.sh` for dependency installation without database work.

| Operation | Entry point |
|---|---|
| Inspect a season load plan and estimate | `scripts/load_season.py --dry-run` |
| Season ingestion | `scripts/load_season.py --weekly` (explicit `--season` for backfills) |
| Post-load verification | `scripts/verify_load.py` |
| Inspect / maintain plays partitions | `scripts/maintain_play_partitions.py` (read-only); `--apply` creates missing partitions |
| Inspect / repair plays index ownership | `scripts/maintain_play_indexes.py` (read-only); explicit `--apply --index <name>` for a maintenance window |
| Refresh existing marts | `scripts/refresh_marts.py` |
| Apply definitions / migrations | [Atomic mart releases](mart-releases.md); `scripts/run_migrations.py` for explicit non-mart migrations |
| One-off SQL application | `scripts/run_migrations.py --file <path>`; follow that file's application contract |
| Flat-file ingestion | `scripts/load_flat_files.py --due` |
| Check upstream preseason availability | `scripts/probe_offseason_availability.py` |
| Compare production with the managed build | `.github/workflows/catalog-drift.yml` (read-only; see [Catalog drift check](#catalog-drift-check)) |

Read relevant workflow/CLI options before execution. Direct application is a
separate action from preparing SQL. The session pooler is used by warehouse jobs;
transaction pooling does not accept all startup/session options these jobs use.
Secrets belong in ignored config or the host's credential mechanism, never docs.
The request budget is configured in `.dlt/config.toml`; historical estimates do
not establish the cost of today's source/resource selection.

## Catalog drift check

`.github/workflows/catalog-drift.yml` runs daily and on dispatch. It bootstraps
a disposable Postgres from `src/schemas/warehouse-manifest.json`, then
`scripts/check_catalog_drift.py` reads that catalog and production's and
reports where they differ. Production is read in read-only transactions.

Compared, for the project schemas and the `warehouse_*` schemas: relations,
their columns and column order, view and materialized-view definitions,
functions, indexes, constraints, triggers, event triggers that call a function
in those schemas, enums, extensions installed in those schemas, row-level
security, policies, owners, grants, and default privileges (schema-scoped and
global).

Each difference lands in one class:

| Class | Meaning | Fails an enforced run |
|---|---|---|
| Added by dlt | See below | No |
| Accepted | Listed in `src/schemas/drift-accepted.json` with a reason | No |
| Drift | Anything else | Yes |

"Added by dlt" is deliberately narrow. A table is dlt's when it has a NOT NULL
`_dlt_id`, or is one of dlt's three state tables (`_dlt_loads`, `_dlt_version`,
`_dlt_pipeline_state`), in a schema where the managed build already has such
tables. Two additions qualify:

- On a dlt table both sides have: a nullable column without a default, of a
  type dlt already uses somewhere in the managed build.
- A new dlt table that is a plain table or a list partition of a dlt table,
  carries only columns, indexes and constraints, has columns of those types
  with no modifier but NOT NULL (a partition may also repeat its parent's
  columns exactly), and whose owner, grants and options equal those of a dlt
  table in the same schema of the managed build.

A view over a raw table, a `CREATE TABLE AS` copy, a column with a default or
of a new type, an unlogged table, a default partition, and a dlt-made table
later granted to another role are all drift. Three manual changes cannot be
told apart from dlt's and are not detected: a nullable default-less column of
a known type added to a dlt table; a table that imitates a dlt table in every
respect above; and an index or constraint added to a table that exists only in
production.

A relation missing from production is one line with all its facts folded into
a digest. A relation found only in production is one line with its columns,
indexes, constraints, triggers and definition folded in; its access facts stay
separate. The digest is part of the fingerprint, so an accepted extra table
that later gains a column is drift again.

Enforcement is the `"enforce"` field of `src/schemas/drift-accepted.json`; the
file must exist and must state it. It has been `true` since a production run
confirmed the accepted list with no drift and no stale entry (2026-11-11);
with `false` the check only reports and exits 0. An enforced run fails on
drift and
on any accepted entry that no longer applies, so stale entries have to be
removed. To accept differences, take `proposed-accepted.json` from the run's
artifact, replace each `TODO` reason with why the difference is acceptable
(the file is rejected while any remain), and commit it as
`src/schemas/drift-accepted.json`. Entries match by fingerprint, and a run
fails if an entry's kind, key or status is not what its fingerprint identifies.

The repository is public, so the run log and artifact are too. By default:

- Differences in grants, owners, policies, default privileges and relation
  options are only counted per schema and kind. No object, role, privilege or
  fingerprint is published, and they are left out of `proposed-accepted.json`.
  They still fail an enforced run. The counts themselves can hint at how many
  roles reach a lone new relation.
- Production's deparsed SQL (function bodies, view definitions, index,
  constraint and trigger definitions, and any column with a default) is
  replaced by its length and digest, because it could embed a literal this
  repository has never contained, such as a token in a trigger argument.

Seeing either, or accepting an access difference, takes a dispatch with
`include_sensitive_details`, which publishes them for that run. The private
alternative is to read production's catalog directly, reproduce the objects on
a local managed build, and run the check with details there; the fingerprints
are the same when the facts are. Either way, an accepted access entry is
public in the accepted file from then on.

Limits:

- The expected side is the baseline plus the ledger. A definition applied to
  production with `run_migrations.py --file` or a mart release shows as drift
  until the manifest reproduces it. A definition file outside the manifest that
  is edited here but never deployed is not detected at all.
- A view restored from the baseline can deparse differently from the same
  view created from its original SQL: pg_dump's output casts each element of
  an `IN` list on a varchar column and names unaliased constant columns. These
  are accepted with a reason; they are not differences in behavior.
- Not compared: `*_staging` schemas, comments, sequence settings, column
  collation and storage, extension versions, domains and composite types,
  event triggers that call a function outside these schemas, Supabase platform
  schemas, and other applications' schemas.
- Appended or missing columns are reported individually and are not a change
  of column order; only reordering the columns both sides share is.
- The catalog is read from one snapshot that takes no lock on any user
  relation. View definitions are read afterwards in one statement that briefly
  share-locks each view and the relations it reads. It waits up to five
  seconds for each lock, and the run retries twice before failing.
- A run that overlaps a deploy can report a half-applied state, or fail if a
  view is dropped mid-read; rerun it.

## Materialized view refresh safeguards

`scripts/refresh_marts.py` sets session `statement_timeout` and `lock_timeout`
after it connects. The defaults are 2700 seconds and 300 seconds. Pass
`--statement-timeout-seconds` and `--lock-timeout-seconds` to change them.
The session pooler ignores startup options, so a startup `statement_timeout`
does not apply on this connection. The script sets both limits on the live
session with `set_config`. `get_db_url()` still appends `statement_timeout=0`
because other scripts import it. These session settings override that option
for this script. A bad plan or a blocked lock ends with a timeout error at
the configured limit.

Killing the GitHub Actions runner does not cancel the server-side
`REFRESH MATERIALIZED VIEW`. The statement keeps running until it fails or
finishes. Postgres then rolls that statement back. `refresh_marts.py` cancels
its own in-flight statement when it receives SIGTERM or SIGINT. Before
refreshing, it logs other sessions whose current query matches
`REFRESH MATERIALIZED VIEW`. The script does not terminate those sessions.

The operator can make the server notice a dead client during a statement:

```sql
ALTER ROLE postgres SET client_connection_check_interval = '10s';
```

The operator applies that setting on the database. This repository does not
apply it, and it has not been applied.

## Player game EPA staged build

Daily run #138 (2026-11-29) failed because `marts.player_game_epa` computed
the current season live inside one `REFRESH` statement, which no longer
finished inside the 2700-second limit and blocked `marts.player_season_epa`.
The fix moves that computation out of the matview. Raising the timeout is not
the remedy.

Policy:

- Every season lives in `analytics.player_game_epa_build`. Seasons 2014-2025
  were built once by `migrations/022_player_epa_staged_build.sql`.
- `src/pipelines/player_game_epa_build.py` maintains the current season
  (`get_current_season()`) on every mart refresh. It recomputes the whole
  season, a batch of 100 games per transaction (`DELETE` then `INSERT`), so
  upstream corrections to earlier weeks propagate and games removed from
  `stats.play_stats` are deleted. It then runs `ANALYZE` on the staging table.
- Each run records a receipt in `analytics.player_game_epa_build_seasons`
  (one row per season). Before the first batch it sets `started_at` and clears
  `completed_at`. It sets `completed_at` only after every batch, the final
  `ANALYZE` and the budget check succeed and no termination signal arrived.
  An interrupted run therefore leaves `completed_at` NULL even though its
  first batches committed. The maintainer creates the table on its first run.
- `scripts/refresh_marts.py` runs the maintainer after `marts.play_epa` and
  immediately before `marts.player_game_epa`, for every caller (daily load,
  backfill finalize, manual refresh). A `--views` list without
  `marts.player_game_epa` does not run it. `--changed` with one of the
  maintainer's inputs (`core.plays` or another ancestor of `marts.play_epa`,
  `marts.play_epa`, or `stats.play_stats`) also plans `marts.player_game_epa`
  and its descendants, because the maintainer will rewrite the staging table.
  The SQL registry still lists only the staging table as that view's input. If `marts.play_epa` failed, the
  maintainer does not run. If the maintainer fails, `marts.player_game_epa`
  counts as failed and `marts.player_season_epa` is blocked; the mart is never
  refreshed from partly maintained staging.
- Tripwires: each batch runs under a transaction-local 300-second
  `statement_timeout`, and the maintainer fails when its total passes 900
  seconds. The final `ANALYZE` and the receipt update run under a local
  timeout of whatever is left of the 900 seconds (at most 300), and the total
  is checked again after them, so a slow `ANALYZE` fails the run instead of
  running on under the 2700-second session limit. A failed `ANALYZE` within
  the budget is only a warning. The batch failures name the batch and game range.
  Expected: maintainer total and the `marts.player_game_epa` refresh each at
  most 600 seconds. A run over that is a finding to investigate, not a reason
  to raise either limit.
- After the matview redefinition (below) is released, `marts.player_game_epa`
  is a plain read of the staging table with no season literal, so nothing is
  bumped each year.

Manual fold or repair of one season (writes to the selected database):

```bash
python -m src.pipelines.player_game_epa_build --season 2026 --dry-run   # prints the plan and SQL
python -m src.pipelines.player_game_epa_build --season 2026
```

Until the redefinition is released, the old matview keeps its `season <= 2025`
history arm and live `season >= 2026` arm. It ignores staged 2026 rows, so
the maintainer can run before the release without double counting, but the
old live arm still runs, and can still time out, at every refresh.

The redefinition is prepared as the mart release
`deploys/mart-releases/player-game-epa.json` (011 and 012, with
`public.get_player_game_log` declared as a consumer). The 011 guard refuses to
release unless every season in `stats.play_stats` has staged rows and either
a completed receipt or, with no receipt, lies in 2014-2025 (built atomically
by migration 022). Staged rows alone do not prove a complete season, because
the maintainer commits batch by batch. If the guard names a season, run the
manual fold for it to completion and rerun the release. How the
managed build used by the [catalog drift check](#catalog-drift-check) should
reproduce a released mart definition is not yet decided; see the open question
in the PR that introduced this section.

## `advanced_team_stats` soft skip (daily load)

Daily run #138 also lost the whole `stats` source, `play_stats` included,
when `/stats/season/advanced` answered 502/504 after the client's transient
retries. That one resource now skips the year on HTTP 502, 503 or 504, or on a
read timeout, after retries. It logs a warning, the `load_season` summary
prints a `[WARN] advanced_team_stats <year> ...` line, and the GitHub step
summary gets an "advanced_team_stats year(s) skipped" section. The `stats`
unit stays `ok`, and the table keeps the previous rows (merge on
`(season, team)`) until the next good run. The statuses are
`ADVANCED_TEAM_STATS_SOFT_STATUS` in `src/pipelines/sources/stats.py`.

`stats` stays critical: 400, 401/403, 500, rate-limit exhaustion, an open
quota circuit, the local request budget and connect errors still fail the
resource, and any `play_stats` failure still fails the run, with or without
`--tolerate-aggregate-timeouts`. Nothing fails the run if this endpoint stays
down for many days; only the warning repeats. Readers are
`scripts/build_features.py` and `scripts/screen_preseason_features.py`, which
use the prior season's row, so a stale current-season day does not change
them.

## Workflow refresh dependencies (F10)

The daily workflow runs load/compute, calls the reusable flat-file workflow,
then verifies the combined result. Recaps wait for verification. The flat-file
workflow remains manually dispatchable, but its former independent 11:00 UTC
schedule is removed. A completed import step refreshes `marts.epa_crossvalidation`
even after partial failure, while preserving the failed job status; cancellation
and setup failures skip the refresh. Hash-skips and empty due plans also trigger
refresh, allowing a failed refresh to be
retried without reloading unchanged files.

The final daily refresh includes crossvalidation after `marts.team_adjusted_epa`.
The `pipeline_run` coach-tenure backfill refreshes `marts.coach_tenures` after
loading; `metrics_ppa_predicted` still has no mart refresh. Direct script calls
do not acquire these workflow dependencies automatically. See the
[F10 plan](plans/2026-09-08-f10-workflow-dependencies.md) for scope and verification
limits; historical schedule descriptions later in this document predate F10.

## Receipt-backed freshness (prepared)

Migration 069 adds `public.get_asset_freshness()` for the two controlled house
Elo assets. It reports publication age at query time, current generation,
recorded dependency status and separate failure diagnostics. Initial cadence
policy and full upstream freshness remain unknown; `core.games` has no receipt.
`verify_load.py` checks this surface when installed and warns when the optional
receipts or policy are absent. Existing maintenance-based freshness checks and
the six-column `get_data_freshness()` consumer RPC remain compatible.
See the [evidence meanings and rollout limits](plans/2026-09-09-f19-receipt-freshness.md)
before interpreting either surface as a source-freshness guarantee.

Migration 073 adds `public.get_source_freshness(p_season bigint)` and an additive
SDV check in `verify_load.py`. It reports all four enrolled sources for the
requested season, including absent or invalid current evidence and separate
latest-failure diagnostics. Publication intervals are explicitly configured per
source/season; missing thresholds remain unknown. The verifier warns for
unrecorded optional sources or undeclared policy, and fails malformed evidence.
See the [SDV response contract, strict-mode grading and rollout limits](plans/2026-09-09-step7-sdv-source-freshness.md).

## Generation-enforced refresh (prepared)

After migration 070 and a separately authorized role/cadence rollout, use
`python scripts/refresh_marts.py --views marts.house_elo_game --require-receipts`
for atomic refresh and receipt publication at the house Elo source boundary.
The source must have complete, current, non-stale receipt evidence and a
successful latest attempt. Unsupported/mixed plans fail before execution; dry
runs remain offline. This mode uses an ordinary refresh and blocks mart reads
until commit. Existing refresh commands do not opt in automatically.
See the [F11 protocol and recovery limits](plans/2026-09-09-f11-generation-enforcement.md).

## Source receipt publication (prepared)

After migration 071 and a separate runtime-permission rollout,
`python scripts/load_flat_files.py --source sdv_ratings_weekly --season 2025 --require-receipts`
stages the complete season file and atomically replaces that season with its
receipt. Add `--dry-run` for an offline plan. This opt-in mode reparses unchanged
bytes, rejects mixed source plans, and does not fall back to an older season.
Missing files are deferred with a nonzero exit; empty or incomplete files cannot
advance the current pointer. It does not refresh the crossvalidation mart or
extend the public freshness RPC. See the
[source contract and recovery limits](plans/2026-09-09-step7-sdv-ratings-publication.md).

Migration 072 extends this opt-in mode to `sdv_fpi_weekly`, `sdv_team_xwalk` and
`sdv_game_xwalk`. Repeat `--source` to select several enrolled sources for one
explicit season. Each commits independently; a source failure reports receipt
IDs, permits the remaining sources to run and makes the overall exit nonzero.
Crosswalk local files use a caller-declared season because they have no in-file
season field. See the [batch scope and verification](plans/2026-09-09-step7-sdv-source-batch.md).

## Plays partition rollover (F08)

`run_plays_pipeline()` performs catalog preflight before constructing the source
or fetching plays. It validates `core.plays` as `LIST (season)`, each child's
attachment and single-season bound, and conflicting partition names. On an
authorized ingestion run it creates missing partitions for the requested years
and the current calendar year plus one following year, in a separate atomic
transaction before dlt starts loading. Maintenance uses bounded lock waits;
catalog inconsistencies fail the load rather than being silently repaired.

Preview a target's catalog with
`.venv/bin/python scripts/maintain_play_partitions.py`; use `--apply` only for an
authorized target. An explicit historical `--years 2004` includes that partition
in the required set. Existing historical partitions remain in place, so late
records continue to route by their requested season; this does not change
provider correction or re-fetch policy. Years before 2004 or beyond the next
calendar year are rejected. No default partition is added, so NULL or unsupported
season values cannot silently accumulate in catch-all storage. The parent must
already be partitioned; this command does not replay the old table-swap migration.

Historical source ranges keep fixed coverage starts and resolve their upper end
to the calendar year on each lookup. This includes preseason data before August;
incremental selection retains the existing August season boundary. Post-load
verification checks catalog attachment/bounds and required horizon coverage.

Read-only production inspection on 2026-09-08 found `core.plays` partitioned by
`LIST (season)` with exactly 23 correctly attached, single-season partitions,
`core.plays_y2004` through `core.plays_y2026`, and no detached names matching that
pattern. The 2027 partition is absent. F08 development did not apply production
DDL; the first authorized maintenance or ingestion run must provision it.

Validation on disposable PostgreSQL 17 passed rollover and historical-row
routing, inherited partition-index creation, idempotence, rejection of catalog
drift, and rollback after the first of two partition creations succeeds. The
partition tests run in the CI PostgreSQL job. This verifies executed SQL and
loader preflight ordering with fakes; it does not represent a live CFBD/dlt
end-to-end load or a production deployment.

## Plays index ownership (F09)

The historical plays table swap could leave expected index names on `plays_old`.
The current production catalog is already correct: read-only inspection on
2026-09-08 found no old table and nine valid index families covering all 23
partitions. See [the F09 evidence and scope](plans/2026-09-08-f09-plays-index-ownership.md)
for definitions, executed query plans, and measurement limits.

The plays runner now validates the `plays_dlt_id_unique` family after partition
maintenance and before fetching data, on the same destination as dlt. Missing,
misowned, structurally different, or incompletely attached identity indexes fail
the load. This read-only check does not rebuild indexes during ingestion.

To inspect all nine reviewed index families on an explicitly selected target:

```bash
WAREHOUSE_DB_URL='<authorized PostgreSQL URL>' \
  .venv/bin/python scripts/maintain_play_indexes.py
```

For an affected warehouse, select each justified index explicitly:

```bash
WAREHOUSE_DB_URL='<authorized PostgreSQL URL>' \
  .venv/bin/python scripts/maintain_play_indexes.py \
  --apply --index plays_dlt_id_unique --index idx_plays_game_id
```

The command reads `WAREHOUSE_DB_URL` (or an explicit `--db-url`), not implicit dlt
credentials. Inspection is read-only and returns a nonzero exit status for
invalid selected state. Repair requires an idle dedicated connection and runs
in one transaction with a 10-second lock timeout and 30-minute statement timeout.
**Schedule repair for an authorized maintenance window:** ordinary parent index
builds block writes while they run; this command does not claim concurrent online
creation. It validates every selected repair first, renames recognized old-heap
indexes to `plays_old_<index_name>`, creates missing selected parent indexes and
their child indexes, and verifies the result before committing. Repeating a
completed repair is a no-op. Any failure rolls back the selected batch.

Unexpected targets or definitions, existing rename targets, equivalent differently
named parent indexes, and invalid or incomplete index trees require separate investigation.
The command does not drop old storage, alter consumer grants, recreate obsolete
historical indexes, or choose which optional indexes are worth their write cost.

## Box-score and roster request failures

The `/games/teams`, `/games/players`, and `/roster` loaders stop their resource
when a request fails after the shared client's retries. A successful empty list
is `expected_no_data`; HTTP errors (including 400/404), invalid JSON, invalid
record lists, missing provider IDs, and local budget exhaustion are failures.
These resources do not add a second retry loop.

Each request logs a receipt with its endpoint, season/week or team/season,
outcome, and fetched row count when available. A failure reports `succeeded`,
`expected_no_data`, `failed`, and `deferred` request counts. `deferred` means
requests left unattempted when this resource invocation stops. These are fetch
outcomes for one invocation, not counts of committed rows or the entire job;
weekly/year-batch loads may already have completed earlier invocations.

`load_season()` retains this context in the failed source's `request_failure`
summary field even when dlt wraps the original error. The summary's `http_status`
is the response code for `HTTPStatusError`, or `null` for other error types.
Rate-limit exhaustion and circuit-open failures retain their distinct `error_type`.
Both season and pipeline CLIs exit nonzero on source failure. An all-source run
can continue independent sources, but its final status remains failed. Existing
mart-refresh policy is
unchanged; a failed load does not establish downstream freshness.

Inspect the failed request and earlier load results before selecting a retry
scope. Existing rows and an older successful run do not prove completeness.
Historical gap detection and correction-aware backfills require separate work.

## Weekly EPA for scheduled games

If all earlier qualifying plays have the same home-offense indicator (including
neutral-site-only openings), the weekly builder logs and omits those fits:
HFA is unidentifiable. Consumers keep their prior-season/NULL fallback until
both indicator values occur in strictly earlier plays. Rebuilds remove stale
snapshots when corrected inputs lose that variation.

`compute_adjusted_epa_week.py` takes its target weeks from `core.games`, including
unplayed games. Each entering-week W snapshot uses available qualifying plays
strictly before W, with postseason encoded as week + 100. A missing play in W
no longer prevents W's snapshot. Sparse schedule gaps do not create artificial
weeks; targets with the same input state reuse the ridge solution.

The daily workflow runs this builder before `build_features.py` and
`score_fitted.py`. Keep that ordering for an authorized manual rebuild. Rebuilding
a season replaces its weekly snapshots, so corrections to earlier plays reach
later boundaries. A future snapshot can include only part of an earlier week
during a midweek run; its existence does not certify ingestion completeness.
Features still require 150 offensive plays before selecting weekly EPA, then
fall back to the labeled prior-season fit or NULL. Teams absent from the
season's play data retain that fallback behavior.

After rollout, verify representative staging and feature rows at an upcoming
week, compare their play counts and coefficients with strictly earlier plays,
and check `adj_epa_source` before interpreting prediction changes. The printed
full-season correlation is informational and cannot establish temporal safety
or coverage. Historical repairs and prediction regeneration need separately
scoped runs; a code merge alone does not refresh stored outputs. The live blend
path using full-season EPA remains separate from the weekly feature and
as-of-backfill consumers covered here.

## Season closure and fit eligibility

`src/pipelines/season_lifecycle.py` owns finished-season decisions for loader
skips, player overviews, and automatic refits. Closure requires a sufficiently
populated regular/postseason schedule, the calendar floor, complete scored
results with known dates, and no future or unresolved contests. The former 99%
tolerance is removed. Unknown or old unresolved records stay open until
reconciled; only reviewed cancellation IDs are terminal without results.

The unattended finalized-season path still fetches `/games` with a schedule-only
load. Explicit `--season`, `--sources`, and `--no-skip-final` requests retain full
loading behavior. A newly discovered unfinished game reopens the next lifecycle
assessment; expensive sources skipped earlier in that run resume on the next
unattended run, or immediately through an explicit source load.

Upcoming fitted predictions select a fit strictly earlier than each pending
season and no later than the shared contiguous closed training frontier.
Missing eligible fits fail before writes. Every pending season must separately
meet the 90% feature/scoring coverage threshold before any upcoming write.
The post-load verifier applies the same canonical pending population and
per-season threshold.
Backfills still require exactly the previous-season vintage. The reviewed event
crosswalk in `src/pipelines/game_identity.py` excludes known superseded originals
from modeled inputs while preserving raw data. The projection schedule also
requires a matching replacement. Do not infer cancellations from age, 0–0
scores, missing provider rows, or matching team names.

See [F03 plan](plans/2026-09-06-f03-season-lifecycle.md) for acceptance and rollout
limits. No existing materialization or stored prediction is repaired merely by
merging these query changes.

## Season outlook schedule drift

`api.season_outlook.games_scheduled` belongs to the saved projection snapshot;
it need not equal today's mutable `core.games` count. CI tests the producer's
regular-season filter using fixed PostgreSQL CTE fixtures and separately warns
on current-schedule drift. A drift warning needs an operational investigation:
inspect the affected teams' schedule corrections, projection `computed_at`,
and the last daily simulation step. Rebuild projections only for an authorized
target after confirming the inputs. Passing the producer test does not establish
that stored projections are fresh.

## Incident notes preserved from CLAUDE.md on 2026-09-04

The following is a dated account of previous fixes and the behavior believed to
exist when it was written. Dates, counts, costs, timings, and completion claims
are historical evidence, not current guarantees. Verify the relevant execution
path and current audit findings before relying on a statement below.

### Daily Automation

`.github/workflows/daily-load.yml` runs daily at 10:00 UTC from `main`: loads the
current season (`scripts/load_season.py --weekly`, mart refresh included), refits house
Elo/adjusted EPA (including the as-of weekly EPA build), refits fitted_v1 when it is stale
(`train_model.py --refit-if-stale`, a no-op on all but one day a year) and writes the
model's upcoming scores, then runs post-load checks (`scripts/verify_load.py`). Failures
open/update a rolling GitHub issue.

- `verify_load.py` also runs the KTD7 variant-twin tripwire (`check_variant_twins`,
  backed by `src/pipelines/utils/variant_twins.py`): dlt sometimes splits a
  charting metric into a bigint base column plus a `<col>__v_double` twin, and
  every mart reading `stats.rushing_*`/`stats.passing_player_season` COALESCEs
  only the twins that existed when it was authored. A daily load that creates a
  NEW twin now FAILs the run naming the column instead of silently going NULL
  in the mart/api view/RPC until someone notices.

**Finished-season skip:** on the unattended path (no `--season`, no `--sources`)
`load_season.py` skips sources whose data cannot change once a season is complete
(`IMMUTABLE_ONCE_FINAL` -- plays, game_stats, ratings, recruiting, draft, ...).
Before this, every off-season run re-ingested the entire finished previous season
-- `get_current_season()` returns `year - 1` until August -- roughly 2,000 calls a
day against the then-75,000/month budget for immutable data. That is what exhausted
the quota behind the 2026-07-25 three-hour rate-limited run. `reference` and
`metrics_wp` are never skipped (cheap / already self-limiting), and the
upcoming-schedule refresh is unaffected. An explicit `--season` or `--sources`
disables the skip entirely, so a backfill is never silently turned into a no-op;
`--no-skip-final` forces it off on the daily path.

**Where the per-game fan-out actually lives:** `stats`, not `plays`. `plays` is
year+week (16 calls/season). The `stats` source's `play_stats` resource issues one
`/plays/stats` call **per game** (~1,640/season) and `rosters` one per team, which
is the cost that exhausted the quota. `play_stats` now requests **completed games
only** -- an unplayed game has no play stats, and from 2026-08-01 (when
`get_current_season()` rolled to 2026, a season that is not final, so nothing was
skipped) the daily load walked all 1,638 *scheduled* 2026 games every day, was
429'd partway through, and failed the whole `stats` extract package -- discarding
`player_returning`'s already-fetched payload and burst-blocking `ratings` and
`game_stats` behind it. Note that failure mode: a resource that dies inside a
source takes every sibling resource's data with it. Because the source is not uniformly priced --
its other seven resources are one call per year -- anything running daily must name
resources rather than take the whole source: `--sources stats:player_returning`
(one call), and `PRESEASON_STATS_RESOURCES` in `load_season.py` for the automated
path.

**Upcoming-season preseason inputs:** off-season the daily run targets `year - 1`,
so the finished-season skip drops every immutable source for it -- correct, but it
left the *upcoming* season with no ingest beyond the games/betting schedule refresh.
Returning production, preseason SP+, talent and team recruiting are published
progressively through spring/summer and were never requested at all (2026 had a
schedule loaded since spring and zero rows in all four on 2026-07-28). The
upcoming-season block now also refreshes `PRESEASON_INPUT_SOURCES` (~11 calls/day);
an unpublished endpoint returns empty and merges nothing, so it self-heals as each
lands. `rosters` stays out (one call per team, and it firms up in August).
`scripts/probe_offseason_availability.py` distinguishes "never asked" from "CFBD
has not published it yet".

**Season targeting:** the compute chain's `--incremental` resolves target seasons from
`core.games` via `get_projection_seasons()` -- the most recent season with completed games
plus every later season with a published schedule -- **not** from `get_current_season()`,
which is a calendar rule returning `year - 1` until August and is correct only for ingest
year windows. `verify_load.py` asserts fitted_v1 covers >=90% of pending games so a missing
feature substrate cannot fail silently. Requires repo secrets `CFBD_API_KEY` and `SUPABASE_DB_URL` (session
pooler). `.github/workflows/flat-files.yml` runs daily at 11:00 UTC to load flat-file
sources (massey ratings, nflverse draft/combine, SBR lines, availability reports) using a
hash-skip ledger in `meta.flat_file_loads` to avoid re-processing unchanged files. Requires
repo secret `SUPABASE_DB_URL` only. `.github/workflows/live-scoreboard.yml` separately polls
CFBD's `/scoreboard` every 5 minutes on Saturdays (games-today guard) to feed
`live.scoreboard_snapshots` and the house live win-probability model.

## Tolerated season-aggregate timeouts (daily load)

The unattended daily load may pass `--tolerate-aggregate-timeouts` to
`scripts/load_season.py` (strictly opt-in; off by default). Backfills,
`historical-refresh`, `backfill-sources`, manual CLI runs, and a
`daily-load.yml` dispatch with an explicit `season` input do **not** pass the
flag, so they keep today's strict failure behavior.

When the flag is on, failed sources that timed out after retries on a
**non-critical** season-aggregate extract may be recorded as `tolerated`
instead of failing the run, so downstream daily steps still run. "Timed out"
covers two shapes (since 2026-10-22): a client-side httpx timeout, and an
exhausted HTTP **504 Gateway Timeout** -- the raised 120s season-aggregate
read budget (PR #155) now outlasts CFBD's own gateway, so the same slow
endpoint arrives as a 504 response instead of a read timeout (Daily Season
Load run 39796553707). Other exhausted 5xx stay strict: a 502/503 is an
outage, not a slow aggregate. The non-critical set is
`{passing, passing_season, rushing}`; evidence and consumer sweep are in
`docs/plans/2026-10-19-tolerate-season-aggregate-timeout-plan.md` (Revision 2
table and Revision 4). `passing_season` loads only the two season-grain
passing aggregates (`/passing/players/season`, `/passing/teams/season`) --
split out of the `passing` source on 2026-10-22 so the chronically slow
players endpoint cannot discard the ~60-call week-grain extract. Any
critical-source failure, any non-timeout error, or any mix of tolerable and
non-tolerable failures still fails the run. A `partial` mart refresh still
fails the run regardless of tolerated sources. Every failed unit's exception
type and message now print in the end-of-run summary block and in the GitHub
step summary, so the real error survives the web UI's log truncation.

**Repeat-miss guard:** `--tolerated-streak-limit` defaults to `3` (two
consecutive tolerated days pass; the third fails). "Consecutive" is literal:
a streak continues only when the previous toleration was yesterday (UTC); a
same-date rerun counts once, and a gap of a day or more restarts the count at
1. State is a small JSON file at the path in `TOLERATED_STREAK_FILE`, carried
between runs by `actions/cache/restore` / `actions/cache/save` on
`.tolerated-streaks.json` in `daily-load.yml`. Cache eviction or manual cache
deletion resets a streak; that is accepted for this prototype (no database
table or migration).

**Operator response:** a run-summary **WARN** for a tolerated non-critical
timeout needs no action — merge self-heals on the next successful pull. A
streak-limit **failure** means investigate CFBD health and re-pull the missed
source, e.g. `python scripts/load_season.py --sources passing_season`,
`--sources passing`, or `--sources rushing` for the affected season (a full
passing re-pull is `--sources passing,passing_season`).

### SQL refresh dependency planning (2026-09-08)

The Python refresher now uses the checked SQL registry described in the
[dependency foundation](plans/2026-09-08-refresh-dependency-foundation.md).
Use `python scripts/refresh_marts.py --changed <schema.relation> --dry-run` to
inspect materialized-view descendants of inputs whose writes have committed.
Remove `--dry-run` only when refresh execution is intended. This command does not
run source ingestion or computation jobs. Existing `--views` calls remain exact
selections, now validated and dependency-ordered. Failed selected refreshes block
their selected descendants while independent views continue; the command fails
if any view failed or was blocked. Durable cross-run generation checks and the
SQL `refresh_all_marts()` RPC are outside this implementation.

## Prepared durable CFBD admission

The daily, historical, and live entrypoints have an opt-in durable quota path.
See the [F14 transport rollout guide](plans/2026-09-08-f14-transport-admission.md)
for migration 067, dedicated role/connection configuration, independent control
allowances, commit-failure behavior, and activation checks. Production defaults
remain unchanged until that separate rollout is authorized.

## Prepared house Elo publication receipts

The opt-in `compute_house_elo.py --full --publish-receipts` path publishes full
game output, the current team snapshot, the game mart and private receipts in
one transaction after validating its prepared input snapshot. Migration 068 and
runtime role membership must be deployed separately before using it. Existing
incremental computation and later mart refreshes invalidate current evidence.
See the [publication rollout guide](plans/2026-09-09-f14-publication-receipts.md)
for receipt semantics, lost-commit recovery, locking and activation boundaries.
