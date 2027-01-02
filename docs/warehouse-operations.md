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
| List games a regular quarterback did not appear in | `scripts/did_not_appear.py` (read-only; see its [study](plans/2027-01-01-did-not-appear-study.md)) |
| Run a private forecast contest | `scripts/forecast_arena.py` (local file only, no database; see [Forecast arena](arena/README.md)) |
| Check whether committee rankings are ready to model | `scripts/committee_model.py readiness` (read-only; see its [study](plans/2027-01-01-playoff-committee-study.md)) |
| Find past games with the same win-probability shape | `scripts/game_twins.py` (read-only; see [Game twins](stories/README.md)) |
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
with `false` the check only reports and exits 0. A passing run looks the same
either way, so each run's summary and report (`"enforced"`) state the mode it
ran in. An enforced run fails on drift and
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

## Changing `public.run_analyst_query`

Change this function only through a new managed migration listed in both
manifests. Do not apply it with a file run, and do not grant
`analyst_query_owner` to another role. The migration role has no lasting
rights over the function, so follow the bridge pattern in
`src/schemas/migrations/086_analyst_query_definer.sql`: grant the owner role to
`service_role` and `CREATE` on `public` to the owner, make the change, then
revoke both in the same transaction and assert the catalog state. After a
deploy, run `src/schemas/public/validation_run_analyst_query.sql`.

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

## Daily load failure isolation

A failed mart or source no longer cancels the rest of the daily run. The run
still ends red and opens or updates its failure issue.

The `load` job runs in this order:

1. `load_season.py --skip-refresh` loads the sources and reports each source's
   status to the workflow.
2. The compute-input marts refresh, one call each: `marts.play_epa`,
   `marts.returning_production` and `marts.team_wepa_season`
   (`COMPUTE_INPUT_MARTS`). `tests/test_daily_load_workflow.py` fails if a
   compute script reads a mart that is not in that list.
3. Compute runs only if `games`, `plays` and `stats` loaded (or were skipped
   because the season is finished) and all three input marts refreshed.
4. The remaining marts refresh, including after a failed load or compute step.
   `--exclude` skips each input mart that already succeeded. An input mart that
   failed is retried here. After a failed compute step it also skips the marts
   built on compute output (`COMPUTE_OUTPUT_MARTS`), because a compute table can
   be half written. They keep their previous contents until a later run. The same
   test checks that list against what compute writes.

Flat files skip their `marts.epa_crossvalidation` refresh (the
`skip_consumer_refresh` input) when a mart refresh failed or was held back, so it
does not mix old and new rows. Standalone flat-file runs are unchanged.

Flat files and verification run unless the workflow is cancelled. Recaps are
written once, so they also require every source to have loaded, the compute
inputs to be ready and verification to pass. A failed downstream mart does not
block them.

A passing run on the default branch comments on and closes its open failure
issue:

| Issue | Closed by |
|---|---|
| Daily season load failing | Load and verification both pass, without a `season` input |
| Nightly recap generation failing | The recaps job passes, without `recap_limit` |
| Flat-file load failures | A `--due` load that confirmed at least one source (loaded, hash-skip or archiver gap), without `source`, `seasons`, a receipt canary action or a skipped consumer refresh |
| Historical refresh failing | A scheduled run that refreshed games or finalized, unless the issue lists games awaiting `--requeue-no-data` |

A run with nothing to do leaves the issue open: a flat-file run with nothing
due, or a historical run whose campaign is already complete. An issue that lists
`--requeue-no-data` games stays open until someone closes it.

## Player game EPA refresh plan

`REFRESH MATERIALIZED VIEW CONCURRENTLY marts.player_game_epa` ran past the
2700-second limit, most likely because of its query plan. The live
current-season arm joined a per-game athlete-name aggregate, which has no index,
and Postgres estimated a single row on the other side. It chose a nested loop
that rereads the aggregate for each row. A plain `EXPLAIN` against production on
2026-12-31 showed this plan.

`011_player_game_epa.sql` now computes the athlete name with a window function in
its first scan of `stats.play_stats`, so there is no join to plan badly. Columns,
types and grain are unchanged. The mart release
`deploys/mart-releases/player-game-epa-window.json` applied the rewrite on
2026-12-31 at 19:36 UTC (1:36 PM CT), before the next day's load, in this
[`Deploy Schema` run](https://github.com/rstover-fo/cfb-database/actions/runs/53026363200).

`scripts/refresh_marts.py` also turned nested loops off for this one refresh as a
temporary measure. It now leaves the planner at its defaults for every view. The
[daily load on 2027-01-01](https://github.com/rstover-fo/cfb-database/actions/runs/53173634306)
refreshed `marts.player_game_epa` in 11.94 s and `marts.player_season_epa` in
10.42 s. It ran at commit `1e2aa9e`, which still turned nested loops off, so it
does not measure a refresh with them on. The first daily load without the
setting, scheduled for 3:23 AM CT (09:23 UTC), is that check. A timeout there
could come from a bad plan despite the rewrite, from blocking, or from load.
Reverting the PR that removed the setting restores the previous planner setting.

The release was run with the procedure below, which can be repeated. Run the
`Deploy Schema` workflow with `action: apply`
and `mart_release: deploys/mart-releases/player-game-epa-window.json`, first
with `plan: true` and then with `plan: false`. Leave `files` and `refresh` empty.
The release rebuilds `marts.player_game_epa` and `marts.player_season_epa` in
one transaction, so readers of both block until it commits. It is bounded by a
15-minute statement timeout and a 10-second lock timeout, so run it when no
load or refresh is running. It does not analyze the new views; the next mart
refresh does.

The [catalog drift check](#catalog-drift-check) reproduces the released
definitions from `migrations/074_player_game_epa_window.sql`, which is listed in
`warehouse-manifest.json` only. Do not add it to `production-manifest.json`.
From the moment that file is on `main` until the release is applied, the drift
check reports `marts.player_game_epa` as drift.

## Transfer portal history

`recruiting.transfer_portal` keeps only the latest value of each row and never
drops a row that leaves the CFBD feed. Migration `087_transfer_portal_history.sql`
(prepared, not deployed) adds two private, append-only tables that keep the
history. The writer is `src/pipelines/utils/portal_history.py`, called by
`run_recruiting_pipeline`. It reads the `/player/portal` responses the load
already fetches, so it makes no extra CFBD calls.

### What is recorded

- `recruiting.transfer_portal_checks`: one row per recorded response for a
  season, including responses with no changes. No row means no check was
  recorded.
- `recruiting.transfer_portal_changes`: one row per change to an entry, with the
  full tracked values after the change. The latest state of an entry is its
  highest `entry_version` per season and `entry_key`.

| `change_type` | Meaning |
|---|---|
| `baseline` | Already listed when recording began |
| `entered` | First seen later |
| `changed` | A tracked value differs; `changed_fields` names which |
| `removed` | CFBD stopped listing it. This is usually a withdrawal, but it is not proof of one |
| `returned` | Listed again after a removal |

`entry_key` is a hash of the normalized first name, last name and origin. It is
not a player ID: a corrected name or origin shows as `removed` plus `entered`.
If one response holds different rows with the same key, `colliding_entries`
keeps all of them and the typed columns show only one, so treat the entry as
ambiguous.

Only seasons from 2027 on are recorded. There is no backfill, because values
overwritten earlier are gone. The loader first requests a season on January 1,
so December entries arrive as `baseline`.

### When absences count

A row that is present always counts. An absence counts only when the response
looks complete. "Active" entries are known entries that are not removed, and
"absent" entries are active entries missing from the response.

| Situation | `absence_rule` | Effect on absences |
|---|---|---|
| Request failed | no check row | Nothing recorded |
| No valid entries, any invalid row, or absent > 25 **and** > 50% of active | `not_counted` | No counter moves and nothing is removed |
| Absent > 25 **and** > 5% of active | `mass` | Removed after 3 counted absences spanning at least 68 hours |
| Anything else | `standard` | Removed after 2 counted absences spanning at least 20 hours |

A sighting in any response, including a `not_counted` one, clears the entry's
counter. `mass` does not block removals; it delays them. The thresholds are
judgment calls that have not been tested against daily portal traffic.

An invalid row is not an object, has a different `season` from the requested
year, lacks a first or last name, has a NUL character in a text value, or has a
value that cannot be parsed. Invalid rows are counted and skipped, and the row
index and reason of the first five are logged at WARNING. If a response is not a
list, if it has rows but none is valid, or if a tracked field is missing from
every row while active entries have values for it, the recorder raises and writes
nothing for that response.

A response that is not newer than the season's last check is skipped.

### Failure behavior

Each season's check commits in its own transaction, after the dlt load has
committed. A check row never exists without its changes.

- **Tables missing** (087 not applied): the recorder logs a warning and the load
  continues.
- **Any other recorder error:** the load unit fails and the run ends red. The
  loaded data stays, but as for any failed source, recaps are skipped that day.
  When one run records several seasons, the remaining seasons are still recorded
  before the first error is raised, unless the database connection is closed.
- **Response is not a list** (for example `{}` or `{"data": []}`): the response
  is kept, so the load's other resources are not cut short. The recorder then
  raises `PortalShapeError` and writes no check for that season, which fails the
  unit as above. If the dlt load itself fails on such a response, the load error
  is the one reported.
- **Load fails after the portal response arrived:** the response is still
  recorded, and the original load error is reported. The history can therefore be
  ahead of `recruiting.transfer_portal`.

### Deployment

087 is listed in both `warehouse-manifest.json` and `production-manifest.json`.
Apply it with the `Deploy Schema` workflow: `managed_plan`, then
`managed_upgrade`. An upgrade applies every pending entry in one transaction, so
read the plan output first. Do not use `run_migrations.py --file`.

087 removes every non-owner privilege from its tables, sequences and trigger
function. Do not re-run the old
`src/schemas/migrations/grant_read_access_for_security_invoker.sql`: it grants
`SELECT` on all tables in `recruiting`, which would give `anon` and
`authenticated` read access to both history tables.

Code and migration can deploy in either order as far as the recorder is
concerned. Between the merge and the upgrade:

- The [catalog drift check](#catalog-drift-check) reports both tables as missing.
- `scripts/run_source_receipt_canary.py` fails, because it requires the
  production ledger to match `production-manifest.json` exactly. The scheduled
  SDV receipt workflows use the same check when they are active.

### Checking and querying

The `portal_history` check in `scripts/verify_load.py` looks at the current UTC
year:

| Result | Status |
|---|---|
| Table missing | WARN |
| No check for the season | WARN |
| Latest check older than 3 days | FAIL |
| No counted check in the last 3 days (removals paused) | WARN |
| Otherwise | PASS |

A query error is a WARN.

```sql
-- The portal as it was known at a point in time.
SELECT * FROM (
    SELECT DISTINCT ON (entry_key) *
    FROM recruiting.transfer_portal_changes
    WHERE season = 2027 AND observed_at <= '2027-01-15T12:00:00Z'
    ORDER BY entry_key, entry_version DESC
) latest
WHERE change_type <> 'removed';
```

## Half-point spreads

dlt stores whole-point spreads in `betting.line_snapshots.spread` (`bigint`) and
half-point spreads in `spread__v_double`. Every reader must combine them:

```sql
COALESCE(spread__v_double, CAST(spread AS double precision)) AS spread
```

If both are ever set, the second column wins, because the first cannot hold a half
point. `betting.lines` is not split.

dlt adds `spread__v_double` only when it first loads a half point. Until then the
prediction scripts read `spread` alone. They check for the column on every read.

Do not add a dlt type hint for `spread`, and do not change the column's type. dlt
keeps its own copy of the schema, so the split comes back, or Postgres rounds the
half points.

Before this fix, the prediction scripts read only `spread`. Predictions stored
then have no line or edge when the line was a half point.

- **Upcoming games** correct themselves at the next daily load.
- **Completed games** stay as they are, because stored predictions cannot be
  changed. In `marts.prediction_accuracy`, 2026 figures against the spread, and
  every figure at edge thresholds above 0, cover only whole-number lines for those
  games.

Migration 088 corrects `api.line_movement`. It is listed in both manifests and is
deployed to production.

2026 accuracy is a holdout result. If you see it while working on a model, record an
[exposure](research/README.md#the-2026-season).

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
See [Daily load failure isolation](#daily-load-failure-isolation) for which
stages run after a failure.
The `pipeline_run` coach-tenure backfill refreshes `marts.coach_tenures` after
loading; `metrics_ppa_predicted` still has no mart refresh. Direct script calls
do not acquire these workflow dependencies automatically. See the
[F10 plan](plans/2026-09-08-f10-workflow-dependencies.md) for scope and verification
limits; historical schedule descriptions later in this document predate F10.

## Daily load trigger and fallback

The [external scheduler](../infra/scheduler/README.md) dispatches
`daily-load.yml` at 09:23 UTC once it has been activated. The workflow's own
cron at the same time is the fallback: its `guard` job skips `load`, and the
jobs behind it, when a dispatched daily load since 09:00 UTC has succeeded or is
still active. A guard error means the load runs. The scheduler README covers
activation, token rotation, turning it off and the fallback cases.

The live scoreboard's games-today guard also looks back 10 hours, so a game that
runs past UTC midnight is still polled. A change in game status alone now writes
a new snapshot. Delayed and cancelled games are still not recorded, changes only
in spread or win probability are still deduplicated away, and a game running more
than 10 hours after kickoff can still drop out after midnight.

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

`scripts/verify_load.py` watches the close date with the same classifier
(`season_finality`). From one month before it (January 1 for a February 1 close)
the check WARNs and names the games that would block the season; games not yet
played or within 48 hours of kickoff are only waiting. From one week after it
(February 8) a season that is still not final FAILs the daily load. This also
applies to `--season <old year>`. To clear a blocker, add a sourced entry to
`VERIFIED_GAME_RESULTS` (`game_results.py`) or to `CANCELLED_GAME_IDS` /
`SUPERSEDED_GAME_REPLACEMENTS` (`game_identity.py`). The loader decides finality
before it loads games, so merge a result correction early enough for one daily
run to store it before the close date.

The Elo publication functions restate the cancelled and superseded lists, so a
new entry in either also needs a migration (the latest is 075, applied to
production with `scripts/run_migrations.py --file`). From merge until it is
applied, `--full --publish-receipts` is refused and the
[catalog drift check](#catalog-drift-check) reports both functions.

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
`metrics_wp` are never skipped as whole sources (cheap / already self-limiting),
and the upcoming-schedule refresh is unaffected. An explicit `--season` or
`--sources` disables the skip entirely, so a backfill is never silently turned
into a no-op; `--no-skip-final` forces it off on the daily path.

**Per-game skip:** the same unattended path also narrows the two
one-request-per-game loaders. The selection and retry rules are in
`src/pipelines/utils/game_fanout.py`. `play_stats` reads completed games, all
divisions, from `core.games` and requests:

- every game that kicked off in the last 7 days, loaded or not, whatever the
  miss ledger says;
- any older game with no rows that has never been recorded as a miss;
- an older game with no rows and a recorded miss once its retry is due: 7 days
  after the last attempt if either side is FBS, 30 days otherwise;
- 1/28 of the older loaded games (`game_id % 28 == day - 1`), so late upstream
  corrections arrive about monthly. Nothing is swept on days 29-31, and a failed
  day's slice waits for the next month.

A 400 or an empty 200 is recorded in `meta.fanout_misses` after the load commits
(`source` = `play_stats` or `win_probability`). `metrics_wp` still requests only
games without rows, capped at 300 a run. On the unattended path it also holds
older empty games until their retry is due; explicit runs request them anyway,
behind the never-tried games. Loaded win-probability games are never re-fetched.

To pick up corrections sooner than the sweep does:

- One season, in full:
  `python scripts/load_season.py --season 2026 --sources stats:play_stats`
  (about 3,830 calls).
- The same in CI: push a `deploy/**` branch whose `deploy-manifest.json` has
  `{"action": "backfill", "backfill": {"start": 2026, "end": 2026, "sources": "stats:play_stats"}}`.
- Older seasons: create a new `scripts/backfill_refresh.py` campaign and run it
  by name; the schedule is pinned to the August 2026 campaign.
- The sweep stops once a season is final, so run the one-season command once in
  early February.

Each non-dry load also logs CFBD's remaining quota, monthly limit and reset time from
`/info`. It is log-only, cannot fail the load, and is skipped when
`CFBD_QUOTA_MODE=durable`.

**Where the per-game fan-out actually lives:** `stats`, not `plays`. `plays` is
year+week (16 calls/season). The `stats` source's `play_stats` resource issues one
`/plays/stats` call **per game** (~3,830 completed games a season in a full
fetch; see the per-game skip above for the daily path) and `rosters` one per team,
which is the cost that exhausted the quota. `play_stats` requests **completed games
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
year windows. `verify_load.py` asserts fitted_v1 has a pre-kickoff published forecast for >=90%
of each season's pending games that have not kicked off (or have no kickoff time), so a missing
feature substrate cannot fail silently. Pending games that already kicked off without one are
listed in a `fitted_missed_forecast` WARN instead, because no later run can forecast them before
kickoff. Requires repo secrets `CFBD_API_KEY` and `SUPABASE_DB_URL` (session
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
