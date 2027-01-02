# Schema Contract

> Defines the public API surface of cfb-database. Downstream repos (cfb-app, cfb-scout) should
> only depend on objects listed here as **public**. Everything else is internal and may change
> without notice.

Last updated: 2027-01-01

> **Note on cfb-analytics:** the retired OU-only app (rstover-fo/cfb-analytics) was never a
> warehouse consumer -- it ran its own DuckDB ingestion. Its unique features (rivals page,
> compare page, CSV export, a11y patterns, query tests) were ported into cfb-app in July 2026
> and the repo is kept for reference only. cfb-app and cfb-scout remain the two consumers.

---

## Recent Contract Changes

- **2027-01-01 — `api.line_movement.spread` includes half points (prepared, not
  deployed).** Migration `088_line_movement_half_points.sql` recreates the view.
  Half-point spreads were stored in a second column that the view did not read, so
  they appeared as NULL. `spread` changes from `bigint` to `double precision`. In
  JSON, whole-number lines look the same and half-point lines now have a value.
  Column names, order, row grain and readers are unchanged. Separately, and with no
  migration, new rows in `api.game_predictions` and `api.scored_matchup_edges` now
  carry half-point lines and their edges. Predictions stored earlier are not
  changed. See
  [Half-point spreads](warehouse-operations.md#half-point-spreads).
- **2027-01-01 — Transfer portal history (prepared, not deployed).** Migration
  `087_transfer_portal_history.sql` adds the private, append-only tables
  `recruiting.transfer_portal_checks` and `recruiting.transfer_portal_changes`.
  The change is additive, with no consumer change: no view, RPC or grant is
  added, and `recruiting.transfer_portal` is unchanged. See
  [Transfer portal history](warehouse-operations.md#transfer-portal-history).

- **2027-01-01 — `public.run_analyst_query` runs as a dedicated owner role
  (prepared, not deployed).** Migration `086_analyst_query_definer.sql` makes the
  RPC `SECURITY DEFINER`, owned by the new NOLOGIN role `analyst_query_owner`,
  because the previous definition did not keep caller-supplied SQL confined to
  the analyst role's privileges. The signature, result shape, 200-row cap,
  `anon`/`authenticated`/`service_role` EXECUTE grants and direct `api` access
  are unchanged. Consumer-visible differences: `current_user` inside a query is
  `analyst_query_owner` (it reads what `analyst_ro` reads); settings changed by a
  query do not persist; the caller's role is restored after each call, though the
  transaction stays read-only; and `analyst_ro` no longer has EXECUTE.
  `012_run_analyst_query.sql` is a stub that raises. The post-deploy health check
  is `src/schemas/public/validation_run_analyst_query.sql`.

- **2027-01-01 — College Football Playoff views (prepared, not deployed).**
  Migration `085_cfp_bracket_api.sql` adds `api.cfp_bracket` (one row per
  season and matchup) and `api.cfp_participants` (one row per season and team),
  2014 onward. The change is additive. Both are owner-rights views, like the
  other API views, with SELECT for `anon`, `authenticated` and `analyst_ro`.
  Column names, NULL meaning and join rules are in the cfb-app table below.
  See the [cfb-app handoff](handoffs/2027-01-01-cfp-bracket-views-for-cfb-app.md).

- **2026-09-09 — SDV season receipt freshness (prepared, not deployed).**
  Migration `073_sdv_source_freshness.sql` adds
  `public.get_source_freshness(p_season bigint)` for exactly the four enrolled
  SDV sources. It reports current publication evidence, statement-time age,
  explicit per-season freshness policy and separate failure diagnostics.
  Existing house Elo and legacy freshness RPCs remain compatible. See the
  [SDV freshness contract](plans/2026-09-09-step7-sdv-source-freshness.md).

- **2026-09-09 — F19 receipt freshness (prepared, not deployed).**
  Migration `069_receipt_backed_freshness.sql` adds the separate
  `public.get_asset_freshness()` RPC for the two controlled house Elo assets.
  It exposes query-time publication age and exact recorded dependency evidence,
  with NULL cadence/stale policy until declared. Unversioned `core.games`
  prevents a complete upstream freshness claim. The existing six-column
  `get_data_freshness()` RPC and its maintenance heuristic remain compatible.
  See the [receipt freshness contract and rollout](plans/2026-09-09-f19-receipt-freshness.md).

- **2026-09-07 — F06 managed bootstrap and explicit production adoption.**
  `src/schemas/warehouse-manifest.json` reconstructs the reviewed catalog and
  applies checksum-verified forward migrations through a private
  `warehouse_control` ledger. Its two tables and identity sequence are not
  consumer surfaces, even when the host has broad default grants. The baseline
  preserves captured API owner rights, existing public wrapper invoker rights,
  and private scouting access. It contains schema definitions and repository
  seeds, not production data. Existing unledgered production databases require
  separate reviewed adoption; normal deployment does not replay the baseline.
  Production now uses `src/schemas/production-manifest.json` with one truthful
  catalog-adoption receipt. Its observed schema/ownership/access fingerprint was
  verified before installing the private ledger. No baseline, seed, 064, or 065
  historical execution entries were fabricated. Future production migrations
  append to this manifest; the disposable bootstrap manifest is not its history.
  Executed checks found a missing underlying-mart read grant for the public
  invoker wrapper `team_season_trajectory`. Forward migration 065 restores SELECT
  for anon/authenticated without changing view mode, granting writes, or exposing
  the raw mart to analyst_ro. Production application and actual-role verification
  passed after approval; see [rollout evidence](plans/2026-09-07-f06-production-rollout.md).
  See [bootstrap and upgrade instructions](warehouse-bootstrap.md) and
  [F06 verification](plans/2026-09-07-f06-warehouse-bootstrap.md).

- **2026-09-07 — F05 immutable training registry (deployed).**
  Migration `064_immutable_training_fits.sql` adds immutable
  `features.training_fits` with content-addressed `training_fit_id`, training
  manifest and frozen parameter JSON. `features.model_deployments` explicitly
  selects a fit per model/train-through season, with immutable promotion history
  in `features.model_deployment_history`. These are internal tables with direct
  read access for `anon`/`authenticated`, matching the existing feature-model
  policy; those roles cannot write and `analyst_ro` has no direct feature access.
  Legacy `model_coefficients`/`model_metadata` are preserved historical snapshots,
  no longer targets of the new trainer. Legacy imports state unknown training
  lineage. New fitted scoring artifacts include their upstream `training_fit_id`
  inside artifact JSON; existing F04 artifacts/predictions are never relabeled.
  Public API columns and owner-rights views are unchanged. See the
  [F05 implementation and rollout plan](plans/2026-09-07-f05-immutable-training-fits.md)
  and [executed production evidence](plans/2026-09-07-f05-production-rollout.md).

- **2026-09-07 — F04 prediction provenance (deployed).** Migration
  `063_prediction_provenance.sql` retains every existing row and ID as
  `legacy_unknown`, with new provenance fields NULL. Historical dates do not
  establish publication. New writes append immutable IDs even within one day.
  `predictions.model_artifacts` retains a content-addressed snapshot of the
  consumed fit/closed-form parameters and implementation fingerprint;
  `input_snapshot` and `input_hash` preserve the actual scoring inputs.
  - `api.game_predictions` becomes **published-only**, latest by `published_at`
    then `prediction_id`. Existing payload columns remain; additive metadata is
    `evaluation_mode`, `created_at`, `published_at`, `simulated_as_of_at`,
    `experiment_label`, `fit_id`, and `input_hash`.
  - New `api.prediction_history` exposes the same columns for **all** modes:
    `legacy_unknown`, `published_forecast`, `walk_forward_reconstruction`, and
    `hindsight_experiment`. Heavy input JSON remains in the underlying ledger;
    `anon`/`authenticated` can read that ledger and `predictions.model_artifacts`
    directly. The thin API omits `input_snapshot` and artifact JSON to keep its
    payload shape bounded, not to create a confidentiality boundary.
  - `api.scored_matchup_edges` uses published rows only. Accuracy and simulation
    residual calibration require known kickoff and strict `published_at <
    start_date`, filtering before latest-row selection. A same-day late forecast
    is excluded. The metric columns and formulas remain unchanged.
  - **Cold start:** the prospective cohort can initially be empty. Historical
    backfills cannot populate it; simulation fails closed below its existing
    minimum published sample, preserving the last stored outlook. July accuracy
    figures below are historical reconstruction observations, not evidence of
    prospective performance. `api.model_backtest` remains explicitly retrospective.
  - Regenerate downstream API types for the additive metadata/history view during
    the coordinated rollout. Production cutover and scoring were verified in Deploy Schema runs
    `34070330017` and `34070518680`; consumer repository changes remain pending.
    See [production rollout evidence](plans/2026-09-07-f04-production-rollout.md).

- **2026-09-03 — rushing charting unit: five `stats.rushing_*` raw tables
  (Stage A, live), three `api.rushing_charting_*` views and a
  `get_player_detail` extension (Stage B, deployed 2026-09-03).** CFBD's
  `/rushing` charting family (spec v5.26.0, 2026-09-02/03), mirroring the
  2026-08-30 passing-charting unit's structure with rushing-specific
  divergence (attribution, direction, denominators). Stage A merged as PR
  #107 (`dc6568d`); backfill run 33776170498 loaded 2025+2026 with no failed
  jobs -- `stats.rushing_plays` 63,234 rows, `stats.rushing_player_games`
  8,205, `stats.rushing_team_games` 1,758, `stats.rushing_player_season`
  1,698, `stats.rushing_team_season` 152. Stage B (this entry) was applied
  to production 2026-09-03 by Deploy Schema run 33783102034 -- migration
  `059` applied, marts built (1,698 / 152 / 8,008 rows for
  player_season/team_season/direction_season), validation passed.
  - **`api.rushing_charting_player_season` (new, `050`).** Rushing charting
    by player-season, 2025+: direction-eligible carries, yardage tiers
    (line/second-level/open-field), success rate, PPA, stuff rate, power
    success, explosiveness. Columns: season, player_id, player, team,
    conference, position, attempts, rushing_yards_available,
    individual_attempts, unattributed_attempts, sacks, kneels, team_rushes,
    multi_carrier_attempts, direction_eligible_attempts,
    direction_available_attempts, total_rushing_yards, yards_per_carry,
    success_rate, ppa, total_ppa, line_yards, line_yards_total,
    second_level_yards, second_level_yards_total, open_field_yards,
    open_field_yards_total, stuff_rate, power_success, explosiveness.
    Direction splits are NOT on this view -- see
    `api.rushing_charting_direction_season`. Three separate coverage
    denominators (`rushing_yards_available` for yardage tiers,
    `direction_eligible_attempts`/`direction_available_attempts` for
    direction splits) -- never merge or alias them. NULL on a rate/
    yardage-tier metric means those carries were not charted; 0 is a real
    value. **CONTRACT (R10, non-reconciliation):** this view's `attempts`
    will NOT sum, across all players on a team, to that team's
    `offense_attempts` in `api.rushing_charting_team_season` -- CFBD
    attributes some carries to team-only/multi-carrier/unresolved buckets
    that never attach to an individual player. `position` is joined from
    `core.roster` on its own primary key (id, team, year), never a
    name-string join. Data starts 2025.
  - **`api.rushing_charting_team_season` (new, `051`).** Team-season rushing
    charting, offense and defense sides, 2025+. Flattens
    `stats.rushing_team_season`'s raw `offense__*`/`defense__*` dlt shape to
    `offense_*`/`defense_*` (Contract Rule 4). Columns: season, team_id,
    team, conference, offense_attempts, offense_rushing_yards_available,
    offense_total_rushing_yards, offense_yards_per_carry,
    offense_individual_attempts, offense_unattributed_attempts,
    offense_sacks, offense_kneels, offense_team_rushes,
    offense_multi_carrier_attempts, offense_direction_eligible_attempts,
    offense_direction_available_attempts, offense_success_rate, offense_ppa,
    offense_total_ppa, offense_line_yards, offense_line_yards_total,
    offense_second_level_yards, offense_second_level_yards_total,
    offense_open_field_yards, offense_open_field_yards_total,
    offense_stuff_rate, offense_power_success, offense_explosiveness,
    offense_touchdown_status_available, offense_rushing_touchdowns, and the
    defense_ equivalents. **`defense_*` is this team's run DEFENSE** (what
    opposing offenses did against them), not the opponent's own offensive
    row. Four coverage denominators per side (`offense_rushing_yards_
    available`/`defense_rushing_yards_available` for yardage tiers,
    `offense_direction_eligible_attempts`/`offense_direction_available_
    attempts` + defense equivalents for direction splits,
    `offense_touchdown_status_available`/`defense_touchdown_status_
    available` for rushing touchdowns) -- never merged or aliased. NULL on
    a metric means those carries were not charted; 0 is a real value.
    **CONTRACT (R10, non-reconciliation):** `offense_attempts` will NOT
    equal the sum of `attempts` across every player on that team in
    `api.rushing_charting_player_season`. `team_id` is numeric (joins
    `ref.teams(id)`), derived from the (season, offense-name -> offense_id)
    mapping in `stats.rushing_plays`; NULL when that mapping is ambiguous
    (never-guess). Data starts 2025.
  - **`api.rushing_charting_direction_season` (new, `052`).** The tall
    direction-splits companion to the two views above -- product decision
    "direction splits as tall rows in one view, not wide columns on the
    headline views." Grain: `(season, entity_type, entity_id, team, side,
    direction)`. `entity_type` is `player`/`team`; `side` is `offense`/
    `defense` (players are offense only); `direction` is exactly one of
    left/middle/right/unknown -- `unknown` is the UNRESOLVED remainder
    (`direction_eligible_attempts - direction_available_attempts`), read
    directly off the source rather than subtracted here, not a fourth
    charted direction; it is always present as its own row so direction
    coverage stays visible. **Fixed four-row guarantee:** every (entity, side) has
    exactly 4 rows -- one per direction -- even when every metric is NULL; a
    player-season row always melts to 4 offense rows, a team-season row to
    8 (4 offense + 4 defense). Columns: season, entity_type, entity_id
    (text), team, team_id (numeric, nullable on ambiguous mapping), side,
    direction, carries, yards, yards_per_carry, success_rate, ppa,
    total_ppa, line_yards, line_yards_total, second_level_yards,
    second_level_yards_total, open_field_yards, open_field_yards_total,
    stuff_rate, power_success, explosiveness, direction_eligible_attempts,
    direction_available_attempts. `direction_eligible_attempts`/
    `direction_available_attempts` ride on every row of an (entity, side)
    block, constant across its 4 rows, as the direction-coverage
    denominators -- different from the yardage-tier/touchdown denominators
    on the two headline views. `available <= eligible` because
    `eligible - available` IS `unknown`'s carries -- the unresolved
    remainder, not a fourth charted direction. Shares are the consumer's to
    compute: a direction's share of RESOLVED carries (left/middle/right
    only, sums to 1) is `carries::numeric / NULLIF(direction_available_
    attempts, 0)`; a direction's share of ELIGIBLE carries including the
    unresolved remainder (all four rows, sums to 1) is `carries::numeric /
    NULLIF(direction_eligible_attempts, 0)`. Never divide `unknown` by
    `available` (yields >100%) -- `unknown / eligible` is the
    direction-coverage GAP, not a share. NULL means no charted direction
    coverage for that entity/side, not an error; the fixed four-row melt
    guarantees rows with a zero denominator.
    `entity_id` is text on every row:
    player rows carry the CFBD athlete id as-is (never NULL); team rows
    carry `COALESCE(team_id::text, team)` (never NULL even when `team_id`
    is). **CONTRACT (R10, non-reconciliation):** summing a player entity's
    carries across its 4 offense rows will NOT equal the matching team
    entity's carries for the same (season, team).
  - **`public.get_player_detail` additive extension (return-type
    recreate).** Gains a LAST column, `rushing_charting jsonb` -- an
    additive block for the requested (player, season, team) built from
    `marts.rushing_charting_player_season`, joined team-aware on
    `(player_id, season, team)` so a mid-season transfer's two team stints
    each get their own block, never a duplicated or cross-team one. NULL
    whenever the player-season has no rushing charting row; every
    pre-existing column is unchanged. When present, the object carries the
    headline metrics, the three player-grain coverage denominators
    (`rushing_yards_available`, `direction_eligible_attempts`,
    `direction_available_attempts`), the attribution counters
    (`individual_attempts`, `unattributed_attempts`, `sacks`, `kneels`,
    `team_rushes`, `multi_carrier_attempts`) as their own separate clause
    -- not a fourth denominator -- and a nested `directions` object keyed
    by `left`/`middle`/`right`/`unknown`, each holding 15 direction
    metrics -- always all four keys once the block is non-NULL, per the
    fixed four-row melt guarantee above. `touchdown_status_available` is a
    team-season-only denominator (`api.rushing_charting_team_season`) and
    does not appear on this player-grain block.
  - Handoff: `docs/handoffs/2026-09-03-rushing-charting-for-cfb-app.md`.
  - Five new raw tables (`stats.rushing_plays`, `stats.rushing_player_games`,
    `stats.rushing_team_games`, `stats.rushing_player_season`,
    `stats.rushing_team_season`) added to the internal Raw Data Tables
    section's `stats` line.

- **2026-08-31 — `api.passing_charting_team_season` additive extension (per
  cfb-app's follow-up request).** Five new columns: `team_id`,
  `offense_attempts`, `offense_completions`, `defense_attempts`,
  `defense_completions` — the coverage-ratio bases (air-yards coverage =
  `*_air_yards_attempts_available / *_attempts`; per-catch YAC coverage =
  `*_yards_after_catch_attempts_available / *_completions`) plus a numeric
  join key. `team_id` joins `ref.teams(id)` and is derived from
  `stats.passing_plays`' `(season, offense-name -> offense_id)` mapping —
  never a `ref.teams` name join; NULL when that mapping is ambiguous
  (never-guess; live 2026-08-31: 0 ambiguous, 152/152 team-seasons mapped).
  Existing columns unchanged.

- **2026-08-30 — `expansion_views` unit: five new `api.*` views, `api.player_detail`
  bug fix, `coach_id` added to two existing views (all per cfb-app's
  2026-08-30 work order).** `deploys/expansion_views-manifest.json`.
  - **`api.player_detail` dedupe (BUG FIX, pre-existing surface).** The
    recruiting join fanned out for players carrying more than one
    `recruiting.recruits` row (reclassifications) -- verified live,
    e.g. player_id 5079720/season 2025 returned 2 rows differing only in
    stars/recruit_rating/national_ranking/recruit_class. Under 1% of
    players per season but concentrated in blue-chip cases, and
    `SUM()`-style aggregation over the view silently double-counted them.
    Fixed by collapsing the recruiting side to one row per athlete via
    `DISTINCT ON`, keeping the highest (most authoritative) recruit-class
    year. `api.player_detail` is now guaranteed one row per
    `(player_id, season, team)`.
  - **`api.player_detail` additive extension.** Six new columns from
    `stats.player_season_overview`, joined `LEFT JOIN LATERAL ... ORDER BY
    (overview.team = player_detail.team) DESC LIMIT 1` (fanout-proof
    regardless of that table's own primary key): `games`, `usage_overall`,
    `usage_pass`, `usage_rush`, `ppa_overview_avg`, `ppa_overview_total`.
  - **`api.passing_charting_player_season` (new, `045`).** Passing charting
    by player-season, 2025+: air yards, aDOT, YAC, plus attempts/
    completions/interceptions/completion_rate/conference/position. Carries
    **two** separate coverage denominators
    (`air_yards_attempts_available`, `yards_after_catch_attempts_available`)
    -- never merge them into one; 2025 charted only 407/820 player-seasons,
    so a leaderboard without both denominators ranks on charting coverage,
    not skill. NULL = not charted, 0 is a real value (mirrors migration
    057's phrasing).
  - **`api.passing_charting_target_season` (new, `046`) -- the highest-value
    item in this batch.** Receiver-grain (target) passing charting by
    season, 2025+, aggregated from `stats.passing_plays`. cfb-app had zero
    receiver-grain analysis before this (`api.player_wepa_leaders` covers
    passing/rushing/kicking only). Columns: `target_id`, `target`, `season`,
    `team_id`, `team`, `targets_charted`, `receptions`, `total_air_yards`,
    `average_depth_of_target`, `air_yards_charted_plays`,
    `total_yards_after_catch`, `average_yards_after_catch`,
    `yards_after_catch_charted_plays`, `target_share_charted`,
    `partial_share`. **`target_share_charted` is a share of CHARTED targets
    only** (deliberately not named `target_share`) -- never present it as a
    true target share over every offensive snap. `partial_share` flags
    plays with `parse_status='partial'` (charting fields may read NULL on
    those).
  - **`api.passing_charting_team_season` (new, `047`).** Team-season passing
    charting, offense and defense sides, 2025+. Flattens
    `stats.passing_team_season`'s raw `offense__*`/`defense__*` dlt shape to
    `offense_*`/`defense_*` (Contract Rule 4: raw dlt shapes never reach the
    api layer). **`defense_*` is this team's passing DEFENSE** (what
    opposing offenses did against them), not the opponent's own offensive
    row.
  - **`coach_id` added to `api.coaching_history` and `api.coach_records`
    (additive).** Both views previously carried only `first_name`/
    `last_name` for coach identity, so cfb-app was joining them to each
    other on name alone (`cfb-app/src/lib/queries/coaches.ts:170-182`,
    with an acknowledged same-name-collision risk). `coach_id` is
    `ref.coach_seasons`' `coach__id`, matched per season by
    `(first_name, last_name, team, year)` with a deterministic tie-break;
    NULL where no single `coach__id` unambiguously covers every one of the
    relevant seasons (name collision, or no matching `ref.coach_seasons`
    row at all).
  - **`api.coach_tenures` (new, `048`).** CFBD's own continuous coach-tenure
    record (`ref.coach_tenures`), distinct from `api.coaching_history`
    (gap-detected from `ref.coaches__seasons`). Grain:
    `(coach_id, team_id, tenure_start)`. Adds `is_interim` and
    `classification`, retiring two cfb-app heuristics: a `DEFAULT_MIN_GAMES
    = 24` floor used only to keep an interim's one-game record off win%
    leaderboards, and an FBS filter pushed through a ~130-entry hardcoded
    team-name list. **May be empty** in an environment where the
    `coach_tenures` backfill (`--source coach_tenures`, a per-team fan-out,
    not part of the daily path) has not yet run.
  - **`api.refresh_campaign_status` (new, `049`, plain view -- no mart).**
    Per-`(campaign, season)` progress against `meta.refresh_campaigns` +
    `meta.refresh_progress` (migration 051's refresh ledger): games
    refreshed/no-data for that season, plus the campaign's
    `completed_at`/`last_finalized_at`. Lets a downstream consumer
    scope-invalidate a cached historical answer for one season instead of
    distrusting an entire in-progress corrections campaign's range. May be
    empty if no campaign row exists yet.

- **2026-08-29 — `marts.epa_crossvalidation` added (INTERNAL, not a public
  surface).** Mart 044 (`src/schemas/marts/044_epa_crossvalidation.sql`) is the
  output-plausibility harness for the 2014-2025 historical play-stats refresh
  campaign (`scripts/backfill_refresh.py`). Grain `(season, external_system,
  team)`: house adjusted EPA (`marts.team_adjusted_epa.net_adj_epa`, plus raw
  non-garbage `marts.team_epa_season.epa_per_play` as a diagnostic) compared
  against three season-final external anchors — `cfbd_fpi_season`
  (`ratings.fpi_ratings`, has data today), `sdv_adj_net`
  (`ratings.sdv_ratings_weekly`) and `espn_fpi_weekly`
  (`ratings.espn_fpi_weekly`), the latter two dark until the sportsdataverse
  flat-file sources first run. Comparison is **rank- and z-based only** within
  each `(season, external_system)` matched set — EPA/play and FPI points are
  different scales and must never be differenced. Registered in
  `marts.refresh_all()` and `scripts/refresh_marts.py` at layer 7 (now 43
  matviews). Four things to get right: (1) it is **not a model input** — every
  row mixes season-final information and would leak if used as-of, and it is
  absent from `DIFF_FEATURE_COLUMNS` by design; (2) it is **not a shipping
  gate** — model changes require the governed retrospective walk-forward
  no-regression gate; after F04, `marts.prediction_accuracy` is the prospective
  published-forecast audit and does not contain that reconstructed cohort; (3)
  it is **legitimately empty** before an external anchor loads, so it is in `test_marts.py`'s
  `EMPTY_OK` set and a dark anchor is UNTESTABLE, never a null result; (4)
  migration 052 must be applied in an **earlier deploy run** than this mart —
  `deploy_schema.py` runs `run_marts.py` before its `--files` migrations. The
  before/after operator protocol and its fixed decision rule live in the mart
  file's header. No `api.*` view and no downstream-consumer impact.

- **2026-08-08 — CFBD CORE ratings surfaced: `api.core_ratings` added;
  `api.team_detail`/`api.team_history` gain `core_overall`/`core_offense`/
  `core_defense` (additive).** CORE (Context & Opponent-Relative Efficiency)
  is CFBD's situation- and opponent-adjusted team rating, ingested into
  `ratings.core_ratings` (internal) and exposed via `marts.core_ratings` →
  `api.core_ratings` (full column set incl. `through_week` as-of markers and
  in-season ranks) plus three embedded columns on the team-page views. Three
  things consumers must get right: (1) coverage is **2016+ only** — NULL/absent
  for earlier seasons means not-rated, never zero; (2) **`defense` is
  lower-better** — "best defense" is `defense_rank ASC` (already ranked
  ascending), never `ORDER BY defense DESC`; (3) in-season rows are snapshots
  through `through_week`, advanced in place by the daily load — not final
  ratings until the season completes. `overall = offense - defense`. Also:
  `ratings.core_ratings` joined the `get_data_freshness()` tracked set (now
  24 tables). Handoff: `docs/handoffs/2026-08-08-core-ratings-for-cfb-app.md`.

- **2026-08-08 — `api.expected_points.ep_net` is now populated** (P2, same
  day as the surface shipped). `ep_net` is the **next-score basis** -- the
  one comparable to CFBD PPA, nflfastR EP, and every "expected points"
  number in the literature -- solved from empirical drive-handoff
  distributions per era. It can be negative (own-5 in the modern era is
  -0.12: the next score is more likely the opponent's), which `ep_drive`
  never is; consumers rendering both must not clamp or abs() it. Benchmark:
  play-level EPA deltas built from `ep_net` correlate 0.8565 with CFBD
  `ppa` (2024, n=174k) against a grid ceiling of 0.9340 -- 92% of what the
  162-state resolution permits. `ep_net` may still be NULL after a partial
  or failed recompute; NULL remains "not computed", never zero.

- **2026-08-08 — Scouting schema ownership transferred to this repo.** The
  cub-scout (cfb-scout) repo is being merged into cfb-database
  (docs/plans/2026-08-08-cfb-scout-merge-plan.md). The `scouting` schema is now
  owned here, codified from the live database in `src/schemas/scouting/`
  (including the first version-controlled DDL for `scouting.player_mart`). The
  scout service is parked: its data is frozen as of 2026-02-05 and the daily
  `refresh-player-mart` pg_cron job was unscheduled. The cfb-scout consumer
  section below still lists the api views/RPC the (now internal) scout code
  calls; that section is rewritten when the code lands in `src/scout/`.

- **2026-08-08 — House expected points: `api.expected_points` added.** First
  contract surface for the drive-state Markov chain (PRs #66/#69): drive EP,
  drive-outcome probabilities, and bootstrap SEs per (era, state), with the
  state key parsed into `down`/`distance_bucket`/`field_zone` columns for
  direct filtering. Four things consumers must get right, spelled out in
  `docs/handoffs/2026-08-08-expected-points-handoff.md`:
  (1) `ep_drive` is the **drive basis** — points this possession is worth —
  and is NOT comparable to CFBD `ppa`/PPA until `ep_net` (P2) lands;
  (2) `ep_net` is **NULL on every row today** and NULL means "not yet
  computed", never zero; (3) join a game to **its own era's** curve
  (`2004-2013` / `2014-2020` / `2021+`) — the eras differ by up to 0.22 EP at
  ~15 bootstrap SEs, and the era value `2021+` needs URL-encoding as
  `eq.2021%2B` in PostgREST queries; (4) `down=4` rows are
  **go-for-it-conditional** (punts/FGs exit the chain at 3rd down), so 4th
  down legitimately pricing above 3rd is a property, not a bug — do not
  render d4 in the same ladder as d1–d3 without that caveat. `se_boot` ships on every row of a
  standard compute run so UIs can show intervals rather than bare point
  estimates -- but it is **nullable by contract**: a `--no-bootstrap`
  recompute writes NULL SEs (PR #70 review). Render a NULL `se_boot` as "no
  interval available", never as +/-0.

- **2026-07-26 — Projection accuracy: `api.model_backtest` added.** The
  preseason backtest that measures how wrong the season-win projections are
  produced a printed `BACKTEST_GATE` log line and nothing else, so the honesty
  numbers every outlook answer must carry -- the win MAE, the empirical 80%
  interval, the baselines the model has to beat -- were **not queryable
  anywhere**. cfb-app hardcoded them as a TypeScript constant, which is correct
  right up until `scripts/backtest_preseason.py` is re-run: from that moment
  the shipped numbers describe a model that no longer exists and nothing
  anywhere fails. `predictions.model_backtest` (migration 045) persists each
  run; this view exposes the latest snapshot per configuration.
  Three things consumers must get right: use `resid_p10`/`resid_p90` as an
  **asymmetric** 80% interval around `api.season_outlook.projected_wins`, never
  `± win_mae` (an MAE band spans only ~58% for a normal error); filter
  `scope=eq.fbs` because the `all_divisions` population is a different
  measurement, not a superset; and treat **no row** as "this model has never
  been backtested" -- render that as unmeasured, never as an unqualified
  projection. `run_date` is exposed precisely so a cached copy can be checked
  for staleness instead of going quietly wrong.

- **2026-07-26 — `fitted_v1` documented as a full third model version (documentation
  only; no schema change).** cfb-app integrated the model surfaces and found the
  contract silent on three things it had to discover by querying, each of which
  had already produced a wrong answer downstream. All three are now in the new
  **House Model Versions** table below.
  1. **`fitted_v1` is a third `model_version`, not just the season-projection
     model.** At the 2026-07-26 pre-F04 snapshot, the then-unfiltered
     `api.game_predictions` exposed 23,453 `fitted_v1` rows spanning 2018-2026.
     F04 preserved those rows as `legacy_unknown` history, now available only
     through `api.prediction_history`; at F04 rollout, `api.game_predictions`
     instead exposed 3,247 new published 2026 rows per model. cfb-app's model
     constant listed only the two Elo versions, so neither the Discord bot nor
     the UI could select `fitted_v1` at all.
  2. **`fitted_v1` carries its own Platt-scaled `home_win_prob`.** The previous
     downstream assumption -- "`home_win_prob` is Elo-only in both versions, so
     only `expected_home_margin` changes between them" -- is true of the two Elo
     rows and false of `fitted_v1`. On one verified game: `elo_v1` 0.7000,
     `elo_epa_blend_v1` 0.7000, `fitted_v1` 0.8772. Any consumer caching "win
     probability is constant across model versions" now quotes the wrong model.
  3. **`fitted_v1` historical reconstruction coverage is narrower and its
     decomposition columns are NULL.** The pre-F04 snapshot starts at **2018**;
     both Elo versions reach **2015**. This describes retained
     `legacy_unknown` history, not live published availability. `elo_margin` and
     `epa_margin` are NULL on all 23,453 historical `fitted_v1` rows -- correct
     (a fitted ridge does not decompose its margin into an Elo part and an EPA
     part) but indistinguishable from missing data unless documented.

- **2026-07-26 — `api.season_outlook` gains `classification` and `is_projection`;
  `schedule_complete` and `p_bowl_eligible` become division-aware.** Four defects
  found by cfb-app during integration. The first two are derived in the view and
  are live on a view replace; the last two are values written by
  `scripts/simulate_season.py` and take effect on its next run.
  - **`classification` (appended column).** The view mixes divisions -- 350 rows
    for 2026 across 49 conferences plus 13 with a NULL conference, spanning FBS,
    FCS, DII and DIII -- and nothing said which, so an unfiltered
    `ORDER BY projected_wins DESC` compared teams playing entirely different
    schedules. The only downstream workaround was a conference-name allowlist,
    which cfb-app bans by repo rule after one leaked FCS schools into production.
    **Filter on `classification` before ranking.** It is season-accurate, derived
    from `core.games.home_classification`/`away_classification` with a deduped
    `ref.teams` LEFT JOIN as fallback -- the same idiom as `api.leaderboard_teams`
    (2026-07-22 entry), so a realignment team such as North Dakota State keeps
    `fcs` on its 2025 row instead of inheriting its 2026 FBS move. NULL means
    unplaceable, not FBS; both joins are 1:1 so the row count is unchanged.
  - **`is_projection` (appended column).** A completed season in this view is
    hindsight wearing projection column names: every 2025 row (699 of them) has
    `projected_wins = actual_wins`, `wins_p10 = wins_p90`, and `conf_title_prob`
    values like an exact 0.2500 shared by four SEC teams -- a tie split evenly
    among teams that finished level, not a title race. `is_projection` is
    `games_simulated > games_completed`: false means the row contains no
    simulated game and is a record, not a forecast. It is per row; use
    `bool_or(is_projection)` grouped by season for a season-level answer. One
    interaction: a row in an ongoing season whose pending games all lack a
    prediction is also false -- correctly, since nothing about it was
    projected -- and `games_unscored > 0` is what distinguishes that from a
    season that is genuinely over.
  - **`schedule_complete` is no longer a flat 11-game FBS threshold**
    (re-simulation required). All 8 Ivy League teams in 2026 showed
    `schedule_complete = false` at `games_scheduled = games_simulated = 10,
    games_unscored = 0` -- the Ivy plays a 10-game regular season, so those
    schedules are complete, and the flag was driving a "these are floors" caveat
    about a conference whose seasons were fully described. The threshold is now
    the modal `games_scheduled` among the team's conference peers, clamped to
    `[standard - 1, standard]` for its division (FBS 12, FCS 11, DII 11, DIII 10).
    A side effect worth knowing: an FBS team at 11 of 12 published games whose
    conference modally plays 12 now reads **incomplete** where the old flat 11
    called it complete -- that projection really is missing a game.
  - **`p_bowl_eligible` is NULL outside FBS** (re-simulation required). Bowl
    eligibility is an FBS rule; the 6-win threshold was applied to every division,
    so Yale carried `p_bowl_eligible = 0.888` for a postseason the Ivy League does
    not have. `p_ten_plus` is unchanged and still populated everywhere -- a
    10-win season means the same thing in every division.

- **2026-07-26 — Season outlook: `api.season_outlook` added.** The warehouse
  had no representation of a *season* as an object -- only per-game point
  estimates -- so "what is this team's 2026 outlook" had no surface to read
  and downstream answers degraded to prose. `predictions.season_projections`
  (migration 043) materializes the Monte Carlo composition; this view exposes
  the latest snapshot per `(season, team, model_version)`.
  **This is the only way downstream consumers can reach projections at all:**
  `public.run_analyst_query` reads with `analyst_ro`'s access, which covers the
  `api` schema and deliberately nothing else, so a direct query against
  `predictions.season_projections` returns *permission denied for schema
  predictions* by design.
  Three caveats consumers must respect: projections cover only games actually
  **on the schedule** (check `schedule_complete` and `games_unscored` before
  comparing `projected_wins` to a full slate); v1 draws games
  **independently**, so `wins_p10`/`wins_p90` and `p_ten_plus` understate both
  tails; and `playoff_prob` ships **NULL** because the 12-team format's
  autobids and seeding are not modeled.

- **2026-07-23 — Penalty analytics layer: `api.penalty_log` + `api.team_penalties`
  added.** Discord users asked the bot for holding-call counts; nothing
  penalty-related existed in any exposed surface even though the warehouse
  held the raw material. Two new marts + views: `marts.team_penalty_box` /
  `api.team_penalties` pivot the official box-score `totalPenaltiesYards`
  EAV rows into per-(game, team) `penalties`/`penalty_yards` (+ opponent
  columns); `marts.penalty_log` / `api.penalty_log` derive a play-level
  penalty event log from `core.plays` (2004+) with BEST-EFFORT parsed
  `infraction`, `penalized_team`/`benefiting_team`, `penalty_yards`,
  `declined`/`offsetting`/`no_play` flags out of free-text `play_text`
  (four provider formats verified by live probe; unmatched rows classify as
  `'Unknown'`/NULL — unclassified, not absent; filter `parse_ok` for
  fully-attributed rows and treat counts as floors). Coverage floors
  (≥90% infraction, ≥50% attribution for seasons ≥2022) plus a
  box-vs-`stats.team_season_stats` cross-check are enforced by the
  re-runnable `src/schemas/api/validation_penalties.sql`. Consumers: reach
  via PostgREST or `run_analyst_query`; see
  `docs/handoffs/2026-07-23-penalty-views-for-bot.md` for bot wiring and a
  worked holding-calls query.

- **2026-07-23 — `api.team_history` gains `sp_offense`/`sp_defense` (additive,
  no consumer action needed); api-wide grant hardening.** A Discord user asked
  the bot for the defensive SP+ arc since 2022 and the bot concluded the
  warehouse only stores the offense/defense split for the current season --
  false (it's in `ratings.sp_ratings` and `marts.team_season_summary` for
  every loaded season, 2004+), but `api.team_history`, the natural view for
  multi-season questions, omitted the two columns its backing mart already
  carries. They are now exposed after `sp_rank` (view is DROP/CREATEd, so no
  column-order constraint). While shipping this, 23 of 38 api view definition
  files were found to carry no `GRANT` -- and 11 of those DROP/recreate their
  view, so any re-apply would strip `anon`/`authenticated` read access (the
  incident previously hit `api.leaderboard_teams`; there are no default
  privileges for the PostgREST roles in this database). Every api definition
  file now ends with `GRANT SELECT ON api.<view> TO anon, authenticated;`,
  pinned by the new static test `tests/test_api_grants.py`; prod behavior is
  guarded by the re-runnable `src/schemas/api/validation_team_history.sql`
  (SP+ split populated for Oklahoma/Clemson 2022-2024 + grant tripwire for
  `anon`/`authenticated`/`analyst_ro`).

- **2026-07-22 — `classification` on `public.team_epa_season` and
  `api.leaderboard_teams` is now SEASON-ACCURATE (consumer-visible semantics
  change; realignment fix).** Beta testers flagged North Dakota State's
  dominant 2025 FCS season (12-1, 0.40 EPA/play) appearing inside the 2025
  FBS partition on FBS leaderboards. Root cause: both views derived
  `classification` from a deduped `ref.teams` join, and `ref.teams` mirrors
  CFBD `/teams` -- **current** membership, not historical. NDSU moved up to
  FBS (Mountain West) for 2026, so `ref.teams` now says `fbs` for NDSU, and
  that reclassified *every* historical NDSU season, including the FCS one it
  actually played in 2025. Any team that changes classification (realignment,
  reclassification) has the same bug in its historical seasons. Fixed by
  adding a `team_season_class` CTE to both views that derives classification
  per `(team, season)` from `core.games.home_classification` /
  `away_classification` (dlt snake_case of CFBD `homeClassification` /
  `awayClassification` -- the classification each team actually carried in
  its own games that season; same source used by `scripts/verify_load.py`
  and `scripts/generate_recaps.py`), deduped with
  `mode() WITHIN GROUP (ORDER BY classification)` per team-season (in case
  of disagreement across a team's games in one season), LEFT JOINed on
  `(team, season)`, and COALESCEd with the existing `ref.teams`-deduped CTE
  as a fallback for team-seasons with no loaded games in `core.games`. Rank
  windows (`off_epa_rank`/`def_epa_rank` on `public.team_epa_season`;
  `wins_rank`/`ppg_rank`/`defense_ppg_rank`/`epa_rank` on
  `api.leaderboard_teams`) still `PARTITION BY season, classification` --
  now season-accurate, so NDSU's 2025 season partitions correctly under FCS
  and its future 2026 season will partition under FBS. Column name and
  position unchanged on both views (`public.team_epa_season` still appends
  `classification` last per the `CREATE OR REPLACE VIEW` column-order
  constraint; `api.leaderboard_teams` DROPs and recreates, so no ordering
  constraint applies, and it wasn't reordered). `api.leaderboard_teams`
  keeps its in-file `GRANT SELECT ... TO anon, authenticated;` (re-granted
  on every apply since the DROP discards existing grants). Performance:
  `team_season_class` scans `core.games` (~90K rows) grouped by
  `(team, season)` in both views -- acceptable at this scale. Files:
  `src/schemas/public/002_marts_views.sql`,
  `src/schemas/api/005_leaderboard_teams.sql`. New regression test:
  `tests/test_api_views.py::TestLeaderboardTeams::test_classification_is_season_accurate`
  asserts `api.leaderboard_teams` classification for North Dakota State,
  season 2025, is `'fcs'`. The existing `test_epa_rank_scoped_to_fbs` (max
  `epa_rank` among FBS rows `<= 140`) still holds. Deploy manifest:
  `deploys/season-classification-manifest.json`.

- **2026-07-22 — `api.coach_records` added (view authored, pending deploy).**
  Beta testers (sports bettors) asked for "coaches' records straight-up AND
  against-the-spread, ranked by win percentage" -- nothing coach-related
  existed in the frontend even though the warehouse had the pieces at
  mismatched grains (`ref.coaches`/`ref.coaches__seasons` at coach-season
  grain, `marts.team_ats_records` at team-season grain). New view
  `api.coach_records` (`src/schemas/api/038_coach_records.sql`) aggregates a
  coach-season CTE (built directly from `ref.coaches`/`ref.coaches__seasons`,
  the same join idiom as `marts.coach_record`/`marts.coaching_tenure`)
  LEFT JOINed per-season to `marts.team_ats_records` on team name + year (no
  shared surrogate id), then grouped up to **coach x team (career-at-school)
  grain** -- distinct from `api.coaching_history`, which splits a coach's
  non-contiguous stints at one school into separate tenure rows. Columns:
  `coach_name`, `first_name`, `last_name`, `team`, `first_season`,
  `last_season`, `seasons_count`, `games`, `wins`, `losses`, `ties`,
  `win_pct`, `ats_games`, `ats_wins`, `ats_losses`, `ats_pushes`,
  `ats_win_pct`, `seasons_with_ats_data`. **Caveats:** (1) coach attribution
  is whole-season -- `ref.coaches__seasons` attributes an entire season to
  one head coach per school, so mid-season coaching changes (e.g. an interim
  coach finishing a season) are not splittable at this grain; treat records
  as season-or-larger-grain only, never per-game. (2) ATS coverage is
  partial -- `marts.team_ats_records` doesn't extend back through every
  coach's full career (older seasons predate consistently tracked betting
  lines), so `ats_*` columns can be NULL or based on fewer seasons than the
  straight-up record; use `seasons_with_ats_data` to gauge coverage per row.
  Deploy manifest: `deploys/coach-records-manifest.json`.

- **2026-07-22 — FBS rank scoping fix: `api.leaderboard_teams` and
  `public.team_epa_season` rank columns are now computed WITHIN classification
  (consumer-visible semantics change).** Beta testers found Oklahoma's EPA
  rank showing "#176" (FBS has ~136 teams) and FCS teams (e.g. North Dakota
  State) appearing on the EPA leaderboard. Root cause: every rank column on
  these two views was a `RANK() OVER (PARTITION BY season ...)` computed
  across **all** classifications (FBS + FCS + lower), because none of the
  underlying marts carry a `classification` column -- only `ref.teams` does.
  Fixed at the view layer only (no matview rebuilds):
  - **`api.leaderboard_teams`** (`src/schemas/api/005_leaderboard_teams.sql`):
    added a `classification` column (LEFT JOIN to a `ref.teams`-deduped CTE,
    same dedup pattern as `api.team_playcalling_profile`); `wins_rank`,
    `ppg_rank`, `defense_ppg_rank`, and `epa_rank` are now
    `PARTITION BY tss.season, classification` instead of `PARTITION BY
    tss.season`. **All rows are still returned** -- there is no `WHERE
    classification = 'fbs'` filter on this view; consumers must filter
    client-side same as before, but ranks are now scoped within whichever
    classification each row belongs to (FBS ranked among ~136 FBS peers, FCS
    among FCS peers, etc).
  - **`public.team_epa_season`** (`src/schemas/public/002_marts_views.sql`):
    added a `classification` column via the same dedup join; `off_epa_rank`
    and `def_epa_rank` are now `PARTITION BY e.season, classification`
    instead of `PARTITION BY e.season`. All pre-existing columns kept their
    names and relative order -- `classification` and the two rank columns
    are appended, so `SELECT *` consumers (cfb-app's team page) keep working
    unchanged aside from gaining the new column.
  - **Scope-checked but not changed:** `marts.team_wepa_season`
    (`epa_rank`/`defense_rank`, exposed via `api.team_wepa_season`) sources
    from `metrics.wepa_team_season`, itself a passthrough of CFBD's
    `/wepa/team/season` endpoint. That table has no `classification` column
    at all (dlt-created straight from the CFBD payload) and its row count
    (1,587 rows across the `metrics` year range 2014-2026) averages ~130
    teams/season -- consistent with FBS-only coverage (FBS has run
    127-136 teams over that span), not the 250+ a combined FBS+FCS count
    would produce. CFBD's WEPA endpoint appears to be FBS-only at the
    source; left unchanged, and its ranks are not scoped by classification.
  - **Scope-checked and confirmed affected, but not surfaced anywhere yet:**
    `marts.team_adjusted_epa` (`off_rank`/`def_rank`/`net_rank`) is built
    from `analytics.adjusted_epa_build`
    (`scripts/compute_adjusted_epa.py`), whose team list comes from
    `marts.play_epa` with no classification filter -- any FCS team that
    plays an FBS opponent gets plays recorded and is included in the ridge
    fit and its ranks, so this mart *is* affected by the same root cause.
    However, `off_rank`/`def_rank`/`net_rank` are not currently exposed
    through any `api.*` or `public.*` view -- there is no `api.team_adjusted_epa`
    view, and the two views that reference this mart
    (`marts.team_week_features` / `api.team_week_features`,
    `marts.adjusted_epa_week` / `api.adjusted_epa_week`) pull `adj_epa_off`/
    `adj_epa_def`/`adj_epa_net` coefficient values or a different,
    already-unranked mart (`analytics.adjusted_epa_week_build`), not this
    mart's rank columns. No view-layer change made; flagging here so a
    future `api.team_adjusted_epa` view (if ever added) scopes ranks by
    classification from day one.
  - New tests: `tests/test_api_views.py::TestLeaderboardTeams::test_epa_rank_scoped_to_fbs`
    (modeled on `TestTeamDetail::test_only_fbs_teams`) asserts
    `MAX(epa_rank)` among `classification = 'fbs'` rows for the most recent
    season stays `<= 140`. `public.team_epa_season` is not contract-tested
    anywhere in `tests/` (only the underlying `marts.team_epa_season` is, in
    `tests/test_marts.py`), so no public-view test was added for it.

- **2026-07-21 — `api.game_recaps` added (Deployed).** P3.3 Lane D: nightly
  LLM-generated game recaps, one row per completed FBS game (season >= 2014), written by
  `scripts/generate_recaps.py` (model `claude-haiku-4-5`) from warehouse facts only --
  scores, top-EPA plays, win-probability swings when available, box-score leaders, and the
  betting-line result. **Content is LLM-generated from warehouse facts, not CFBD data** --
  treat as editorial/narrative content, not a structured stat, and do not assume two reads
  of the same game return byte-identical prose. A game is regenerated only when an operator
  flips `analytics.game_recaps.regenerate` true; otherwise a recap is written once and left
  as-is. A missing `game_id` means "not yet generated," not "no recap available." cfb-app
  consumer note: render `headline`/`recap` as prose, not as data to parse or chart, and treat
  `wp_available = false` as a signal the recap's momentum framing came from an EPA-only
  fallback rather than real win-probability data. Backed by `analytics.game_recaps`
  (`src/schemas/migrations/031_game_recaps.sql`); exposed via
  `src/schemas/api/037_game_recaps.sql`. **Deployed 2026-07-21** (see
  `deploys/p33-apply-manifest.json`); do not query until this entry is updated to
  **Live**/**Deployed**.
- **2026-07-21 — `api.game_win_probability` authored, pending deploy (P3.2 Lane B).**
  New view over a new `metrics.win_probability` table: in-game (per-play) win
  probability, one row per snap, loaded per-game from `/metrics/wp?gameId=<id>`
  (`src/pipelines/sources/metrics.py::win_probability_resource`,
  `src/pipelines/run.py::run_metrics_wp_pipeline`; replaces a dead year-driven
  resource that always 400'd -- see `docs/pipeline-manifest.md` row 47).
  **This is distinct from Tier 2's house win probability
  (`api.game_elo_history`/`api.game_predictions`):** this view is CFBD's own
  in-play model, driven by real-time game state across the whole game;
  Tier 2's is a single pregame number per model per game, computed from house
  Elo/EPA. **Status is Pending deploy, not Live** -- the source, migration
  (`src/schemas/migrations/026_win_probability_indexes.sql`), and view
  (`src/schemas/api/033_game_win_probability.sql`) are authored and
  unit-tested but have not run against the live database yet; see
  `deploys/p32-backfill-manifests.md` for the deploy sequence. **Coverage
  caveat:** even once deployed, coverage starts at 2014 (the `metrics` year
  range) and is only as complete as the backfill that has actually run --
  query `metrics.win_probability` (or this view) for a specific `game_id`
  and expect zero rows for any game not yet backfilled, not an error.
  **Absent-rows fallback:** a game with no in-game win-probability rows
  (not yet backfilled, or CFBD never computed WP for it) simply returns an
  empty result set from this view -- callers should treat that as "not
  available for this game" and fall back to `api.game_elo_history`'s
  pregame number if a win-probability figure is required, not treat it as a
  data-quality failure the way an empty `api.game_detail` row would be.
  Do not add this view to `tests/test_api_views.py`'s inventory until it is
  confirmed live (repo sequencing rule, see
  `docs/plans/2026-07-19-tier1-analytics-unlock-plan.md`).
- **2026-07-21 — Tier 3: walk-forward honesty (leak-free blend backtest), fitted_v1 model
  (wired into daily), features.team_week substrate, live scoreboard polling + house live win
  prob. Honest blend ATS>=6 is 50.1% -- the previously documented 56.1% was in-season EPA
  leakage, now eliminated.**
  - **Walk-forward honesty:** `scripts/compute_predictions.py --as-of-week` backfills
    `elo_epa_blend_v1` using `analytics.adjusted_epa_week_build` coefficients as of each game's
    own week (prior-season fallback, else Elo-only), closing the in-season EPA leakage that
    inflated the old backtest. In the 2026-07-21 pre-F04 retrospective reconstruction,
    `elo_epa_blend_v1` ATS at `|edge|>=6` = 50.1%
    (n=3,462) vs. `elo_v1` = 50.3% -- nobody beats the closing line; the blend still edges
    `elo_v1` on margin MAE (16.31 vs 16.46). Those rows are now `legacy_unknown` history and
    do not populate the current strict prospective `marts.prediction_accuracy` surface.
  - **`fitted_v1` model (new, wired into the daily load):** a ridge-margin + IRLS/Platt-
    calibrated win-probability model trained on `features.team_week`
    (`scripts/train_model.py`, `scripts/tune_params.py`). The 2026-07-21 retrospective Gate B
    passed: `fitted_v1` beats
    `elo_v1` on walk-forward MAE (14.99 vs 16.46) and Brier (0.182 vs 0.187) every season
    2018-2025. `scripts/score_fitted.py --upcoming` now runs daily, scoring upcoming games
    into `predictions.game_predictions`.
  - **`features.team_week` substrate (new schema):** the as-of feature vector entering each
    team's game -- house Elo, opponent-adjusted EPA, season-to-date production/havoc, and
    preseason-known constants -- written by `scripts/build_features.py --incremental`.
    `features.model_coefficients` / `features.model_metadata` hold frozen walk-forward
    `fitted_v1` fits. Exposed via `marts.team_week_features` / `api.team_week_features`;
    `features.*` internals are contract-internal like `analytics.*`.
  - **`analytics.adjusted_epa_week_build` (new):** walk-forward ridge-adjusted-EPA
    coefficients per `(team, season, week_index)`, entering that week only (no leakage),
    written by `scripts/compute_adjusted_epa_week.py --incremental`. Exposed via
    `marts.adjusted_epa_week` / `api.adjusted_epa_week`.
  - **Live scoreboard polling (new `live` schema):** `live.scoreboard_snapshots` (append-only
    `/scoreboard` poll ticks, one row per game per tick) and `live.wp_params` (single-row
    calibration, `sigma` seeded at 16, fit later by `scripts/calibrate_live_wp.py`). Polled
    every 5 minutes on Saturdays by `.github/workflows/live-scoreboard.yml`
    (`scripts/poll_scoreboard.py`, games-today guard). Exposed as `api.live_scoreboard`, a
    **plain view** (not materialized, so it is always current as of the latest poll tick) --
    legitimately empty outside Saturday polling windows, not a data-quality failure.
  - **In-game win probability data** (`metrics.win_probability`, 2014-2025, ~1M+ rows) was
    loaded by the parallel P3.2 pipeline workstream (`load_season --sources metrics_wp`, their
    branch, unmerged as of this entry) -- noted here for awareness; that pipeline's own
    contract entry will follow when it merges.
  - `api/033` is reserved for the parallel P3.2 win-probability branch
    (`api.game_win_probability`) -- not claimed by this entry.
  - New API views: `api.team_week_features` (034), `api.live_scoreboard` (035),
    `api.adjusted_epa_week` (036). New marts: `marts.team_week_features` (039),
    `marts.adjusted_epa_week` (040). `marts.refresh_all()` now refreshes 39 materialized views
    in 7 dependency layers (was 37 in 6 layers); the API view count is now 35 (was 32).
  - cfb-app should regenerate `supabase gen types` to pick up the new `features`/`live` schemas
    and the new views.

- **2026-07-21 — Tier 2 analytics: house Elo, ridge-adjusted EPA, scored edges, predictions.**
  Five new `marts.*` materialized views and five new `api.*` views add a house-generated
  opinion layer on top of the warehouse's authoritative CFBD data. All of it is
  **transparent math -- no fitted ML model**: `elo_v1` is Elo-only, `elo_epa_blend_v1` blends
  0.6*Elo + 0.4*ridge-adjusted EPA; both are closed-form and reproducible from the SQL/Python
  alone (`scripts/compute_house_elo.py`, `scripts/compute_adjusted_epa.py`,
  `scripts/compute_predictions.py`; see `docs/plans/2026-07-21-tier2-analytics-plan.md`).
  - **House Elo:** `marts.house_elo` (season-end rating per team-season, ranked, with a
    `low_confidence` flag for thin seasons) and `marts.house_elo_game` (game-grain pregame/
    postgame Elo, win probability, expected-vs-actual margin) -- exposed as `api.team_elo` and
    `api.game_elo_history`. Full history from 1869; CFBD's own Elo (coverage ~2015+) is carried
    alongside purely for side-by-side comparison, not used in the computation.
  - **Ridge-adjusted EPA:** `marts.team_adjusted_epa` -- opponent-adjusted offensive/defensive
    EPA per team-season from a ridge regression (lambda=200) over `marts.play_epa`, 2004+, with
    CFBD's WEPA (`marts.team_wepa_season`) joined in as a sanity check only. Not exposed as its
    own API view; it feeds the predictions below.
  - **Scored edges:** `marts.scored_matchup_edges` -- house expected margin/win probability vs.
    the market line for **upcoming** games only, with the resulting `edge` and `edge_pick`.
    Normally empty out of season -- that is expected behavior, not a data-quality failure.
    Exposed as `api.scored_matchup_edges`.
  - **Predictions:** new `predictions` schema (`predictions.game_predictions`) holds
    an immutable ledger keyed by `prediction_id` after F04. Both prediction writers
    append explicit modes and captured provenance. Prefer `api.game_predictions`
    for latest published forecasts and `api.prediction_history` for all modes.
  - **Published accuracy surface (F04):** `marts.prediction_accuracy` -- scoring of
    forecasts published strictly before known kickoff (margin MAE/RMSE,
    ATS record, Brier score vs. CFBD's own pregame win probability) by season, model, and
    edge-threshold. Exposed as `api.prediction_accuracy`.
  - **`marts.matchup_edges` (016) is now documented as style-only.** It predates house Elo/EPA
    and is an unvalidated style-matchup scorer; prediction use should read
    `marts.scored_matchup_edges` instead.
  - `marts.refresh_all()` now refreshes 37 materialized views in 6 dependency layers (was 32
    in 5 layers); the daily workflow runs the three compute scripts and an explicit
    `refresh_marts.py --views` pass over the 5 new Tier 2 marts after the season load step.
  - cfb-app should regenerate `supabase gen types` to pick up the new `predictions` schema and
    the new/changed views.

- **2026-07-20 — cfb-app fully contract-compliant.** As of cfb-app PRs #15-#17, the app has
  zero direct `core.*` access (a repo-side contract-guard test enforces this), consumes
  `api.game_drives` / `api.game_plays` / `api.poll_rankings` / `api.matchup`, and ships new
  `/rivals` and `/compare` pages on the contracted surface. Deprecated raw access from the
  2026-07-20 views entry below can now be considered fully retired.

- **2026-07-20 — Added `api.game_drives`, `api.game_plays`, `api.poll_rankings`.**
  Closes the Phase 0 Lane D gap where cfb-app queried `core.drives`, `core.plays`, and
  `core.rankings` directly, in violation of Contract Rule 4. Direct downstream access to
  those three raw `core.*` tables is now **deprecated** -- migrate to the new `api.*`
  views.

- **2026-07-20 — Rankings merge key fixed; `api.poll_rankings` gains `season_type`.**
  The suspected data-integrity risk was confirmed live and fixed the same day: the old
  merge key `[season, week, poll, rank]` dropped one team whenever a poll had a rank tie
  (55 AP weeks were short) and let the postseason final poll (reported as week 1)
  overwrite regular-season week 1. The pipeline now merges on
  `[season, season_type, week, poll, school]`, history was reloaded 2000-2025, and the
  view exposes `season_type`. **Consumers of `api.poll_rankings` should filter
  `season_type = 'regular'` for weekly polls** (the final poll is
  `season_type = 'postseason'`, week 1) and must tolerate duplicate rank values within
  a week (tied teams share a rank; the next rank is skipped).

- **2026-07-19 — `get_trajectory_averages` default season end now tracks loaded data.**
  `p_season_end` default changed from a pinned `2025` to `NULL`, which resolves to the
  latest season present in `public.team_season_trajectory`. Callers omitting the argument
  will start receiving 2026 rows as they materialize; explicit arguments behave unchanged.

- **2026-07-23 — `get_red_zone_splits` correctness fix (behavioral change, no signature change).**
  The trips CTE filtered `core.drives` on the absolute `start_yardline` column (`>= 80`), a
  direction-dependent junk predicate: trip counts matched no real red-zone definition and
  defensive red-zone TDs allowed collapsed to ~0. A red-zone trip is now play-derived (any
  snap at `yards_to_goal <= 20`), with outcomes taken from the drive row joined on
  `(game_id, drive_number)` and casing-tolerant `drive_result` matching; the EPA sub-CTE's
  identical absolute-yardline bug is fixed the same way. All consumers (cfb-app team pages,
  MCP `situational_splits`, Discord bot) receive corrected numbers automatically — expect
  large jumps (e.g. Oklahoma 2025 offense 12 → 38 trips). The four sibling split RPCs were
  audited and do not share the defect. Guarded by `tests/test_split_rpcs.py` and the
  re-runnable `src/schemas/public/validation_situational_splits.sql`.

- **2026-07-19 — Tier 1 analytics unlock.**
  - **Garbage-time exclusion (behavioral change, no signature change):** the five split RPCs
    (`get_home_away_splits`, `get_conference_splits`, `get_red_zone_splits`,
    `get_down_distance_splits`, `get_field_position_splits`) now filter out garbage-time
    plays via `public.is_garbage_time()`. Output values shift slightly (garbage-time plays
    previously inflated/deflated per-play splits); arguments and return shapes are unchanged.
  - **`get_player_detail` additive columns (return-type recreate):** gains
    `wepa_passing`, `wepa_rushing`, `paar` (opponent-adjusted EPA and kicker points-above-
    average-replacement from `marts.player_wepa_season`). The function was dropped and
    recreated to change its `RETURNS TABLE` signature; callers selecting columns by name are
    unaffected.
  - **Player EPA attribution rebuilt on athlete_id (additive):** `marts.player_game_epa` and
    `marts.player_season_epa` gain an `athlete_id` column and a new `receiving` play_category
    (alongside existing `passing`/`rushing`). Attribution now joins CFBD's `stats.play_stats`
    athlete-to-play link table instead of regex-parsing play text; coverage starts ~2014
    (previously 2004+) since `stats.play_stats` does not extend earlier.
  - **`marts.defensive_havoc` havoc rates re-sourced (additive):** havoc-rate columns are now
    sourced from authoritative `stats.game_havoc` instead of a play-text heuristic; gains
    `front_seven_havoc_rate` and `db_havoc_rate` (also added to `public.defensive_havoc`).
    Disruptive counts (sacks, interceptions, fumbles, TFLs, stuffs) remain plays-derived
    approximations, unchanged.
  - **Six new `api.*` views and five new `marts.*` materialized views added** — see the API
    Views and Marts tables below (`team_wepa_season`, `player_wepa_leaders`/
    `player_wepa_season`, `team_returning_production`/`returning_production`,
    `player_usage_leaders`/`player_usage`, `team_ats`/`team_ats_records`, `line_movement`).
  - cfb-app should regenerate `supabase gen types` to pick up the new/changed columns and
    views.

---

## Contract Rules

1. **API views and RPCs are versioned.** Breaking changes require a migration and coordination
   with downstream consumers before deployment.
2. **Column additions are non-breaking.** Adding a column to a public view is safe.
3. **Column removals and renames are breaking.** These require a deprecation period or a new
   view version (e.g. `api.team_detail_v2`).
4. **Raw table access is internal.** Downstream repos must never query raw tables directly --
   use API views or RPCs instead.
5. **`supabase gen types` output is the canonical TypeScript definition.** Frontend repos
   regenerate types after any schema change.
6. **Materialized views in `marts.*` are public for read access** but their refresh schedule
   is internal. Do not assume real-time freshness.
7. **`analytics.*` materialized views are internal.** They may be promoted to public in the
   future but are not yet contracted.

---

## Consumer: cfb-app

cfb-app is the main analytics dashboard. It consumes the broadest surface area.

### API Views (schema: `api`)

These are the primary PostgREST-accessible views. Queries go through Supabase client libraries.

| View | Status | Rows | Description |
|------|--------|------|-------------|
| `api.team_detail` | **Deployed** | 136 | Single team page: current season stats, ratings, EPA. Columns: school, mascot, abbreviation, color, alternate_color, logo_url, conference, classification, current_season, games, wins, losses, conf_wins, conf_losses, ppg, opp_ppg, avg_margin, sp_rating, sp_rank, sp_offense, sp_defense, elo, fpi, core_overall, core_offense, core_defense, epa_per_play, epa_tier, success_rate, explosiveness, recruiting_rank, recruiting_points (core_* added 2026-08-08; 2016+ only, NULL = not-rated, core_defense lower-better) |
| `api.team_history` | **Deployed** | 3,667 | Multi-season team history with records, ratings, EPA trends. Columns: team, season, conference, games, wins, losses, conf_wins, conf_losses, ppg, opp_ppg, avg_margin, sp_rating, sp_rank, sp_offense, sp_defense, elo, fpi, core_overall, core_offense, core_defense, epa_per_play, epa_tier, success_rate, explosiveness, total_plays, recruiting_rank, recruiting_points (sp_offense/sp_defense added 2026-07-23; core_* added 2026-08-08, 2016+ only, NULL = not-rated, core_defense lower-better) |
| `api.core_ratings` | **Deployed** | ~1,400 | CFBD CORE ratings by team-season, 2016+ only. Columns: season, team, conference, overall, offense, defense, offense_plays, defense_plays, through_week, through_season_type, model_version, overall_rank, offense_rank, defense_rank. `defense` is LOWER-better (`defense_rank` is ranked ascending accordingly); `overall = offense - defense`; in-season rows are snapshots through `through_week`. Backed by `marts.core_ratings`. |
| `api.game_detail` | **Deployed** | 45,897 | Single game: teams, scores, betting lines, EPA, venue. Columns: game_id, season, week, season_type, start_date, completed, home_team, away_team, home_points, away_points, winner, point_diff, home_spread, over_under, spread_result, ou_result, home_epa, away_epa, pregame_home_win_prob, venue, attendance, excitement_index |
| `api.matchup` | **Deployed** | 11,975 | Head-to-head matchup history and current season comparison. Columns: team1, team2, total_games, team1_wins, team2_wins, ties, first_meeting, last_meeting, recent_results (JSONB array), team1/team2 current season stats |
| `api.leaderboard_teams` | **Deployed** | 3,667 | Team leaderboard with rankings, ratings, EPA. Columns: team, conference, season, classification, wins, losses, win_pct, ppg, opp_ppg, sp_rank, epa_per_play, epa_tier, wins_rank, ppg_rank, defense_ppg_rank, epa_rank. Rank columns are scoped `PARTITION BY season, classification` (see 2026-07-22 changelog entry) -- all rows still returned, no `WHERE fbs` filter. |
| `api.roster_lookup` | **Deployed** | 340,855 | Stable roster view for player matching |
| `api.expected_points` | **Deployed** | 483 | House drive EP per (era, state): era, state, down, distance_bucket, field_zone, yards_to_goal_min/max, n_obs, ep_drive, ep_net (populated 2026-08-08: next-score basis, CAN be negative), p_td, p_fg, p_punt, p_turnover, se_boot (nullable: NULL after a --no-bootstrap recompute, render as no-interval not +/-0), computed_at. Drive basis, era-scoped, d4 go-conditional — see 2026-08-08 changelog entry. |
| `api.penalty_log` | **Deployed** | ~250K | Play-derived penalty events (2004+), best-effort parsed from play_text. Columns: play_id, game_id, season, week, season_type, period, down, distance, offense, defense, play_type, is_penalty_play_type, penalized_team, benefiting_team, infraction, penalty_yards, declined, offsetting, no_play, multi_penalty, yards_gained, ppa, play_text, parse_ok. 'Unknown'/NULL = unclassified, not absent (see 2026-07-23 changelog). |
| `api.team_penalties` | **Deployed** | ~42K | Official box-score penalty counts per (game, team) from totalPenaltiesYards. Columns: game_id, season, week, season_type, team, opponent, home_away, penalties, penalty_yards, opponent_penalties, opponent_penalty_yards. |
| `api.recruit_lookup` | **Deployed** | 67,179 | Stable recruiting view for recruit data |
| `api.player_season_leaders` | **Deployed** | 152,966 | Season stat leaders by category (passing, rushing, receiving, defensive). Columns: season, category, player_id, player_name, team, yards, touchdowns, interceptions, pct, attempts, completions, carries, yards_per_carry, receptions, yards_per_reception, longest, total_tackles, solo_tackles, sacks, tackles_for_loss, passes_defended, yards_rank |
| `api.player_detail` | **Deployed** | 340,878 | Single player page: bio, recruiting, season stats, PPA, and a compact season-overview payload. One row per (player_id, season, team) -- recruiting join deduped 2026-08-30 (was fanning out for reclassified players; see 2026-08-30 changelog entry). Columns: player_id, name, team, position, season, height, weight, jersey, home_city, home_state, stars, recruit_rating, national_ranking, recruit_class, pass_att, pass_cmp, pass_yds, pass_td, pass_int, pass_pct, rush_car, rush_yds, rush_td, rush_ypc, rec, rec_yds, rec_td, rec_ypr, tackles, sacks, tfl, pass_def, ppa_avg, ppa_total, games, usage_overall, usage_pass, usage_rush, ppa_overview_avg, ppa_overview_total (last six added 2026-08-30, from stats.player_season_overview via a fanout-proof LATERAL join) |
| `api.player_comparison` | **Deployed** | 127,333 | Player stats with positional percentiles, backed by matview. Columns: all player_detail columns PLUS position_group, pass_yds_pctl, pass_td_pctl, pass_pct_pctl, rush_yds_pctl, rush_td_pctl, rush_ypc_pctl, rec_yds_pctl, rec_td_pctl, tackles_pctl, sacks_pctl, tfl_pctl, ppa_avg_pctl |
| `api.game_player_leaders` | **Deployed** | 4,194,621 | Per-game player stats flattened from dlt hierarchy. Columns: game_id, season, team, conference, home_away, category, stat_type, player_id, player_name, stat |
| `api.game_box_score` | **Deployed** | 1,178,727 | Per-game team stats in EAV format. Columns: game_id, season, team, home_away, category, stat_value |
| `api.game_line_scores` | **Deployed** | 45,897 | Game line scores pivoted into Q1-Q4 columns with OT periods summed. Columns: game_id, season, home_q1, home_q2, home_q3, home_q4, home_ot, away_q1, away_q2, away_q3, away_q4, away_ot |
| `api.team_playcalling_profile` | **Deployed** | 4,627 | Team playcalling identity with situational tendencies and percentile rankings. One row per team-season. Columns: team, season, conference, games_played, overall_run_rate, early_down_run_rate, third_down_pass_rate, red_zone_run_rate, overall_success_rate, overall_avg_epa, third_down_success_rate, red_zone_success_rate, leading_run_rate, trailing_run_rate, run_rate_delta, pace_plays_per_game, overall_run_rate_pctl, early_down_run_rate_pctl, third_down_pass_rate_pctl, overall_epa_pctl, third_down_success_pctl, red_zone_success_pctl, run_rate_delta_pctl, pace_pctl |
| `api.coaching_history` | **Deployed** | 2,752 | Coaching tenure analytics: career spans, W-L records, talent metrics. One row per coach-team-tenure. Columns: coach_id, first_name, last_name, team, tenure_start, tenure_end, seasons_count, total_wins, total_losses, win_pct, conf_wins, conf_losses, conf_win_pct, bowl_games, bowl_wins, inherited_talent_rank, year3_talent_rank, talent_improvement, is_active (`coach_id` added 2026-08-30, additive -- `ref.coach_seasons`' coach__id matched by name+team+year, NULL where ambiguous/unmatched) |
| `api.coach_records` | **Pending deploy** | -- | Coach career record by school, straight-up and against-the-spread, for ranking coaches by win percentage. One row per coach-team (career-at-school grain, unlike `api.coaching_history`'s per-tenure grain). Columns: coach_id, coach_name, first_name, last_name, team, first_season, last_season, seasons_count, games, wins, losses, ties, win_pct, ats_games, ats_wins, ats_losses, ats_pushes, ats_win_pct, seasons_with_ats_data. Coach attribution is whole-season (no mid-season splits); `ats_*` coverage is partial pre-lines-era -- see `seasons_with_ats_data` and the 2026-07-22 changelog entry. `coach_id` added 2026-08-30 (additive, same matching rule as `api.coaching_history`). |
| `api.passing_charting_player_season` | **Pending deploy** | -- | Passing charting by player-season, 2025+: air yards, aDOT, YAC plus box-score passing columns. Columns: season, player_id, player, team, conference, position, attempts, completions, interceptions, completion_rate, total_air_yards, average_depth_of_target, air_yards_attempts_available, total_yards_after_catch, average_yards_after_catch, yards_after_catch_attempts_available. Two separate coverage denominators -- never merge them. Added 2026-08-30, see changelog entry. |
| `api.passing_charting_target_season` | **Pending deploy** | -- | Receiver-grain (target) passing charting by season, 2025+ -- cfb-app's first receiving-analysis surface. Columns: target_id, target, season, team_id, team, targets_charted, receptions, total_air_yards, average_depth_of_target, air_yards_charted_plays, total_yards_after_catch, average_yards_after_catch, yards_after_catch_charted_plays, target_share_charted, partial_share. `target_share_charted` is a share of CHARTED targets only. Added 2026-08-30, see changelog entry. |
| `api.passing_charting_team_season` | **Pending deploy** | -- | Team-season passing charting, offense and defense sides, 2025+. Columns: season, team, conference, offense_total_air_yards, offense_average_depth_of_target, offense_air_yards_attempts_available, offense_total_yards_after_catch, offense_average_yards_after_catch, offense_yards_after_catch_attempts_available, and the defense_ equivalents. `defense_*` is this team's passing DEFENSE, not the opponent's offense. Added 2026-08-30, see changelog entry. |
| `api.coach_tenures` | **Pending deploy** | -- | CFBD's own continuous coach-tenure record, distinct from `api.coaching_history`. Grain: (coach_id, team_id, tenure_start). Columns: coach_id, coach_name, team_id, team, tenure_start, tenure_end (NULL = active), hire_date, is_interim, record_games, record_wins, record_losses, record_ties, record_win_percentage, classification. May be empty until the `coach_tenures` backfill has run. Added 2026-08-30, see changelog entry. |
| `api.refresh_campaign_status` | **Pending deploy** | -- | Per-(campaign, season) progress against the migration-051 refresh ledger (`meta.refresh_campaigns`/`meta.refresh_progress`) -- scope-invalidate a cached historical answer for one season instead of an entire in-progress corrections campaign. Plain view, no mart. Columns: campaign, season, games_refreshed, games_no_data, completed_at, last_finalized_at. Added 2026-08-30, see changelog entry. |
| `api.rushing_charting_player_season` | **Deployed** | 1,698 | Rushing charting by player-season, 2025+: direction-eligible carries, yardage tiers, success rate, PPA, stuff rate, power success, explosiveness. Columns: season, player_id, player, team, conference, position, attempts, rushing_yards_available, individual_attempts, unattributed_attempts, sacks, kneels, team_rushes, multi_carrier_attempts, direction_eligible_attempts, direction_available_attempts, total_rushing_yards, yards_per_carry, success_rate, ppa, total_ppa, line_yards, line_yards_total, second_level_yards, second_level_yards_total, open_field_yards, open_field_yards_total, stuff_rate, power_success, explosiveness. NULL on a rate/yardage-tier metric means those carries were not charted (0 is a real value); `rushing_yards_available` (yardage tiers) and `direction_eligible_attempts`/`direction_available_attempts` (direction splits) are the coverage denominators and are never interchangeable. Direction splits live in `api.rushing_charting_direction_season`, not here. CONTRACT (R10): player totals never reconcile to team totals in `api.rushing_charting_team_season` -- CFBD attributes some carries to team-only/multi-carrier/unresolved buckets that never attach to a player. Added 2026-09-03, see changelog entry. |
| `api.rushing_charting_team_season` | **Deployed** | 152 | Team-season rushing charting, offense and defense sides, 2025+. Columns: season, team_id, team, conference, offense_attempts, offense_rushing_yards_available, offense_total_rushing_yards, offense_yards_per_carry, offense_individual_attempts, offense_unattributed_attempts, offense_sacks, offense_kneels, offense_team_rushes, offense_multi_carrier_attempts, offense_direction_eligible_attempts, offense_direction_available_attempts, offense_success_rate, offense_ppa, offense_total_ppa, offense_line_yards, offense_line_yards_total, offense_second_level_yards, offense_second_level_yards_total, offense_open_field_yards, offense_open_field_yards_total, offense_stuff_rate, offense_power_success, offense_explosiveness, offense_touchdown_status_available, offense_rushing_touchdowns, and the defense_ equivalents. `defense_*` is this team's run DEFENSE (what opposing offenses did against them), not the opponent's own offensive row. NULL on a metric means those carries were not charted, 0 is a real value; the `*_rushing_yards_available`/`*_direction_eligible_attempts`/`*_direction_available_attempts`/`*_touchdown_status_available` columns per side are the charting-coverage denominators for their respective metric families. CONTRACT (R10): team totals never reconcile to the sum of `api.rushing_charting_player_season` rows for that team. `team_id` is numeric (joins `ref.teams(id)`), derived from the (season, offense-name -> offense_id) mapping in `stats.rushing_plays`; NULL when that mapping is ambiguous (never-guess). Added 2026-09-03, see changelog entry. |
| `api.rushing_charting_direction_season` | **Deployed** | 8,008 | Rushing charting direction splits, 2025+, one row per (season, entity_type, entity_id, team, side, direction). Columns: season, entity_type (player\|team), entity_id (text), team, team_id (numeric, nullable on ambiguous name mapping), side (offense\|defense; players are offense only), direction (left\|middle\|right\|unknown), carries, yards, yards_per_carry, success_rate, ppa, total_ppa, line_yards, line_yards_total, second_level_yards, second_level_yards_total, open_field_yards, open_field_yards_total, stuff_rate, power_success, explosiveness, direction_eligible_attempts, direction_available_attempts. FIXED FOUR-ROW GUARANTEE: every (entity, side) has exactly 4 rows, one per direction, even when every metric is NULL -- a player-season row always melts to 4 offense rows, a team-season row to 8 (4 offense + 4 defense). `unknown` is the UNRESOLVED remainder (direction_eligible_attempts - direction_available_attempts), read directly off the source rather than subtracted here, not a fourth charted direction. `direction_eligible_attempts`/`direction_available_attempts` are the direction-coverage denominators, constant across an (entity, side) block's 4 rows, and are never interchangeable with the yardage-tier/touchdown denominators on the player-season/team-season views (`available <= eligible` because `eligible - available` IS `unknown`'s carries). Shares are the consumer's to compute: a direction's share of RESOLVED carries (left/middle/right only, sums to 1) is `carries::numeric / NULLIF(direction_available_attempts, 0)`; a direction's share of ELIGIBLE carries including the unresolved remainder (all four rows, sums to 1) is `carries::numeric / NULLIF(direction_eligible_attempts, 0)`; never divide `unknown` by `available` (yields >100%) -- `unknown / eligible` is the coverage gap, not a share. NULL means no charted direction coverage for that entity/side, not an error; the fixed four-row melt guarantees rows with a zero denominator. CONTRACT (R10): player-row carries never reconcile to team-row carries for the same (season, team, offense). Added 2026-09-03, see changelog entry. |
| `api.recruiting_roi` | **Deployed** | 1,324 | Recruiting investment vs on-field outcomes. 4-year rolling BCR, wins over expected, draft production. One row per team-season. Columns: team, season, conference, blue_chip_ratio, avg_recruit_rating, total_wins, win_pct, epa_per_play, players_drafted, wins_over_expected, recruiting_efficiency, win_pct_pctl, epa_pctl, recruiting_efficiency_pctl |
| `api.transfer_portal_impact` | **Deployed** | 1,374 | Transfer portal activity correlated with team performance changes. Portal era (2021+). One row per team-season. Columns: team, season, conference, transfers_in, transfers_out, net_transfers, avg_transfer_stars, portal_dependency, win_delta, net_transfers_pctl, win_delta_pctl, portal_dependency_pctl |
| `api.conference_comparison` | **Deployed** | 347 | Conference-level season analytics with percentile rankings. One row per conference-season. Columns: conference, season, member_count, avg_wins, avg_sp_rating, avg_epa, avg_recruiting_rank, non_conf_win_pct, avg_sp_pctl, avg_epa_pctl, avg_recruiting_pctl, non_conf_win_pct_pctl |
| `api.team_wepa_season` | **Deployed** | -- | Opponent-adjusted EPA (WEPA) by team-season. One row per team-season. Columns: season, team_id, team, conference, epa_total, epa_passing, epa_rushing, epa_allowed_total, epa_allowed_passing, epa_allowed_rushing, success_rate_total (+ standard/passing-downs and allowed variants), rushing line/second-level/open-field/highlight yards (+ allowed), explosiveness, explosiveness_allowed, epa_rank, defense_rank |
| `api.player_wepa_leaders` | **Deployed** | -- | Player WEPA leaders: passing/rushing WEPA and kicker PAAR, tall grain. One row per season-athlete-category. Columns: season, athlete_id, athlete_name, position, team, conference, category (passing/rushing/kicking), wepa, paar, metric, plays, season_rank |
| `api.team_returning_production` | **Deployed** | -- | Returning production by team-season: total and percent of last season's PPA returning. One row per team-season. Columns: season, team, conference, total_ppa, total_passing_ppa, total_receiving_ppa, total_rushing_ppa, returning_ppa_pct, returning_passing_ppa_pct, returning_receiving_ppa_pct, returning_rushing_ppa_pct, usage, passing_usage, receiving_usage, rushing_usage, returning_rank |
| `api.player_usage_leaders` | **Deployed** | -- | Player usage rates by season: share of team plays overall and by down/situation. One row per season-athlete. Columns: season, athlete_id, player_name, position, team, conference, usage_overall, usage_pass, usage_rush, usage_first_down, usage_second_down, usage_third_down, usage_standard_downs, usage_passing_downs |
| `api.team_ats` | **Deployed** | -- | Team against-the-spread (ATS) records by season. One row per team-season. Columns: season, team_id, team, conference, games, ats_wins, ats_losses, ats_pushes, avg_cover_margin, ats_win_pct |
| `api.line_movement` | **Deployed** | -- | Betting line movement history from append-only daily snapshots of pending games. One row per (game, provider, captured_at) snapshot. Columns: captured_at, game_id, season, week, home_team, away_team, provider, spread, formatted_spread, over_under, home_moneyline, away_moneyline, line_hash. `spread` is the home team's line in points; negative means the home team is favored. Half points are NULL until migration 088 is deployed. |
| `api.game_drives` | **Live** | 183,603 | Drive-by-drive summary for a game, one row per possession. Columns: game_id, season, drive_number, offense, defense, start_period, start_yards_to_goal, end_yards_to_goal, plays, yards, drive_result, scoring, start_offense_score, end_offense_score, start_defense_score, end_defense_score, start_time_minutes, start_time_seconds, elapsed_minutes, elapsed_seconds, is_home_offense |
| `api.game_plays` | **Live** | 3,611,707 | Play-by-play for a game, one row per snap, unfiltered by play type (cfb-app filters client-side). Columns: game_id, season, drive_number, play_number, offense, defense, period, clock_minutes, clock_seconds, down, distance, yards_to_goal, yards_gained, play_type, play_text, ppa, scoring, offense_score, defense_score |
| `api.poll_rankings` | **Live** | ~31,000 | Weekly poll rankings (AP Top 25, Coaches Poll, CFP, etc). Columns: season, season_type, week, poll, rank, school, conference, first_place_votes, points. Filter `season_type = 'regular'` for weekly polls; final poll is `season_type = 'postseason'` (week 1). Tied teams share a rank (next rank skipped) |
| `api.team_elo` | **Live** | ~29,000 | Season-end house Elo rating per team-season, ranked within season. Columns: team, season, season_end_elo, elo_rank, games_played, low_confidence, cfbd_elo |
| `api.game_elo_history` | **Live** | ~71,000 | Game-grain house Elo history: pregame/postgame Elo both sides, win probability, expected vs actual margin, CFBD Elo copies for validation. Columns: game_id, season, week, season_type, start_date, neutral_site, home_team, away_team, home_pregame_elo, away_pregame_elo, home_postgame_elo, away_postgame_elo, home_win_prob, expected_home_margin, actual_home_margin, mov_multiplier, cfbd_home_pregame_elo, cfbd_away_pregame_elo, margin_error, abs_margin_error |
| `api.scored_matchup_edges` | **Live** | Varies (in-season) | House model expected margin/win probability vs. the market line for upcoming games, with the resulting edge. Empty out of season by design -- not a failure. Columns: game_id, season, week, season_type, start_date, home_team, away_team, neutral_site, model_version, prediction_date, home_elo_pregame, away_elo_pregame, elo_margin, epa_margin, expected_home_margin, home_win_prob, market_provider, market_spread, market_home_margin, market_captured_at, edge, edge_pick, abs_edge. Carries all three model versions -- see House Model Versions below. |
| `api.prediction_accuracy` | **Live** | May be 0 | Strict pre-kickoff published scoring of house predictions by season/model/edge-threshold: margin MAE/RMSE, ATS record, Brier score (house vs. CFBD). Columns: model_version, season, edge_threshold, n_games, n_with_market, margin_mae, margin_rmse, ats_wins, ats_losses, ats_pushes, ats_hit_rate, brier, cfbd_brier, n_scored_win_prob. The surface had zero eligible completed outcomes at F04 rollout. The 2025 tradeoff in House Model Versions is a dated pre-F04 retrospective reconstruction snapshot, absent from this prospective view; its `cfbd_brier` comparison must not be presented as current prospective evidence. |
| `api.game_predictions` | **Live** | May be 0 | Latest published house prediction snapshot per (game, model), from the append-only `predictions.game_predictions` log. Columns: prediction_id, computed_at, prediction_date, model_version, game_id, season, week, season_type, home_team, away_team, neutral_site, home_elo_pregame, away_elo_pregame, elo_margin, epa_margin, expected_home_margin, home_win_prob, market_provider, market_home_margin, market_spread, market_captured_at, edge, edge_pick, evaluation_mode, created_at, published_at, simulated_as_of_at, experiment_label, fit_id, input_hash. **Three `model_version` values, not two** -- `elo_v1`, `elo_epa_blend_v1` and `fitted_v1`. At F04 rollout this view held 3,247 published 2026 rows per model; older rows are `legacy_unknown` history visible only through `api.prediction_history`. `fitted_v1` has its own Platt-scaled `home_win_prob`; its `elo_margin`/`epa_margin` are NULL. Read the House Model Versions table below before selecting or defaulting a model. |
| `api.prediction_history` | **Live** | 374,700 at rollout | All evaluation modes with the same columns as `api.game_predictions`; use provenance labels, never infer publication from historical prediction dates. |
| `api.season_outlook` | **Deployed** | ~350 per projection season | Latest Monte Carlo season projection per (season, team, model), from the append-only `predictions.season_projections` log. Projected wins with a full distribution, schedule strength and conference title odds. Columns: projection_id, computed_at, projection_date, model_version, season, team, conference, games_scheduled, games_simulated, games_unscored, games_completed, actual_wins, schedule_complete, projected_wins, projected_losses, median_wins, wins_p10, wins_p25, wins_p75, wins_p90, p_win_dist, p_bowl_eligible, p_ten_plus, sos_rating, sos_rank, conf_title_prob, playoff_prob, n_sims, residual_sigma, strength_share, classification, is_projection. **Filter on `classification` before ranking** -- the view mixes FBS/FCS/DII/DIII (350 teams across 49 conferences in 2026), so an unfiltered `ORDER BY projected_wins` compares teams playing entirely different schedules; it is season-accurate (realignment-safe) and NULL means unplaceable, not FBS. **Check `is_projection` before calling anything a forecast** -- false means `games_simulated = games_completed`, so the row is a settled record (`projected_wins = actual_wins`, `wins_p10 = wins_p90`, and `conf_title_prob` values such as an exact 0.2500 shared by four teams are a tie split evenly, not a title race); it is per row, so use `bool_or(is_projection)` for a season-level answer. `schedule_complete` is division-aware (a 10-game Ivy League slate is complete) and `p_bowl_eligible` is NULL outside FBS. **Read `games_unscored` before trusting `projected_losses`** -- a pending game with no prediction is excluded from the simulation, and every projected quantity is computed over `games_simulated`, never `games_scheduled`. `p_win_dist` is `{"0": p, "1": p, ...}` summing to 1. From v1.1 each simulation draws one per-team season-strength offset (`strength_share`, calibrated to 0.15 against backtest coverage), so the tails are no longer understated; per-game variance is unchanged so `projected_wins` is unaffected. `playoff_prob` is NULL by design. **FCS/D2 caveat:** CFBD labels non-FBS playoff bracket games `season_type='regular'`, so `games_scheduled` for an FCS/D2 team can include a playoff run (completed seasons only -- no forward-looking row is affected). Do not rank FCS against FBS teams on `projected_wins` alone. |
| `api.model_backtest` | **Pending deploy** | -- | Latest walk-forward **preseason** backtest per `(model_version, scope, season_start, season_end, strength_share)`, from the append-only `predictions.model_backtest` log (migration 045). How wrong `api.season_outlook`'s projections actually are -- the numbers an outlook answer must be quoted with. Columns: backtest_id, computed_at, run_date, model_version, feature_build_version, scope, season_start, season_end, seasons_covered, train_through_min, train_through_max, n_sims, seed, strength_share, max_games_played_to_date, games_dropped_outcome_dependent, n, win_mae, rmse, bias, coverage, baseline_prior_mae, baseline_flat_mae, beats_prior_baseline, beats_flat_baseline, resid_p05, resid_p10, resid_p25, resid_p50, resid_p75, resid_p90, resid_p95, bowl_brier, ten_plus_brier, calibration, respectable_win_mae. **`n` counts TEAM-SEASONS, not games** -- a multi-season FBS backtest is in the high hundreds, not the thousands a game-grain reading would suggest. **Use `resid_p10`/`resid_p90` for an interval, never `± win_mae`** -- MAE is an average loss, not a half-width; a `±MAE` band spans ~58% of a normal error distribution, not the ~80% a reader assumes. The 80% band is `[projected_wins + resid_p10, projected_wins + resid_p90]` and it is **asymmetric in general** -- read both ends from the row rather than mirroring one (the 2026-07-26 run measured `[-2.68, +3.02]`). `scope` is `'fbs'` (default reporting population) or `'all_divisions'`; the two are different measurements, not a superset -- CFBD labels FCS/D2 playoff bracket games `season_type='regular'`, so those slates run long. **More than one row per `model_version` is expected** when the season range or `strength_share` changed; filter on `scope`/`season_start`/`season_end` rather than taking whichever row comes first. `seasons_covered` may be shorter than `[season_start, season_end]` (a season with no frozen S-1 fit is excluded), and seasons scored only to seed the residual sigma are not listed. `max_games_played_to_date` above 0 means some "week-1" feature vector already contained that season's own games and **every error metric on that row is understated**. `calibration` is `{"p_bowl_eligible": [{bucket, n, mean_predicted, observed}, ...], "p_ten_plus": [...]}` with empty buckets omitted. `respectable_win_mae` is the advisory bar (plan 4.5), not a verdict -- **no verdict is stored**, by design: apply your own bar. **NO ROW means the model was never backtested** -- render that as unmeasured; it is not an error and it is not zero error. `run_date` is exposed so a cached copy can be checked for staleness. Sweep runs (`--sweep-strength-share`) deliberately write nothing. |
| `api.game_recaps` | **Deployed** | 0 (fills nightly) | Nightly LLM-generated game recap. **Content is LLM-generated from warehouse facts, not CFBD data** -- regenerated only via the `regenerate` flag; a missing `game_id` means not yet generated. cfb-app should render `headline`/`recap` as prose, not structured stats. Columns: game_id, season, week, headline, recap, wp_available, model, generated_at |
| `api.game_win_probability` | **Pending deploy** | -- | In-game (per-play) win probability for a game -- CFBD's own in-play model (real-time, one row per snap), distinct from the Tier 2 pregame house win probability above (`api.game_elo_history`/`api.game_predictions`). Coverage 2014+, only as complete as the backfill that has run (empty result set, not an error, for a not-yet-backfilled game -- see Recent Contract Changes entry above). Columns: game_id, season, play_id, home_team, away_team, home_win_probability, down, distance, yard_line, play_text, period, clock_minutes, clock_seconds. period/clock_minutes/clock_seconds come from a defensive join to `core.plays` and may be NULL. Backed by `metrics.win_probability` (`src/schemas/api/033_game_win_probability.sql`). Not yet loaded live -- see `deploys/p32-backfill-manifests.md`. |
| `api.team_week_features` | **Live** | 52,934 | As-of feature vector entering each team's game -- house Elo, opponent-adjusted EPA, season-to-date production/havoc, and preseason-known constants; the `fitted_v1` modeling substrate. Passthrough of `marts.team_week_features`. Columns: season, season_type, week, week_index, team, conference, game_id, games_played_to_date, elo_pregame, adj_epa_off, adj_epa_def, adj_epa_net, adj_epa_hfa, adj_epa_source, off_epa_per_play, off_success_rate, off_explosiveness_rate, off_plays_per_game, def_epa_per_play_allowed, def_success_rate_allowed, def_explosiveness_rate_allowed, havoc_rate_defense, havoc_rate_offense_allowed, returning_ppa_pct, returning_passing_ppa_pct, returning_rushing_ppa_pct, returning_usage, preseason_sp_rating, preseason_sp_offense, preseason_sp_defense, computed_at, feature_build_version. `week_index` = week for `season_type='regular'`, 100 + week for `'postseason'`. |
| `api.live_scoreboard` | **Live** | Varies (Saturdays only) | Latest `/scoreboard` poll snapshot per game captured within the last 24 hours -- score, clock, possession, market line, CFBD's and the house closed-form live win probability. **Plain view, not materialized** (always current as of the latest 5-minute poll tick). Legitimately empty outside Saturday polling windows -- not a data-quality failure. Passthrough of `live.scoreboard_snapshots`. Columns: game_id, season, week, season_type, status, period, clock, seconds_remaining, home_team, away_team, home_points, away_points, possession, spread, over_under, cfbd_home_wp, house_live_home_wp, pregame_expected_margin, captured_at |
| `api.adjusted_epa_week` | **Live** | ~70,900 | Walk-forward ridge-adjusted-EPA coefficients per `(team, season, week_index)`, entering that week only (no leakage) -- the raw as-of fit underlying `api.team_week_features`'s `adj_epa_*` columns. Passthrough of `marts.adjusted_epa_week`. Columns: team, season, week_index, off_coef, def_coef, hfa_coef, mu, plays, lambda, n_teams |
| `api.cfp_bracket` | **Pending deploy** | -- | College Football Playoff matchups, 2014+. One row per (season, matchup_id). Columns: season, bracket_format, team_count, provider_format, matchup_id, bracket_slot, round, round_name, round_order, matchup_order, bowl_name, start_date, venue, game_id, home_team_id, completed, team1_seed, team1_id, team1, team1_conference, team1_points, team1_from_matchup_id, team1_from_slot, team2_seed, team2_id, team2, team2_conference, team2_points, team2_from_matchup_id, team2_from_slot, winner_team_id, winner, advances_to_matchup_id, advances_to_slot, advances_to_position. `bracket_format` is `4-team` or `12-team`, built from `team_count`; all three format columns are NULL if the season's bracket document is not loaded. **Undecided matchup slots are NULL** (seed, id, name, conference, points). That is expected, not missing data; `teamN_from_slot`/`teamN_from_matchup_id` name the matchup that fills the slot. **`team1`/`team2` are bracket positions, not home/away** -- compare `home_team_id`. Points are provider values and are final only when `completed` is true. `winner` and `winner_team_id` are NULL unless `completed` is true and the scores differ. `completed` is NULL when no game is linked, so filter with `completed=is.true`. `advances_to_*` is NULL for the championship; join `advances_to_matchup_id` to `matchup_id` **within the same season**. A first-round bye has no matchup row: read `first_round_bye` from `api.cfp_participants`. `game_id` is the CFBD game id used by the other game views. |
| `api.cfp_participants` | **Pending deploy** | -- | College Football Playoff field, 2014+. One row per (season, team_id). Columns: season, bracket_format, team_count, provider_format, team_id, team, conference, seed, committee_rank, bid_type, qualification_reason, conference_champion, qualifying_conference, first_round_bye, outcome, eliminated_round, is_champion. `seed` is the bracket seed and `committee_rank` is the selection committee's ranking; **the two can differ**. `bid_type`, `qualification_reason`, `outcome` and `eliminated_round` are provider values passed through; do not treat them as a fixed list. `eliminated_round` is NULL for a team that has not been eliminated. `is_champion` is NULL until the season's champion is recorded. |

### House Model Versions

Three `model_version` values are published through `api.game_predictions` and
`api.scored_matchup_edges`; each becomes eligible for `api.prediction_accuracy` only after
a pre-kickoff publication has a completed outcome. They are not interchangeable, and the
differences are not visible from the column list -- a consumer that treats `model_version`
as a label on otherwise-identical rows will quote the wrong number. Documented 2026-07-26
after cfb-app hit all three of the differences below.

The coverage column below records the dated pre-F04 reconstruction snapshot. It does not
state current availability in the published-only `api.game_predictions` view: at F04 rollout,
that view contained 3,247 published 2026 rows for each model.

| `model_version` | Pre-F04 reconstruction coverage | F04 published availability | `expected_home_margin` | `home_win_prob` | `elo_margin` / `epa_margin` |
|---|---|---|---|---|---|
| `elo_v1` | 2015-2026 | 2026; 3,247 rows at rollout | House Elo only | Elo logistic | populated / NULL |
| `elo_epa_blend_v1` | 2015-2026 | 2026; 3,247 rows at rollout | 0.6 x Elo + 0.4 x ridge-adjusted EPA | **the same Elo number as `elo_v1`** | populated / populated |
| `fitted_v1` | **2018-2026** | 2026; 3,247 rows at rollout | Ridge fit over `features.team_week` | **its own Platt-scaled probability** | **NULL / NULL** |

Three consequences, each of which broke something downstream before it was written down:

1. **`fitted_v1` exists.** It is a full third model version, not only the engine behind
   `api.season_outlook`. The pre-F04 snapshot has 23,453 `fitted_v1` rows covering
   2018-2026; F04 retained them as `legacy_unknown` in `api.prediction_history`. The
   published-only `api.game_predictions` began with 3,247 new 2026 `fitted_v1` rows, and
   `api.scored_matchup_edges` carries the model alongside the other two. A model constant
   listing only the Elo pair makes it unselectable.
2. **Win probability is NOT constant across versions.** It is constant across the *Elo
   pair* -- `elo_epa_blend_v1` blends the margin and reuses `elo_v1`'s probability, which
   is why the two reported an identical Brier score to six decimals in the retrospective
   2025 snapshot below -- but `fitted_v1` calibrates its own. Same game, verified:
   `elo_v1` 0.7000, `elo_epa_blend_v1` 0.7000, `fitted_v1` 0.8772. Cache "win prob doesn't
   change with the model" and you will publish a `fitted_v1` margin next to an Elo
   probability.
3. **Historical coverage and decomposition differ.** `fitted_v1` has no pre-F04
   reconstruction rows before 2018. A retrospective consumer needing older legacy history
   can select an Elo version and must label its provenance `legacy_unknown`; no published
   forecast exists for those historical dates. `fitted_v1`'s `elo_margin`/`epa_margin` are
   NULL on every row -- a fitted ridge has no Elo part and no EPA part to report, so this is
   a structural absence, not a gap in the backfill, and a UI should omit the breakdown
   rather than render it as missing data.

**Which is "best" depends on the question -- do not rank them.** The table below preserves
a 2025 pre-F04 retrospective historical-reconstruction snapshot at `edge_threshold = 0`.
Those source rows are now `legacy_unknown` history and do not appear in the strict
prospective `api.prediction_accuracy` view, which had zero eligible completed outcomes at
F04 rollout:

| `model_version` | margin MAE | ATS hit rate | Brier | `cfbd_brier` |
|---|---|---|---|---|
| `fitted_v1` | 14.6874 | 0.4765 | 0.181079 | 0.157122 |
| `elo_epa_blend_v1` | 15.6860 | 0.4962 | 0.181503 | 0.157122 |
| `elo_v1` | 15.8781 | 0.5038 | 0.181503 | 0.157122 |

In that retrospective snapshot, `fitted_v1` is the most accurate on margin by a full point
of MAE and the worst against the spread -- 0.4765 is below a coin flip, i.e. betting its
edges at standard juice loses money faster than guessing. Nobody beats the closing line
(`elo_v1`'s 0.5038 is the best of the three and is not a real edge either), and **all three
house models are beaten on Brier by CFBD's own pregame win probability in that same
retrospective snapshot**. This comparison is historical context, not prospective evidence.
Pick per use case and say which model and evaluation mode a number came from.

### Marts (schema: `marts`) -- Materialized Views

Pre-computed analytical data. Used by both API views (as building blocks) and directly by
cfb-app for advanced features.

| Materialized View | Status | Description |
|-------------------|--------|-------------|
| `marts.team_season_summary` | Deployed | One row per team/season: wins, losses, ratings (incl. core_overall/core_offense/core_defense, 2016+), recruiting |
| `marts.core_ratings` | Deployed | CFBD CORE ratings passthrough of `ratings.core_ratings` (2016+). Grain/unique key: (team, season). In-season rank columns; defense ranked ascending (lower is better). |
| `marts.team_epa_season` | Deployed | Season-level EPA metrics per team |
| `marts._game_epa_calc` | Deployed | Per-game EPA calculations (internal building block for api.game_detail) |
| `marts.team_style_profile` | Deployed | Offensive/defensive style characterization |
| `marts.team_season_trajectory` | Deployed | Week-by-week performance trajectory |
| `marts.defensive_havoc` | Deployed | Defensive disruption metrics (TFL, sacks, INT, PD) |
| `marts.team_tempo_metrics` | Deployed | Pace of play and tempo analysis |
| `marts.team_talent_composite` | Deployed | Recruiting talent composite scores |
| `marts.scoring_opportunities` | Deployed | Red zone and scoring efficiency |
| `marts.situational_splits` | Deployed | Down, distance, field position splits |
| `marts.matchup_history` | Deployed | Historical head-to-head records |
| `marts.coach_record` | Deployed | Coach win/loss records by team and season |
| `marts.recruiting_class` | Deployed | Recruiting class summaries per team/year |
| `marts.conference_era_summary` | Deployed | Conference-level aggregates across eras |
| `marts.matchup_edges` | Deployed | Matchup advantage/disadvantage analysis from team style profiles. **Style-only** as of 2026-07-21 -- for prediction use read `marts.scored_matchup_edges` instead. |
| `marts.play_epa` | Deployed | Per-play EPA values |
| `marts.player_game_epa` | Deployed | Player EPA aggregated per game |
| `marts.player_season_epa` | Deployed | Player EPA aggregated per season |
| `marts.player_comparison` | Deployed; metadata-grain recovery verified 2026-09-06 | Player stats pivoted from EAV at `(player_id, team, season)` with positional percentiles (PERCENT_RANK). Name/position use a coherent modal observed pair, with populated-field and lexical tie-breaks. Metadata corrections must not split the published key. Unique index: `(player_id, team, season)`; additional season/position-group, name and team/season indexes. |
| `marts.team_playcalling_tendencies` | Deployed | Team play-calling mix (run/pass rates) by situation: down, distance, field position, score state. ~492K rows. Grain: team + season + situation. |
| `marts.team_situational_success` | Deployed | Team situational effectiveness (success rate, EPA, explosiveness) by context. ~492K rows. Min 10-play threshold for rate metrics. |
| `marts.coaching_tenure` | Deployed | Coaching tenure analytics with gap detection. One row per coach-team-tenure. Includes W-L, bowl record, inherited vs recruited talent. 2,752 rows. `coach_id` added 2026-08-30 (additive). |
| `marts.coach_tenures` | Pending deploy | CFBD's own continuous coach-tenure record, passthrough of `ref.coach_tenures` joined to `ref.teams` for classification. Grain: `(coach_id, team_id, tenure_start)`. May be empty until the `coach_tenures` backfill has run. Added 2026-08-30. |
| `marts.passing_charting_player_season` | Pending deploy | Passing charting by player-season (2025+), passthrough of `stats.passing_player_season` plus `position` joined from `core.roster` on its own primary key. Grain: `(season, player_id, team)`. Added 2026-08-30. |
| `marts.passing_charting_target_season` | Pending deploy | Receiver-grain (target) passing charting by season (2025+), aggregated from `stats.passing_plays`. Grain: `(season, target_id, team_id)`. Added 2026-08-30. |
| `marts.passing_charting_team_season` | Pending deploy | Team-season passing charting, offense/defense flattened from `stats.passing_team_season`'s dunder columns. Grain: `(season, team)`. Added 2026-08-30. |
| `marts.rushing_charting_player_season` | Deployed | Rushing charting by player-season (2025+), passthrough of `stats.rushing_player_season` plus `position` joined from `core.roster` on its own primary key. Direction splits excluded (see `marts.rushing_charting_direction_season`). Grain: `(season, player_id, team)`. Added 2026-09-03. |
| `marts.rushing_charting_team_season` | Deployed | Team-season rushing charting, offense/defense flattened from `stats.rushing_team_season`'s dunder columns. Direction splits excluded. Grain: `(season, team)`. Added 2026-09-03. |
| `marts.rushing_charting_direction_season` | Deployed | Tall rushing direction-split companion to the two marts above -- one row per (season, entity_type, entity_id, team, side, direction), fixed four rows per (entity, side). Grain: `(season, entity_type, entity_id, team, side, direction)`. Added 2026-09-03. |
| `marts.recruiting_roi` | Deployed | 4-year rolling recruiting investment vs outcomes. Blue chip ratio, wins over expected, draft production, recruiting efficiency. 1,324 rows. |
| `marts.transfer_portal_impact` | Deployed | Portal activity correlated with team performance changes. Portal era only (2021+). 1,374 rows. |
| `marts.conference_comparison` | Deployed | Per-conference per-season aggregates with PERCENT_RANK percentiles. 347 rows. |
| `marts.conference_head_to_head` | Deployed | Conference vs conference records by season. Alphabetical ordering to avoid duplicate pairs. 4,818 rows. |
| `marts.data_freshness` | Deployed | Data freshness tracking for 24 key tables. Row counts, last activity, staleness detection. |
| `marts.team_wepa_season` | Deployed | Opponent-adjusted EPA (WEPA) by team-season, passthrough of `metrics.wepa_team_season`. Grain: `(team, season)`. Unique key: `(team, season)`. |
| `marts.player_wepa_season` | Deployed | Player WEPA (passing/rushing) and kicker PAAR, tall union of `metrics.wepa_players_*`. Grain: `(season, athlete_id, category)`. Unique key: `(season, athlete_id, category)`. |
| `marts.returning_production` | Deployed | Returning production by team-season (PPA and usage returning from prior season), passthrough of `stats.player_returning`. Grain: `(season, team)`. Unique key: `(team, season)`. |
| `marts.player_usage` | Deployed | Player usage rates by season (overall/pass/rush/down-split shares), passthrough of `stats.player_usage`. Grain: `(season, athlete_id)`. Unique key: `(season, athlete_id)`. |
| `marts.team_ats_records` | Deployed | Team against-the-spread records by season, passthrough of `betting.team_ats` plus computed `ats_win_pct`. Grain: `(season, team_id)`. Unique key: `(team_id, season)`. |
| `marts.house_elo` | Deployed | Season-end house Elo rating per team-season (last game's postgame Elo), ranked within season, with CFBD Elo joined in for comparison. Grain: `(team, season)`. |
| `marts.house_elo_game` | Deployed | Game-grain house Elo history: pregame/postgame Elo both sides, win probability, expected vs actual margin, plus derived `margin_error`. Grain: `(game_id)`. |
| `marts.team_adjusted_epa` | Deployed | Ridge-regressed opponent-adjusted EPA (offense/defense/net, lambda=200) per team-season, 2004+, with CFBD's WEPA joined in as a sanity check. Grain: `(team, season)`. |
| `marts.scored_matchup_edges` | Deployed | House expected margin/win probability vs. the market line for upcoming games only; legitimately empty out of season (no empty-guard by design). Grain: `(game_id, model_version)`. |
| `marts.prediction_accuracy` | Deployed | Strict prospective scoring of `published_forecast` rows written before known kickoff: margin MAE/RMSE, ATS record, Brier score (house vs. CFBD) by season/model/edge-threshold. Historical reconstructions, hindsight experiments, and `legacy_unknown` rows are excluded; the mart can legitimately be empty until published games complete. Grain: `(model_version, season, edge_threshold)`. |
| `marts.team_week_features` | Deployed | Thin denormalization of `features.team_week`, the as-of feature vector entering each team's game (`fitted_v1` modeling substrate). Grain: `(game_id, team)`, unique. ~52,934 rows. |
| `marts.adjusted_epa_week` | Deployed | Thin denormalization of `analytics.adjusted_epa_week_build`, walk-forward ridge-adjusted-EPA coefficients entering each week (no leakage). Grain: `(team, season, week_index)`. ~70,900 rows. |

### Public Schema Views

Legacy views exposed in the `public` schema. These are consumed by cfb-app and will
eventually migrate to `api.*`.

| View | Status | Description |
|------|--------|-------------|
| `public.teams` | Deployed | Team reference data |
| `public.teams_with_logos` | Deployed | Teams with logo URLs |
| `public.games` | Deployed | Game schedule and results |
| `public.roster` | Deployed | Player roster data |
| `public.team_epa_season` | Deployed | Team EPA per season (duplicate of marts view). Adds a `classification` column; `off_epa_rank`/`def_epa_rank` are scoped `PARTITION BY season, classification` (see 2026-07-22 changelog entry) |
| `public.team_season_epa` | Deployed | Team season EPA (alternate shape) |
| `public.defensive_havoc` | Deployed | Defensive havoc metrics |
| `public.team_style_profile` | Deployed | Team style characterization |
| `public.team_season_trajectory` | Deployed | Week-by-week trajectory |
| `public.team_tempo_metrics` | Deployed | Tempo analysis |
| `public.team_special_teams_sos` | Deployed | Special teams strength of schedule |
| `public.transfer_portal_search` | Deployed | Transfer portal entries for roster builder search. Columns: season, first_name, last_name, position, origin, destination, stars, rating, transfer_date, eligibility |
| `public.recruits_search` | Deployed | Recruiting class entries for roster builder search. Columns: id, athlete_id, year, name, position, height, weight, stars, rating, ranking, committed_to, school, city, state_province, country |

### RPCs (Functions)

Server-side functions callable via `supabase.rpc()`.

| Function | Schema | Arguments | Description |
|----------|--------|-----------|-------------|
| `get_drive_patterns` | `public` | `(p_team, p_season)` | Drive start/end zones with outcome buckets |
| `get_down_distance_splits` | `public` | `(p_team, p_season)` | Success rate and EPA by down and distance (excludes garbage time as of 2026-07-19) |
| `get_red_zone_splits` | `public` | `(p_team, p_season)` | Red zone efficiency: TD rate, FG rate, scoring rate (excludes garbage time as of 2026-07-19) |
| `get_field_position_splits` | `public` | `(p_team, p_season)` | EPA and success rate by field position zone (excludes garbage time as of 2026-07-19) |
| `get_home_away_splits` | `public` | `(p_team, p_season)` | Home vs away performance comparison (excludes garbage time as of 2026-07-19) |
| `get_conference_splits` | `public` | `(p_team, p_season)` | Performance vs conference, non-conference, ranked opponents (excludes garbage time as of 2026-07-19) |
| `get_trajectory_averages` | `public` | `(p_conference, p_season_start?, p_season_end?)` | Conference and FBS average benchmarks. Omitted `p_season_end` resolves to the latest loaded season (changed 2026-07-19; previously pinned to 2025). |
| `get_player_season_stats_pivoted` | `public` | `(p_team, p_season)` | Pivoted player stats (pass/rush/rec/def/kick in columns) |
| `get_player_detail` | `public` | `(p_player_id, p_season?)` | Single player page: bio, recruiting, season stats, PPA. Gains `wepa_passing`, `wepa_rushing`, `paar` (opponent-adjusted EPA and kicker PAAR from `marts.player_wepa_season`), added 2026-07-19. **Deployed 2026-09-03:** gains a LAST column, `rushing_charting jsonb` (additive) -- headline rushing-charting metrics plus the three player-grain coverage denominators (`rushing_yards_available`, `direction_eligible_attempts`, `direction_available_attempts`), separate attribution counters (`individual_attempts`, `unattributed_attempts`, `sacks`, `kneels`, `team_rushes`, `multi_carrier_attempts`), and a nested `directions` object (left/middle/right/unknown, 15 metrics each) for the requested (player, season, team), from `marts.rushing_charting_player_season`. `touchdown_status_available` is a team-season-only denominator and does not appear here. NULL when the player-season has no rushing charting row; every pre-existing column unchanged. Added 2026-09-03, see changelog entry. |
| `get_player_search` | `public` | `(p_query text, p_position?, p_team?, p_season?, p_limit? default 25)` | Fuzzy player name search using pg_trgm. Returns player_id, name, team, position, season, height, weight, jersey, stars, recruit_rating, similarity_score. Supports typo tolerance. |
| `get_available_seasons` | `public` | `()` | List of seasons with data |
| `get_available_weeks` | `public` | `(p_season)` | List of weeks for a given season |
| `is_garbage_time` | `public` | `(period, score_diff)` | Returns true if play is in garbage time |
| `get_conference_head_to_head` | `public` | `(p_conf1, p_conf2, p_season_start?, p_season_end?)` | Conference vs conference head-to-head records by season. Flips results to match caller's conference order. |
| `get_data_freshness` | `public` | `()` | Legacy six-column maintenance heuristic for 24 tracked tables; vacuum/analyze activity does not prove publication freshness. Existing cfb-app/MCP contract preserved. |
| `get_asset_freshness` | `public` | `()` | **Prepared, not deployed.** Query-time publication evidence for the two source-wide house Elo assets; see the contract below. |
| `get_source_freshness` | `public` | `(p_season bigint)` | **Prepared, not deployed.** Exactly four SDV source/season rows with current publication evidence, nullable freshness policy and separate failure diagnostics. |
| `run_analyst_query` | `public` | `(query_sql text)` | Guarded free-form read-only SQL for the cfb-app MCP `run_sql` tool (added 2026-07-22). Single SELECT/WITH statement only; `SECURITY DEFINER`, executes as `analyst_query_owner`, which inherits `analyst_ro` (SELECT on `api` schema only), in a read-only transaction (migration 086, **prepared, not deployed**); rows hard-capped at 200; returns a `jsonb` array. Timeout is enforced by the calling role's Supabase statement_timeout, not in-function. Defined in `src/schemas/migrations/086_analyst_query_definer.sql`. |

### Receipt freshness compatibility (prepared, not deployed)

`public.get_asset_freshness()` returns one row per `asset_key, coverage_key` for
`analytics.house_elo_game` and `marts.house_elo_game` (`source-wide`). It is an
invoker RPC over an ordinary owner-rights view, with SELECT/EXECUTE granted to
`anon` and `authenticated`. Consumers receive no private ledger/policy access.

| Fields | Meaning |
|---|---|
| `asset_key`, `coverage_key` | Stable asset identity and receipt grain. |
| `generation_id`, `published_at`, `current_outcome`, `coverage`, `row_delta` | Exact current complete receipt only; absent pointers do not fall back to historic successes. `expected_no_data` is evaluated empty coverage. |
| `age_seconds`, `expected_refresh_interval`, `is_stale` | Statement-time age as numeric seconds; nullable interval and nullable age-based stale flag. No declared interval or no current publication means unknown, not fresh. |
| `publication_state` | `unrecorded`, `unpublished` (history exists but no current pointer), or `current`. |
| `source_watermark` | For these producers, opaque `core.games` input digest; not a provider timestamp. |
| `required_input_generations`, `recorded_inputs_current` | Recorded mart-to-source generation comparison; source/no-current input comparison is NULL. A missing or mismatched required mart edge is false. |
| `input_closure_current`, `unversioned_input_assets` | Closure is unknown because `core.games` is unversioned, or false for a known broken mart edge. Never claims complete provider freshness. |
| `latest_outcome`, `latest_recorded_at` | Latest attempt diagnostic; does not select current data. |
| `last_failure_at`, `last_failure_outcome`, `last_failure_category` | Most recent failed/partial/deferred/blocked receipt, retained after recovery. Category is allowlisted; raw errors and operation scopes are private. |

The private `meta.asset_freshness_policies` table stores optional positive
publication intervals. Neither runtime policy configuration nor workflow
activation is part of applying the prepared code. See the
[implementation and rollout limits](plans/2026-09-09-f19-receipt-freshness.md).

### SDV season freshness (prepared, not deployed)

`public.get_source_freshness(p_season bigint)` requires an explicit season from
1869 through 2200. It returns exactly one row for each of
`sdv_ratings_weekly`, `sdv_fpi_weekly`, `sdv_team_xwalk` and `sdv_game_xwalk`,
including missing receipt histories. This owner-rights RPC grants EXECUTE to
`anon` and `authenticated` and exposes only its 21 typed scalar fields; private
ledger/policy tables, raw JSON and arbitrary errors remain inaccessible.

Current publication states distinguish `unrecorded`, `unpublished`, `invalid`
and `current`. Only exact complete successful season receipts populate current
generation, age, row counts and provenance. Missing policy leaves stale status
NULL; no threshold is inferred from fetching cadence. Latest receipt outcome
and historical failure diagnostics are independent of current publication.
Crosswalk season evidence remains registered-name or caller-declared.

The private policy table permits the four SDV season scopes alongside the
existing two Elo source-wide scopes. Existing Elo policy values and RPC
contracts are preserved. See the [complete output contract and verifier rules](plans/2026-09-09-step7-sdv-source-freshness.md).

### Reference Tables (Direct Access Allowed)

These reference tables are stable enough for direct access.

| Table | Description |
|-------|-------------|
| `ref.teams` | Team master data (school, mascot, conference, colors, logos) |
| `ref.eras` | Conference era definitions (BCS, CFP-4, CFP-12) |

### Utility Functions

| Function | Schema | Description |
|----------|--------|-------------|
| `ref.get_era` | `ref` | Returns era code/name for a given year |
| `analytics.refresh_all_views` | `analytics` | Refreshes all analytics materialized views (admin use) |
| `marts.refresh_all` | `marts` | Refreshes all 42 mart materialized views in dependency order (7 layers). Returns (view_name, duration_ms, status). |

---

## Consumer: cfb-scout

cfb-scout is the recruiting/scouting application. It has a narrower dependency surface.

### API Views

| View | Schema | Description |
|------|--------|-------------|
| `api.roster_lookup` | `api` | Player roster data for matching scout reports to players |
| `api.recruit_lookup` | `api` | Recruiting data: stars, rating, committed_to, position |
| `api.player_detail` | `api` | Single player page: bio, recruiting, season stats, PPA |
| `api.player_season_leaders` | `api` | Season stat leaders by category |
| `api.player_comparison` | `api` | Player stats with positional percentiles for side-by-side comparison |

### RPCs

| Function | Schema | Description |
|----------|--------|-------------|
| `get_player_search` | `public` | Fuzzy player name search with typo tolerance. **Replaces raw roster table queries** for player lookup in cfb-scout. |

### Scouting Schema (Owned by this repo)

The `scouting` schema is owned by cfb-database as of 2026-08-08 (cub-scout monorepo
merge). DDL is version-controlled in `src/schemas/scouting/`, codified from the live
database. The scout service is parked and its data frozen as of 2026-02-05; the
schema has no anon/authenticated grants (not PostgREST-reachable) by design.

| Object | Type | Description |
|--------|------|-------------|
| `scouting.players` | Table | Scouting player profiles |
| `scouting.reports` | Table | Scouting reports |
| `scouting.player_mart` | Matview | Denormalized player mart (45 cols, ~30K rows; daily pg_cron refresh unscheduled 2026-08-08) |
| `scouting.player_embeddings` | Table | Vector embeddings for player similarity (26,128 rows / 418 MB, frozen, retained) |
| `scouting.alerts` | Table | Scouting alerts |
| `scouting.alert_history` | Table | Alert trigger history |
| `scouting.watch_lists` | Table | Scout watch lists |
| `scouting.pff_grades` | Table | PFF grade data |
| `scouting.player_timeline` | Table | Player event timeline |
| `scouting.portal_snapshots` | Table | Transfer portal snapshots |
| `scouting.transfer_events` | Table | Transfer event log |
| `scouting.crawl_jobs` | Table | Web crawl job tracking |
| `scouting.pending_links` | Table | Pending crawl links |
| `scouting.team_rosters` | Table | Crawled roster snapshots |
| `scouting.refresh_player_mart` | Function | Refreshes the player_mart matview |
| `scouting.fn_evaluate_portal_value` | Function | Portal-value scorer + alert firing (parked, no cron) |

---

## Internal (May Change Without Notice)

These objects are implementation details. Do not depend on them from downstream repos.

### Operational quota records (prepared, not deployed)

Migration `066_operational_quota_ledger.sql` adds private `meta.operation_runs`,
`meta.api_quota_periods`, and `meta.api_request_attempts`. These are internal
admission/audit records, not source freshness or publication receipts. Local
reserved attempts are conservative capacity units, not provider-billed usage.
No public view/RPC is added. `anon`, `authenticated`, `analyst_ro`, and other
non-owner default grantees receive no access to these records. The dedicated
`warehouse_ingest` role receives only the reviewed function privileges needed
in the owner-only `warehouse_quota` schema to create/finish runs, reserve
attempts, and record dispatch/results. Existing `meta` schema grants remain
unchanged; no non-owner can create overloads in the quota RPC namespace. Role
membership and capacity configuration require a separate rollout.

Migration `067_cfbd_transport_admission.sql` adds the `budget_class` dimension
to periods and attempts, preserving existing rows as `extraction`. The new
`warehouse_quota.reserve_cfbd_transport_attempt` RPC selects active configured
windows and admits exact `/info` and `/info/usage` paths through a separate
`reconciliation` allowance. The legacy reservation RPC remains extraction-only;
the internal class-selecting helper is not executable by the runtime role.
Selected HTTP entrypoints can opt into this protocol; workflow activation is
separate. `public.get_data_freshness()` is unchanged. See the
[transport implementation and rollout](plans/2026-09-08-f14-transport-admission.md) and the
[F14 foundation and rollout boundary](plans/2026-09-08-f14-quota-foundation.md).

### Controlled publication receipts (prepared, not deployed)

Migration `068_asset_publication_receipts.sql` adds private
`meta.asset_publication_locks`, `meta.asset_receipts`,
`meta.asset_current_generations`, and `meta.asset_receipt_inputs`. The first
producer is opt-in full house Elo computation: game output, the current team
snapshot, the game mart and both game-asset receipts commit together. The mart
receipt names its exact source generation; upstream `core.games` is recorded
as an unversioned input observation. Current pointers require complete success
or evaluated expected-no-data coverage. Legacy target writes and relevant DDL
invalidate current evidence. These records do not change
`public.get_data_freshness()` or prove provider completeness.

The owner-controlled `warehouse_publication` namespace grants only bounded RPCs
to `warehouse_publisher`; no runtime membership is granted. Published timestamps
are transaction-local clock observations, not exact commit times. Elo-scoped
operation wrappers enforce fixed scope and session ownership; the publisher has
no generic quota operation access. Superseded originals require a present,
matching reviewed replacement before complete coverage is published. See the
[publication protocol and rollout](plans/2026-09-09-f14-publication-receipts.md).

### Generation-enforced refresh (prepared, not deployed)

Migration `070_generation_enforced_refresh.sql` adds private `warehouse_refresh`
RPCs and a bounded `warehouse_refresher` NOLOGIN role. The opt-in
`refresh_marts.py --views marts.house_elo_game --require-receipts` path pins the
exact `analytics.house_elo_game` input generation and declared source cadence,
revalidates them under locks, and commits an ordinary mart refresh with its
receipt, exact input edge, current pointer and terminal run outcome atomically.
Missing, incomplete, stale or latest-unsuccessful source evidence blocks this
path. Unknown source cadence also blocks; no policy is activated by migration.

The proof stops at the declared house Elo source boundary: unversioned
`core.games` still prevents a full upstream freshness claim. The F19 public RPC
shape and legacy refresh behavior remain compatible. No public grants, runtime
membership or scheduled activation are added. See the
[protocol, concurrency and rollout](plans/2026-09-09-f11-generation-enforcement.md).

### Source coverage receipts (prepared, not deployed)

Migration `071_sdv_ratings_publication.sql` enrolls
`ratings.sdv_ratings_weekly` with canonical `season:<YYYY>` coverage. Its opt-in
flat-file adapter preserves the existing primary key and stages genuine dlt
output before atomically replacing only the selected season with its receipt,
current pointer, legacy load-ledger observation and terminal operation outcome.
Other receipt assets retain source-wide coverage. Legacy mutations invalidate
affected season pointers, and relevant DDL invalidates all pointers for this
source. Private `warehouse_source` RPCs are bounded to the source publisher.

Complete coverage describes the selected artifact's rows, not expected
provider-wide coverage or prospective model eligibility. The existing public
freshness RPC, consumer grants and automatic refresh behavior remain unchanged.
See the [source publication contract](plans/2026-09-09-step7-sdv-ratings-publication.md).

Migration `072_sdv_source_batch_publication.sql` extends season receipts to
`ratings.espn_fpi_weekly`, `ref.team_id_xwalk` and `ref.game_id_xwalk` through
the private, fixed-source `warehouse_source_batch` RPCs. Existing keys, nullable
provider IDs, source timestamps and consumer grants are preserved. The
crosswalk files have no season column: receipts label scope assigned from the
registered artifact name or explicitly declared by the local-file caller.
Selecting several sources creates independent source/season publications and
separate outcomes. See the [batch contract](plans/2026-09-09-step7-sdv-source-batch.md).

### Transfer portal history (prepared, not deployed)

Migration `087_transfer_portal_history.sql` adds two private, append-only tables.
`recruiting.transfer_portal_checks` has one row per recorded `/player/portal`
response for a season. `recruiting.transfer_portal_changes` has one row per
change to an entry, with change types `baseline`, `entered`, `changed`,
`removed` and `returned`. `removed` means CFBD stopped listing the entry; it is
not proof of a withdrawal. `anon`, `authenticated`, `service_role` and
`analyst_ro` have no access. See
[Transfer portal history](warehouse-operations.md#transfer-portal-history).

### Raw Data Tables

| Schema | Tables |
|--------|--------|
| `core` | `games`, `drives`, `plays` (partitioned: `plays_y2004`..`plays_y2026`), `roster`, `roster__recruit_ids`, `records`, `rankings`, `game_media`, `game_weather`, `game_player_stats` (+ nested `__teams`, `__categories`, `__types`, `__athletes`), `game_team_stats` (+ nested `__teams`, `__stats`), `games__home_line_scores`, `games__away_line_scores` |
| `stats` | `team_season_stats`, `player_season_stats`, `advanced_team_stats`, `advanced_game_stats`, `game_havoc`, `play_stats`, `player_usage`, `player_returning`, `passing_plays`, `passing_player_games`, `passing_team_games`, `passing_player_season`, `passing_team_season`, `rushing_plays`, `rushing_player_games`, `rushing_team_games`, `rushing_player_season`, `rushing_team_season` |
| `ratings` | `sp_ratings`, `sp_conference_ratings`, `elo_ratings`, `fpi_ratings`, `srs_ratings`, `core_ratings` |
| `recruiting` | `recruits`, `team_recruiting`, `team_talent`, `transfer_portal`, `recruiting_groups`, `transfer_portal_checks`, `transfer_portal_changes` (last two private and append-only, prepared, not deployed) |
| `betting` | `lines`, `team_ats`, `line_snapshots` (append-only line movement snapshots, no PK, `captured_at` stamped per run; read the spread as `COALESCE(spread__v_double, spread)`) |
| `draft` | `draft_picks` |
| `metrics` | `ppa_teams`, `ppa_games`, `ppa_players_season`, `ppa_players_games`, `pregame_win_probability`, `fg_expected_points`, `wepa_team_season`, `wepa_players_passing`, `wepa_players_rushing`, `wepa_players_kicking` |
| `ref` | `conferences`, `venues`, `coaches`, `coaches__seasons`, `play_types`, `play_stat_types`, `teams__alternate_names`, `teams__logos` |

### dlt Pipeline Metadata

Every schema that uses dlt pipelines has these internal tables. Never depend on them.

- `{schema}._dlt_loads`
- `{schema}._dlt_pipeline_state`
- `{schema}._dlt_version`

Present in: `core`, `stats`, `ratings`, `recruiting`, `betting`, `draft`, `metrics`, `ref`

### core_staging Schema

The `core_staging` schema contains dlt staging tables with `_dlt_id` / `_dlt_parent_id`
columns. These are pipeline internals and must not be queried by downstream repos.

Tables: `drives`, `games`, `games__away_line_scores`, `games__home_line_scores`,
`game_media`, `game_player_stats` (+ nested), `game_team_stats` (+ nested), `game_weather`,
`plays`, `rankings`, `records`, `roster`, `roster__recruit_ids`, `_dlt_version`

### predictions Schema

Added 2026-07-21 (Tier 2 analytics). Direct read access is intentional and narrowly
documented for `predictions.game_predictions` and `predictions.model_artifacts`: both grant
`SELECT` to `anon`/`authenticated`, with DML revoked. These model snapshots contain no
private scouting data or secrets. `analyst_ro` remains API-only and cannot read the raw
`predictions` schema. F04 makes the ledger grain one immutable `prediction_id`, with no
daily uniqueness or update path. Prefer `api.game_predictions` for latest published
forecasts and `api.prediction_history` for all explicitly labeled modes. The thin API omits
the ledger's `input_snapshot` and the artifact JSON to keep its payload shape bounded, not
because those fields form a confidentiality boundary; they remain available through the
two direct-readable objects. Legacy rows have NULL provenance; a simulated as-of time does
not prove historic input availability. New creation/publication timestamps come from the
database INSERT statement, not a client-supplied date or transaction start.

| Table | Description |
|-------|-------------|
| `predictions.game_predictions` | Immutable IDs, explicit evaluation mode, actual publication time, consumed artifact ID, and captured input snapshot/hash. Direct `SELECT` is granted to `anon`/`authenticated`; DML is revoked. Written by `compute_predictions.py` and `score_fitted.py`. |
| `predictions.model_artifacts` | Immutable consumed-artifact snapshots keyed by SHA-256 `fit_id`; full artifact JSON and model version. Direct `SELECT` is granted to `anon`/`authenticated`; DML is revoked. This records scoring lineage, not an upstream training manifest. |
| `predictions.season_projections` | Append-only daily Monte Carlo season-outcome snapshots (win-total distribution, SOS, conference title odds). Written by `scripts/simulate_season.py`. Prefer `api.season_outlook` for the latest-snapshot contract view -- `analyst_ro` cannot read this schema directly. |
| `predictions.model_backtest` | Append-only preseason-backtest accuracy snapshots, one immutable row per `(model_version, UTC run_date, scope, season_start, season_end, strength_share)`. Written by `scripts/backtest_preseason.py`. Prefer `api.model_backtest` for the latest-snapshot contract view -- `analyst_ro` cannot read this schema directly. Query this table for run-by-run history (accuracy drift across annual refits), which the view deliberately does not expose. |

### Analytics Materialized Views (Internal)

The `analytics` schema contains pre-computed views used for dashboard queries. These are
not yet contracted and may change shape.

| Materialized View | Description |
|-------------------|-------------|
| `analytics.team_season_summary` | Win/loss splits, point margins per team/season |
| `analytics.player_career_stats` | Career stat aggregates per player |
| `analytics.conference_standings` | Conference standings with ratings |
| `analytics.team_recruiting_trend` | Recruiting trends with rolling averages |
| `analytics.game_results` | Denormalized game results with betting data |

| View | Description |
|------|-------------|
| `analytics.data_quality_dashboard` | Data pipeline health monitoring |

---

## Schema Dependency Graph

```
cfb-app  -->  api.* views  -->  marts.* matviews  -->  raw tables (core, stats, ratings, ...)
              api.game_player_leaders   -->  core.game_player_stats (5-level dlt hierarchy)
              api.game_box_score        -->  core.game_team_stats (3-level dlt hierarchy)
              api.game_line_scores      -->  core.games + line_scores child tables
              api.team_playcalling_profile -->  marts.team_playcalling_tendencies
                                               marts.team_situational_success
                                               marts.team_epa_season, ref.teams
              api.cfp_bracket           -->  core.cfp_games + slots child table, core.cfp_bracket
              api.cfp_participants      -->  core.cfp_participants, core.cfp_bracket
              public.* views
              public.get_* RPCs

cfb-scout -->  api.roster_lookup       -->  core.roster
               api.recruit_lookup      -->  recruiting.recruits
               api.player_detail       -->  core.roster, stats.*, recruiting.*, metrics.*
               api.player_season_leaders -->  stats.player_season_stats
               api.player_comparison   -->  marts.player_comparison (matview)
               get_player_search()     -->  api.roster_lookup
               scouting.* (owned by cfb-scout)
```

---

## How to Add a New Public View

1. Create the SQL in `src/schemas/api/` or `src/schemas/marts/`
2. Add an entry to this document under the appropriate consumer section
3. Deploy via migration
4. Run `supabase gen types` and commit the updated TypeScript types
5. Notify downstream repo maintainers
