# Modeling contract

This document contains the durable domain rules for feature engineering,
screening, training, backtesting, and predictions in this repository. The
detailed `features.team_week` and `fitted_v1` specification remains
`docs/brainstorms/2026-07-21-team-week-feature-design.md`. Read the affected
sections and amend that design document before implementing a change it
governs.

## As-of data and nulls

A feature entering same-season `week_index = W` may use only observations with
`week_index < W`. Regular-season `week_index` is the natural week; postseason
uses `week + 100`. Cross-season inputs are allowed only when explicitly labeled
as prior-season or preseason-known fallbacks.

Preserve null for an unavailable rate, coefficient, or feature. Zero is valid
only when it represents an observed quantity, such as a count with confirmed
source coverage. The model may impute nulls; feature construction must not hide
missingness by inventing zero.

Verify the grain and temporal meaning of every join. Pregame features may not
read postgame or end-of-season state from the game they predict. Coverage loss,
duplicate identities, and same-week leakage invalidate a result even when the
aggregate metric looks plausible.

## Pre-registration and screening

Every test of a feature, parameter, calibration or model is registered in
`docs/research/hypothesis-registry.jsonl` and merged to `main` before it runs.
[How to use the registry](research/README.md). Amend the design document as well
when the change affects something it governs.

A registration states:

- the hypothesis and exact candidate definition;
- the evaluation window and eligible population;
- controls, baseline, and leakage exclusions;
- the pass mark, including the minimum sample and the multiple-testing rule.

Rules:

- **One test.** A registration allows one test. A run that crashes uses it up.
- **Every result is recorded,** including failures, errors and untestable results.
  No new test starts while an earlier one has no recorded result.
- **The pass mark decides.** The verdict is calculated from the registered pass mark.
  It can be stricter than the house floor, never looser.
- **Old ideas stay closed.** Testing an earlier candidate again needs a new
  registration that names the old verdict and gives one of three reasons: a design
  flaw, new data, or a changed frame or controls. An unfavorable result is not a
  reason. A renamed idea is still the same idea.
- **Records are permanent.** Correct a mistake with a `note`.

Screens use a floor of 0.08 for absolute partial correlation and 0.10 for the
Benjamini-Hochberg q-value, across all candidates in the registration.

Tests of the playoff committee model are counted in held-out seasons, not games. Their floor is
eight held-out seasons, at least 10 of the committee's top 12 on average, no fewer than the better
of two simple rankings (Elo, and record then Elo), and a lower rank error than both. They cannot
use the 2026 holdout.

## The 2026 holdout

The 2026 season is held back to check ideas that already passed on earlier seasons.
It can be used once.

**It covers** every game with `season = 2026`, including bowls and playoff games
played in January 2027, and everything calculated from those results: scores, plays,
EPA, ratings, records, and forecast accuracy.

**Until it opens, do not use it** to choose or adjust a feature, parameter,
calibration, pass mark or model. Development tests end at 2025. A fit or rating that
includes 2026 results cannot be an input to one.

**Still allowed:**

- loading, repairing and checking 2026 data;
- publishing forecasts and their accuracy;
- the scheduled `fitted_v1` refit after the season closes, because its method is
  already fixed;
- 2026 information known before the season, such as recruiting and the draft.

**It opens when all of these are true:**

1. The season is final under `src/pipelines/season_lifecycle.py`, which is no earlier
   than February 1, 2027.
2. An idea has passed its walk-forward test on seasons through 2025. A screen pass is
   not enough.
3. That idea's holdout pass mark was in its original registration.
4. Every recorded exposure has been reviewed.
5. Rob merges a `holdout_unlock` record naming one to three ideas.

**Scoring it:** use a model trained through 2025, not the 2026 refit. Each named idea
gets one result. Afterward 2026 is an ordinary past season, and the next holdout is
2027. If nothing earns it, leave it closed.

**If you see 2026 results while working on a model,** record an `exposure`. Looking is
not a violation; hiding it is.

## Weekly 2027 accuracy

Weekly 2027 accuracy may be published, but those scores can't be used to choose features,
tune or calibrate until the 2027 holdout opens. If you see them while building a model,
record an `exposure` with `season` set to 2027 in the
[hypothesis registry](research/README.md) (`scripts/research_registry.py`).

## Feature-vector compatibility

The ordered production feature list is a persistence contract. Adding,
removing, reordering, or changing the meaning of a feature invalidates stored
fit vintages that claim the old version. Coordinate the schema migration,
feature build, training/scoring code, version metadata, and backfill needed for
one compatible release.

Experimental evaluation must use an experiment-specific model version and must
not overwrite production coefficients or metadata. A successful univariate
screen does not grant a production vector slot; the candidate must also pass
the isolated walk-forward adoption gate defined in the design document.

## Walk-forward adoption gate

Use stored or reproducible time-ordered training vintages so every held-out
prediction is generated without future data. Compare on the same eligible
games and report per-game metrics. A production model change passes only when
held-out margin MAE improves and neither Brier score nor ATS performance
degrades under the pre-registered tolerances. Use
`marts.prediction_accuracy` or the design document's current contracted source,
not season-level summary metrics that change the evaluation grain.

A null result is a valid recorded outcome. An empty evaluation set is
`UNTESTABLE`: it is neither a rejection, a pass, nor evidence of no effect.

## Plausibility and investigation

Review sign conventions, units, calibration, sample coverage, season/team
counts, identity joins, and expected football scale before publishing an
analysis. Offensive EPA/PPA is higher-better; defensive EPA/PPA is
lower-better unless a derived field documents another convention.

Extreme margins, probabilities pinned near zero or one, or a strong program at
an implausible rank are investigation triggers. Check transformations, joins,
coverage, cohort definitions, and comparison grain before deciding whether the
output reflects a code defect, sparse data, a model limitation, or a real
outlier. An abnormal scale or surprising ranking is not by itself proof of a
bug.
