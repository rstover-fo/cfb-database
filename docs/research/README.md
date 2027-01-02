# Hypothesis registry

`hypothesis-registry.jsonl` lists every modeling idea tested here, including the ones
that failed. Read it before proposing a new one. The rules are in the
[modeling contract](../modeling-contract.md).

Never edit the file by hand. The script writes it, and CI rejects any change to a
merged line.

## Test an idea

1. **See what was tried.**
   ```bash
   .venv/bin/python scripts/research_registry.py list --concept recruiting
   .venv/bin/python scripts/research_registry.py show P-0017
   ```
   `list --concept` also prints the results of each matching registration, and the notes
   about those registrations and results. A registration line starts with the overall
   verdict, which is `PASS` if any candidate passed, so read each candidate's own verdict
   next to its name (`rest_days_diff=PASS, other=FAIL`). `show` on a registration prints
   the record, then each of its results, as separate JSON documents.
2. **Register it.** Fill in the template, then add it:
   ```bash
   .venv/bin/python scripts/research_registry.py template registration > /tmp/h.json
   .venv/bin/python scripts/research_registry.py append --file /tmp/h.json --by "your name or agent"
   ```
   Open a PR with the new record and any code that calculates the candidate. Say in the
   PR if it reopens an old idea.
3. **Wait for the merge.** A test can't run until its registration is on `main`.
4. **Run it once.** Dispatch "Model Feature Experiments" from `main` with the task and
   the hypothesis ID. Do not re-run a failed job: the test is used.
5. **Record the result, whatever it is.** Copy the JSON after `RESEARCH_RESULT` in the
   log into a file, run `append`, and open a PR. If the run crashed before printing it,
   start from `template result` with outcome `error` and no measurements, and replace its
   placeholder `run_url` and `commit` with the run's. `commit` must be the commit the
   test's claim tag points to.

The next test can't start until that result is merged.

## Which runner

| Runner | Tests | Pass mark must include |
|---|---|---|
| `screen` | Weekly feature, controlling for Elo and adjusted EPA | `abs_partial_r >= 0.08`, `bh_q <= 0.10` |
| `screen-v2` | Weekly feature, controlling for the model's own margin | Same |
| `screen-preseason` | Preseason feature, controlling for prior SP+ and recruiting | Same |
| `walk-forward` | A change to the model itself | `margin_mae_delta < 0`, `brier_delta <= 0`, `ats_hit_rate_delta >= 0` |
| `committee` | The playoff committee ranking model | `top12_overlap_mean >= 10`, `top12_overlap_delta >= 0`, `rank_error_delta < 0` |

Deltas are candidate minus baseline. A feature must pass a screen before it can be
registered for `walk-forward`.

Registering a known feature with another `kind` does not skip the screen: the script
refuses it. A brand-new name registered with the wrong `kind` still needs a human
reviewer, because the script has no earlier record to compare it with.

A screen's pass mark may use only the metrics a screen reports: `partial_r`,
`abs_partial_r`, `p_value` and `bh_q`.

A `committee` test counts held-out seasons, so its `min_n` floor is 8 instead of 400. It needs
`kind: model`, cannot set `holdout_pass_mark`, and cannot open the 2026 holdout. Before running
one, check that every season is ready: see the
[study](../plans/2027-01-01-playoff-committee-study.md).

**There is no walk-forward task in the workflow yet.** You can register the test, but
it can't run until someone adds one.

## If a record is refused

| Message | What to do |
|---|---|
| `was already judged: list [...] in reopens` | Read those verdicts. Reopen only for a design flaw, new data, or a changed frame or controls |
| `retired ideas share a concept` | List them in `related` and explain how yours differs |
| `is already registered ... with no result` | Finish or withdraw that one first |
| `were already registered in the last 7 days` | The limit is three a week. Wait |
| `is looser than` | Tighten the pass mark |
| `a screen reports only` | Remove that rule |
| `a committee test reports only` | Use the metrics in `COMMITTEE_METRICS` |
| `a committee test needs kind model` | Set `kind` to `model` |
| `is a feature: use kind feature` | Screen it first, then follow the screen |
| `past_verdict only loads the starting history` | Record missed history as a `note` |
| `cannot be withdrawn` | The test was started. Record what happened, or `error` |
| `no claim tag` | No test was started. Run it through the workflow, or record `withdrawn` |
| `commit must be` | Use the run's commit, which the claim tag points to |
| `cannot be null`, `must be between 0 and 1`, `bh_q cannot be below p_value` | Copy the `RESEARCH_RESULT` line as printed |

## Merge conflicts

Two PRs that add records will conflict. Take `main`'s version of the file and run
`append` again. Don't combine the lines by hand.

## Withdrawn and crashed tests

To withdraw a test that never ran, record a `result` with outcome `withdrawn`, no
measurements, `run_url` and `commit` set to null, and the reason in `notes`.

CI checks each new result against the test's claim tag: `withdrawn` is refused if the
tag exists, and every other outcome is refused if it doesn't.

A withdrawn or crashed test still counts. To try again, register a new hypothesis that
lists the old one in `reopens`, with basis `design_flaw`, and say what went wrong.

## The 2026 season

2026 is closed until an idea earns it. The
[modeling contract](../modeling-contract.md#the-2026-holdout) says what it covers and
when it opens. If you see 2026 results while working on a model, record an `exposure`.
