# Study: quarterbacks who did not appear

**Status:** waiting for production results. The limits below were set on 2027-01-01, before any result
was seen. Do not change them after seeing results; record a dated amendment instead.

## Question

Can gaps in play and box-score data show when a regular quarterback was missing?

## What a flag means

A flag says that a team's regular quarterback **did not appear** in a game: there is no recorded play or
box-score entry for the player. It does not say why. These causes all look the same in the data:

- injury
- suspension
- opt-out, for example before a bowl
- benching
- rest
- transfer

A flag is known only after the game. Do not use it as a pregame input. Columns named `later_*` and
`full_season_*` also use later games.

## How to run it

Everything here is read-only. Nothing needs deploying.

Three files can be pasted into the Supabase SQL editor. Each one is for the 2023 season:

| File | What it answers |
|---|---|
| [`2027-01-01-did-not-appear-reports.sql`](2027-01-01-did-not-appear-reports.sql) | Which official report PDFs are archived |
| [`2027-01-01-did-not-appear-checks.sql`](2027-01-01-did-not-appear-checks.sql) | Whether the season's data can be trusted |
| [`2027-01-01-did-not-appear-flags.sql`](2027-01-01-did-not-appear-flags.sql) | One row per quarterback and game in which the player did not appear |

These files are generated from `scripts/did_not_appear.py`. Do not edit them by hand.

The script has five actions: `checks`, `flags`, `reports`, `agreement` and `agreement-detail`.

```bash
# Print the query. No database or password needed.
.venv/bin/python scripts/did_not_appear.py flags --season 2024 --print-sql

# Run the query and write CSV to stdout.
WAREHOUSE_DB_URL=... .venv/bin/python scripts/did_not_appear.py flags --season 2023
```

`--season` accepts 2014 or later and defaults to 2023, the only season with a proven official report.

To run against a database, the script reads `WAREHOUSE_DB_URL` and nothing else. It ignores
`SUPABASE_DB_URL`, `DATABASE_URL` and `.dlt/secrets.toml`, so it never reaches production by default.
The session is read-only, with a 120-second statement timeout. If a query takes longer, run it with
`EXPLAIN` in front and keep the plan. Do not raise the timeout.

Flags for the 2026 season are provisional until early February 2027, when that season's play data gets
one full reload (see "Per-game skip" in [warehouse operations](../warehouse-operations.md)).

## Definitions

| Term | Definition | Constants |
|---|---|---|
| Assessable game | A completed, scored FBS team game with at least 30 dropbacks plus rushes in `play_stats`, or at least 5 players in its box score | `MIN_TEAM_PLAYS`, `MIN_BOX_PLAYERS` |
| Led a game | Most dropbacks on the team. Ties count for both. | |
| Regular | Going into the game, over the player's last 4 appearances this season: led at least 2, had at least 50% of the team's dropbacks, and the team had at least 10 | `LOOKBACK_APPEARANCES`, `MIN_LED_GAMES`, `MIN_ROLE_SHARE`, `MIN_WINDOW_DROPBACKS` |
| Did not appear | A regular with no entry in any of the four sources for an assessable game, who has not played for another team since the player's last appearance for this one | |

The four sources are play stats, box scores, success-rate game rows with at least one play, and ESPN
play participants.

**Confidence** is how well the record supports "a regular was unavailable or held out", as opposed to an
ordinary role change or missing data. It is not a probability.

| Point | Condition | Constant |
|---|---|---|
| Strong role | At least 65% of dropbacks in the window | `STRONG_ROLE_SHARE` |
| Longer record | Led at least 3 games in the window | `STRONG_LED_GAMES` |
| Two sources | Play stats and box score both loaded for this game | |

| Level | Rule |
|---|---|
| `high` | 3 points, and not a win by 28 or more |
| `medium` | 2 points, or 3 points in a win by 28 or more |
| `low` | 0 or 1 point, or the earlier starter returned and led this game |

## Checking against official reports

The archive, `raw.availability_reports`, holds PDF files only. It has no team, player or status columns,
so someone has to read each PDF and type the quarterback rows into a CSV. Only Big Ten reports are
archived.

The CSV header must be exactly `game_date,team,player_name,status`:

```csv
game_date,team,player_name,status
2023-09-30,Example State,First Last,out
2023-09-30,Example Tech,,none_listed
```

- `team` uses CFBD spelling, for example "Ohio State".
- `status` is one of `out`, `doubtful`, `questionable`, `probable` or `none_listed`.
- `none_listed` means the team's report was read and names no quarterback. It matters: reports name only
  players who may miss the game, so without this row a wrong flag would look like an unreviewed one and
  agreement would be overstated.

A filled-in CSV names students and their availability. Keep it out of git.

Steps:

1. **See what is archived.** Paste the `reports` file. If it returns no rows, there is no answer key yet.
2. **Check the inputs.** Paste the `checks` file. Any `review` needs an explanation first.
3. **List the 2023 quarterbacks.** Paste the `flags` file. In the Supabase SQL editor, set the row limit
   to "No limit", because the default limit can hide rows.
4. **Transcribe reports.** Open each `source_url` from step 1. For every Big Ten team in the report, add
   its quarterbacks to a CSV, or one `none_listed` row if it lists none. Do this without looking at the
   step 3 results.
5. **Measure agreement.** No database password is needed; this prints SQL to paste:

   ```bash
   .venv/bin/python scripts/did_not_appear.py agreement --season 2023 \
     --report-file ~/Downloads/big-ten-2023.csv --print-sql | pbcopy
   ```

   Use `agreement-detail` in the same way to see each row behind the counts.

Official reports are not perfect truth. "Questionable" players often play, so only `out` counts as
agreement.

## Decision rule

Fixed before any result was seen.

| Result | Meaning |
|---|---|
| A `checks` row that has a limit says `review` | Explain it before reading the flags. |
| `report_rows_to_fix` is not 0 | Fix the CSV. Nothing else counts yet. |
| `high_listed_out` is `ok`: 80% or more from 20 or more flags | High-confidence rows are good enough to store and to extend to running backs and receivers. |
| `high_listed_out` is `review` | Read the `not_listed` rows first. Mostly benchings means the definition needs work. |
| `high_listed_out` is `too few` | Likely for one season of one conference. Transcribe more seasons and add the counts by hand. |
| The share for `medium` is not below `high` | The levels add nothing. Report flags without them. |

## Reading the checks

From `checks`:

| Check | Limit | What a miss means |
|---|---|---|
| `fbs_games_without_kickoff` | 0 | Completed games were skipped because they have no kickoff time. |
| `team_games_assessable` | At least 0.95 | Too many team games have neither play data nor a box score. |
| `play_stats_cover` | At least 0.95 | Play data is missing for too many team games. |
| `box_scores_cover` | At least 0.95 | Box scores are missing for too many team games. |
| `box_attempts_parsed` | At least 0.95 | Pass attempts are not being read. Near 0 means `C/ATT` is the wrong type name. |
| `leaders_in_box_score` | At least 0.99 | Players go missing from a source, so a flag may be a data gap. |
| `leaders_listed_as_qb` | At least 0.95 | Dropback leaders are often not quarterbacks on the roster. |
| `regulars_in_player_usage` | At least 0.95 | Regulars are missing from the season usage data. |

From `agreement`:

| Check | Limit | What a miss means |
|---|---|---|
| `report_rows_to_fix` | 0 | A game or name in the CSV did not match, or a name matched two players. |
| `high_listed_out` | At least 0.80 from at least 20 flags | See the decision rule. |
| `out_but_appeared` | At most 0.05 | Names, dates or data are probably wrong. |

## Limits

Known blind spots:

- A quarterback who starts once and is then lost is never a regular.
- Nothing can be flagged in a team's first two games.
- Benchings look like absences when the old starter does not play at all.
- If a new starter goes down and the earlier one returns, the row is only `low`.
- A quarterback who only hands off may leave no row.

## Results

Not run yet.
