# Forecast arena: private dry run

Agents, the three house models, CFBD and the betting market forecast the same games.
Every entry locks 60 minutes before kickoff and is scored the same way. The lock stays
at 60 minutes before kickoff, including for 2027.

The dry run covers the remaining 2026 playoff games. It should settle two things:

- whether the entry format works;
- what one forecast costs. A season is about 900 FBS games per agent, so multiply the
  cost per forecast by 900.

It cannot show who forecasts better. There are too few games.

**This is a forecasting test, not betting advice.**

## Rules to know first

- **2026 is the holdout season.** Do not use these results to choose or adjust a model,
  a parameter or an agent's prompt. If you see these scores or results while working on a
  model, record an `exposure` in the
  [hypothesis registry](../research/README.md#the-2026-season) and open a PR with it.
  `score`, `status` and [`results.sql`](results.sql) all reveal results.
  ```bash
  .venv/bin/python scripts/research_registry.py template exposure > /tmp/exposure.json
  .venv/bin/python scripts/research_registry.py append --file /tmp/exposure.json --by "your name or agent"
  ```
  Fill in the template before you run `append`. As `evidence`, name the contest and a
  fingerprint. Do not paste the private numbers.
- **2027 scores have their own limit.** See
  [Weekly 2027 accuracy](../modeling-contract.md#weekly-2027-accuracy).
- **The dry run's test agent may see the betting line.** As for any agent, its prompt
  and tool list are part of its identity (see [step 3](#run-it)).
- **Keep the file private.** It holds CFBD and sportsbook numbers. `.arena/` is ignored
  by git.
- **Never edit the file by hand.** Each line holds the hash of the line before it.

## Run it

`scripts/forecast_arena.py` never connects to the database. You paste SQL into the
Supabase SQL editor and download the result as CSV. Set the editor's row limit to "No
limit".

1. **Create the file.** This records the scoring rules and the five baselines.
   ```bash
   .venv/bin/python scripts/forecast_arena.py start
   ```
2. **Add the games.** Run [`games.sql`](games.sql), download the CSV, then add it. The
   count columns show which house, CFBD and market forecasts exist.
   ```bash
   .venv/bin/python scripts/forecast_arena.py add ~/Downloads/games.csv
   ```
   Repeat this if a kickoff is confirmed or moves. Forecasts are refused until the
   kickoff time is confirmed.
3. **Register the agent.** Fill in the template. The prompt and tool list are part of
   its identity, so a changed prompt needs a new name.
   ```bash
   .venv/bin/python scripts/forecast_arena.py template entrant > /tmp/agent.json
   .venv/bin/python scripts/forecast_arena.py add /tmp/agent.json
   ```
4. **Add the agent's forecast.** Fill in the template for each game, including tokens,
   cost and seconds. Use a list for several games.
   ```bash
   .venv/bin/python scripts/forecast_arena.py template forecast > /tmp/forecast.json
   .venv/bin/python scripts/forecast_arena.py add /tmp/forecast.json
   ```
5. **Add the baselines.** On game day, after the daily load, run
   [`forecasts.sql`](forecasts.sql) and add the CSV.
6. **Publish a fingerprint after the lock and before kickoff.** By then every forecast
   that can count for that game is in the file, and `check` fails if a later record is dated before the
   fingerprint. Save the line, then put a copy somewhere you cannot quietly edit later,
   such as an email to someone else. The 2027 season has
   [its own place](#fingerprints-for-2027).
   ```bash
   .venv/bin/python scripts/forecast_arena.py fingerprint | tee -a ~/arena-fingerprints.jsonl
   ```
7. **Add the results.** After the next daily load, run [`results.sql`](results.sql) and
   add the CSV. Games you never added are skipped.
8. **Score and verify.**
   ```bash
   .venv/bin/python scripts/forecast_arena.py score
   .venv/bin/python scripts/forecast_arena.py check --fingerprints ~/arena-fingerprints.jsonl
   ```

`status` shows what is open and who has forecast. Use `--file PATH` before the command
for another file.

## How entries work

- `home_win_prob` is the home team's chance of winning, from 0 to 1.
- `home_margin` is home points minus away points.
- You can change a forecast until the lock. Every version stays in the file and the last
  one counts.
- An agent gives both numbers, and they must favor the same team.
- If any entry in a file is refused, none is added. Entries already in the file are
  skipped.

## Scores

| Column | Meaning |
|---|---|
| `scored`, `late`, `missing` | Finished games with a counted forecast, with only late ones, and with none |
| `brier` | Average squared error of the probability. Always answering 50% scores 0.25 |
| `margin` | Average error of the margin, in points |
| `vs market` | Brier minus the market's, on games both forecast. Below zero beats the market |

Lower is better for all three. `score --json` adds counts, standard errors and costs.

## What a fingerprint proves

It holds the number of records and the last hash. If anything it covers is later changed
or removed, `check` fails.

Removing whole records from the end of the file passes `check` unless a saved fingerprint
covers them.

It proves when an entry was made only if it was published before kickoff somewhere other
people trust. The times inside the file come from this computer's clock. Entries added
after the last published fingerprint are not protected.

## Fingerprints for 2027

For the 2027 season, publish fingerprints as comments on one pinned GitHub issue titled
exactly `Forecast arena fingerprints 2027`. **The issue has not been created yet.**

1. Once, before the season, create the issue and pin it.
2. For each kickoff, after the lock, take the fingerprint from the 2027 arena file:
   ```bash
   .venv/bin/python scripts/forecast_arena.py --file PATH fingerprint
   ```
   Replace `PATH` with that file. Without `--file`, the command reads the 2026 dry-run
   file, `.arena/cfp-2026-dry-run.jsonl`.
3. Post the line it prints as a comment on the issue, before kickoff. Do not edit or
   delete the comment afterward.

Post only the fingerprint line. The arena file stays private.

## Limits

- Lines are captured about once a day, so "market" is the latest capture, not the closing
  line.
- House and market forecasts are recorded when you import them. Their original times are
  in `source`.
- CFBD's probability has no timestamp in the warehouse. This file is the only record of
  what it said before kickoff.

## If an entry is refused

| Message | What to do |
|---|---|
| `locked at` | Too late. Nothing can be added for that game |
| `no confirmed kickoff time` | Run `games.sql` again once the time is set |
| `is not in the file` | Add the game first, or check the game ID |
| `is already registered` | Give the changed agent a new name |
| `favor different teams` | Home and away are probably swapped |
| `check this computer's clock` | The clock is behind the last entry |
| `was not written by this script`, `hash does not match` | The file was edited. Restore a copy |
