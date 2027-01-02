# Game twins

Find past games that felt the same. `scripts/game_twins.py` compares win-probability curves
and lists the three nearest games. It only reads the warehouse.

**Status:** not checked on real games yet. Do not publish twins until the eye check passes.

## Run it

Curves hold CFBD's numbers. Keep them in `.stories/`, which git ignores.

1. **Check the data.** Paste [`coverage.sql`](coverage.sql) into the Supabase SQL editor. It
   returns counts for each season.
   - Go on if at least 80% of 2014-2025 games are `ok`, and at most 5% of those are in
     `ok_with_score_drop`.
   - If not, stop and find out why. Do not loosen the rules to make the numbers pass.
2. **Export the curves.** Set the editor's row limit to "No limit", run
   [`curves.sql`](curves.sql), and move the downloaded CSV into `.stories/`. If it is too slow,
   print a few seasons at a time. `twins` and `eye-check` accept several files.
   ```bash
   mkdir -p .stories
   .venv/bin/python scripts/game_twins.py curves --from 2014 --to 2017 --print-sql
   ```
3. **Run the eye check.** It shows ten famous games, what each should look like, and its twins.
   ```bash
   .venv/bin/python scripts/game_twins.py eye-check .stories/*.csv
   ```
4. **Look up any game.**
   ```bash
   .venv/bin/python scripts/game_twins.py twins .stories/*.csv --game-id 401628455
   ```

With `WAREHOUSE_DB_URL` set, `coverage` and `curves` can also run directly and print CSV.

## Judge the eye check

For each game, answer yes if at least two of its three twins followed the same story.

The method passes if at least eight games can be judged and no more than two get a no. Record
the answers below. The games and their expected shapes were chosen in advance, so do not swap
one out because its twins look wrong.

**Result:** not run yet.

## How a match is made

1. Put the plays in order by `play_number`. `play_id` is text and sorts wrongly.
2. Take the eventual winner's chance before each play.
3. Reduce it to 49 evenly spaced points, from the first play to the last, then add the win itself
   as the 50th. The 49th is always the chance before the last recorded play, so a swing on that
   play counts.
4. The **gap** is the root mean square difference between two curves, in percentage points.
   10 or less is called close.

Games are compared by share of plays, not by the clock. Home and road wins are treated the same.

## Which games count

Completed games between two FBS teams since 2014. A game is left out, never filled in, if its
curve cannot be trusted.

| Status | Meaning |
|---|---|
| `ok` | Usable |
| `no_curve` | CFBD has none |
| `no_winner` | The score is tied |
| `wrong_home` | The curve names a different home team, or a home team ID is missing |
| `no_order` | A play number is missing or repeated |
| `too_short` | Fewer than 80 plays |
| `bad_probability` | A value is outside 0 to 1 |
| `gaps` | More than 10% of the plays are missing |
| `cut_off` | More than 8 points of the final score are missing at the last play with a probability |

## 2026 and modeling

- **2026 is the holdout.** `coverage` counts its games. Every other command refuses it and exits
  with code 3.
- **The rules are fixed before 2026 opens.** Change them using 2014-2025 only, raise
  `RULES_VERSION`, and give the reason in the PR.
- **Opening 2026 needs its own PR.** Showing 2026 games reveals results, so record an
  `exposure` in the [hypothesis registry](../research/README.md#the-2026-season) first.
- **Twins describe; they do not predict.** Using a twin or a gap in a model is a new idea and
  needs its own registration.

## Limits

- Blowouts all look alike, so their twins are close but not interesting.
- Comebacks that turned at different times are not twins.
- The curves come from CFBD's model, which may have changed over the years.
- CFBD's curves are loaded once and never refreshed. A partial one stays partial.
- A curve that stops after the last score can still be `ok`. `cut_off` only detects missing
  points, so a curve that ends in the third quarter, after the final score was already on the
  board, can pass if it has at least 80 probabilities. That stretches the earlier part of the
  game across the whole curve and can change its twins. Check for this during the eye check.
