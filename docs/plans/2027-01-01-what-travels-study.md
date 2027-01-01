# What travels: is there enough data to separate player from program?

Status: **waiting for production counts.** The limits below were set on 2027-01-01, before any count was
seen. Do not change them after seeing results; record a dated amendment instead.

## Question

When a player changes schools, we see the same person in two systems. With enough transfers we could
estimate how much production moves with the player and how much belongs to the program. This first step
only asks whether there are enough transfers to try.

## How to run it

Paste each file into the Supabase SQL editor. Each is one read-only `SELECT`.

1. `docs/plans/2027-01-01-what-travels-checks.sql`: can the inputs be trusted?
2. `docs/plans/2027-01-01-what-travels-readiness.sql`: are there enough transfers?

Or use the script, which reads only `WAREHOUSE_DB_URL` and opens a read-only session:

```bash
.venv/bin/python scripts/transfer_pairs.py checks
.venv/bin/python scripts/transfer_pairs.py readiness
```

`scripts/transfer_pairs.py pairs` exports the dataset, including production before and after each move.
Do not look at it until the study's model is registered, and do not commit the export.

## What counts as a usable transfer

The same CFBD athlete ID, in the same role, in two consecutive seasons, at two different schools. Each
season must be for one team, with the minimum plays, a confirmed position and a known level. Positions
that disagree are not confirmed, whether between the two seasons or between duplicate rows for one season.

For each season, the roster position is used first, and the stats position fills in when the roster position
is unknown (missing, blank, `?` or `ATH`). A known roster position and a known stats position that disagree
make the position a conflict, as do duplicate stats rows or duplicate roster rows that disagree.

| Group | Role | Low | Minimum | High | Decides the verdict? |
|---|---|---|---|---|---|
| QB | Dropbacks | 100 | **150** | 250 | Yes |
| RB (RB, FB, APB) | Rushes | 50 | **75** | 125 | Yes |
| WR_TE (WR, TE, H) | Targets | 30 | **50** | 80 | No, context only |

Plays come from `marts.player_season_epa`. They exclude garbage time and games with fewer than three plays
in the role, so they run below box-score attempts.

Levels are taken from each season's games:

- **P4:** ACC, Big 12, Big Ten, SEC, Notre Dame, and the Pac-12 through 2023. Before 2024 this is the old
  Power 5.
- **G5:** every other FBS team with a conference, including the Pac-12 from 2024.
- **FCS**, **DII_DIII**, and **UNKNOWN** when the games do not say.

Players who stayed at the same school are kept as a comparison group, because players also improve with age.

## Decision rule

| Verdict | Needs |
|---|---|
| Position is GO | 150 usable transfers, 60 in one upward move, and 40 arriving in the last two seasons |
| Level move is ENOUGH | 60 usable transfers |
| Program effects are GO | 60 FBS teams with 10 or more usable QB and RB arrivals plus departures |

Upward moves are G5 to P4, FCS to P4 and FCS to G5.

- If neither QB nor RB is GO, the study stops here.
- If one is GO, study that position only.
- If program effects are STOP, estimate translation rates only.
- `UNTESTABLE` means there are no pairs to count: none for that position or, for program effects, none for
  QB or RB. It is not a negative result. Pairs with no usable transfers are a STOP.

The limits assume play-level EPA varies by about 1.2 passing and 0.9 rushing (standard deviation), which
gives roughly ±0.03 EPA per play for 150 transfers and ±0.05 for 60. Those are planning assumptions. The
study must check them first.

## Reading the checks

- **`same_id_after_transfer` needs review:** stop. Some transfers get a new ID, so the counts are too low.
- **`same_route_max` needs review:** more than five players, in any role and with 20 or more plays in each
  season, moved from one school to the same other school in one season. This is either a renamed school or a
  coaching staff that brought its players. Find out which before trusting the counts.
- **`name_changed` needs review:** too many pairs have names that differ or are missing, so the ID may not
  belong to one person.
- **`fewest_p4_teams` or `most_p4_teams` needs review:** a season's games are missing or mislabelled. A
  season with no P4 teams counts as zero.
- **`fcs_team_seasons_with_epa` needs review:** FCS play data is missing. Treat FCS counts as unknown. An
  FCS team-season counts as covered only if one of its players reaches a role's minimum plays.
- **`unknown_position` or `unknown_level` needs review:** usable transfers are being dropped.
- **`dropped_for_position` is for information:** movers with enough plays whose positions conflict or are
  not listed for any role. A large number suggests a position code is missing from the mapping.
- **`last_season_in_mart` needs review:** the mart stops before 2026. Refresh the player marts before
  reading the counts.

## Limits of this approach

- Players who transfer and then play are not typical transfers.
- Before 2021 most transfers sat out a year. Those moves are counted separately and not used.
- Junior-college players have no earlier production here.
- Linemen and most defenders are not covered.

## Results

Not run yet. Record the date, both outputs and the decision here.
