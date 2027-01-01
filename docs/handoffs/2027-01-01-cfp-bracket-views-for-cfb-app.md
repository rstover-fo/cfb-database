# CFP bracket views for cfb-app

**From:** cfb-database
**Date:** 2027-01-01
**Audience:** cfb-app (dashboard + bot)
**Status:** **Prepared, not deployed.** Neither view is queryable yet.

The [2026-08-30 reply](2026-08-30-expansion-views-reply-to-cfb-app.md) said the
CFP view would land before December. It is late.

## What is coming

Migration `085_cfp_bracket_api.sql` adds two views covering 2014 onward:

| View | Grain | What it carries |
|---|---|---|
| `api.cfp_bracket` | (season, matchup_id) | Round, bowl, start time, venue, both teams with seeds and points, completion, winner, and where the winner advances. |
| `api.cfp_participants` | (season, team_id) | Seed, committee rank, bid type, conference-champion flag, first-round bye, outcome, round eliminated, champion flag. |

Both are readable by `anon`, `authenticated` and `analyst_ro`.

`api.cfp_bracket` columns:

- Season and format: `season`, `bracket_format`, `team_count`,
  `provider_format`
- Matchup: `matchup_id`, `bracket_slot`, `round`, `round_name`, `round_order`,
  `matchup_order`, `bowl_name`
- Game: `start_date`, `venue`, `game_id`, `home_team_id`, `completed`
- First team: `team1_seed`, `team1_id`, `team1`, `team1_conference`,
  `team1_points`, `team1_from_matchup_id`, `team1_from_slot`
- Second team: `team2_seed`, `team2_id`, `team2`, `team2_conference`,
  `team2_points`, `team2_from_matchup_id`, `team2_from_slot`
- Result and advancement: `winner_team_id`, `winner`,
  `advances_to_matchup_id`, `advances_to_slot`, `advances_to_position`

`api.cfp_participants` columns: `season`, `bracket_format`, `team_count`,
`provider_format`, `team_id`, `team`, `conference`, `seed`, `committee_rank`,
`bid_type`, `qualification_reason`, `conference_champion`,
`qualifying_conference`, `first_round_bye`, `outcome`, `eliminated_round`,
`is_champion`.

## Queries

Send these with the `Accept-Profile: api` header.

Bracket page:

```
GET /rest/v1/cfp_bracket?season=eq.2026&order=round_order.asc,matchup_order.asc
```

The field:

```
GET /rest/v1/cfp_participants?season=eq.2026&order=seed.asc
```

One team's path (team_id 194, 2024):

```
GET /rest/v1/cfp_bracket?season=eq.2024&or=(team1_id.eq.194,team2_id.eq.194)&order=round_order.asc
```

## Rendering rules

- **An undecided slot is NULL**, not an error. Its team, seed and points
  columns are all NULL. Show "Winner of `team2_from_slot`" (or
  `team1_from_slot`). One side of a matchup can be known while the other is not.
- **`team1` and `team2` are bracket positions, not home and away.** Compare
  `home_team_id` if you need home/away.
- **Show a winner only from `winner`/`winner_team_id`.** Points can be present
  before `completed` is true, and are final only once it is.
- **`completed` is NULL when no game is linked yet.** Filter finished games with
  `completed=is.true`.
- **Draw the bracket lines from `advances_to_*`.** They are NULL for the
  championship. Match `advances_to_matchup_id` to `matchup_id` within the same
  season only.
- **Byes are not matchup rows.** Read `first_round_bye` from
  `api.cfp_participants`.
- **`seed` and `committee_rank` can differ.** Bracket position follows `seed`.
- **Pick the layout from `bracket_format`** (`4-team` or `12-team`). It is NULL
  if a season's bracket document is not loaded.
- **Do not hard-code `bid_type`, `outcome`, `eliminated_round` or
  `provider_format` values.** They come straight from CFBD, and the repository
  has recorded samples for 2024 only.

## Freshness and coverage

- The daily load (scheduled 09:23 UTC) reloads the current season's CFP data
  until the season is judged final, which cannot happen before February 1. These
  views are **not live**; use `api.live_scoreboard` for in-game scores.
- The 2014-2025 backfill is recorded as complete, but per-season row counts were
  never recorded. Counts will be checked after deployment.

## For cfb-app to do (after deployment)

1. Regenerate Supabase types.
2. Build the playoff page against the two views.
3. If the bot needs a CFP tool, add it to cfb-app's MCP server. New tool work
   lands there (see `mcp/README.md`).
4. Add the views to the bot's run_sql available-views list.
