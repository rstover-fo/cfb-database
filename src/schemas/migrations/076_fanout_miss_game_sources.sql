-- Migration: 076_fanout_miss_game_sources
--
-- meta.fanout_misses now also records the per-game fan-out loaders, play_stats
-- and win_probability (key: game_id). No structural change: 056 has no CHECK on
-- status_code, so 200 (answered, no rows) is already storable. This only
-- updates the comments.
--
-- In warehouse-manifest.json, not production-manifest.json: the source receipt
-- canary requires the production ledger to match that file exactly, so adding
-- an unapplied entry would fail it. The loaders work with or without this.

COMMENT ON TABLE meta.fanout_misses IS
    'Misses from per-entity fan-out loaders, keyed by (source, key). '
    'source: coach_profiles | player_season_overview | play_stats | win_probability. '
    'key: coach_id; season:player_id; game_id for the last two. '
    'Retry policy is in code: run.py FANOUT_MISS_RETRY_DAYS for the first two, '
    'utils/game_fanout.py for the per-game sources.';

COMMENT ON COLUMN meta.fanout_misses.status_code IS
    'HTTP status of the miss (400/404/5xx), 200 for a successful response with no rows, '
    'or 0 for a network fault that outlasted the retry budget.';
