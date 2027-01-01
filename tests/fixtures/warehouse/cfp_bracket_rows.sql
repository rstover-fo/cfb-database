-- Synthetic College Football Playoff rows for api.cfp_bracket and
-- api.cfp_participants. Seasons, teams and games are invented.
--   2091: 4-team field, complete.
--   2092: 12-team field, part way through the first round.
--   2093: one matchup with no bracket document and no slot rows, one participant.
--   2094: repeated bracket document and slot rows, a tied final, full metadata.
-- Matchup ids repeat across seasons so a join that ignores season would show.

INSERT INTO core.cfp_bracket (
    season, format, team_count, champion__id, champion__school, _dlt_load_id, _dlt_id
) VALUES
    (2091, 'fixture_four_team', 4, 101, 'Fixture Team 101', 'fixture-load', 'cfp-bracket-2091'),
    (2092, 'fixture_twelve_team', 12, NULL, NULL, 'fixture-load', 'cfp-bracket-2092');

INSERT INTO core.cfp_games (
    season, id, bracket_slot, round, round_name, round_order, matchup_order, start_date,
    advances_to__matchup_id, advances_to__bracket_slot, advances_to__position,
    game__id, game__completed, game__home_team__id, game__away_team__id,
    game__home_points, game__away_points, _dlt_load_id, _dlt_id
)
SELECT
    v.season, v.id, v.bracket_slot, v.round, v.round, v.round_order, v.matchup_order,
    TIMESTAMPTZ '2092-01-01 00:00+00' + v.round_order * INTERVAL '7 days',
    v.to_id, v.to_slot, v.to_position,
    v.game_id, v.completed, v.home_id, v.away_id, v.home_points, v.away_points,
    'fixture-load', 'cfp-game-' || v.season || '-' || v.id
FROM (VALUES
    (2091, 1, 'SF1', 'semifinal', 1, 1, 3, 'NC', 1, 910001, true, 101, 104, 31, 14),
    -- The slot 2 team is the home team here.
    (2091, 2, 'SF2', 'semifinal', 1, 2, 3, 'NC', 2, 910002, true, 103, 102, 17, 24),
    (2091, 3, 'NC', 'championship', 2, 1, NULL, NULL, NULL, 910003, true, 102, 101, 20, 27),
    -- The slot 2 team (seed 9) wins on the road.
    (2092, 1, 'FR1', 'first_round', 1, 1, 5, 'QF1', 2, 920001, true, 208, 209, 10, 21),
    -- In progress: points, but no winner yet.
    (2092, 2, 'FR2', 'first_round', 1, 2, 6, 'QF2', 2, 920002, false, 205, 212, 14, 10),
    (2092, 3, 'FR3', 'first_round', 1, 3, 7, 'QF3', 2, 920003, false, 206, 211, NULL, NULL),
    (2092, 4, 'FR4', 'first_round', 1, 4, 8, 'QF4', 2, 920004, false, 207, 210, NULL, NULL),
    (2092, 5, 'QF1', 'quarterfinal', 2, 1, 9, 'SF1', 1, 920005, false, 201, 209, NULL, NULL),
    (2092, 6, 'QF2', 'quarterfinal', 2, 2, 9, 'SF1', 2, 920006, false, 204, NULL, NULL, NULL),
    (2092, 7, 'QF3', 'quarterfinal', 2, 3, 10, 'SF2', 1, 920007, false, 203, NULL, NULL, NULL),
    (2092, 8, 'QF4', 'quarterfinal', 2, 4, 10, 'SF2', 2, 920008, false, 202, NULL, NULL, NULL),
    (2092, 9, 'SF1', 'semifinal', 3, 1, 11, 'NC', 1, NULL, NULL, NULL, NULL, NULL, NULL),
    (2092, 10, 'SF2', 'semifinal', 3, 2, 11, 'NC', 2, NULL, NULL, NULL, NULL, NULL, NULL),
    (2092, 11, 'NC', 'championship', 4, 1, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL),
    (2093, 1, 'SF1', 'semifinal', 1, 1, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)
) AS v (
    season, id, bracket_slot, round, round_order, matchup_order, to_id, to_slot, to_position,
    game_id, completed, home_id, away_id, home_points, away_points
);

-- A NULL team_id is an undecided slot; from_id names the matchup that fills it.
INSERT INTO core.cfp_games__slots (
    "position", seed, participant__id, participant__school, participant__conference,
    source__matchup_id, source__bracket_slot, source__outcome,
    _dlt_root_id, _dlt_parent_id, _dlt_list_idx, _dlt_id
)
SELECT
    v.slot_position, v.seed, v.team_id, 'Fixture Team ' || v.team_id,
    CASE WHEN v.team_id IS NOT NULL THEN 'Fixture Conference' END,
    v.from_id, v.from_slot, CASE WHEN v.from_id IS NOT NULL THEN 'winner' END,
    g._dlt_id, g._dlt_id, v.slot_position - 1, g._dlt_id || '-slot-' || v.slot_position
FROM (VALUES
    (2091, 1, 1, 1, 101, NULL, NULL), (2091, 1, 2, 4, 104, NULL, NULL),
    (2091, 2, 1, 2, 102, NULL, NULL), (2091, 2, 2, 3, 103, NULL, NULL),
    (2091, 3, 1, 1, 101, 1, 'SF1'), (2091, 3, 2, 2, 102, 2, 'SF2'),
    (2092, 1, 1, 8, 208, NULL, NULL), (2092, 1, 2, 9, 209, NULL, NULL),
    (2092, 2, 1, 5, 205, NULL, NULL), (2092, 2, 2, 12, 212, NULL, NULL),
    (2092, 3, 1, 6, 206, NULL, NULL), (2092, 3, 2, 11, 211, NULL, NULL),
    (2092, 4, 1, 7, 207, NULL, NULL), (2092, 4, 2, 10, 210, NULL, NULL),
    (2092, 5, 1, 1, 201, NULL, NULL), (2092, 5, 2, 9, 209, 1, 'FR1'),
    (2092, 6, 1, 4, 204, NULL, NULL), (2092, 6, 2, NULL, NULL, 2, 'FR2'),
    (2092, 7, 1, 3, 203, NULL, NULL), (2092, 7, 2, NULL, NULL, 3, 'FR3'),
    (2092, 8, 1, 2, 202, NULL, NULL), (2092, 8, 2, NULL, NULL, 4, 'FR4'),
    (2092, 9, 1, NULL, NULL, 5, 'QF1'), (2092, 9, 2, NULL, NULL, 6, 'QF2'),
    (2092, 10, 1, NULL, NULL, 7, 'QF3'), (2092, 10, 2, NULL, NULL, 8, 'QF4'),
    (2092, 11, 1, NULL, NULL, 9, 'SF1'), (2092, 11, 2, NULL, NULL, 10, 'SF2')
) AS v (season, matchup_id, slot_position, seed, team_id, from_id, from_slot)
JOIN core.cfp_games g ON g.season = v.season AND g.id = v.matchup_id;

INSERT INTO core.cfp_participants (
    season, team__id, team__school, seed, committee_rank, first_round_bye,
    outcome, eliminated_round, _dlt_load_id, _dlt_id
)
SELECT
    2091, 100 + seed, 'Fixture Team ' || (100 + seed), seed, seed, false,
    CASE WHEN seed = 1 THEN 'champion' ELSE 'eliminated' END,
    CASE WHEN seed = 2 THEN 'championship' WHEN seed > 2 THEN 'semifinal' END,
    'fixture-load', 'cfp-participant-2091-' || seed
FROM generate_series(1, 4) AS seed
UNION ALL
SELECT
    2092, 200 + seed, 'Fixture Team ' || (200 + seed), seed,
    CASE WHEN seed = 3 THEN 9 ELSE seed END, seed <= 4,
    CASE WHEN seed = 8 THEN 'eliminated' END,
    CASE WHEN seed = 8 THEN 'first_round' END,
    'fixture-load', 'cfp-participant-2092-' || seed
FROM generate_series(1, 12) AS seed;

-- Two bracket documents for one season. The later load is listed first so that
-- neither insert order nor an arbitrary pick stands in for the load id.
INSERT INTO core.cfp_bracket (
    season, format, team_count, champion__id, champion__school, _dlt_load_id, _dlt_id
) VALUES
    (2094, 'fixture_latest', 12, 401, 'Fixture Team 401', 'fixture-load-2', 'cfp-bracket-2094-b'),
    (2094, 'fixture_stale', 4, 402, 'Fixture Team 402', 'fixture-load-1', 'cfp-bracket-2094-a');

-- A completed game with equal scores, and a game start date that differs from
-- the scheduled one.
INSERT INTO core.cfp_games (
    season, id, bracket_slot, round, round_name, round_order, matchup_order, bowl_name,
    start_date, game__start_date, game__venue, game__id, game__completed,
    game__home_team__id, game__away_team__id, game__home_points, game__away_points,
    _dlt_load_id, _dlt_id
) VALUES (
    2094, 1, 'SF1', 'semifinal', 'Fixture Semifinal', 1, 1, 'Fixture Bowl',
    TIMESTAMPTZ '2095-01-01 00:00+00', TIMESTAMPTZ '2095-01-02 01:30+00', 'Fixture Stadium',
    940001, true, 401, 402, 20, 20, 'fixture-load', 'cfp-game-2094-1'
);

-- Position 1 appears twice and differs in every column. The second in provider
-- order has the larger values, so a per-column MAX would take them.
INSERT INTO core.cfp_games__slots (
    "position", seed, participant__id, participant__school, participant__conference,
    source__matchup_id, source__bracket_slot,
    _dlt_root_id, _dlt_parent_id, _dlt_list_idx, _dlt_id
) VALUES
    (1, 12, 499, 'Fixture Team 499', 'Fixture Other Conference', 99, 'XX',
     'cfp-game-2094-1', 'cfp-game-2094-1', 2, 'cfp-game-2094-1-slot-1-repeat'),
    (1, 1, 401, 'Fixture Team 401', 'Fixture Conference', NULL, NULL,
     'cfp-game-2094-1', 'cfp-game-2094-1', 0, 'cfp-game-2094-1-slot-1'),
    (2, 4, 402, 'Fixture Team 402', 'Fixture Conference', NULL, NULL,
     'cfp-game-2094-1', 'cfp-game-2094-1', 1, 'cfp-game-2094-1-slot-2');

INSERT INTO core.cfp_participants (
    season, team__id, team__school, team__conference, seed, committee_rank, bid_type,
    qualification_reason, conference_champion, qualifying_conference, first_round_bye,
    outcome, eliminated_round, _dlt_load_id, _dlt_id
) VALUES
    (2093, 301, 'Fixture Team 301', 'Fixture Conference', 2, 3, 'fixture_automatic',
     'fixture_conference_champion', true, 'Fixture Conference', true,
     'eliminated', 'quarterfinal', 'fixture-load', 'cfp-participant-2093-1'),
    (2094, 401, 'Fixture Team 401', 'Fixture Conference', 1, 1, NULL,
     NULL, NULL, NULL, NULL, NULL, NULL, 'fixture-load', 'cfp-participant-2094-1'),
    (2094, 402, 'Fixture Team 402', 'Fixture Conference', 4, 4, NULL,
     NULL, NULL, NULL, NULL, NULL, NULL, 'fixture-load', 'cfp-participant-2094-4');
