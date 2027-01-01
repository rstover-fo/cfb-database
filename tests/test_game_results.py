"""Regression coverage for narrow, durable CFBD game-result corrections."""

from unittest.mock import MagicMock, patch

import pytest
from dlt.extract.exceptions import ResourceExtractionError

from src.pipelines.game_results import apply_verified_result_correction


def _taylor_game(**changes):
    return {
        "id": 401677463,
        "season": 2024,
        "homeId": 620,
        "awayId": 190,
        "homePoints": None,
        "awayPoints": None,
        "completed": False,
    } | changes


def test_correction_fills_missing_scores_including_zero_and_is_idempotent():
    sul_ross = {
        "id": 401773541,
        "season": 2025,
        "homeId": 2834,
        "awayId": 2025,
        "homePoints": None,
        "awayPoints": None,
        "completed": False,
    }

    corrected = apply_verified_result_correction(sul_ross)

    assert corrected == sul_ross | {"homePoints": 0, "awayPoints": 62, "completed": True}
    assert sul_ross["homePoints"] is None
    assert apply_verified_result_correction(corrected) == corrected


@pytest.mark.parametrize("field, value", [("season", 2023), ("homeId", 1), ("awayId", 1)])
def test_correction_rejects_known_id_with_different_game_identity(field, value):
    with pytest.raises(ValueError, match="mismatching"):
        apply_verified_result_correction(_taylor_game(**{field: value}))


@pytest.mark.parametrize("field, value", [("homePoints", 62), ("awayPoints", 13)])
def test_correction_rejects_conflicting_non_null_scores(field, value):
    with pytest.raises(ValueError, match="conflicts"):
        apply_verified_result_correction(_taylor_game(**{field: value}))


def test_unrelated_game_is_unchanged_without_mutating_input():
    game = {"id": 99, "homePoints": None, "completed": False}

    corrected = apply_verified_result_correction(game)

    assert corrected == game
    assert corrected is not game


def test_games_resource_applies_correction_after_partition_season_without_mutating_cache():
    from src.pipelines.sources.games import games_resource

    raw_game = _taylor_game()
    del raw_game["season"]  # Normal CFBD /games payload shape remains supported.
    expected_raw = dict(raw_game)
    cache = {2024: [raw_game]}
    client = MagicMock()
    with patch("src.pipelines.sources.games.get_client", return_value=client):
        rows = list(games_resource([2024], cache))

    assert rows == [_taylor_game(homePoints=63, awayPoints=12, completed=True)]
    assert raw_game == expected_raw
    client.close.assert_called_once()


def test_games_resource_rejects_reviewed_payload_with_stale_supplied_season():
    """The actual resource generator must inspect CFBD's season before overwrite."""
    from src.pipelines.sources.games import games_resource

    raw_game = _taylor_game(season=2023)
    client = MagicMock()
    with patch("src.pipelines.sources.games.get_client", return_value=client):
        with pytest.raises(
            ResourceExtractionError, match="source season=2023, requested season=2024"
        ):
            list(games_resource([2024], {2024: [raw_game]}))

    assert raw_game == _taylor_game(season=2023)
    client.close.assert_called_once()


# (game_id, home_id, away_id, home points, away points, CFBD scores, CFBD completed)
REVIEWED_2026_RESULTS = [
    (401873229, 2508, 134423, 47, 13, (None, None), True),
    (401907219, 2402, 134087, 89, 12, (None, None), True),
    (401908370, 241, 134087, 93, 20, (None, None), True),
    (401908553, 101442, 134087, 29, 0, (None, None), True),
    (401906186, 134000, 101784, 3, 62, (3, 62), False),
    (401908248, 512, 6845, 52, 0, (52, 0), False),
    (401908293, 630, 2758, 17, 37, (None, None), False),
    (401908279, 2347, 2194, 50, 36, (50, 36), False),
    (401908321, 102626, 2371, 22, 38, (22, 38), False),
    (401908288, 2904, 2810, 0, 52, (0, 52), False),
    (401915933, 2324, 196, 10, 59, (10, 59), False),
    (401906617, 134001, 122774, 27, 20, (27, 20), False),
]


@pytest.mark.parametrize(
    "game_id,home_id,away_id,home,away,scores,completed", REVIEWED_2026_RESULTS
)
def test_reviewed_2026_result_completes_the_cfbd_row(
    game_id, home_id, away_id, home, away, scores, completed
):
    raw = {
        "id": game_id,
        "season": 2026,
        "homeId": home_id,
        "awayId": away_id,
        "homePoints": scores[0],
        "awayPoints": scores[1],
        "completed": completed,
    }

    corrected = apply_verified_result_correction(raw)

    assert corrected == raw | {"homePoints": home, "awayPoints": away, "completed": True}
    assert apply_verified_result_correction(corrected) == corrected
    with pytest.raises(ValueError, match="conflicts"):
        apply_verified_result_correction(raw | {"homePoints": home + 1})
    with pytest.raises(ValueError, match="mismatching"):
        apply_verified_result_correction(raw | {"homeId": away_id, "awayId": home_id})
