"""Reviewed provider event resolutions; raw warehouse rows remain unchanged."""

import re
from collections.abc import Mapping

# Original ESPN event is postponed with no stats/drives; its replacement was played.
# https://site.api.espn.com/apis/site/v2/sports/football/college-football/summary?event=401866625
# https://site.api.espn.com/apis/site/v2/sports/football/college-football/summary?event=401917058
# https://catamountsports.com/news/2026/9/5/football-catamounts-camels-postponed-until-sunday.aspx
SUPERSEDED_GAME_REPLACEMENTS = {
    401866625: 401917058,
    # Three October 28 Maine games moved to November 18. Provider replacement
    # rows match season/team IDs, official date, and final scores.
    # https://athletics.middlebury.edu/news/2023/10/27/nescac-football-schedule-adjusted.aspx
    401549719: 401611307,  # Bowdoin 21, Trinity 58
    401550299: 401611308,  # Bates 0, Williams 43
    401552878: 401611306,  # Colby 28, Middlebury 35
    # Worcester–Framingham played November 11; the November 12 stub did not.
    # https://worcester.prestosports.com/sports/fball/2023-24/bios/sturgis_turnbull_qc2l?view=gamelog
    401552884: 401612659,
    # Kean at TCNJ was played once, November 13, 17-7 TCNJ. The original keeps a
    # midnight placeholder kickoff and no score.
    # https://tcnjathletics.com/sports/football/schedule/2026
    # https://keanathletics.com/sports/football/schedule/2026
    # https://tcnjathletics.com/news/2026/11/13/morrell-football-run-past-kean-on-senior-night.aspx
    # https://www.espn.com/college-football/game/_/gameId/401908984/
    401873412: 401908984,
    # Ferrum at Concord was played November 14, Concord 38-17; the November 24
    # row has no score.
    # https://ferrumpanthers.com/sports/football/stats/2026/concord-university/boxscore/7805
    # https://ferrumpanthers.com/news/2026/11/14/mountain-lions-pull-away-top-ferrum-in-football-finale.aspx
    401908999: 401907595,
}
# Alderson Broaddus suspended athletics before the 2023 season. These retained
# provider schedule rows never became contests. The conference confirmed the
# suspension; no age-based or team-name-based cancellation inference is used.
# https://mountaineast.org/news/2023/8/11/general-mec-announces-2023-24-non-conference-scheduling-agreement-with-salem.aspx
CANCELLED_GAME_IDS: frozenset[int] = frozenset(
    {
        401540999,
        401545766,
        401545768,
        401545773,
        401545780,
        401545781,
        # App State–Liberty: canceled, explicitly not rescheduled.
        # https://appstatesports.com/news/2024/9/27/app-state-liberty-football-game-canceled.aspx
        401640992,
        # Delta State–Kentucky State: official schedule says canceled despite
        # the provider's completed=true / NULL-score record.
        # https://gostatesmen.com/sports/football/schedule/2025
        401833535,
    }
)


def eligible_game_sql(id_column: str = "g.id") -> str:
    """Exclude reviewed non-contests from modeled inputs, including partial fetches.

    This only filters identities; callers retain their season/result predicates.
    A missing replacement must never make a known postponed original a result.
    Schedule/closure callers additionally validate the replacement pair below.
    Column names are developer-supplied identifiers, never user SQL fragments.
    """
    if not re.fullmatch(r"[A-Za-z_][A-Za-z_0-9]*(?:\.[A-Za-z_][A-Za-z_0-9]*)?", id_column):
        raise ValueError("invalid game ID column")
    excluded = sorted(set(SUPERSEDED_GAME_REPLACEMENTS) | set(CANCELLED_GAME_IDS))
    return f"{id_column} NOT IN ({', '.join(str(i) for i in excluded)})" if excluded else "TRUE"


def select_canonical_game_rows(
    rows: list[dict],
    *,
    cancelled_game_ids: frozenset[int] = CANCELLED_GAME_IDS,
    superseded_game_replacements: Mapping[int, int] = SUPERSEDED_GAME_REPLACEMENTS,
) -> list[dict]:
    """Resolve a complete fetched schedule without changing source rows.

    The replacement must exist and match season/home/away identity. Missing
    identity fields do not count as agreement. Repeated matchups are retained.
    """
    rows_by_id = {row["game_id"]: row for row in rows}
    for original_id, replacement_id in superseded_game_replacements.items():
        original = rows_by_id.get(original_id)
        if original is None:
            continue
        replacement = rows_by_id.get(replacement_id)
        if replacement is None:
            raise ValueError(
                f"Superseded game {original_id} is present without replacement "
                f"{replacement_id}; refusing an incomplete schedule"
            )
        mismatches = [
            field
            for field in ("season", "home_team", "away_team")
            if original.get(field) is None or original.get(field) != replacement.get(field)
        ]
        if mismatches:
            raise ValueError(
                f"Superseded game {original_id} and replacement {replacement_id} disagree "
                f"on {', '.join(mismatches)}; refusing to suppress either event"
            )
    excluded = set(superseded_game_replacements) | set(cancelled_game_ids)
    return [row for row in rows if row["game_id"] not in excluded]
