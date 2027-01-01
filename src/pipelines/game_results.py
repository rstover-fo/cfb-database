"""Narrow, verified corrections for CFBD ``/games`` result records.

Corrections apply only after the provider event identity has been checked.  They
never mutate the fetched response, so the shared games cache continues to hold
the exact raw CFBD payload used by dependent resources.
"""

from collections.abc import Mapping

# These are source-result corrections, not general team/date matching rules.
# Taylor 63, Defiance 12: https://taylor2023.prestosports.com/sports/fball/2024-25/bios/loveless_carter_825c
# Sul Ross 0, Angelo State 62: https://srlobos.com/sports/football/stats/2025/angelo-state/boxscore/3842
VERIFIED_GAME_RESULTS: dict[int, dict[str, int]] = {
    401677463: {
        "season": 2024,
        "homeId": 620,
        "awayId": 190,
        "homePoints": 63,
        "awayPoints": 12,
    },
    401773541: {
        "season": 2025,
        "homeId": 2834,
        "awayId": 2025,
        "homePoints": 0,
        "awayPoints": 62,
    },
    # 2026 games CFBD carries without scores, or never marked completed. IDs and
    # home/away orientation are CFBD's.
    # Puget Sound 47, Lewis-Clark Valley 13:
    # https://loggerathletics.com/news/2026/9/12/football-senior-day-brings-first-win-of-season-over-lewis-clark-valley.aspx
    # https://loggerathletics.com/sports/football/schedule/2026
    # https://www.pugetsound.edu/events/football-vs-lewis-clark-valley
    401873229: {
        "season": 2026,
        "homeId": 2508,
        "awayId": 134423,
        "homePoints": 47,
        "awayPoints": 13,
    },
    # Missouri S&T 89, Westgate Christian 12:
    # https://minerathletics.com/news/2026/8/29/football-miners-score-89-on-wcu-on-senior-night.aspx
    401907219: {
        "season": 2026,
        "homeId": 2402,
        "awayId": 134087,
        "homePoints": 89,
        "awayPoints": 12,
    },
    # McMurry 93, Westgate Christian 20:
    # https://mcmurrysports.com/news/2026/10/17/football-war-hawks-light-up-scoreboard-for-93-points-against-westgate-christian.aspx
    401908370: {
        "season": 2026,
        "homeId": 241,
        "awayId": 134087,
        "homePoints": 93,
        "awayPoints": 20,
    },
    # Centenary (LA) 29, Westgate Christian 0:
    # https://www.ksla.com/2026/09/06/after-two-hour-delay-centenary-blanks-westgate-christian-2026-home-opener/
    # https://centenarycollege2024.prestosports.com/sports/fball/2026-27/releases/202609065l2t4b
    401908553: {
        "season": 2026,
        "homeId": 101442,
        "awayId": 134087,
        "homePoints": 29,
        "awayPoints": 0,
    },
    # Thomas 3, Erskine 62:
    # https://erskinesports.com/news/2026/9/14/erskine-football-fleet-earn-record-breaking-win-at-thomas.aspx
    401906186: {
        "season": 2026,
        "homeId": 134000,
        "awayId": 101784,
        "homePoints": 3,
        "awayPoints": 62,
    },
    # Dakota State 52, Nebraska Wesleyan 0:
    # https://dsuathletics.com/news/2026/9/12/trojans-roll-past-nebraska-wesleyan-52-0-in-11th-annual-ag-bowl-game.aspx
    401908248: {
        "season": 2026,
        "homeId": 512,
        "awayId": 6845,
        "homePoints": 52,
        "awayPoints": 0,
    },
    # Wayland Baptist 17, Howard Payne 37:
    # https://wbuathletics.com/sports/football/stats/2026/howard-payne-university/boxscore/13866
    401908293: {
        "season": 2026,
        "homeId": 630,
        "awayId": 2758,
        "homePoints": 17,
        "awayPoints": 37,
    },
    # Louisiana Christian 50, East Texas Baptist 36:
    # https://www.lcwildcats.net/news/2026/10/3/football-19-17-wildcats-retain-border-claw-50-36-over-etbu.aspx
    401908279: {
        "season": 2026,
        "homeId": 2347,
        "awayId": 2194,
        "homePoints": 50,
        "awayPoints": 36,
    },
    # Texas Wesleyan 22, Mary Hardin-Baylor 38:
    # https://ramsports.net/sports/football/stats/2026/university-of-mary-hardin-baylor/boxscore/14155
    401908321: {
        "season": 2026,
        "homeId": 102626,
        "awayId": 2371,
        "homePoints": 22,
        "awayPoints": 38,
    },
    # Nelson (TX) 0, Hardin-Simmons 52:
    # https://hsuathletics.com/news/2026/10/24/football-cowboys-blank-nelson-52-0.aspx
    401908288: {
        "season": 2026,
        "homeId": 2904,
        "awayId": 2810,
        "homePoints": 0,
        "awayPoints": 52,
    },
    # Langston 10, Northeastern State 59:
    # https://goriverhawksgo.com/news/2026/10/31/football-dominant-2nd-half-pushes-nsu-to-rout-of-langston.aspx
    401915933: {
        "season": 2026,
        "homeId": 2324,
        "awayId": 196,
        "homePoints": 10,
        "awayPoints": 59,
    },
    # Monroe 27, Keystone 20 (November 14, not the October 31 meeting, 401906615):
    # https://www.monroeumustangs.com/news/2026/11/14/football-rallies-past-keystone-27-20-with-late-fourth-quarter-surge-in-season-finale
    401906617: {
        "season": 2026,
        "homeId": 134001,
        "awayId": 122774,
        "homePoints": 27,
        "awayPoints": 20,
    },
}


def validate_verified_result_source_season(
    game: Mapping[str, object], requested_season: int
) -> None:
    """Reject a reviewed event whose supplied season conflicts with its request.

    CFBD normally omits ``season`` from ``/games?year=...`` payloads.  If it
    supplies one for a reviewed correction, preserve that evidence long enough
    to validate it before the resource adds its requested partition season.
    """
    if game.get("id") not in VERIFIED_GAME_RESULTS:
        return
    source_season = game.get("season")
    if source_season is not None and source_season != requested_season:
        raise ValueError(
            f"Verified result correction for game {game.get('id')} has source "
            f"season={source_season!r}, requested season={requested_season}"
        )


def apply_verified_result_correction(game: Mapping[str, object]) -> dict[str, object]:
    """Return a corrected copy for an exactly identified reviewed game.

    A known event ID with a mismatching season or team identity is an upstream
    identity change and must stop the load rather than transfer a score to a
    different contest.  Existing non-null scores must already agree with the
    reviewed result; only missing scores are filled.
    """
    correction = VERIFIED_GAME_RESULTS.get(game.get("id"))
    if correction is None:
        return dict(game)

    identity_fields = ("season", "homeId", "awayId")
    mismatches = [field for field in identity_fields if game.get(field) != correction[field]]
    if mismatches:
        raise ValueError(
            f"Verified result correction for game {game.get('id')} has mismatching "
            f"{', '.join(mismatches)}"
        )

    for field in ("homePoints", "awayPoints"):
        existing = game.get(field)
        if existing is not None and existing != correction[field]:
            raise ValueError(
                f"Verified result correction for game {game.get('id')} conflicts with "
                f"existing {field}={existing!r}"
            )

    corrected = dict(game)
    corrected["homePoints"] = correction["homePoints"]
    corrected["awayPoints"] = correction["awayPoints"]
    corrected["completed"] = True
    return corrected
