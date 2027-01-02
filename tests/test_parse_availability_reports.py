"""Reading availability reports, with made-up players and no PDF tools or network."""

import csv
import hashlib
import json
import subprocess
from datetime import date

import httpx
import pytest

from scripts import did_not_appear
from scripts import parse_availability_reports as parse

WEEK = "Week 5: Sept. 30"
BOWLS = "Bowls: Dec. 23-Jan. 1"
TITLE = "BIG TEN FOOTBALL AVAILABILITY REPORT"
NONE = ("None",)
SCHEDULE = [
    ("2023-09-30", "Purdue", "Illinois"),
    ("2023-09-29", "Iowa", "Michigan State"),
    ("2024-01-01", "Iowa", "Tennessee"),
]


def item(text, x, y, **extra):
    return {"text": text, "x": x, "y": y, "width": len(text) * 5.0, "height": 12.0, **extra}


def lit_page(number, heading, out=NONE, questionable=NONE, *, period=WEEK, detail="Noon | TV"):
    """A page as LiteParse returns it: jersey and name are separate items."""
    items = [
        item(text, 36.0, y)
        for text, y in ((TITLE, 35.0), (period, 60.0), (heading, 141.0), (detail, 161.0))
        if text
    ]
    items += [item("OUT", 36.0, 192.0), item("QUESTIONABLE", 317.25, 192.0)]
    for x, entries in ((36.0, out), (317.25, questionable)):
        for row, entry in enumerate(entries):
            jersey, _, name = entry.partition(" ")
            y = 228.6 + 15 * row
            items.append(item(jersey, x, y))
            if name:
                items.append(item(name, x + 36.0, y + 0.2))
    return {"page": number, "text_items": items, "complexity": {"is_garbled": False}}


def bye_page(number, team, **options):
    return lit_page(number, team, (), (), detail="BYE", **options)


def write_csv(path, columns, rows):
    with path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.writer(handle)
        writer.writerow(columns)
        writer.writerows(rows)
    return path


def roster_rows(team):
    named = [
        ("Alpha", "Passer", 7, "QB"),
        ("Bravo", "Thrower II", 12, "QB"),
        ("Cody", "Catcher", 80, "WR"),
        ("Delta", "Van Runner", 22, "RB"),
        ("Echo", "Twoway", 15, "ATH"),
        ("Sam", "Same", 1, "QB"),
        ("Sam", "Same", 2, "LB"),
    ]
    filler = [("Filler", f"Player{chr(97 + n % 26) * (n // 26 + 1)}", "", "OL") for n in range(50)]
    return [(team, 2023, *row) for row in named + filler]


class Workspace:
    def __init__(self, tmp_path, monkeypatch):
        self.path = tmp_path
        self.out = tmp_path / "out"
        self.documents = {}
        self.parsed = []
        self.roster = write_csv(
            tmp_path / "roster.csv",
            parse.ROSTER_COLUMNS,
            [row for team in ("Illinois", "Iowa", "Purdue") for row in roster_rows(team)],
        )
        self.schedule = write_csv(tmp_path / "schedule.csv", parse.SCHEDULE_COLUMNS, SCHEDULE)
        monkeypatch.setattr(parse, "run_liteparse", self._liteparse)

    def _liteparse(self, lit_bin, pdf, ocr_backend):
        self.parsed.append(pdf.name)
        return self.documents[pdf.name]

    def add(self, name, *pages, total=None):
        path = self.path / name
        path.write_bytes(b"%PDF-1.4 " + name.encode())
        self.documents[name] = {
            "total_pages": total or len(pages),
            "pages": {page["page"]: page for page in pages},
        }
        return path

    def run(self, *pdfs, schedule=True, options=("--fallback", "off")):
        argv = [*map(str, pdfs), "--roster", str(self.roster), "--output-dir", str(self.out)]
        argv += ["--lit-bin", "lit", *options]
        if schedule:
            argv += ["--schedule", str(self.schedule)]
        return parse.main(argv)

    def read(self, name):
        with (self.out / name).open(newline="", encoding="utf-8") as handle:
            return list(csv.DictReader(handle))

    def rows(self):
        path = self.out / parse.ROWS_FILE
        return [tuple(row.values()) for row in self.read(path.name)] if path.exists() else []

    def problems(self):
        return [row["problems"] for row in self.read(parse.PAGES_FILE)]


@pytest.fixture
def work(tmp_path, monkeypatch):
    return Workspace(tmp_path, monkeypatch)


def sha(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


# --- Whole runs ---------------------------------------------------------------------------


def test_report_becomes_valid_quarterback_rows(work):
    pdf = work.add(
        "week.pdf",
        lit_page(
            1, "ILLINOIS at Purdue", ("7 Alpha Passer", "80 Cody Catcher"), ("12 B. Thrower",)
        ),
        lit_page(2, "PURDUE vs. Illinois", ("80 Cody Catcher (Season)",)),
    )

    assert work.run(pdf) == 0
    assert work.rows() == [
        ("2023-09-30", "Illinois", "Alpha Passer", "out"),
        ("2023-09-30", "Illinois", "Bravo Thrower II", "questionable"),
        ("2023-09-30", "Purdue", "", "none_listed"),
    ]
    reports = did_not_appear.load_reports(work.out / parse.ROWS_FILE, 2023)
    assert did_not_appear.render("agreement", 2023, reports)
    assert [row["engine"] for row in work.read(parse.PAGES_FILE)] == ["liteparse/ocria-nano"] * 2


def test_empty_lists_need_no_roster(work):
    pdf = work.add("week.pdf", lit_page(1, "MICHIGAN STATE at Iowa"))

    assert work.run(pdf) == 0
    assert work.rows() == [("2023-09-29", "Michigan State", "", "none_listed")]


def test_bye_page_gives_no_row(work):
    pdf = work.add("week.pdf", lit_page(1, "ILLINOIS at Purdue"), bye_page(2, "OHIO STATE"))

    assert work.run(pdf) == 0
    assert [row[1] for row in work.rows()] == ["Illinois"]
    assert [row["outcome"] for row in work.read(parse.PAGES_FILE)] == ["read", "bye"]


def test_bye_with_a_scheduled_game_is_held(work):
    pdf = work.add("week.pdf", bye_page(1, "PURDUE"))

    assert work.run(pdf) == 3
    assert work.problems() == ["bye_but_scheduled"]
    assert work.rows() == []


def changed(index=-1, **changes):
    """A good page with one item changed. Items 0 to 2 are the title, period and team."""
    page = lit_page(1, "ILLINOIS at Purdue")
    page["text_items"][index].update(changes)
    return page


def with_extra_line():
    page = lit_page(1, "ILLINOIS at Purdue")
    page["text_items"].append(item("Updated 9 a.m.", 36.0, 175.0))
    return page


def without_a_column_header():
    page = lit_page(1, "ILLINOIS at Purdue")
    page["text_items"] = [row for row in page["text_items"] if row["text"] != "QUESTIONABLE"]
    return page


@pytest.mark.parametrize(
    ("page", "reason"),
    [
        (lit_page(2, "ILLINOIS at Purdue"), "page_missing"),
        ({**changed(), "complexity": {"is_garbled": True}}, "garbled_text"),
        (changed(text="N\ufffdne"), "garbled_text"),
        (changed(confidence=0.5), "low_confidence"),
        ({"page": 1, "text_items": [item(TITLE, 36.0, 35.0)]}, "no_columns"),
        (lit_page(1, "ILLINOIS at Purdue", ("7 " + "Long" * 20,)), "columns_overlap"),
        (lit_page(1, "ILLINOIS at Purdue", period=""), "no_report_dates"),
        (lit_page(1, "TEXAS at Purdue"), "no_team_heading"),
        (lit_page(1, "ILLINOIS", detail="Noon | TV"), "unexpected_heading_lines"),
        (lit_page(1, "ILLINOIS at Purdue", detail="BYE"), "unexpected_heading_lines"),
        (lit_page(1, "ILLINOIS at Purdue", detail=""), "unexpected_heading_lines"),
        (lit_page(1, "ILLINOIS at Purdue", ()), "blank_column"),
        (lit_page(1, "ILLINOIS", ("7 Alpha Passer",), (), detail="BYE"), "bye_lists_players"),
        (lit_page(1, "ILLINOIS at Purdue", ("None", "7 Alpha Passer")), "unreadable_player"),
        (lit_page(1, "ILLINOIS at Purdue", ("Alpha Passer",)), "unreadable_player"),
        (
            lit_page(1, "ILLINOIS at Purdue", ("7 Alpha Passer",), ("7 Alpha Passer",)),
            "player_listed_twice",
        ),
    ],
)
def test_bad_page_is_unreadable(work, page, reason):
    pdf = work.add("week.pdf", page, total=1)

    assert work.run(pdf) == 3
    assert work.problems() == [reason]
    assert work.rows() == []


def test_page_without_the_title_is_unreadable(work):
    page = lit_page(1, "ILLINOIS at Purdue")
    page["text_items"][0]["text"] = "RECORD BOOK"

    assert work.run(work.add("week.pdf", page)) == 3
    assert work.problems() == ["no_report_title"]


def test_unreadable_page_holds_the_page_before_it(work):
    pdf = work.add(
        "week.pdf",
        lit_page(1, "ILLINOIS at Purdue"),
        lit_page(2, "MORE PLAYERS"),
        lit_page(3, "PURDUE vs. Illinois"),
    )

    assert work.run(pdf) == 3
    assert work.problems() == ["next_page_unreadable", "no_team_heading", ""]
    assert [row[1] for row in work.rows()] == ["Purdue"]

    # A page that a person has looked at no longer holds the one before it.
    assert work.run(pdf, options=("--fallback", "off", "--skip-page", f"{sha(pdf)[:8]}:2")) == 0
    assert [row[1] for row in work.rows()] == ["Illinois", "Purdue"]


def test_unmatched_player_holds_the_game_until_confirmed(work):
    pdf = work.add(
        "week.pdf", lit_page(1, "ILLINOIS at Purdue", ("7 Alpha Passer", "19 New Walkon"))
    )

    assert work.run(pdf) == 3
    assert work.problems() == ["players_to_review"]
    assert work.rows() == []
    [item_] = work.read(parse.REVIEW_FILE)
    assert (item_["player_name"], item_["position"], item_["reason"]) == (
        "New Walkon",
        "",
        "not_on_roster",
    )

    item_["position"] = "qb"
    confirmed = write_csv(work.path / "confirmed.csv", parse.REVIEW_COLUMNS, [item_.values()])
    assert work.run(pdf, options=("--fallback", "off", "--positions", str(confirmed))) == 0
    assert [row[2] for row in work.rows()] == ["Alpha Passer", "New Walkon"]


def test_short_roster_holds_the_game(work):
    write_csv(work.roster, parse.ROSTER_COLUMNS, roster_rows("Illinois")[:20])

    assert work.run(work.add("w.pdf", lit_page(1, "ILLINOIS at Purdue", ("7 Alpha Passer",)))) == 3
    assert work.problems() == ["roster_incomplete"]


# --- Dates --------------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("line", "expected"),
    [
        (WEEK, ("Week 5", date(2023, 9, 30), date(2023, 9, 30))),
        (BOWLS, ("Bowls", date(2023, 12, 23), date(2024, 1, 1))),
        ("Week 1: Aug. 31 \u2013 Sept. 4", ("Week 1", date(2023, 8, 31), date(2023, 9, 4))),
        ("Week 13: Nov. 24-25", ("Week 13", date(2023, 11, 24), date(2023, 11, 25))),
    ],
)
def test_period(line, expected):
    assert parse.read_period(line, 2023) == expected


@pytest.mark.parametrize(
    "line", ["Week 5", "Week 5: TBD", "Week 5: Sept. 31", "Spring: April 20", "Week 5: Oct. 7-1"]
)
def test_period_rejects(line):
    with pytest.raises(parse.PageError, match="no_report_dates"):
        parse.read_period(line, 2023)


def test_bowl_date_comes_from_the_schedule(work):
    pdf = work.add("bowls.pdf", lit_page(1, "IOWA vs. Tennessee", period=BOWLS))

    assert work.run(pdf) == 0
    assert work.rows() == [("2024-01-01", "Iowa", "", "none_listed")]
    assert work.read(parse.PAGES_FILE)[0]["date_source"] == "schedule"


def test_bowl_without_a_schedule_is_held(work):
    pdf = work.add(
        "mixed.pdf",
        lit_page(1, "IOWA vs. Tennessee", period=BOWLS),
        lit_page(2, "ILLINOIS at Purdue"),
    )

    assert work.run(pdf, schedule=False) == 3
    assert work.problems() == ["needs_schedule", ""]
    assert work.rows() == [("2023-09-30", "Illinois", "", "none_listed")]
    assert work.read(parse.PAGES_FILE)[1]["date_source"] == "report_header"


def test_schedule_date_can_differ_from_the_header(work):
    assert work.run(work.add("week.pdf", lit_page(1, "IOWA vs. Michigan State"))) == 0
    assert work.rows()[0][0] == "2023-09-29"
    assert work.read(parse.PAGES_FILE)[0]["warnings"] == "date_outside_report_period"


def test_unknown_opponent_is_held(work):
    assert work.run(work.add("week.pdf", lit_page(1, "ILLINOIS at Nowhere"))) == 3
    assert work.problems() == ["game_not_in_schedule"]


# --- Players ------------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("entry", "quarterback", "reason"),
    [
        ("7 Alpha Passer", "Alpha Passer", None),
        ("99 ALPHA PASSER, Jr.", "Alpha Passer", None),  # the jersey can change
        ("7 Al Passer", "Alpha Passer", None),  # nickname, same jersey
        ("8 Al Passer", None, "not_on_roster"),  # nickname, other jersey
        ("80 Cody Catcher", None, None),
        ("22 Dee Van Runner", None, None),
        ("1 Sam Same", "Sam Same", None),  # the jersey decides
        ("2 Sam Same", None, None),
        ("3 Sam Same", None, "several_matches"),
        ("15 Echo Twoway", None, "position_unknown"),
        ("7 Passer", None, "not_on_roster"),
    ],
)
def test_player_matching(entry, quarterback, reason):
    roster = {"Iowa": [parse.RosterPlayer(*row[2:5], row[5]) for row in roster_rows("Iowa")]}
    jersey, _, name = entry.partition(" ")
    report = parse.Report(
        "Week 5",
        date(2023, 9, 30),
        date(2023, 9, 30),
        "Iowa",
        "Example",
        (parse.Player(int(jersey), name, "out"),),
    )

    quarterbacks, review = parse.find_quarterbacks(report, roster, {})

    assert quarterbacks == (((quarterback, "out"),) if quarterback else ())
    assert [item_.reason for item_ in review] == ([reason] if reason else [])


def iowa_quarterbacks(entry, *extra, confirmed=None):
    """(names, review reasons) for one listed player. ``extra`` rows come first on the roster."""
    roster = [parse.RosterPlayer(*row) for row in extra]
    roster += [parse.RosterPlayer(*row[2:5], row[5]) for row in roster_rows("Iowa")]
    jersey, _, name = entry.partition(" ")
    day = date(2023, 9, 30)
    player = parse.Player(int(jersey), name, "out")
    report = parse.Report("Week 5", day, day, "Iowa", "Example", (player,))
    positions = {("Iowa", int(jersey), parse.name_key(name)): confirmed} if confirmed else {}
    quarterbacks, review = parse.find_quarterbacks(report, {"Iowa": roster}, positions)
    return [row[0] for row in quarterbacks], [item_.reason for item_ in review]


def test_confirmed_quarterback_gets_the_quarterback_name():
    receiver = ("Aaron", "Passer", 7, "WR")

    assert iowa_quarterbacks("7 Al Passer", receiver) == ([], ["several_matches"])
    assert iowa_quarterbacks("7 Al Passer", receiver, confirmed="QB") == (["Alpha Passer"], [])
    assert iowa_quarterbacks("7 Al Passer", receiver, confirmed="WR") == ([], [])


@pytest.mark.parametrize("confirmed", [None, "QB"])
def test_two_matching_quarterbacks_are_held(confirmed):
    other = ("Aaron", "Passer", 7, "QB")

    assert iowa_quarterbacks("7 A. Passer", other, confirmed=confirmed) == ([], ["several_matches"])


def test_confirmed_undecided_player_keeps_the_roster_name():
    assert iowa_quarterbacks("15 E. Twoway", confirmed="QB") == (["Echo Twoway"], [])


def test_confirmation_against_the_roster_position_is_held():
    assert iowa_quarterbacks("80 C. Catcher", confirmed="QB") == ([], ["several_matches"])


@pytest.mark.parametrize("position", ["ATH", "", "?"])
def test_confirmation_between_a_quarterback_and_an_undecided_player_is_held(position):
    other = ("Aaron", "Passer", 7, position)

    assert iowa_quarterbacks("7 A. Passer", other, confirmed="QB") == ([], ["several_matches"])


def test_confirmed_player_resolves_when_the_rows_agree():
    receiver = ("Ethan", "Twoway", 15, "WR")
    duplicate = ("Echo", "Twoway", 15, "QB")

    assert iowa_quarterbacks("15 E. Twoway", receiver, confirmed="QB") == (["Echo Twoway"], [])
    assert iowa_quarterbacks("15 E. Twoway", duplicate, confirmed="QB") == (["Echo Twoway"], [])


def test_another_initial_is_not_a_match(work):
    rows = [*roster_rows("Illinois"), ("Illinois", 2023, "Zed", "Walkon", 19, "LB")]
    write_csv(work.roster, parse.ROSTER_COLUMNS, rows)
    pdf = work.add("week.pdf", lit_page(1, "ILLINOIS at Purdue", ("19 Quill Walkon",)))

    assert work.run(pdf) == 3
    assert work.rows() == []
    [item_] = work.read(parse.REVIEW_FILE)
    assert (item_["reason"], item_["near_matches"]) == ("not_on_roster", "Zed Walkon #19 LB")


# --- Several reports ----------------------------------------------------------------------


def test_identical_files_are_read_once(work):
    first = work.add("a.pdf", lit_page(1, "ILLINOIS at Purdue"))
    second = work.add("b.pdf", lit_page(1, "ILLINOIS at Purdue"))
    second.write_bytes(first.read_bytes())

    assert work.run(first, second) == 0
    assert work.parsed == ["a.pdf"]


def test_matching_reports_are_merged(work):
    page = lit_page(1, "ILLINOIS at Purdue", ("7 Alpha Passer",))

    assert work.run(work.add("a.pdf", page), work.add("b.pdf", page)) == 0
    assert work.rows() == [("2023-09-30", "Illinois", "Alpha Passer", "out")]


def test_conflicting_reports_are_held_until_one_is_skipped(work):
    early = work.add("a.pdf", lit_page(1, "ILLINOIS at Purdue", NONE, ("7 Alpha Passer",)))
    late = work.add("b.pdf", lit_page(1, "ILLINOIS at Purdue", ("7 Alpha Passer",)))

    assert work.run(early, late) == 3
    assert work.problems() == ["reports_disagree"] * 2
    assert work.rows() == []

    skip = ("--fallback", "off", "--skip-page", f"{sha(early)[:12]}:1")
    assert work.run(early, late, options=skip) == 0
    assert work.rows() == [("2023-09-30", "Illinois", "Alpha Passer", "out")]


def test_unsettled_report_holds_the_other_one(work):
    good = work.add("a.pdf", lit_page(1, "ILLINOIS at Purdue"))
    unsettled = work.add("b.pdf", lit_page(1, "ILLINOIS at Purdue", ("19 New Walkon",)))

    assert work.run(good, unsettled) == 3
    assert work.problems() == ["other_report_not_settled", "players_to_review"]
    assert work.rows() == []


def test_undated_report_holds_the_dated_one(work):
    good = work.add("a.pdf", lit_page(1, "ILLINOIS at Purdue"))
    undated = work.add("b.pdf", lit_page(1, "ILLINOIS at Nowhere", ("7 Alpha Passer",)))

    assert work.run(good, undated) == 3
    assert work.problems() == ["other_report_not_settled", "game_not_in_schedule"]
    assert work.rows() == []


@pytest.mark.parametrize(
    ("schedule", "bye_reason"), [(False, "reports_disagree"), (True, "bye_but_scheduled")]
)
def test_bye_report_holds_the_game_report(work, schedule, bye_reason):
    game = work.add("a.pdf", lit_page(1, "ILLINOIS at Purdue"))
    bye = work.add("b.pdf", bye_page(1, "ILLINOIS"))

    assert work.run(game, bye, schedule=schedule) == 3
    assert work.problems() == ["reports_disagree", bye_reason]
    assert work.rows() == []

    skip = ("--fallback", "off", "--skip-page", f"{sha(bye)[:8]}:1")
    assert work.run(game, bye, schedule=schedule, options=skip) == 0
    assert [row[1] for row in work.rows()] == ["Illinois"]


def test_reports_a_week_apart_do_not_hold_each_other(work):
    game = work.add("a.pdf", lit_page(1, "ILLINOIS at Purdue"))
    bye = work.add("b.pdf", bye_page(1, "ILLINOIS", period="Week 4: Sept. 23"))
    undated = work.add("c.pdf", lit_page(1, "ILLINOIS at Nowhere", period="Week 6: Oct. 7"))

    assert work.run(game, bye, undated) == 3
    assert work.problems() == ["", "", "game_not_in_schedule"]
    assert [row[1] for row in work.rows()] == ["Illinois"]


BROKEN_PAGES = [
    (lit_page(1, "ILLINOIS at Purdue", ("7",)), "unreadable_player"),
    (lit_page(1, "ILLINOIS at Purdue", ()), "blank_column"),
    (lit_page(1, "ILLINOIS", ("7 Alpha Passer",), (), detail="BYE"), "bye_lists_players"),
    (
        lit_page(1, "ILLINOIS at Purdue", ("7 Alpha Passer",), ("7 Alpha Passer",)),
        "player_listed_twice",
    ),
    (lit_page(1, "ILLINOIS at Purdue", ("7 " + "Long" * 20,)), "columns_overlap"),
    (changed(confidence=0.5), "low_confidence"),
    (changed(text="N\ufffdne"), "garbled_text"),
    ({**changed(), "complexity": {"is_garbled": True}}, "garbled_text"),
    (without_a_column_header(), "no_columns"),
    (with_extra_line(), "unexpected_heading_lines"),
    (lit_page(1, "ILLINOIS at Purdue", detail=""), "unexpected_heading_lines"),
    (lit_page(1, "ILLINOIS at Purdue", detail="BYE"), "unexpected_heading_lines"),
]


@pytest.mark.parametrize("broken_first", [True, False])
@pytest.mark.parametrize(("page", "reason"), BROKEN_PAGES)
def test_unreadable_report_of_the_same_game_holds_it(work, page, reason, broken_first):
    good = work.add("a.pdf", lit_page(1, "ILLINOIS at Purdue"))
    broken = work.add("b.pdf", page)
    order = [(broken, reason), (good, "other_report_not_settled")]
    if not broken_first:
        order.reverse()

    assert work.run(*[pdf for pdf, _ in order]) == 3
    assert work.problems() == [problem for _, problem in order]
    assert work.rows() == []

    skip = ("--fallback", "off", "--skip-page", f"{sha(broken)[:8]}:1")
    assert work.run(good, broken, options=skip) == 0
    assert [row[1] for row in work.rows()] == ["Illinois"]


def test_unreadable_report_of_another_week_or_team_holds_nothing(work):
    game = work.add("a.pdf", lit_page(1, "ILLINOIS at Purdue"))
    week = work.add("b.pdf", lit_page(1, "ILLINOIS at Purdue", ("7",), period="Week 4: Sept. 23"))
    team = work.add("c.pdf", lit_page(1, "IOWA vs. Michigan State", ("7",)))

    assert work.run(game, week, team) == 3
    assert work.problems() == ["", "unreadable_player", "unreadable_player"]
    assert [row[1] for row in work.rows()] == ["Illinois"]


GARBLED_TEAM = changed(2, text="ILLINOIS at Purd\ufffde")


@pytest.mark.parametrize(
    ("page", "reason"),
    [
        (changed(0, confidence=0.5), "low_confidence"),
        (changed(1, confidence=0.5), "low_confidence"),
        (changed(2, confidence=0.5), "low_confidence"),
        (GARBLED_TEAM, "garbled_text"),
        ({**GARBLED_TEAM, "complexity": {"is_garbled": True}}, "garbled_text"),
    ],
)
def test_page_with_an_unclean_heading_holds_nothing(work, page, reason):
    game = work.add("a.pdf", lit_page(1, "ILLINOIS at Purdue"))

    assert work.run(game, work.add("b.pdf", page)) == 3
    assert work.problems() == ["", reason]
    assert [row[1] for row in work.rows()] == ["Illinois"]


ADJACENT_WEEKS = [
    (("Week 1: Aug. 31-Sept. 4", "2023-09-04"), ("Week 2: Sept. 9", "2023-09-09")),
    (("Week 4: Sept. 23", "2023-09-23"), ("Week 5: Sept. 29-30", "2023-09-29")),
    (("Week 5: Sept. 29-30", "2023-09-30"), ("Week 6: Oct. 6-7", "2023-10-06")),
    (("Week 12: Nov. 18", "2023-11-18"), ("Week 13: Nov. 24-25", "2023-11-24")),
]


@pytest.mark.parametrize("game_first", [True, False])
@pytest.mark.parametrize(("early", "late"), ADJACENT_WEEKS)
def test_adjacent_multi_day_weeks_do_not_hold_each_other(work, early, late, game_first):
    (period, day), (other_period, _) = (early, late) if game_first else (late, early)
    write_csv(work.schedule, parse.SCHEDULE_COLUMNS, [(day, "Purdue", "Illinois")])
    game = work.add("a.pdf", lit_page(1, "ILLINOIS at Purdue", period=period))
    bye = work.add("b.pdf", bye_page(1, "ILLINOIS", period=other_period))
    undated = work.add("c.pdf", lit_page(1, "ILLINOIS at Nowhere", period=other_period))

    assert work.run(game, bye, undated) == 3
    assert work.problems() == ["", "", "game_not_in_schedule"]
    assert work.rows() == [(day, "Illinois", "", "none_listed")]


@pytest.mark.parametrize("period", ["Week 5: Sept. 28", "Week 5: Oct. 2"])
def test_bye_two_days_from_the_game_holds_it(work, period):
    game = work.add("a.pdf", lit_page(1, "ILLINOIS at Purdue", period=period))
    bye = work.add("b.pdf", bye_page(1, "ILLINOIS"))

    assert work.run(game, bye, schedule=False) == 3
    assert work.problems() == ["reports_disagree"] * 2
    assert work.rows() == []


# --- LiteParse pages ----------------------------------------------------------------------


@pytest.mark.parametrize(
    ("page", "reason"),
    [
        ({"page": 1, "error": "failed"}, "page_error"),
        ({**lit_page(1, "ILLINOIS at Purdue"), "error": "failed"}, "page_error"),
        ({"page": 1}, "bad_text_items"),
        ({"page": 1, "text_items": None}, "bad_text_items"),
        ({"page": 1, "text_items": ["text"]}, "bad_text_items"),
        ({"page": 1, "text_items": [{"text": "OUT", "x": 36.0}]}, "bad_text_items"),
        (changed(y=None), "bad_text_items"),
        (changed(x="36"), "bad_text_items"),
        (changed(width=float("nan")), "bad_text_items"),
        (changed(text=None), "bad_text_items"),
        (changed(confidence="high"), "bad_text_items"),
        ({**changed(), "complexity": "simple"}, "bad_text_items"),
    ],
)
def test_broken_liteparse_page_does_not_stop_the_run(work, page, reason):
    pdf = work.add("week.pdf", page, lit_page(2, "PURDUE vs. Illinois"))

    assert work.run(pdf) == 3
    assert work.problems() == [reason, ""]
    assert [row[1] for row in work.rows()] == ["Purdue"]


# --- Fallback -----------------------------------------------------------------------------

TOP = f"# {TITLE}\n{WEEK}\n\n**ILLINOIS at Purdue**\nNoon | TV\n"
TABLE = (
    "<table><tr><th>OUT</th><th>QUESTIONABLE</th></tr>"
    "<tr><td>7 Alpha Passer</td><td>None</td></tr>"
    "<tr><td>80 Cody Catcher</td><td></td></tr></table>"
)
WIDE_TABLE = (
    '<table><tr><th colspan="2">OUT</th><th colspan="2">QUESTIONABLE</th></tr>'
    "<tr><td>7</td><td>Alpha Passer</td><td>None</td><td></td></tr>"
    "<tr><td>80</td><td>Cody Catcher</td><td></td><td></td></tr></table>"
)
LISTS = "**OUT**\n- 7 Alpha Passer\n- 80 Cody Catcher\n\n**QUESTIONABLE**\nNone\n"


HEADER = "<tr><th>OUT</th><th>QUESTIONABLE</th></tr>"
WIDE_HEADER = '<tr><th colspan="2">OUT</th><th colspan="2">QUESTIONABLE</th></tr>'
SECTIONED_TABLE = (
    f"<table><thead>{HEADER}</thead><tbody>"
    '<tr><td rowspan="1" colspan="1">7 Alpha Passer</td><td>None</td></tr>'
    "<tr><td>80 Cody Catcher</td><td></td></tr></tbody></table>"
)
SPANNED_BODY = (
    f"<table>{WIDE_HEADER}"
    '<tr><td colspan="2">7 Alpha Passer</td><td colspan="2">None</td></tr>'
    "<tr><td>80</td><td>Cody Catcher</td><td></td><td></td></tr></table>"
)


@pytest.mark.parametrize("lists", [TABLE, WIDE_TABLE, LISTS, SECTIONED_TABLE, SPANNED_BODY])
def test_markdown_answers(lists):
    report = parse.read_report(parse.layout_from_markdown(f"{TOP}\n{lists}"), 2023)

    assert (report.team, report.opponent) == ("Illinois", "Purdue")
    assert report.players == (
        parse.Player(7, "Alpha Passer", "out"),
        parse.Player(80, "Cody Catcher", "out"),
    )


@pytest.mark.parametrize(
    "lists",
    [
        "OUT QUESTIONABLE\n7 Alpha Passer None",
        "QUESTIONABLE\nNone\nOUT\nNone",
        TABLE + TABLE,
        TABLE + "\nOne more line",
        TABLE.replace("OUT", "PROBABLE"),
        TABLE.replace("<td></td>", ""),
        TABLE.replace("</table>", "<tr><td>7 Alpha Passer<td></tr></table>"),
        TABLE.replace("</table>", "<tr>12 Bravo Thrower</tr></table>"),
        TABLE.replace("<table>", "<table><caption>12 Bravo Thrower</caption>"),
        TABLE.partition(" Catcher")[0],
        "I cannot read this page.",
        "",
    ],
)
def test_markdown_rejects(lists):
    with pytest.raises(parse.PageError):
        parse.read_report(parse.layout_from_markdown(f"{TOP}\n{lists}"), 2023)


@pytest.mark.parametrize(
    "answer",
    [
        # Two columns in the header, four in the body.
        f"<table>{HEADER}<tr><td></td><td>7 Alpha Passer</td>"
        "<td>12 Bravo Thrower</td><td></td></tr></table>",
        # Cells after the table.
        f"<table>{HEADER}<tr><td>None</td><td></td></tr></table><td></td><td>None</td>",
        # A spanning cell in a two-column table.
        f'<table>{HEADER}<tr><td colspan="2">12 Bravo Thrower</td></tr>'
        "<tr><td>None</td><td>None</td></tr></table>",
        # Rows and cells outside a table or a row.
        f"{TABLE}<tr><td>12 Bravo Thrower</td><td></td></tr>",
        f"<td>12 Bravo Thrower</td>\n{LISTS}",
        f"<table>{HEADER}<td>7 Alpha Passer</td><td>None</td></table>",
        f"<table>{HEADER}<tr></tr><td>7 Alpha Passer</td><td>None</td></table>",
        # Unexpected spans.
        TABLE.replace("<td>None</td>", '<td rowspan="2">None</td>'),
        TABLE.replace("<td>None</td>", '<td colspan="3">None</td>'),
        TABLE.replace("<td>None</td>", '<td colspan="0">None</td>'),
        TABLE.replace("<td>None</td>", '<td colspan="two">None</td>'),
        TABLE.replace("<th>OUT</th>", '<th colspan="2">OUT</th>'),
        # Four columns need the four-column header.
        f"<table>{HEADER}<tr><td>7</td><td>Alpha Passer</td><td>None</td><td></td></tr></table>",
        "<table><tr><th>OUT</th><th>QUESTIONABLE</th><th></th><th></th></tr>"
        "<tr><td>7</td><td>Alpha Passer</td><td>None</td><td></td></tr></table>",
        # A spanning cell that reaches into the other column.
        f'<table>{WIDE_HEADER}<tr><td></td><td colspan="2">12 Bravo Thrower</td>'
        "<td></td></tr></table>",
    ],
)
def test_malformed_tables_are_rejected(answer):
    with pytest.raises(parse.PageError, match="no_columns"):
        parse.layout_from_markdown(f"{TOP}\n{answer}")


def use_ollama(monkeypatch, answer, *, models=(parse.DEFAULT_OLLAMA_MODEL,)):
    """Replace the server and the page image. Returns the requests that were made."""
    requests = []

    def handle(request):
        requests.append(request)
        if request.url.path == "/api/tags":
            return httpx.Response(200, json={"models": [{"name": name} for name in models]})
        if isinstance(answer, int):
            return httpx.Response(answer)
        return httpx.Response(200, json={"response": answer, "done_reason": "stop"})

    real = parse.Fallback
    client = httpx.Client(transport=httpx.MockTransport(handle))
    monkeypatch.setattr(parse, "Fallback", lambda *args: real(*args, client=client))
    monkeypatch.setattr(parse, "render_page", lambda *args: b"png")
    return requests


BAD_PAGE = {"page": 1, "text_items": [item("smudge", 36.0, 35.0)]}


def test_fallback_reads_a_bad_page(work, monkeypatch):
    requests = use_ollama(monkeypatch, f"{TOP}\n{TABLE}")
    pdf = work.add("week.pdf", BAD_PAGE, lit_page(2, "PURDUE vs. Illinois"))

    assert work.run(pdf, options=()) == 0
    assert work.rows()[0] == ("2023-09-30", "Illinois", "Alpha Passer", "out")
    first, second = work.read(parse.PAGES_FILE)
    assert (first["engine"], first["warnings"]) == ("ocria-1", "first_read:no_columns check_by_eye")
    assert second["engine"] == "liteparse/ocria-nano"
    assert [request.url.path for request in requests] == ["/api/tags", "/api/generate"]
    body = json.loads(requests[1].content)
    assert (body["model"], body["images"], body["stream"]) == (
        parse.DEFAULT_OLLAMA_MODEL,
        ["cG5n"],
        False,
    )


def test_fallback_drops_the_commentary(work, monkeypatch):
    draft = TABLE.replace("Alpha Passer", "Zulu Draft")
    use_ollama(monkeypatch, f"The table reads:\n{draft}\n</think>\n\n{TOP}\n{TABLE}\n```")

    assert work.run(work.add("week.pdf", BAD_PAGE), options=()) == 0
    assert work.rows() == [("2023-09-30", "Illinois", "Alpha Passer", "out")]


def test_fallback_rejects_two_tables_after_the_commentary(work, monkeypatch):
    use_ollama(monkeypatch, f"Two tries.\n</think>\n{TOP}\n{TABLE}\n{TABLE}")

    assert work.run(work.add("week.pdf", BAD_PAGE), options=()) == 3
    assert work.problems() == ["no_columns ocria-1:no_columns"]
    assert work.rows() == []


def test_good_pages_never_contact_ollama(work, monkeypatch):
    requests = use_ollama(monkeypatch, "")

    assert work.run(work.add("week.pdf", lit_page(1, "ILLINOIS at Purdue")), options=()) == 0
    assert requests == []


def test_fallback_is_off_without_the_model(work, monkeypatch):
    requests = use_ollama(monkeypatch, "", models=("another:model",))
    pdf = work.add("week.pdf", BAD_PAGE, {**BAD_PAGE, "page": 2})

    assert work.run(pdf, options=()) == 3
    assert work.problems() == ["no_columns"] * 2
    assert [request.url.path for request in requests] == ["/api/tags"]


@pytest.mark.parametrize(
    ("answer", "reason"), [(500, "request_failed"), ("Nothing here", "no_columns")]
)
def test_fallback_failure_keeps_the_page_unreadable(work, monkeypatch, answer, reason):
    use_ollama(monkeypatch, answer)

    assert work.run(work.add("week.pdf", BAD_PAGE), options=()) == 3
    assert work.problems() == [f"no_columns ocria-1:{reason}"]
    assert work.rows() == []


def test_fallback_reads_a_page_liteparse_could_not(work, monkeypatch):
    use_ollama(monkeypatch, f"{TOP}\n{TABLE}")

    assert work.run(work.add("week.pdf", {"page": 1, "error": "failed"}), options=()) == 0
    assert work.read(parse.PAGES_FILE)[0]["warnings"] == "first_read:page_error check_by_eye"


def test_fallback_recovery_drops_the_failed_identity(work, monkeypatch):
    use_ollama(monkeypatch, f"{TOP}\n{TABLE}")
    good = work.add("a.pdf", lit_page(1, "ILLINOIS at Purdue", ("7 Alpha Passer",), ("None",)))
    recovered = work.add("b.pdf", lit_page(1, "ILLINOIS at Purdue", ("7",)))

    assert work.run(good, recovered, options=()) == 0
    assert work.problems() == ["", ""]
    assert work.rows() == [("2023-09-30", "Illinois", "Alpha Passer", "out")]


@pytest.mark.parametrize(
    ("page", "answer"),
    [
        # First only LiteParse reads the team, then only the model does.
        (lit_page(1, "ILLINOIS at Purdue", ("7",)), "Nothing here"),
        (BAD_PAGE, f"{TOP}\n<table>{HEADER}<tr><td>7</td><td>None</td></tr></table>"),
    ],
)
def test_identity_from_either_failed_read_holds_the_game(work, monkeypatch, page, answer):
    use_ollama(monkeypatch, answer)
    good = work.add("a.pdf", lit_page(1, "ILLINOIS at Purdue"))

    assert work.run(good, work.add("b.pdf", page), options=()) == 3
    assert work.problems()[0] == "other_report_not_settled"
    assert work.read(parse.PAGES_FILE)[1]["outcome"] == "unreadable"
    assert work.rows() == []


@pytest.mark.parametrize(
    ("answer", "reason"),
    [
        # A table that breaks while it is read, one that is cut off, and other bad layouts.
        (f'{TOP}\n<table><tr><td rowspan="2">None</td></tr></table>', "no_columns"),
        (f"{TOP}\n{TABLE.partition(' Catcher')[0]}", "no_columns"),
        (f"{TOP}\n{TABLE.replace('OUT', 'PROBABLE')}", "no_columns"),
        (f"{TOP}\nOUT\nNone", "no_columns"),
        (f"{TOP}\n{TABLE.replace('Alpha', 'Alph' + chr(0xFFFD))}", "garbled_text"),
        (f"{TOP}\n{TABLE}\n\ufffd", "garbled_text"),
        (f"{TOP}\nOUT\n7 Alph\ufffd Passer\nQUESTIONABLE\nNone", "garbled_text"),
    ],
)
def test_broken_answer_with_a_clean_heading_holds_the_game(work, monkeypatch, answer, reason):
    use_ollama(monkeypatch, answer)
    good = work.add("a.pdf", lit_page(1, "ILLINOIS at Purdue"))

    assert work.run(good, work.add("b.pdf", BAD_PAGE), options=()) == 3
    assert work.problems() == ["other_report_not_settled", f"no_columns ocria-1:{reason}"]
    assert work.rows() == []


def test_broken_answer_with_a_garbled_heading_holds_nothing(work, monkeypatch):
    heading = TOP.replace("at Purdue", "at Purd\ufffde")
    use_ollama(monkeypatch, f"{heading}\n{TABLE.partition(' Catcher')[0]}")
    good = work.add("a.pdf", lit_page(1, "ILLINOIS at Purdue"))

    assert work.run(good, work.add("b.pdf", BAD_PAGE), options=()) == 3
    assert work.problems() == ["", "no_columns ocria-1:no_columns"]
    assert [row[1] for row in work.rows()] == ["Illinois"]


def test_long_documents_skip_the_fallback(work, monkeypatch):
    requests = use_ollama(monkeypatch, "")

    assert work.run(work.add("book.pdf", BAD_PAGE, total=200), options=()) == 3
    assert requests == []


# --- Tools, arguments and input files -----------------------------------------------------


def test_missing_liteparse_is_reported(work, monkeypatch, capsys):
    monkeypatch.setattr(parse.shutil, "which", lambda name: None)
    pdf = work.add("week.pdf", lit_page(1, "ILLINOIS at Purdue"))

    code = parse.main([str(pdf), "--roster", str(work.roster), "--output-dir", str(work.out)])

    assert code == 1
    assert "LiteParse was not found" in capsys.readouterr().err


@pytest.mark.parametrize(
    ("backend", "expected"),
    [("ocria-nano", ["--ocr-backend", "ocria-nano"]), ("none", ["--no-ocr"])],
)
def test_liteparse_command(tmp_path, monkeypatch, backend, expected):
    commands = []

    def fake_run(command, **options):
        commands.append(command)
        page = {"page": 1, "text_items": []}
        output = json.dumps({"total_pages": 1, "pages": [page]})
        return subprocess.CompletedProcess(command, 0, output, "")

    monkeypatch.setattr(parse.subprocess, "run", fake_run)

    document = parse.run_liteparse("lit", tmp_path / "a.pdf", backend)

    assert list(document["pages"]) == [1]
    assert commands[0][:3] == ["lit", "parse", str(tmp_path / "a.pdf")]
    assert commands[0][-len(expected) :] == expected


def test_liteparse_failure_is_reported(tmp_path, monkeypatch):
    with pytest.raises(parse.RunError, match="cannot run"):
        parse.run_liteparse(str(tmp_path / "missing"), tmp_path / "a.pdf", "none")

    monkeypatch.setattr(
        parse.subprocess,
        "run",
        lambda command, **options: subprocess.CompletedProcess(command, 1, "", "private text"),
    )
    with pytest.raises(parse.RunError, match="failed with code 1") as error:
        parse.run_liteparse("lit", tmp_path / "a.pdf", "none")
    assert "private" not in str(error.value)


def test_argument_errors(work, capsys):
    pdf = work.add("week.pdf", lit_page(1, "ILLINOIS at Purdue"))
    review = work.out / parse.REVIEW_FILE
    (work.path / "repo" / ".git").mkdir(parents=True)
    base = [str(pdf), "--roster", str(work.roster), "--lit-bin", "lit", "--output-dir"]

    for arguments, message in (
        ([str(work.path / "repo" / "out")], "inside a git repository"),
        ([str(parse.REPO_ROOT / "out")], "inside a git repository"),
        ([str(work.out), "--positions", str(review)], "would be overwritten"),
        ([str(work.out), "--ollama-url", "http://example.com:11434"], "on this machine"),
        ([str(work.out), "--season", "1999"], "--season"),
    ):
        with pytest.raises(SystemExit) as error:
            parse.main(base + arguments)
        assert error.value.code == 2
        assert message in capsys.readouterr().err
    assert not work.out.exists()


def test_input_errors(work, capsys):
    good = work.add("week.pdf", lit_page(1, "ILLINOIS at Purdue"))
    text = work.path / "notes.pdf"
    text.write_text("not a pdf")
    old = work.add("2024-09-28_report.pdf", lit_page(1, "ILLINOIS at Purdue"))
    off = ("--fallback", "off")

    assert work.run(text) == 1
    assert "not a PDF" in capsys.readouterr().err
    assert work.run(old) == 1
    assert "check --season" in capsys.readouterr().err
    assert work.run(good, options=(*off, "--skip-page", "00000000:1")) == 1
    assert "--skip-page" in capsys.readouterr().err

    write_csv(work.roster, parse.ROSTER_COLUMNS, [("Iowa", 2022, "A", "B", 1, "QB")])
    assert work.run(good) == 1
    assert "year must be 2023" in capsys.readouterr().err
    write_csv(work.roster, ("team", "name"), [])
    assert work.run(good) == 1
    assert "header must be exactly" in capsys.readouterr().err
    assert not work.out.exists()


def test_names_stay_out_of_logs(work, capsys):
    pdf = work.add(
        "week.pdf", lit_page(1, "ILLINOIS at Purdue", ("7 Alpha Passer", "19 New Walkon"))
    )

    work.run(pdf)

    captured = capsys.readouterr()
    shared = captured.out + captured.err + (work.out / parse.PAGES_FILE).read_text()
    assert "players_to_review" in shared
    assert "Passer" not in shared
    assert "Walkon" not in shared


def test_stale_rows_are_removed(work):
    pdf = work.add("week.pdf", lit_page(1, "ILLINOIS at Purdue"))
    assert work.run(pdf) == 0
    assert work.rows()

    work.documents["week.pdf"]["pages"][1] = BAD_PAGE
    assert work.run(pdf) == 3
    assert not (work.out / parse.ROWS_FILE).exists()
