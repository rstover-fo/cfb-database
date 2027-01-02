#!/usr/bin/env python3
"""Turn local Big Ten availability-report PDFs into quarterback rows (no database).

The output is the CSV that ``scripts/did_not_appear.py agreement`` reads. How to run
it is in docs/plans/2027-01-01-did-not-appear-study.md.

Each page is read with LiteParse's ``lit`` command. A page that breaks a layout rule
can be read again by OCRia-1 through a local Ollama server. Neither tool is a
dependency of this repository.

A team's game is written completely or not at all. If a page cannot be read, a date
is unknown, or a listed player's position is unknown, that game is held back, because
a missing quarterback would make a correct flag look wrong.

The output names students. It must stay outside git, and logs contain no names.

Exit codes: 0 every page is settled, 1 the run failed, 2 wrong arguments, 3 files were
written but some pages were held back.
"""

from __future__ import annotations

import argparse
import base64
import contextlib
import csv
import hashlib
import json
import math
import os
import re
import shutil
import subprocess
import sys
import tempfile
import unicodedata
from collections import Counter, defaultdict
from collections.abc import Iterable, Sequence
from dataclasses import dataclass, field, replace
from datetime import date, timedelta
from html.parser import HTMLParser
from itertools import chain
from pathlib import Path
from typing import NamedTuple
from urllib.parse import urlsplit

import httpx

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from scripts.did_not_appear import NONE_LISTED, REPORT_COLUMNS, load_reports  # noqa: E402
from src.pipelines.utils.team_xwalk import normalize_name  # noqa: E402

DEFAULT_SEASON = 2023
DEFAULT_OLLAMA_URL = "http://127.0.0.1:11434"
DEFAULT_OLLAMA_MODEL = "llamaindex/ocria-1:q8_0"
LOCAL_HOSTS = ("127.0.0.1", "localhost", "::1")

# CFBD spelling. Reports print the same names in capitals.
BIG_TEN_TEAMS = (
    "Illinois",
    "Indiana",
    "Iowa",
    "Maryland",
    "Michigan",
    "Michigan State",
    "Minnesota",
    "Nebraska",
    "Northwestern",
    "Ohio State",
    "Oregon",
    "Penn State",
    "Purdue",
    "Rutgers",
    "UCLA",
    "USC",
    "Washington",
    "Wisconsin",
)
TEAM_NAMES = {normalize_name(team): team for team in BIG_TEN_TEAMS}

TITLE = "big ten football availability report"
HEADING_LINES = 3  # title, period and team
COLUMNS = ("OUT", "QUESTIONABLE")
STATUSES = {"OUT": "out", "QUESTIONABLE": "questionable"}
MONTHS = {"aug": 8, "sep": 9, "oct": 10, "nov": 11, "dec": 12, "jan": 1}

ROW_TOLERANCE = 5.0  # points; report rows are 15 apart
COLUMN_TOLERANCE = 5.0
MIN_CONFIDENCE = 0.80  # chosen, not measured: the sample reports have a text layer
MAX_FALLBACK_PAGES = 25  # a report has one page per team; longer files are something else
SCHEDULE_MARGIN = timedelta(days=6)  # never reaches the same weekday a week away
GAME_DAY_SLACK = timedelta(days=2)  # Thursday to Monday around a Saturday header
MIN_ROSTER_PLAYERS = 50  # fewer means the export was cut off
UNDECIDED_POSITIONS = ("", "?", "ATH")

ROSTER_COLUMNS = ("team", "year", "first_name", "last_name", "jersey", "position")
SCHEDULE_COLUMNS = ("game_date", "home_team", "away_team")
REVIEW_COLUMNS = ("team", "jersey", "player_name", "position", "reason", "near_matches")
PAGE_COLUMNS = (
    "pdf",
    "sha256",
    "page",
    "engine",
    "outcome",
    "problems",
    "warnings",
    "report_label",
    "team",
    "opponent",
    "game_date",
    "date_source",
    "out_count",
    "questionable_count",
    "quarterback_count",
)
ROWS_FILE = "quarterbacks.csv"
REVIEW_FILE = "players_to_review.csv"
PAGES_FILE = "pages.csv"

READ, BYE, UNREADABLE, SKIPPED = "read", "bye", "unreadable", "skipped"

PERIOD_RE = re.compile(r"(?P<label>[^:]+): ?(?P<dates>.+)")
DATES_RE = re.compile(
    r"(?P<month>[A-Za-z]{3,9})\.? (?P<day>\d{1,2})"
    r"(?: ?[-\u2013\u2014] ?(?:(?P<end_month>[A-Za-z]{3,9})\.? )?(?P<end_day>\d{1,2}))?"
)
HEADING_RE = re.compile(r"(?P<team>.+?) (?:vs\.?|at) (?P<opponent>.+)", re.IGNORECASE)
PLAYER_RE = re.compile(r"(?P<jersey>\d{1,2}) (?P<name>[^\W\d_][^\d|]*)")
NOTE_RE = re.compile(r" ?\([^()]*\)$")
SUFFIX_RE = re.compile(r" (jr|sr|ii|iii|iv)$")
SKIP_RE = re.compile(r"(?P<sha>[0-9a-f]{8,64}):(?P<page>[1-9]\d*)")
FILE_DATE_RE = re.compile(r"(\d{4}-\d{2}-\d{2})_")

FALLBACK_PROMPT = (
    "Transcribe this page. Copy the lines above the two lists first, one line each. Then write "
    "the two lists as one HTML table with exactly two columns, OUT and QUESTIONABLE. Each cell "
    "holds one jersey number and player name. Write None only where the page prints None. Leave "
    "a cell empty where the page prints nothing. Write nothing after the table."
)


class RunError(RuntimeError):
    """The whole run must stop."""


class PageError(ValueError):
    """The page breaks a rule. The message is the reason code."""

    heading: Sequence[str] = ()  # the page's top lines, if they were read cleanly


class Player(NamedTuple):
    jersey: int
    name: str
    status: str


class Layout(NamedTuple):
    """A page split into its top lines and the entries of each column."""

    top: list[str]
    columns: dict[str, list[str]]


@dataclass(frozen=True)
class Report:
    """What one page says."""

    label: str
    start: date
    end: date
    team: str
    opponent: str | None  # None on a bye page
    players: tuple[Player, ...]


@dataclass
class Page:
    """One page and what became of it."""

    pdf: str
    sha256: str
    number: int
    engine: str = ""
    outcome: str = UNREADABLE
    problems: list[str] = field(default_factory=list)
    warnings: list[str] = field(default_factory=list)
    report: Report | None = None
    identities: list[Report] = field(default_factory=list)  # from reads that failed later on
    game_date: date | None = None
    date_source: str = ""
    quarterbacks: tuple[tuple[str, str], ...] = ()


class RosterPlayer(NamedTuple):
    first_name: str
    last_name: str
    jersey: int | None
    position: str

    @property
    def full_name(self) -> str:
        return f"{self.first_name} {self.last_name}".strip()


class Game(NamedTuple):
    game_date: date
    teams: frozenset[str]  # normalized names


class ReviewItem(NamedTuple):
    team: str
    jersey: int
    player_name: str
    reason: str
    near_matches: str


Roster = dict[str, list[RosterPlayer]]
Positions = dict[tuple[str, int, str], str]


# --- Text ---------------------------------------------------------------------------------


def clean(text: str) -> str:
    """Plain spaces and apostrophes. Raises if characters were lost."""
    text = " ".join(unicodedata.normalize("NFKC", text).replace("\u2019", "'").split())
    if "\ufffd" in text or not text.isprintable():
        raise PageError("garbled_text")
    return text


def name_words(name: str) -> str:
    """The same cleaning as did_not_appear.py: letters only, no suffix at the end."""
    words = " ".join(re.sub(r"[^a-z\s]", "", name.lower()).split())
    return SUFFIX_RE.sub("", words)


def name_key(name: str) -> str:
    return name_words(name).replace(" ", "")


def season_bounds(season: int) -> tuple[date, date]:
    return date(season, 8, 1), date(season + 1, 1, 31)


# --- From a tool's output to a layout -----------------------------------------------------


def _is_number(value: object) -> bool:
    return isinstance(value, int | float) and not isinstance(value, bool) and math.isfinite(value)


def _is_text_item(item: object) -> bool:
    return (
        isinstance(item, dict)
        and isinstance(item.get("text"), str)
        and all(_is_number(item.get(key)) for key in ("x", "y", "width"))
        and (item.get("confidence") is None or _is_number(item["confidence"]))
    )


def layout_from_items(page: dict) -> Layout:
    """Split a LiteParse page by position."""
    if page.get("error") is not None:
        raise PageError("page_error")
    complexity = page.get("complexity") or {}
    items = page.get("text_items")
    if not (
        isinstance(complexity, dict) and isinstance(items, list) and all(map(_is_text_item, items))
    ):
        raise PageError("bad_text_items")
    rows: list[list[dict]] = []
    for item in sorted(items, key=lambda item: item["y"]):
        if not item["text"].strip():
            continue
        if rows and item["y"] - rows[-1][0]["y"] <= ROW_TOLERANCE:
            rows[-1].append(item)
        else:
            rows.append([item])
    for row in rows:
        row.sort(key=lambda item: item["x"])

    try:
        if complexity.get("is_garbled"):
            raise PageError("garbled_text")
        return _layout_from_rows(rows)
    except PageError as error:
        error.heading = _heading_from_rows(rows)
        raise


def _is_confident(item: dict) -> bool:
    confidence = item.get("confidence")
    return confidence is None or confidence >= MIN_CONFIDENCE


def _row_text(row: list[dict]) -> str:
    return clean(" ".join(item["text"] for item in row))


def _heading_from_rows(rows: list[list[dict]]) -> tuple[str, ...]:
    """The top lines of a page that failed, or nothing if any was not read cleanly."""
    top = rows[:HEADING_LINES]
    if not all(map(_is_confident, chain.from_iterable(top))):
        return ()
    try:
        return tuple(map(_row_text, top))
    except PageError:
        return ()


def _layout_from_rows(rows: list[list[dict]]) -> Layout:
    if not all(map(_is_confident, chain.from_iterable(rows))):
        raise PageError("low_confidence")
    headers = [
        index
        for index, row in enumerate(rows)
        if tuple(item["text"].strip().upper() for item in row) == COLUMNS
    ]
    if len(headers) != 1:
        raise PageError("no_columns")
    header = headers[0]
    split = rows[header][1]["x"] - COLUMN_TOLERANCE

    columns: dict[str, list[str]] = {name: [] for name in COLUMNS}
    for row in rows[header + 1 :]:
        cells: dict[str, list[str]] = {name: [] for name in COLUMNS}
        for item in row:
            left = item["x"] < split
            if left and item["x"] + item["width"] > split:
                raise PageError("columns_overlap")
            cells[COLUMNS[0] if left else COLUMNS[1]].append(item["text"])
        for name, texts in cells.items():
            if texts:
                columns[name].append(clean(" ".join(texts)))
    return Layout([_row_text(row) for row in rows[:header]], columns)


class _TableReader(HTMLParser):
    """Table rows, and the text before and after the table.

    A broken table raises PageError, because its players would be lost without a sign.
    """

    def __init__(self):
        super().__init__()
        self.tables = 0
        self.rows: list[list[str]] = []
        self.before = ""
        self.after = ""
        self.spanned = False
        self._in_table = False
        self._in_row = False
        self._cell: str | None = None
        self._span = 1

    def close(self):
        super().close()
        if self._in_table or self._cell is not None:
            raise PageError("no_columns")

    def handle_starttag(self, tag, attrs):
        if tag in ("table", "tr", "td", "th") and self._cell is not None:
            raise PageError("no_columns")
        if tag == "table":
            self.tables += 1
            self._in_table = True
        elif tag == "tr":
            if not self._in_table:
                raise PageError("no_columns")
            self.rows.append([])
            self._in_row = True
        elif tag in ("td", "th"):
            spans = dict(attrs)
            span = spans.get("colspan", "1")
            if not self._in_row or spans.get("rowspan", "1") != "1" or span not in ("1", "2"):
                raise PageError("no_columns")
            self._span = int(span)
            self._cell = ""
        elif tag == "br":
            self.handle_data("\n")

    def handle_endtag(self, tag):
        if tag in ("table", "tr") and self._cell is not None:
            raise PageError("no_columns")
        if tag == "table":
            self._in_table = self._in_row = False
        elif tag == "tr":
            self._in_row = False
        elif tag in ("td", "th") and self._cell is not None:
            if self._span == 2:
                # It must not reach from one column into the other.
                if len(self.rows[-1]) % 2:
                    raise PageError("no_columns")
                self.spanned = True
            self.rows[-1] += [self._cell, *[""] * (self._span - 1)]
            self._cell = None

    def handle_data(self, data):
        if self._cell is not None:
            self._cell += data
        elif self._in_table:
            if data.strip():
                raise PageError("no_columns")
        elif self.tables:
            self.after += data
        else:
            self.before += data


def _markdown_lines(text: str) -> list[str]:
    lines = []
    for line in text.splitlines():
        line = line.strip()
        if line.startswith(("![", "```")):
            continue
        line = clean(re.sub(r"[*`#\\]", "", line)).lstrip("-> ")
        if line:
            lines.append(line)
    return lines


def layout_from_markdown(text: str) -> Layout:
    """Read OCRia-1's answer: one table, or an OUT list followed by a QUESTIONABLE list."""
    reader = _TableReader()
    try:
        reader.feed(text)
        reader.close()
        return _layout_from_reader(reader)
    except PageError as error:
        error.heading = _heading_from_markdown(reader.before)
        raise


def _heading_from_markdown(text: str) -> list[str]:
    """The top lines of an answer that failed, up to the first line that is not clean."""
    lines: list[str] = []
    for line in text.splitlines():
        try:
            lines += _markdown_lines(line)
        except PageError:
            break
    return lines[:HEADING_LINES]


def _layout_from_reader(reader: _TableReader) -> Layout:
    top = _markdown_lines(reader.before)
    if reader.tables == 0:
        names = [line.upper() for line in top]
        if any(names.count(name) != 1 for name in COLUMNS):
            raise PageError("no_columns")
        first, second = (names.index(name) for name in COLUMNS)
        if first > second:
            raise PageError("no_columns")
        return Layout(
            top[:first], {COLUMNS[0]: top[first + 1 : second], COLUMNS[1]: top[second + 1 :]}
        )

    if reader.tables != 1 or _markdown_lines(reader.after):
        raise PageError("no_columns")
    rows = [[" ".join(_markdown_lines(cell)) for cell in row] for row in reader.rows if row]
    widths = {len(row) for row in rows}  # the header too
    if len(widths) != 1 or not widths <= {2, 4}:
        raise PageError("no_columns")
    half = widths.pop() // 2
    if half == 1 and reader.spanned:
        raise PageError("no_columns")
    header = list(COLUMNS) if half == 1 else [COLUMNS[0], "", COLUMNS[1], ""]
    if [cell.upper() for cell in rows[0]] != header:
        raise PageError("no_columns")
    columns: dict[str, list[str]] = {name: [] for name in COLUMNS}
    for row in rows[1:]:
        for name, cells in zip(COLUMNS, (row[:half], row[half:]), strict=True):
            entry = " ".join(cell for cell in cells if cell)
            if entry:
                columns[name].append(entry)
    return Layout(top, columns)


# --- From a layout to a report ------------------------------------------------------------


def read_period(line: str, season: int) -> tuple[str, date, date]:
    """``Week 5: Sept. 30`` or ``Bowls: Dec. 23-Jan. 1``. The year is not printed."""
    period = PERIOD_RE.fullmatch(line)
    dates = DATES_RE.fullmatch(period["dates"]) if period else None
    if not period or not dates:
        raise PageError("no_report_dates")

    def resolve(month_name: str, day: str) -> date:
        month = MONTHS[month_name[:3].lower()]
        return date(season + (month == 1), month, int(day))

    try:
        start = resolve(dates["month"], dates["day"])
        end = start
        if dates["end_day"]:
            end = resolve(dates["end_month"] or dates["month"], dates["end_day"])
    except (KeyError, ValueError) as exc:
        raise PageError("no_report_dates") from exc
    if end < start:
        raise PageError("no_report_dates")
    return period["label"].strip(), start, end


def read_players(layout: Layout) -> tuple[Player, ...]:
    players: list[Player] = []
    for column in COLUMNS:
        entries = layout.columns[column]
        if not entries:
            raise PageError("blank_column")
        if [entry.casefold() for entry in entries] == ["none"]:
            continue
        for entry in entries:
            match = PLAYER_RE.fullmatch(NOTE_RE.sub("", entry))
            if not match:
                raise PageError("unreadable_player")
            players.append(Player(int(match["jersey"]), match["name"].strip(), STATUSES[column]))
    keys = [(player.jersey, name_key(player.name)) for player in players]
    if len(set(keys)) != len(keys):
        raise PageError("player_listed_twice")
    return tuple(players)


def read_heading(top: Sequence[str], season: int) -> Report:
    """Who a page is about and when, from its top lines, or PageError."""
    if not top or top[0].casefold() != TITLE:
        raise PageError("no_report_title")
    if len(top) < 2:
        raise PageError("no_report_dates")
    label, start, end = read_period(top[1], season)

    if len(top) < HEADING_LINES:
        raise PageError("no_team_heading")
    heading = HEADING_RE.fullmatch(top[2])
    team = TEAM_NAMES.get(normalize_name(heading["team"] if heading else top[2]))
    if team is None:
        raise PageError("no_team_heading")
    opponent = heading["opponent"].strip() if heading else None
    return Report(label, start, end, team, opponent, ())


def read_report(layout: Layout, season: int) -> Report:
    """Apply every page rule, or raise PageError."""
    top = layout.top
    try:
        report = read_heading(top, season)
        is_bye = [line.upper() for line in top[HEADING_LINES:]] == ["BYE"]
        if len(top) != 4 or is_bye != (report.opponent is None):
            raise PageError("unexpected_heading_lines")
        if not is_bye:
            return replace(report, players=read_players(layout))
        if any(layout.columns.values()):
            raise PageError("bye_lists_players")
        return report
    except PageError as error:
        error.heading = top
        raise


# --- Tools --------------------------------------------------------------------------------


def _run(command: list[str]) -> str:
    try:
        completed = subprocess.run(
            command, capture_output=True, text=True, encoding="utf-8", timeout=600, check=False
        )
    except OSError as exc:
        raise RunError(
            f"cannot run {command[0]}: {exc.strerror}. Install LiteParse outside this "
            "repository and pass --lit-bin"
        ) from exc
    except subprocess.TimeoutExpired as exc:
        raise RunError(f"{' '.join(command[:2])} took longer than 10 minutes") from exc
    if completed.returncode:
        raise RunError(f"{' '.join(command[:2])} failed with code {completed.returncode}")
    return completed.stdout


def run_liteparse(lit_bin: str, pdf: Path, ocr_backend: str) -> dict:
    """LiteParse's JSON for a whole PDF."""
    ocr = ["--no-ocr"] if ocr_backend == "none" else ["--ocr-backend", ocr_backend]
    output = _run(
        [lit_bin, "parse", str(pdf), "--format", "json", "--complexity"]
        + ["--continue-on-page-error", "--quiet", *ocr]
    )
    try:
        document = json.loads(output)
        pages = {page["page"]: page for page in document["pages"]}
        return {"total_pages": int(document["total_pages"]), "pages": pages}
    except (KeyError, TypeError, ValueError) as exc:
        raise RunError("LiteParse returned JSON in an unexpected shape") from exc


def render_page(lit_bin: str, pdf: Path, page: int) -> bytes:
    """One page as a PNG. The image is deleted as soon as it has been read."""
    with tempfile.TemporaryDirectory() as folder:
        _run(
            [lit_bin, "screenshot", str(pdf), "--target-pages", str(page)]
            + ["--dpi", "200", "--output-dir", folder, "--quiet"]
        )
        images = list(Path(folder).rglob("*.png"))
        if len(images) != 1:
            raise RunError(f"expected one page image, found {len(images)}")
        return images[0].read_bytes()


class Fallback:
    """OCRia-1 on a local Ollama server. Does nothing if the server or model is missing."""

    def __init__(self, url: str, model: str, lit_bin: str, client: httpx.Client | None = None):
        self.url = url.rstrip("/")
        self.model = model
        self.lit_bin = lit_bin
        # trust_env=False: a proxy setting must not send a page off this machine.
        self.client = client or httpx.Client(trust_env=False, timeout=600)
        self._available: bool | None = None

    def available(self) -> bool:
        if self._available is None:
            try:
                response = self.client.get(f"{self.url}/api/tags", timeout=5)
                response.raise_for_status()
                names = {model.get("name") for model in response.json()["models"]}
                self._available = self.model in names
            except (httpx.HTTPError, AttributeError, KeyError, TypeError, ValueError):
                self._available = False
        return self._available

    def read(self, pdf: Path, page: int) -> str:
        """The model's transcription. Raises PageError if there is none."""
        try:
            image = render_page(self.lit_bin, pdf, page)
            response = self.client.post(
                f"{self.url}/api/generate",
                json={
                    "model": self.model,
                    "prompt": FALLBACK_PROMPT,
                    "images": [base64.b64encode(image).decode("ascii")],
                    "stream": False,
                    "options": {"temperature": 0},
                },
            )
            response.raise_for_status()
            answer = response.json()
            if answer.get("done_reason") != "stop":
                raise PageError("incomplete_answer")
            # OCRia-1 writes its working first, then </think>, then the page.
            return answer["response"].rpartition("</think>")[2]
        except (
            RunError,
            httpx.HTTPError,
            json.JSONDecodeError,
            AttributeError,
            KeyError,
            TypeError,
        ) as exc:
            raise PageError("request_failed") from exc


# --- Input files --------------------------------------------------------------------------


def _records(path: Path, columns: tuple[str, ...]) -> Iterable[tuple[str, dict[str, str]]]:
    """(where, cells) for each line of a CSV with exactly these columns."""
    with path.open(newline="", encoding="utf-8-sig") as handle:
        reader = csv.DictReader(handle, strict=True)
        if tuple(reader.fieldnames or ()) != columns:
            raise RunError(f"{path.name}: header must be exactly: {','.join(columns)}")
        for record in reader:
            where = f"{path.name} line {reader.line_num}"
            if None in record or None in record.values():
                raise RunError(f"{where}: expected {len(columns)} values")
            yield where, {name: value.strip() for name, value in record.items()}


def _jersey(where: str, value: str) -> int | None:
    if not value:
        return None
    if not (value.isascii() and value.isdigit()):
        raise RunError(f"{where}: jersey must be a whole number or blank")
    return int(value)


def load_roster(path: Path, season: int) -> Roster:
    roster: Roster = defaultdict(list)
    for where, cells in _records(path, ROSTER_COLUMNS):
        if cells["year"] != str(season):
            raise RunError(f"{where}: year must be {season}")
        roster[cells["team"]].append(
            RosterPlayer(
                cells["first_name"],
                cells["last_name"],
                _jersey(where, cells["jersey"]),
                cells["position"].upper(),
            )
        )
    return dict(roster)


def load_schedule(path: Path, season: int) -> list[Game]:
    first, last = season_bounds(season)
    games = []
    for where, cells in _records(path, SCHEDULE_COLUMNS):
        try:
            game_date = date.fromisoformat(cells["game_date"])
        except ValueError as exc:
            raise RunError(f"{where}: game_date must be YYYY-MM-DD") from exc
        if not first <= game_date <= last:
            raise RunError(f"{where}: game_date is outside the {season} season")
        teams = frozenset(normalize_name(cells[side]) for side in ("home_team", "away_team"))
        if len(teams) != 2 or "" in teams:
            raise RunError(f"{where}: two different teams are required")
        games.append(Game(game_date, teams))
    return games


def load_positions(path: Path) -> Positions:
    """Positions filled in by a person. Lines still blank are ignored."""
    positions: Positions = {}
    for where, cells in _records(path, REVIEW_COLUMNS):
        position = cells["position"].upper()
        if not position:
            continue
        if position in UNDECIDED_POSITIONS:
            raise RunError(f"{where}: position must be QB or another definite position")
        jersey = _jersey(where, cells["jersey"])
        if cells["team"] not in BIG_TEN_TEAMS or jersey is None or not cells["player_name"]:
            raise RunError(f"{where}: keep team, jersey and player_name as the script wrote them")
        key = (cells["team"], jersey, name_key(cells["player_name"]))
        if positions.setdefault(key, position) != position:
            raise RunError(f"{where}: this player already has another position")
    return positions


# --- Dates and players --------------------------------------------------------------------


def find_game_date(report: Report, schedule: list[Game] | None) -> tuple[date, str]:
    """(game date, source), or PageError. A bowl date is never guessed."""
    if schedule is None:
        if report.start != report.end:
            raise PageError("needs_schedule")
        return report.start, "report_header"
    teams = {normalize_name(report.team), normalize_name(report.opponent or "")}
    dates = {
        game.game_date
        for game in schedule
        if game.teams == teams
        and report.start - SCHEDULE_MARGIN <= game.game_date <= report.end + SCHEDULE_MARGIN
    }
    if not dates:
        raise PageError("game_not_in_schedule")
    if len(dates) > 1:
        raise PageError("several_games_in_schedule")
    return dates.pop(), "schedule"


def plays_during(report: Report, schedule: list[Game]) -> bool:
    team = normalize_name(report.team)
    return any(
        team in game.teams and report.start <= game.game_date <= report.end for game in schedule
    )


def match_roster(player: Player, roster: list[RosterPlayer]) -> list[RosterPlayer]:
    """Roster rows that could be this player: full name, else initial, last name and jersey."""
    key = name_key(player.name)
    matches = [row for row in roster if name_key(row.first_name) + name_key(row.last_name) == key]
    if not matches:
        words = name_words(player.name).split()
        last = "".join(words[1:])
        matches = [
            row
            for row in roster
            if last
            and name_key(row.last_name) == last
            and name_key(row.first_name)[:1] == words[0][0]
            and row.jersey == player.jersey
        ]
    same_jersey = [row for row in matches if row.jersey == player.jersey]
    return same_jersey or matches


def near_matches(player: Player, roster: list[RosterPlayer]) -> str:
    """Roster rows with the same jersey or last name, to help a person decide."""
    last = "".join(name_words(player.name).split()[1:])
    return "; ".join(
        f"{row.full_name} #{'' if row.jersey is None else row.jersey} {row.position or '?'}"
        for row in roster
        if row.jersey == player.jersey or (last and name_key(row.last_name) == last)
    )


def quarterback_name(player: Player, matches: list[RosterPlayer]) -> str | None:
    """The name to write for a quarterback, or None if the roster does not settle it."""
    if not matches:
        return player.name  # a person confirmed a player who is not on the roster
    # A confirmation does not say which row it meant, so an undecided row still counts.
    rows = [row for row in matches if row.position == "QB" or row.position in UNDECIDED_POSITIONS]
    names = {row.full_name for row in rows}
    return names.pop() if len(names) == 1 else None


def find_quarterbacks(
    report: Report, roster: Roster, positions: Positions
) -> tuple[tuple[tuple[str, str], ...], list[ReviewItem]]:
    """(quarterback names and statuses, players whose position is not settled)."""
    if not report.players:
        return (), []
    team = roster.get(report.team, [])
    if len(team) < MIN_ROSTER_PLAYERS or not any(row.position == "QB" for row in team):
        raise PageError("roster_incomplete")

    quarterbacks, review = [], []
    for player in report.players:
        matches = match_roster(player, team)
        confirmed = positions.get((report.team, player.jersey, name_key(player.name)))
        found = {confirmed} if confirmed else {row.position for row in matches}
        if not found:
            reason = "not_on_roster"
        elif found & set(UNDECIDED_POSITIONS):
            reason = "position_unknown"
        elif "QB" not in found:
            continue
        elif len(found) == 1 and (name := quarterback_name(player, matches)):
            quarterbacks.append((name, player.status))
            continue
        else:
            reason = "several_matches"
        review.append(
            ReviewItem(report.team, player.jersey, player.name, reason, near_matches(player, team))
        )
    if len({name for name, _ in quarterbacks}) != len(quarterbacks):
        raise PageError("player_listed_twice")
    return tuple(sorted(quarterbacks)), review


# --- Pages to rows ------------------------------------------------------------------------


def _keep_identity(page: Page, heading: Sequence[str], season: int) -> None:
    """Remember who a failed read was about, if its heading says so."""
    with contextlib.suppress(PageError):
        page.identities.append(read_heading(heading, season))


def read_pdf(
    pdf: Path,
    sha256: str,
    season: int,
    *,
    lit_bin: str,
    ocr_backend: str,
    fallback: Fallback | None,
    skip: frozenset[int] = frozenset(),
) -> list[Page]:
    """Read every page, with the fallback for pages that break a rule."""
    document = run_liteparse(lit_bin, pdf, ocr_backend)
    use_fallback = fallback is not None and document["total_pages"] <= MAX_FALLBACK_PAGES
    pages = []
    for number in range(1, document["total_pages"] + 1):
        page = Page(pdf.name, sha256, number, engine=f"liteparse/{ocr_backend}")
        pages.append(page)
        if number in skip:
            page.engine, page.outcome = "", SKIPPED
            continue
        try:
            if number not in document["pages"]:
                raise PageError("page_missing")
            layout = layout_from_items(document["pages"][number])
            page.report = read_report(layout, season)
        except PageError as error:
            page.problems.append(str(error))
            _keep_identity(page, error.heading, season)
            if not use_fallback or not fallback.available():
                continue
            page.engine = "ocria-1"
            try:
                page.report = read_report(layout_from_markdown(fallback.read(pdf, number)), season)
            except PageError as second:
                page.problems.append(f"ocria-1:{second}")
                _keep_identity(page, second.heading, season)
                continue
            page.problems.clear()
            page.identities.clear()
            page.warnings += [f"first_read:{error}", "check_by_eye"]
        page.outcome = READ if page.report.opponent else BYE
    return pages


def settle(
    pages: list[Page], roster: Roster, schedule: list[Game] | None, positions: Positions
) -> list[ReviewItem]:
    """Add dates and quarterbacks to the pages that were read."""
    review: list[ReviewItem] = []
    for page in pages:
        report = page.report
        if page.outcome == BYE:
            if schedule is not None and plays_during(report, schedule):
                page.problems.append("bye_but_scheduled")
        elif page.outcome == READ:
            try:
                page.game_date, page.date_source = find_game_date(report, schedule)
                if not report.start <= page.game_date <= report.end:
                    page.warnings.append("date_outside_report_period")
            except PageError as error:
                page.problems.append(str(error))
            try:
                page.quarterbacks, unsettled = find_quarterbacks(report, roster, positions)
            except PageError as error:
                page.problems.append(str(error))
            else:
                if unsettled:
                    page.problems.append("players_to_review")
                    review += unsettled
    for before, page in zip(pages, pages[1:], strict=False):
        # It could be the rest of the previous team's list.
        if page.outcome == UNREADABLE and before.outcome == READ and before.sha256 == page.sha256:
            before.problems.append("next_page_unreadable")
    return review


def same_period(report: Report, game_date: date, dated: list[Report]) -> bool:
    """Whether a report with no game date could be about this dated game."""
    if any(report.start <= other.end and other.start <= report.end for other in dated):
        return True
    return report.start - GAME_DAY_SLACK <= game_date <= report.end + GAME_DAY_SLACK


def reconcile(pages: list[Page]) -> list[tuple[str, str, str, str]]:
    """One answer for each team game, or none at all."""
    games: dict[tuple[date, str], list[Page]] = defaultdict(list)
    for page in pages:
        if page.outcome == READ and page.game_date:
            games[page.game_date, page.report.team].append(page)

    # Reports that belong to no game date, but can still be about one of these games.
    undated = [
        page
        for page in pages
        if page.outcome == BYE or (page.outcome == READ and not page.game_date)
    ]
    # Pages whose team and period were read, but not the rest. A later good read replaces them.
    unread = [
        identity for page in pages if page.outcome == UNREADABLE for identity in page.identities
    ]
    rows = []
    for (game_date, team), group in sorted(games.items()):
        dated = [page.report for page in group]
        others = [
            page
            for page in undated
            if page.report.team == team and same_period(page.report, game_date, dated)
        ]
        byes = [page for page in others if page.outcome == BYE]
        unsettled = len(byes) < len(others) or any(
            report.team == team and same_period(report, game_date, dated) for report in unread
        )
        if unsettled or any(page.problems for page in group):
            problem = "other_report_not_settled"
        elif byes or len({page.quarterbacks for page in group}) > 1:
            problem = "reports_disagree"
        else:
            listed = group[0].quarterbacks or (("", NONE_LISTED),)
            rows += [(game_date.isoformat(), team, name, status) for name, status in listed]
            continue
        for page in group:
            if not page.problems:
                page.problems.append(problem)
        for page in byes:
            if not page.problems:
                page.problems.append("reports_disagree")
    return rows


# --- Output -------------------------------------------------------------------------------


def _write_csv(path: Path, columns: tuple[str, ...], rows: Iterable[tuple]) -> None:
    with path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.writer(handle, lineterminator="\n")
        writer.writerow(columns)
        writer.writerows(rows)


def _page_row(page: Page) -> tuple:
    report = page.report
    counts = Counter(player.status for player in report.players) if report else {}
    return (
        page.pdf,
        page.sha256,
        page.number,
        page.engine,
        page.outcome,
        " ".join(page.problems),
        " ".join(page.warnings),
        report.label if report else "",
        report.team if report else "",
        (report.opponent or "") if report else "",
        page.game_date.isoformat() if page.game_date else "",
        page.date_source,
        counts.get("out", 0) if report else "",
        counts.get("questionable", 0) if report else "",
        len(page.quarterbacks) if page.outcome == READ and not page.problems else "",
    )


def write_outputs(
    folder: Path, season: int, rows: list[tuple], review: list[ReviewItem], pages: list[Page]
) -> None:
    """Replace the three files. The rows are validated before they replace the old ones."""
    folder.mkdir(parents=True, exist_ok=True)
    _write_csv(folder / PAGES_FILE, PAGE_COLUMNS, map(_page_row, pages))
    _write_csv(
        folder / REVIEW_FILE,
        REVIEW_COLUMNS,
        [
            (item.team, item.jersey, item.player_name, "", item.reason, item.near_matches)
            for item in sorted(set(review))
        ],
    )
    target = folder / ROWS_FILE
    if not rows:
        target.unlink(missing_ok=True)  # an older file would look like this run's result
        return
    draft = folder / f".{ROWS_FILE}.draft"
    try:
        _write_csv(draft, REPORT_COLUMNS, rows)
        try:
            load_reports(draft, season)
        except ValueError as exc:
            raise RunError(f"the rows did not pass validation: {exc}") from exc
        os.replace(draft, target)
    finally:
        draft.unlink(missing_ok=True)


def summarize(pages: list[Page], rows: list[tuple], review: list[ReviewItem]) -> str:
    """Counts and held pages. No player names."""
    outcomes = Counter(page.outcome for page in pages)
    games = len({row[:2] for row in rows})
    lines = [
        f"{len(pages)} pages: "
        + ", ".join(f"{outcomes[name]} {name}" for name in (READ, BYE, UNREADABLE, SKIPPED)),
        f"{games} team games written, {len(set(review))} players to review",
    ]
    for page in pages:
        team = f" ({page.report.team})" if page.report else ""
        where = f"{page.pdf} page {page.number}{team}"
        if page.problems:
            lines.append(f"held back: {where}: {', '.join(page.problems)}")
        if page.warnings:
            lines.append(f"check: {where}: {', '.join(page.warnings)}")
    return "\n".join(lines)


# --- Command line -------------------------------------------------------------------------


def _inside_git(folder: Path) -> bool:
    folder = folder.resolve()
    return any((parent / ".git").exists() for parent in (folder, *folder.parents))


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Turn local Big Ten availability-report PDFs into quarterback rows"
    )
    parser.add_argument("pdfs", nargs="+", type=Path, metavar="PDF")
    parser.add_argument("--roster", type=Path, required=True, help=",".join(ROSTER_COLUMNS))
    parser.add_argument(
        "--schedule", type=Path, help=f"{','.join(SCHEDULE_COLUMNS)}; needed for bowl reports"
    )
    parser.add_argument(
        "--positions", type=Path, help=f"a copy of {REVIEW_FILE} with positions filled in"
    )
    parser.add_argument(
        "--output-dir", type=Path, required=True, help="a folder outside any git repository"
    )
    parser.add_argument("--season", type=int, default=DEFAULT_SEASON)
    parser.add_argument(
        "--skip-page",
        action="append",
        default=[],
        metavar="SHA:PAGE",
        help="ignore one page; at least 8 characters of the PDF's SHA-256",
    )
    parser.add_argument("--lit-bin", help="LiteParse command; default: lit on PATH")
    parser.add_argument("--ocr-backend", choices=("ocria-nano", "none"), default="ocria-nano")
    parser.add_argument("--fallback", choices=("auto", "off"), default="auto")
    parser.add_argument("--ollama-url", default=DEFAULT_OLLAMA_URL)
    parser.add_argument("--ollama-model", default=DEFAULT_OLLAMA_MODEL)
    return parser


def _load_pdfs(paths: list[Path], season: int) -> dict[str, Path]:
    """SHA-256 to path. Identical files are kept once."""
    first, last = season_bounds(season)
    pdfs: dict[str, Path] = {}
    for path in paths:
        content = path.read_bytes()
        if not content.startswith(b"%PDF-"):
            raise RunError(f"{path.name} is not a PDF")
        named = FILE_DATE_RE.match(path.name)
        if named and not first.isoformat() <= named[1] <= last.isoformat():
            raise RunError(f"{path.name} is not from the {season} season; check --season")
        pdfs.setdefault(hashlib.sha256(content).hexdigest(), path)
    return pdfs


def _skipped_pages(values: list[str], shas: Iterable[str]) -> dict[str, set[int]]:
    skipped: dict[str, set[int]] = defaultdict(set)
    for value in values:
        match = SKIP_RE.fullmatch(value.lower())
        found = [sha for sha in shas if match and sha.startswith(match["sha"])]
        if len(found) != 1:
            raise RunError(f"--skip-page {value} must be SHA:PAGE for one of the given PDFs")
        skipped[found[0]].add(int(match["page"]))
    return skipped


def run(args: argparse.Namespace) -> int:
    lit_bin = args.lit_bin or shutil.which("lit")
    if not lit_bin:
        raise RunError(
            "LiteParse was not found. Install it outside this repository and pass --lit-bin"
        )
    pdfs = _load_pdfs(args.pdfs, args.season)
    skipped = _skipped_pages(args.skip_page, list(pdfs))
    roster = load_roster(args.roster, args.season)
    schedule = load_schedule(args.schedule, args.season) if args.schedule else None
    positions = load_positions(args.positions) if args.positions else {}
    fallback = None
    if args.fallback == "auto":
        fallback = Fallback(args.ollama_url, args.ollama_model, lit_bin)

    pages: list[Page] = []
    for sha256, pdf in pdfs.items():
        pages += read_pdf(
            pdf,
            sha256,
            args.season,
            lit_bin=lit_bin,
            ocr_backend=args.ocr_backend,
            fallback=fallback,
            skip=frozenset(skipped.get(sha256, ())),
        )
    review = settle(pages, roster, schedule, positions)
    rows = reconcile(pages)
    write_outputs(args.output_dir, args.season, rows, review, pages)
    print(summarize(pages, rows, review))
    return 3 if any(page.problems for page in pages) else 0


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    if not 2014 <= args.season < 2100:
        parser.error("--season must be 2014 or later and before 2100")
    if _inside_git(args.output_dir):
        parser.error("--output-dir is inside a git repository; the output names students")
    if args.positions and args.positions.resolve() == (args.output_dir / REVIEW_FILE).resolve():
        parser.error(f"--positions would be overwritten; copy {REVIEW_FILE} to another name first")
    if urlsplit(args.ollama_url).hostname not in LOCAL_HOSTS:
        parser.error("--ollama-url must be on this machine; pages name students")
    try:
        return run(args)
    except (RunError, OSError, UnicodeDecodeError, csv.Error) as exc:
        print(json.dumps({"error": str(exc)}), file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
