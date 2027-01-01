"""Append-only history of the transfer portal (migration 087).

recruiting.transfer_portal keeps only the latest value of each row and never
drops a row that leaves the feed. This records what each /player/portal response
changed against the last saved state, plus one row per recorded check, without
extra CFBD calls. Presence in a response always counts. Absence counts only when
the response looks complete.
"""

import hashlib
import json
import logging
import unicodedata
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from decimal import Decimal, InvalidOperation

import psycopg2
from psycopg2.extensions import TRANSACTION_STATUS_IDLE
from psycopg2.extras import Json, execute_values

from .load_ledger import get_db_url

logger = logging.getLogger(__name__)

FIRST_RECORDED_SEASON = 2027
HASH_VERSION = 1
ADVISORY_LOCK_CLASS = 1_347_375_700  # second lock key is the season
LOCK_TIMEOUT = "30s"
STATEMENT_TIMEOUT = "120s"

# tracked field -> CFBD response field
PROVIDER_FIELDS = {
    "first_name": "firstName",
    "last_name": "lastName",
    "origin": "origin",
    "position": "position",
    "destination": "destination",
    "transfer_date": "transferDate",
    "rating": "rating",
    "stars": "stars",
    "eligibility": "eligibility",
}
TRACKED_FIELDS = tuple(PROVIDER_FIELDS)
_NAME_FIELDS = ("first_name", "last_name")
_TEXT_FIELDS = ("first_name", "last_name", "origin", "position", "destination", "eligibility")
_CHANGE_TYPES = ("baseline", "entered", "changed", "returned", "removed")

INVALID_SAMPLE_SIZE = 5
MIN_SUSPICIOUS_ABSENCES = 25
MASS_ABSENCE_SHARE = 0.05
UNUSABLE_ABSENCE_SHARE = 0.50
# rule -> (counted absences, elapsed time) needed to record a removal
REMOVAL_CONFIRMATION = {
    "standard": (2, timedelta(hours=20)),
    "mass": (3, timedelta(hours=68)),
}


@dataclass(frozen=True)
class PortalResponse:
    season: int
    fetched_at: datetime
    rows: object  # a list, unless CFBD returned something else


@dataclass(frozen=True)
class PortalEntry:
    key: str
    values: dict
    entry_hash: str
    colliding: tuple[dict, ...] | None


@dataclass(frozen=True)
class KnownEntry:
    entry: PortalEntry
    version: int
    removed: bool


@dataclass(frozen=True)
class PendingAbsence:
    since: datetime
    checks: int


@dataclass(frozen=True)
class PortalChange:
    change_type: str
    entry: PortalEntry
    version: int
    changed_fields: tuple[str, ...] = ()
    absent_since: datetime | None = None


@dataclass(frozen=True)
class CheckPlan:
    response_rows: int
    invalid_rows: int
    distinct_entries: int
    known_entries: int
    absent_entries: int
    absence_rule: str
    pending: dict[str, PendingAbsence]
    changes: tuple[PortalChange, ...]


@dataclass(frozen=True)
class CheckResult:
    season: int
    status: str  # "recorded" | "stale" | "not_installed"
    plan: CheckPlan | None = None


class PortalShapeError(ValueError):
    """The response no longer looks like the portal feed; nothing is recorded."""


class PortalResponseCollector:
    """Keeps each portal response as it arrives, for recording after the load."""

    def __init__(self) -> None:
        self.responses: list[PortalResponse] = []

    def __call__(self, season: int, rows: list[dict]) -> None:
        # A non-list is kept as it is, so that recording it fails instead of the
        # check going missing. Raising here would stop the dlt extraction.
        if isinstance(rows, list):
            rows = [dict(row) if isinstance(row, Mapping) else row for row in rows]
        self.responses.append(PortalResponse(season, datetime.now(UTC), rows))


def _canonical_json(value) -> str:
    return json.dumps(value, sort_keys=True, ensure_ascii=False, separators=(",", ":"))


def _sha256(value) -> str:
    return hashlib.sha256(_canonical_json(value).encode("utf-8")).hexdigest()


def _text(value, field: str) -> str | None:
    if value is None:
        return None
    if not isinstance(value, str):
        raise ValueError(f"{field} must be text")
    if "\x00" in value:
        raise ValueError(f"{field} must not contain a NUL character")
    return value.strip() or None


def _is_blank(value) -> bool:
    return value is None or (isinstance(value, str) and not value.strip())


def _timestamp(value) -> datetime | None:
    if _is_blank(value):
        return None
    if not isinstance(value, str):
        raise ValueError("transfer_date must be text")
    try:
        parsed = datetime.fromisoformat(value.strip())
    except ValueError as exc:
        # The parser's message quotes the value, and invalid-row reasons are logged.
        raise ValueError("transfer_date is not an ISO date") from exc
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=UTC)
    return parsed.astimezone(UTC)


def _number(value, field: str) -> Decimal | None:
    if _is_blank(value):
        return None
    if isinstance(value, bool):
        raise ValueError(f"{field} must be a number")
    try:
        number = Decimal(str(value))
    except InvalidOperation as exc:
        raise ValueError(f"{field} must be a number") from exc
    if not number.is_finite():
        raise ValueError(f"{field} must be finite")
    return number


def _whole_number(value, field: str) -> int | None:
    number = _number(value, field)
    if number is None:
        return None
    if number != number.to_integral_value():
        raise ValueError(f"{field} must be a whole number")
    return int(number)


def canonical_values(row) -> dict:
    """Typed tracked values of one response row; ValueError if it is unusable."""
    values = {field: _text(row.get(PROVIDER_FIELDS[field]), field) for field in _TEXT_FIELDS}
    values["transfer_date"] = _timestamp(row.get(PROVIDER_FIELDS["transfer_date"]))
    values["rating"] = _number(row.get(PROVIDER_FIELDS["rating"]), "rating")
    values["stars"] = _whole_number(row.get(PROVIDER_FIELDS["stars"]), "stars")
    if any(values[field] is None for field in _NAME_FIELDS):
        raise ValueError("first and last name are required")
    return {field: values[field] for field in TRACKED_FIELDS}


def json_values(values: dict) -> dict:
    """JSON-safe copy of canonical values."""
    copied = dict(values)
    if copied["transfer_date"] is not None:
        copied["transfer_date"] = copied["transfer_date"].isoformat()
    if copied["rating"] is not None:
        copied["rating"] = format(copied["rating"].normalize(), "f")
    return copied


def _normalize_key_part(value: str | None) -> str:
    return " ".join(unicodedata.normalize("NFKC", value or "").casefold().split())


def entry_key(values: dict) -> str:
    """Identity of an entry within a season: normalized first, last and origin."""
    return _sha256(
        [_normalize_key_part(values[field]) for field in ("first_name", "last_name", "origin")]
    )


def hash_entries(members: list[dict]) -> str:
    """Hash of the json_values dicts behind one key (more than one if they collide)."""
    return _sha256({"v": HASH_VERSION, "entries": sorted(members, key=_canonical_json)})


def _shown_order(values: dict) -> tuple:
    date = values["transfer_date"]
    return (
        date is not None,
        date or datetime.min.replace(tzinfo=UTC),
        _canonical_json(json_values(values)),
    )


def build_entries(rows: list, season: int) -> tuple[dict[str, PortalEntry], int]:
    """Group response rows by key. Returns (entries, invalid row count)."""
    grouped: dict[str, dict[str, dict]] = {}
    invalid = 0
    sample: list[tuple[int, str]] = []  # (row index, reason); no row values
    for index, row in enumerate(rows):
        reason = None
        if not isinstance(row, Mapping):
            reason = "not an object"
        elif row.get("season") != season:
            reason = "season is not the requested year"
        else:
            try:
                values = canonical_values(row)
            except (ValueError, OverflowError) as exc:
                reason = str(exc)
        if reason is not None:
            invalid += 1
            if len(sample) < INVALID_SAMPLE_SIZE:
                sample.append((index, reason))
            continue
        grouped.setdefault(entry_key(values), {})[_canonical_json(json_values(values))] = values

    if invalid:
        logger.warning(
            "Transfer portal season=%s has %s invalid rows; first (index, reason): %s",
            season,
            invalid,
            sample,
        )

    entries = {}
    for key, distinct in grouped.items():
        members = [json_values(distinct[member]) for member in sorted(distinct)]
        entries[key] = PortalEntry(
            key=key,
            values=max(distinct.values(), key=_shown_order),
            entry_hash=hash_entries(members),
            colliding=tuple(members) if len(members) > 1 else None,
        )
    return entries, invalid


def absence_rule(*, distinct: int, invalid: int, absent: int, active: int) -> str:
    """How far this response's absences can be trusted."""
    many = absent > MIN_SUSPICIOUS_ABSENCES
    if distinct == 0 or invalid > 0 or (many and absent > active * UNUSABLE_ABSENCE_SHARE):
        return "not_counted"
    if many and absent > active * MASS_ABSENCE_SHARE:
        return "mass"
    return "standard"


def _differing_fields(entry: PortalEntry, previous: PortalEntry) -> tuple[str, ...]:
    fields = [field for field in TRACKED_FIELDS if entry.values[field] != previous.values[field]]
    if entry.colliding != previous.colliding:
        fields.append("colliding_entries")
    return tuple(fields)


def _check_shape(rows: list, active: dict[str, KnownEntry]) -> None:
    # A renamed CFBD field would otherwise be recorded as thousands of changes.
    for field in TRACKED_FIELDS:
        if field in _NAME_FIELDS:
            continue
        provider = PROVIDER_FIELDS[field]
        if any(isinstance(row, Mapping) and provider in row for row in rows):
            continue
        if any(known.entry.values[field] is not None for known in active.values()):
            raise PortalShapeError(f"Portal response has no {provider!r} field in any row")


def plan_check(
    response: PortalResponse,
    known: dict[str, KnownEntry],
    pending: dict[str, PendingAbsence],
) -> CheckPlan:
    """Compare one response with the saved state. Pure: writes nothing."""
    if not isinstance(response.rows, list):
        raise PortalShapeError(
            f"Portal response for {response.season} is not a list ({type(response.rows).__name__})"
        )
    entries, invalid = build_entries(response.rows, response.season)
    if response.rows and not entries:
        raise PortalShapeError(
            f"None of the {len(response.rows)} portal rows for {response.season} is valid"
        )
    active = {key: entry for key, entry in known.items() if not entry.removed}
    if response.rows:
        _check_shape(response.rows, active)

    absent = sorted(key for key in active if key not in entries)
    rule = absence_rule(
        distinct=len(entries), invalid=invalid, absent=len(absent), active=len(active)
    )

    changes = []
    for key in sorted(entries):
        entry = entries[key]
        previous = known.get(key)
        if previous is None:
            changes.append(PortalChange("entered" if known else "baseline", entry, 1))
        elif previous.removed:
            changes.append(
                PortalChange(
                    "returned",
                    entry,
                    previous.version + 1,
                    changed_fields=_differing_fields(entry, previous.entry),
                )
            )
        elif entry.entry_hash != previous.entry.entry_hash:
            fields = _differing_fields(entry, previous.entry)
            if fields:
                changes.append(
                    PortalChange("changed", entry, previous.version + 1, changed_fields=fields)
                )

    still_pending = {}
    for key in absent:
        existing = pending.get(key)
        if rule == "not_counted":
            if existing is not None:
                still_pending[key] = existing
            continue
        since = existing.since if existing else response.fetched_at
        checks = (existing.checks if existing else 0) + 1
        needed_checks, needed_time = REMOVAL_CONFIRMATION[rule]
        if checks >= needed_checks and response.fetched_at - since >= needed_time:
            previous = active[key]
            changes.append(
                PortalChange("removed", previous.entry, previous.version + 1, absent_since=since)
            )
        else:
            still_pending[key] = PendingAbsence(since, checks)

    return CheckPlan(
        response_rows=len(response.rows),
        invalid_rows=invalid,
        distinct_entries=len(entries),
        known_entries=len(known),
        absent_entries=len(absent),
        absence_rule=rule,
        pending=still_pending,
        changes=tuple(changes),
    )


def _change_counts(plan: CheckPlan) -> dict[str, int]:
    counts = dict.fromkeys(_CHANGE_TYPES, 0)
    for change in plan.changes:
        counts[change.change_type] += 1
    return counts


def _tables_installed(cur) -> bool:
    cur.execute(
        "SELECT to_regclass('recruiting.transfer_portal_checks'), "
        "to_regclass('recruiting.transfer_portal_changes')"
    )
    return all(cur.fetchone())


def _latest_check(cur, season: int) -> tuple[datetime | None, dict[str, PendingAbsence]]:
    cur.execute(
        "SELECT fetched_at, pending_absences FROM recruiting.transfer_portal_checks "
        "WHERE season = %s ORDER BY fetched_at DESC LIMIT 1",
        (season,),
    )
    row = cur.fetchone()
    if row is None:
        return None, {}
    fetched_at, pending = row
    return fetched_at, {
        key: PendingAbsence(datetime.fromisoformat(value["since"]), value["checks"])
        for key, value in pending.items()
    }


def _known_entries(cur, season: int) -> dict[str, KnownEntry]:
    columns = ", ".join(f'"{field}"' for field in TRACKED_FIELDS)
    cur.execute(
        "SELECT DISTINCT ON (entry_key) entry_key, entry_version, change_type, entry_hash, "
        f"colliding_entries, {columns} "
        "FROM recruiting.transfer_portal_changes "
        "WHERE season = %s ORDER BY entry_key, entry_version DESC",
        (season,),
    )
    known = {}
    for key, version, change_type, entry_hash, colliding, *tracked in cur.fetchall():
        values = dict(zip(TRACKED_FIELDS, tracked, strict=True))
        if values["transfer_date"] is not None:
            values["transfer_date"] = values["transfer_date"].astimezone(UTC)
        entry = PortalEntry(
            key=key,
            values=values,
            entry_hash=entry_hash,
            colliding=None if colliding is None else tuple(colliding),
        )
        known[key] = KnownEntry(entry=entry, version=version, removed=change_type == "removed")
    return known


def _insert_check(cur, response: PortalResponse, plan: CheckPlan) -> int:
    counts = _change_counts(plan)
    pending = {
        key: {"since": absence.since.isoformat(), "checks": absence.checks}
        for key, absence in plan.pending.items()
    }
    cur.execute(
        "INSERT INTO recruiting.transfer_portal_checks ("
        "season, fetched_at, absence_rule, response_rows, invalid_rows, distinct_entries, "
        "known_entries, absent_entries, baseline_count, entered_count, changed_count, "
        "returned_count, removed_count, pending_absences) "
        "VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s) "
        "RETURNING check_id",
        (
            response.season,
            response.fetched_at,
            plan.absence_rule,
            plan.response_rows,
            plan.invalid_rows,
            plan.distinct_entries,
            plan.known_entries,
            plan.absent_entries,
            counts["baseline"],
            counts["entered"],
            counts["changed"],
            counts["returned"],
            counts["removed"],
            Json(pending),
        ),
    )
    return cur.fetchone()[0]


def _insert_changes(cur, check_id: int, response: PortalResponse, plan: CheckPlan) -> None:
    if not plan.changes:
        return
    columns = (
        "check_id",
        "season",
        "entry_key",
        "entry_version",
        "change_type",
        "changed_fields",
        "observed_at",
        "absent_since",
        *TRACKED_FIELDS,
        "entry_hash",
        "colliding_entries",
    )
    rows = [
        (
            check_id,
            response.season,
            change.entry.key,
            change.version,
            change.change_type,
            list(change.changed_fields),
            response.fetched_at,
            change.absent_since,
            *(change.entry.values[field] for field in TRACKED_FIELDS),
            change.entry.entry_hash,
            None if change.entry.colliding is None else Json(list(change.entry.colliding)),
        )
        for change in plan.changes
    ]
    column_list = ", ".join(f'"{column}"' for column in columns)
    template = ", ".join("%s::text[]" if column == "changed_fields" else "%s" for column in columns)
    execute_values(
        cur,
        f"INSERT INTO recruiting.transfer_portal_changes ({column_list}) VALUES %s",
        rows,
        template=f"({template})",
    )


def _record_check(cur, response: PortalResponse) -> CheckResult:
    season = response.season
    cur.execute("SET LOCAL lock_timeout = %s", (LOCK_TIMEOUT,))
    cur.execute("SET LOCAL statement_timeout = %s", (STATEMENT_TIMEOUT,))
    cur.execute("SELECT pg_advisory_xact_lock(%s, %s)", (ADVISORY_LOCK_CLASS, season))
    if not _tables_installed(cur):
        logger.warning(
            "Transfer portal history tables are missing (migration 087 not applied); "
            "season %s not recorded",
            season,
        )
        return CheckResult(season, "not_installed")

    latest, pending = _latest_check(cur, season)
    if latest is not None and response.fetched_at <= latest:
        logger.warning(
            "Transfer portal response for %s fetched at %s is not newer than the last check "
            "(%s); skipped",
            season,
            response.fetched_at.isoformat(),
            latest.isoformat(),
        )
        return CheckResult(season, "stale")

    plan = plan_check(response, _known_entries(cur, season), pending)
    check_id = _insert_check(cur, response, plan)
    _insert_changes(cur, check_id, response, plan)

    counts = _change_counts(plan)
    unusual = plan.absence_rule != "standard" or plan.invalid_rows > 0
    logger.log(
        logging.WARNING if unusual else logging.INFO,
        "Transfer portal history season=%s rule=%s rows=%s invalid=%s distinct=%s known=%s "
        "absent=%s baseline=%s entered=%s changed=%s returned=%s removed=%s",
        season,
        plan.absence_rule,
        plan.response_rows,
        plan.invalid_rows,
        plan.distinct_entries,
        plan.known_entries,
        plan.absent_entries,
        *(counts[change_type] for change_type in _CHANGE_TYPES),
    )
    return CheckResult(season, "recorded", plan)


def record_portal_response(conn, response: PortalResponse) -> CheckResult:
    """Record one season's response in one transaction: all of it or nothing."""
    # With autocommit the lock and the SET LOCALs would not last, and a check row
    # could commit without its changes. A caller's open transaction is not ours.
    if conn.autocommit:
        raise RuntimeError("portal history recording requires autocommit=False")
    if conn.get_transaction_status() != TRANSACTION_STATUS_IDLE:
        raise RuntimeError("portal history recording requires an idle connection")
    try:
        with conn.cursor() as cur:
            result = _record_check(cur, response)
        conn.commit()
    except Exception:
        # A dropped connection makes rollback raise and hide the real error.
        if not conn.closed:
            conn.rollback()
        raise
    return result


def record_portal_responses(responses, db_url: str | None = None) -> list[CheckResult]:
    """Record responses for the seasons that have history. Connects only if any do.

    A season that fails does not stop the others. The first error is raised at
    the end, and nothing more is tried once the connection is closed.
    """
    recordable = [r for r in responses if r.season >= FIRST_RECORDED_SEASON]
    if not recordable:
        return []
    conn = psycopg2.connect(db_url or get_db_url())
    results = []
    first_error = None
    try:
        for response in recordable:
            try:
                results.append(record_portal_response(conn, response))
            except Exception as exc:
                logger.exception(
                    "Transfer portal history for season %s was not recorded", response.season
                )
                first_error = first_error or exc
                if conn.closed:
                    break
    finally:
        conn.close()
    if first_error is not None:
        raise first_error
    return results
