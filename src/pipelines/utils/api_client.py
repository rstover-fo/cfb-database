"""HTTP client for CFBD API with retry and rate limiting."""

import logging
import random
import threading
import time
from datetime import UTC, datetime
from typing import Any

import dlt
import httpx

from . import http_retries

logger = logging.getLogger(__name__)

# Consecutive HTTP 429 responses before the run is abandoned.
#
# Burst throttling clears in ~10 minutes and affects a handful of calls; an
# exhausted monthly quota 429s everything until the quota resets. Once this many
# responses in a row have been refused without one success, the second
# explanation is the only one left and every further minute is wasted CI time.
#
# Must stay comfortably ABOVE the dlt extract worker pool (.dlt/config.toml sets
# workers = 5). The counter is shared across the run, so N workers each taking a
# single transient 429 at the same instant contribute N at once: a threshold of
# 5 against a 5-worker pool could be reached by one simultaneous blip that every
# worker would have recovered from on retry, aborting a healthy run. 10 is
# double the pool, so it needs sustained refusal rather than one bad moment.
#
# Read the other way: a fully rate-limited request contributes MAX_RETRIES + 1
# = 4, so 10 is ~2.5 exhausted requests. Against a spent quota the daily load
# aborts around six minutes in rather than grinding through every source.
#
# Deliberately NOT a multiple of MAX_RETRIES + 1. At an exact multiple the
# threshold is only ever crossed on a request's FINAL attempt, where the
# out-of-retries branch raises first, so the mid-request abort below could never
# fire and a doomed request would always sleep out its whole budget.
#
# The trade-off is deliberate and worth stating: CFBD burst-blocks for ~10
# minutes at a time, and a burst long enough to cross this threshold with no
# successes in between WILL fail the run. That is the cheaper error for an
# idempotent job that retries tomorrow and opens an issue when it fails -- the
# alternative, historically, was a three-hour run that exhausted the quota.
RATE_LIMIT_CIRCUIT_THRESHOLD = 10


class RateLimitExhausted(Exception):
    """A request was rate-limited on every attempt.

    Raised instead of returning an empty result, because to a dlt resource
    ``[]`` is indistinguishable from "this game genuinely has no rows" -- the
    pipeline would record the absence as fact and move on. A 2026-07-25 daily
    load spent three hours doing exactly that against ``/plays/stats`` before
    the job timed out.
    """


class RateLimitCircuitOpen(Exception):
    """Too many consecutive requests were rate-limited; the sweep gave up.

    Distinct from RateLimitExhausted: that one means a single request failed,
    this means the API is refusing everything and continuing cannot help. A
    monthly-quota exhaustion produces an unbroken run of 429s, and the only
    useful response is to stop immediately rather than grind at one request
    per minute until the CI job is killed.

    **Terminal once open, by design.** The breaker never reopens on its own:
    every subsequent ``get`` raises without issuing a request, so the failure
    cannot be reset by a request that is never made. That is the intent -- the
    point is to end a doomed sweep. Call ``reset_rate_limit_circuit()`` to
    clear it deliberately if a caller genuinely wants to retry in-process.
    """


class RateLimitBreaker:
    """Consecutive-429 counter shared by every client in a pipeline run.

    Process-wide rather than per-client, and that distinction is the whole
    point. Sources call ``get_client()`` per resource function -- 60+ call
    sites -- and ``load_season.py`` moves to the next source when one fails.
    Nothing catches RateLimitExhausted while keeping its client alive:
    ``play_stats_resource`` catches only ``httpx.HTTPStatusError`` (to skip
    400s), so the first exhaustion unwinds the loop and its ``finally`` closes
    the client.

    Held on the instance, the counter therefore tops out at **1** and a
    threshold of 5 can never be reached -- the breaker would be unreachable
    code. Sharing one counter across the run is what makes it fire at all: N
    sources each burning a full retry budget against a spent quota is exactly
    the wasted-CI case it exists to stop.

    **Counted per 429 response, not per exhausted request.** Sharing the
    counter was necessary but not sufficient: while each increment cost a whole
    retry budget, reaching 5 took 20 API calls and 15 minutes, and a run with
    only 4 active sources could never reach it. The 2026-07-26 daily load
    proved it -- 12 minutes of sleeping against a spent quota, final count 4,
    breaker never opened. Counting responses makes the threshold mean what it
    says.

    Locked because dlt runs sources on a worker pool, so increments and resets
    genuinely race.
    """

    def __init__(self, threshold: int = RATE_LIMIT_CIRCUIT_THRESHOLD):
        self._threshold = threshold
        self._consecutive = 0
        self._lock = threading.Lock()

    @property
    def consecutive(self) -> int:
        with self._lock:
            return self._consecutive

    @property
    def threshold(self) -> int:
        return self._threshold

    def record_success(self) -> None:
        """Clear the count. Any success anywhere means the API is answering."""
        with self._lock:
            self._consecutive = 0

    def record_rate_limited(self) -> int:
        """Count one 429 RESPONSE.

        Counted per response, not per fully-exhausted request, and the unit is
        the whole point. Counting exhausted requests made each increment cost a
        full retry budget -- 4 API calls and 3 minutes of sleep -- so the
        threshold of 5 needed 20 wasted calls and 15 minutes before it could
        fire. An off-season run only has ~4 active sources, so it could not
        fire at all: the 2026-07-26 daily load spent 12 minutes retrying a
        spent quota and finished at a count of 4, one short, having never
        opened the breaker it was built to trigger.
        """
        with self._lock:
            self._consecutive += 1
            return self._consecutive

    def is_open(self) -> bool:
        with self._lock:
            return self._consecutive >= self._threshold

    def reset(self) -> None:
        with self._lock:
            self._consecutive = 0


# Both rate-limit failures, for callers with a broad ``except Exception`` that
# must not swallow them. A source that treats a 429 like "this week has no
# games" reproduces exactly the silent-partial-data bug these exceptions were
# added to prevent, so such handlers re-raise on this tuple first.
RATE_LIMIT_ERRORS = (RateLimitExhausted, RateLimitCircuitOpen)

# The run-wide breaker. Every CFBDClient shares it unless one is injected.
_SHARED_BREAKER = RateLimitBreaker()


def reset_rate_limit_circuit() -> None:
    """Clear the run-wide breaker so new requests are issued again.

    The breaker is deliberately terminal (see RateLimitCircuitOpen): it ends a
    doomed sweep. This is the explicit escape hatch -- e.g. a caller that has
    waited out a quota reset, or a test isolating itself from a prior run.
    """
    _SHARED_BREAKER.reset()
    _CONTROL_BREAKER.reset()


_CONTROL_BREAKER = RateLimitBreaker()


class CFBDClient:
    """HTTP client for College Football Data API.

    Handles authentication, retries, and rate limiting.
    """

    BASE_URL = "https://api.collegefootballdata.com"
    DEFAULT_TIMEOUT = 30.0

    # Rate-limit (429) retry budget. Deliberately small and SEPARATE from the
    # transient budget below: against a spent monthly quota every extra
    # attempt is pure waste, and the circuit-breaker arithmetic (threshold
    # comments above, tests) is calibrated to MAX_RETRIES + 1 = 4 responses
    # per fully-rate-limited request. Do not grow this alongside the
    # transient budget.
    MAX_RETRIES = 3

    # Waits between those 429 attempts when the server did not send a usable
    # Retry-After, and the floor after a read timeout (Daily runs #117 and
    # #118). One client serves every endpoint: /metrics/wp recovered because
    # CFBD sent Retry-After: 10, while /stats/player/success/game sent
    # Retry-After: 1 right after two read timeouts and the 1s waits never
    # cleared the limit. Geometric ×3; the next step would be 90s, which is
    # not a fourth sleep -- a fourth retry would make the attempt count a
    # divisor of RATE_LIMIT_CIRCUIT_THRESHOLD and the mid-request abort above
    # could never fire. Jitter stays near the base so the schedule is still
    # recognizable in the log.
    RATE_LIMIT_BACKOFF_SECONDS = (5.0, 15.0, 45.0)
    RATE_LIMIT_JITTER = (0.8, 1.2)

    # Transient-fault budget: 5xx responses and connect/read timeouts.
    # Exponential backoff summing to ~120s plus request time, sized to bridge
    # a minute-plus CFBD-wide outage. Two incidents sized it: daily run
    # 33418953608 (2026-08-31) hit a ~90s API-wide 502 window (17:20:31-
    # 17:22:01) that the old 3-retry/1-2-3s budget (~6s of backoff) could not
    # cross -- four sources died while `games`, whose next attempt landed at
    # outage-end, succeeded -- and backfill run 33347718722 lost
    # advanced_team_stats/2014 to three ~31s read-timeout retries.
    #
    # The first fix (2/4/8/16/30s, ~60s total) still had a gap: attempts land
    # at elapsed ~0/2/6/14/30/60s, so a request whose FIRST attempt lands at
    # the start of a ~90s outage spends its entire budget inside the window --
    # the final attempt at ~60s still 502s and the source dies. That schedule
    # only bridged the outage for favorably-phased requests. Adding a sixth
    # 60s step (elapsed ~0/2/6/14/30/60/120s) clears a ~90s outage even in the
    # worst case, where the first attempt lands exactly at the outage's start.
    TRANSIENT_BACKOFF_SECONDS = (2.0, 4.0, 8.0, 16.0, 30.0, 60.0)
    TRANSIENT_MAX_RETRIES = len(TRANSIENT_BACKOFF_SECONDS)  # 6 retries, 7 total attempts

    RATE_LIMIT_CIRCUIT_THRESHOLD = RATE_LIMIT_CIRCUIT_THRESHOLD

    # Season-total endpoints CFBD computes across a whole season at request time.
    # Daily run 39253582408 (2026-10-19): /passing/players/season for 2026
    # read-timed-out on all 7 attempts at the global 30s read budget while
    # /rushing/players/season answered in ~4s -- a slow upstream endpoint, not
    # a client bug. Only the read timeout is raised here; connect and the
    # global DEFAULT_TIMEOUT stay at 30s so week-grain and per-game fan-out
    # are unchanged.
    SEASON_AGGREGATE_READ_TIMEOUT = 120.0
    SEASON_AGGREGATE_ENDPOINTS = frozenset(
        {
            "/passing/players/season",
            "/passing/teams/season",
            "/rushing/players/season",
            "/rushing/teams/season",
            "/stats/season",
            "/stats/player/season",
            "/stats/season/advanced",
            "/stats/player/success",
            "/player/usage",
            "/player/returning",
            "/ppa/teams",
            "/ppa/players/season",
            "/wepa/team/season",
            "/wepa/players/passing",
            "/wepa/players/rushing",
            "/wepa/players/kicking",
        }
    )

    # Upper bound on a server-supplied Retry-After. Without it a hostile or
    # mistaken header could park the pipeline for hours inside one sleep.
    MAX_RETRY_AFTER_SECONDS = http_retries.MAX_RETRY_AFTER_SECONDS

    def __init__(self, api_key: str | None = None, breaker: RateLimitBreaker | None = None):
        """Initialize the client.

        Args:
            api_key: CFBD API key. If not provided, reads from dlt secrets.
            breaker: Rate-limit circuit breaker. Defaults to the run-wide one
                shared by every client, which is what makes the threshold
                reachable (see RateLimitBreaker). Inject a private instance to
                isolate a caller -- or a test -- from the rest of the run.
        """
        if api_key is None:
            api_key = dlt.secrets.get("sources.cfbd.api_key")
            if not api_key:
                raise ValueError(
                    "CFBD API key not found. Set sources.cfbd.api_key in .dlt/secrets.toml"
                )

        self._api_key = api_key
        self._breaker = breaker if breaker is not None else _SHARED_BREAKER
        self._client = httpx.Client(
            base_url=self.BASE_URL,
            headers={
                "Authorization": f"Bearer {api_key}",
                "Accept": "application/json",
            },
            timeout=self.DEFAULT_TIMEOUT,
        )

    @property
    def _consecutive_rate_limited(self) -> int:
        """Read-through to the breaker this client uses."""
        return self._breaker.consecutive

    def reset_rate_limit_circuit(self) -> None:
        """Clear this client's breaker so it can issue requests again.

        Resets the run-wide breaker unless a private one was injected, since
        that is the one blocking every client in the run. Also clears the shared
        control breaker used by durable reconciliation requests.
        """
        self._breaker.reset()
        _CONTROL_BREAKER.reset()

    @staticmethod
    def _http_date_delay(text: str, now: datetime | None = None) -> int | None:
        """Seconds until an HTTP-date ``Retry-After``, or None if not a date.

        Never negative: a date already in the past means "retry now".
        """
        reference = now if now is not None else datetime.now(UTC)
        return http_retries.http_date_delay(text, now=reference)

    @classmethod
    def _parse_retry_after(cls, raw: str | None, now: datetime | None = None) -> int:
        """Seconds to wait from a ``Retry-After`` header, clamped and defensive.

        RFC 9110 permits either a delay in seconds or an HTTP-date, and servers
        do send both -- plus, in practice, occasional nonsense. A bare
        ``int(raw)`` raises ValueError from inside the 429 handler, which
        escapes as an unrelated crash and loses the rate-limit context
        entirely, and treating a valid HTTP-date as the 60s default retries
        before the server said to -- which can exhaust a small retry budget on
        a request that waiting would have satisfied. So: seconds first, then
        HTTP-date relative to now, then the default.

        Clamped to MAX_RETRY_AFTER_SECONDS either way, so a distant date or a
        hostile value cannot park the pipeline inside a single sleep.
        """
        reference = now if now is not None else datetime.now(UTC)
        return http_retries.parse_retry_after(
            raw,
            default_seconds=http_retries.DEFAULT_RETRY_AFTER_SECONDS,
            max_seconds=cls.MAX_RETRY_AFTER_SECONDS,
            now=reference,
        )

    @classmethod
    def _explicit_retry_after(cls, raw: str | None, now: datetime | None = None) -> int | None:
        """Seconds from a usable ``Retry-After``, or None if the server gave none.

        Missing, blank, malformed, and negative values are not a delay the
        server asked for -- callers use ``_rate_limit_delay``'s backoff then,
        not the 60s parser default. A numeric delay or an HTTP-date is
        clamped the same way as ``_parse_retry_after``.
        """
        if raw is None:
            return None
        text = str(raw).strip()
        if not text:
            return None
        try:
            seconds = int(text)
        except (TypeError, ValueError):
            seconds = cls._http_date_delay(text, now=now)
            if seconds is None:
                return None
        else:
            if seconds < 0:
                return None
        return min(seconds, cls.MAX_RETRY_AFTER_SECONDS)

    @classmethod
    def _rate_limit_delay(
        cls,
        attempt: int,
        retry_after_header: str | None,
        *,
        after_read_timeout: bool,
        now: datetime | None = None,
    ) -> float:
        """Seconds to wait before the next 429 attempt.

        A usable Retry-After is the wait, unless this same request already
        read-timed-out: a 1s header right after those timeouts just hammers
        the endpoint, so the wait is at least the backoff step and still at
        least the header (a 90s header is not shortened). No usable header
        means the backoff step alone, with jitter.
        """
        explicit = cls._explicit_retry_after(retry_after_header, now=now)
        if explicit is not None and not after_read_timeout:
            return float(explicit)
        index = min(max(attempt, 0), len(cls.RATE_LIMIT_BACKOFF_SECONDS) - 1)
        base = cls.RATE_LIMIT_BACKOFF_SECONDS[index]
        low, high = cls.RATE_LIMIT_JITTER
        delay = base * random.uniform(low, high)
        if explicit is not None:
            return max(float(explicit), delay)
        return delay

    @classmethod
    def _request_timeout(cls, endpoint: str) -> httpx.Timeout | None:
        if endpoint in cls.SEASON_AGGREGATE_ENDPOINTS:
            return httpx.Timeout(cls.DEFAULT_TIMEOUT, read=cls.SEASON_AGGREGATE_READ_TIMEOUT)
        return None

    def _get_with_endpoint_timeout(self, endpoint: str, params: dict | None):
        timeout = self._request_timeout(endpoint)
        if timeout is None:
            return self._client.get(endpoint, params=params)
        return self._client.get(endpoint, params=params, timeout=timeout)

    def _send_attempt(
        self, endpoint: str, params: dict | None, retry: int, expected_empty: bool = False
    ):
        from .quota_admission import transport_operation

        operation = transport_operation()
        if operation is None:
            return self._get_with_endpoint_timeout(endpoint, params)
        # Serialize admission through result recording within one invocation.
        # Another extraction thread cannot send after a failed accounting write.
        with operation.transport_lock:
            attempt_id = operation.reserve(endpoint, retry, params)
            operation.dispatch(attempt_id)
            try:
                response = self._get_with_endpoint_timeout(endpoint, params)
            except httpx.RequestError:
                operation.result(attempt_id, "transport_error", None, "request_error")
                raise
            except BaseException:
                operation.result(attempt_id, "unknown", None, "response_unobserved")
                raise
            status = response.status_code
            state = "succeeded" if 200 <= status < 300 else "http_error"
            if state == "succeeded" and expected_empty:
                # Only a caller with an explicit empty-response contract may
                # classify no-data. Invalid JSON is still a received 2xx;
                # get() will surface its decoding error after recording it.
                # A 204/blank body counts as no-data here for the same
                # reason get() parses it as [].
                try:
                    if status == 204 or not response.text.strip() or response.json() == []:
                        state = "expected_no_data"
                except ValueError:
                    pass
            operation.result(
                attempt_id,
                state,
                status,
                None if 200 <= status < 300 else "http_error",
            )
            return response

    def get(
        self,
        endpoint: str,
        params: dict[str, Any] | None = None,
        retries: int = MAX_RETRIES,
        *,
        expected_empty: bool = False,
        transient_retries: int | None = None,
    ) -> list[dict]:
        """Make a GET request to the API.

        Two retry budgets, deliberately separate:

        - **429 rate limits**: ``retries`` + 1 attempts, sleeping between
          them and feeding the circuit breaker. The sleep is the server's
          ``Retry-After`` when that header is usable. Otherwise, and whenever
          this request has already read-timed-out, it is
          ``RATE_LIMIT_BACKOFF_SECONDS`` with jitter (5/15/45s), never shorter
          than a usable header. Kept small -- against a spent quota, extra
          attempts are pure waste.
        - **Transient faults** (5xx responses, connect/read timeouts):
          ``TRANSIENT_MAX_RETRIES`` retries with ``TRANSIENT_BACKOFF_SECONDS``
          exponential backoff (2/4/8/16/30/60s, ~120s total plus request
          time), sized to bridge a minute-plus CFBD-wide outage. The final
          attempt fails from inside the guarded loop -- there is no extra
          unguarded attempt after the budget is spent.

        Anything else (4xx included) raises immediately, with no retry.

        Args:
            endpoint: API endpoint path (e.g., "/teams")
            params: Query parameters
            retries: Number of retries on 429 rate-limited responses.
                Transient faults use the separate TRANSIENT_MAX_RETRIES
                budget regardless of this value.
            expected_empty: Caller confirms an empty JSON list is expected no-data.
                Durable admission records that terminal classification before
                returning the response. Other payloads remain transport successes.
            transient_retries: Lowers the transient-fault budget for a call
                that must not delay its caller. None keeps
                TRANSIENT_MAX_RETRIES.

        Returns:
            JSON response as a list of dicts

        Raises:
            RateLimitCircuitOpen: too many consecutive requests were fully
                rate-limited -- the quota is almost certainly exhausted and
                the sweep stops immediately.
            RateLimitExhausted: this request was rate-limited on every attempt.
                Deliberately raised rather than returning ``[]``, which the
                caller cannot distinguish from a genuinely empty result.
            httpx.HTTPStatusError: a non-429 HTTP error (5xx only after the
                transient budget is exhausted).
            httpx.RequestError: a network fault (connect/read timeout, etc.)
                that outlasted the transient budget.
        """
        from .quota_admission import transport_operation

        operation = transport_operation()
        breaker = (
            _CONTROL_BREAKER
            if operation is not None and endpoint in {"/info", "/info/usage"}
            else self._breaker
        )
        if breaker.is_open():
            if operation is not None:
                operation.note_transport_failure("failed")
            raise RateLimitCircuitOpen(
                f"{breaker.consecutive} consecutive HTTP 429 response(s) "
                f"before {endpoint}. The API is refusing everything -- "
                "most likely the monthly quota is spent. Stopping instead of retrying; "
                "further requests cannot succeed until the quota resets."
            )

        # Per-class attempt counters. A `while True` with separate counters
        # rather than one shared `for` loop: the budgets differ (429 vs
        # transient), and a shared counter let one class silently eat the
        # other's attempts. The loop can only be left by `return` or `raise`,
        # so the empty-result bug this method was rewritten to remove cannot
        # be reintroduced by a stray `continue`.
        transient_limit = self.TRANSIENT_MAX_RETRIES
        if transient_retries is not None:
            transient_limit = min(transient_retries, transient_limit)
        attempt = 0  # 429 responses retried so far
        transient_failures = 0  # 5xx / network failures retried so far
        # Daily runs #117/#118: two read timeouts, then Retry-After: 1. The
        # flag stays set for the rest of this call so the 429 waits that
        # follow use the backoff floor instead of hammering at 1s.
        saw_read_timeout = False
        while True:
            try:
                response = self._send_attempt(
                    endpoint, params, attempt + transient_failures, expected_empty
                )
                response.raise_for_status()
                # Any success clears the breaker: a transient burst block that
                # resolves must not accumulate toward the quota threshold.
                breaker.record_success()
                if response.status_code == 204 or not response.text.strip():
                    # HTTP "no content" (run 40552220540, Historical Refresh
                    # #60): /game/box/advanced answered 204 for game
                    # 401838337 and response.json() raised JSONDecodeError,
                    # which crashed the drain on its first game. An empty or
                    # whitespace body on a 2xx IS the server's no-data
                    # answer, and every caller already treats [] as expected
                    # no-data. A malformed NON-empty body still raises the
                    # decode error below.
                    return []
                return response.json()
            except httpx.HTTPStatusError as e:
                if e.response.status_code == 429:  # Rate limited
                    delay = self._rate_limit_delay(
                        attempt,
                        e.response.headers.get("Retry-After"),
                        after_read_timeout=saw_read_timeout,
                    )
                    # Every 429 counts, including the ones we are about to
                    # retry. See RateLimitBreaker.record_rate_limited.
                    consecutive = breaker.record_rate_limited()
                    if attempt >= retries:
                        # Out of attempts. Fail loudly -- falling through to an
                        # empty list here would tell the caller this endpoint
                        # has no data.
                        if operation is not None:
                            operation.note_transport_failure("failed")
                        raise RateLimitExhausted(
                            f"Rate limited on all {retries + 1} attempt(s) for {endpoint} "
                            f"(params={params}). Consecutive rate-limited responses: "
                            f"{consecutive}."
                        ) from e
                    if breaker.is_open():
                        # Checked BEFORE sleeping, not just at the top of get().
                        # Sleeping out a retry budget we already know is doomed
                        # is the exact waste the breaker exists to prevent, and
                        # the top-of-method guard alone cannot stop it because
                        # a single request can burn its whole budget without
                        # ever re-entering get().
                        if operation is not None:
                            operation.note_transport_failure("failed")
                        raise RateLimitCircuitOpen(
                            f"{consecutive} consecutive HTTP 429 response(s), most recently "
                            f"{endpoint}. The API is refusing everything -- most likely the "
                            "monthly quota is spent. Stopping instead of sleeping "
                            f"{delay:.0f}s for a retry that cannot succeed."
                        ) from e
                    logger.warning(
                        f"Rate limited on {endpoint}. Waiting {delay:.0f}s "
                        f"(attempt {attempt + 1}/{retries + 1})..."
                    )
                    attempt += 1
                    time.sleep(delay)
                    continue
                elif e.response.status_code >= 500 and transient_failures < transient_limit:
                    delay = self.TRANSIENT_BACKOFF_SECONDS[transient_failures]
                    transient_failures += 1
                    logger.warning(
                        f"Server error {e.response.status_code}. "
                        f"Retry {transient_failures}/{transient_limit} in {delay:.0f}s"
                    )
                    time.sleep(delay)
                    continue
                if operation is not None:
                    if e.response.status_code in {401, 403}:
                        operation.note_transport_failure("failed")
                    elif e.response.status_code >= 500 and operation.outcome != "failed":
                        # Some source adapters deliberately retain a miss and
                        # continue after exhausted transient failures.
                        operation.note_transport_failure("partial")
                # Non-retryable (4xx) or a 5xx past the transient budget: the
                # final attempt fails HERE, inside the guarded loop.
                raise
            except httpx.RequestError as e:
                if isinstance(e, httpx.ReadTimeout):
                    saw_read_timeout = True
                if transient_failures < transient_limit:
                    delay = self.TRANSIENT_BACKOFF_SECONDS[transient_failures]
                    transient_failures += 1
                    logger.warning(
                        f"Request failed: {e}. "
                        f"Retry {transient_failures}/{transient_limit} in {delay:.0f}s"
                    )
                    time.sleep(delay)
                    continue
                if operation is not None and operation.outcome != "failed":
                    operation.note_transport_failure("partial")
                raise

    def close(self):
        """Close the HTTP client."""
        self._client.close()

    def __enter__(self):
        return self

    def __exit__(self, *args):
        self.close()


def get_client() -> CFBDClient:
    """Get a configured CFBD client.

    Returns:
        Configured CFBDClient instance
    """
    return CFBDClient()
