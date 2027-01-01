"""Log CFBD's own view of the remaining monthly quota at the start of a load.

Log-only. The local rate limiter's counter resets on every CI runner, so the
provider's `/info` is the only record of what is actually left. Nothing here
may fail or delay a load.
"""

import logging

from .api_client import CFBDClient, RateLimitBreaker
from .quota_admission import durable_quota_enabled

logger = logging.getLogger(__name__)


def log_provider_quota() -> None:
    """Log remaining calls, monthly limit and reset time from `/info`. Never raises."""
    try:
        if durable_quota_enabled():
            # There a denied reservation marks the whole invocation failed.
            logger.info("CFBD /info quota check skipped in durable quota mode")
            return
        # A private breaker, so a refused check cannot count against the load.
        client = CFBDClient(breaker=RateLimitBreaker())
        try:
            info = client.get("/info", retries=0, transient_retries=0)
        finally:
            client.close()
        # Only these fields: run logs are public.
        remaining = info.get("remainingCalls")
        limit = info.get("monthlyLimit")
        reset = info.get("resetAt")
        logger.info(
            "CFBD quota: remaining calls %s of %s, reset %s",
            "not reported" if remaining is None else remaining,
            "not reported" if limit is None else limit,
            "time not reported" if reset is None else reset,
        )
    except Exception as error:
        logger.warning("CFBD /info quota check failed (%s); continuing", type(error).__name__)
