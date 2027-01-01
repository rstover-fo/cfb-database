"""Tests for the startup /info quota log. No network: the transport is mocked."""

import logging
from unittest.mock import MagicMock, patch

import httpx
import pytest

from src.pipelines.utils import api_client
from src.pipelines.utils.provider_quota import log_provider_quota


def _response(status_code=200, payload=None):
    return httpx.Response(
        status_code,
        json=payload,
        request=httpx.Request("GET", "https://api.collegefootballdata.com/info"),
    )


@pytest.fixture(autouse=True)
def fake_dlt(monkeypatch):
    """A fake secrets store, so no real API key is ever read."""
    monkeypatch.delenv("CFBD_QUOTA_MODE", raising=False)
    fake = MagicMock()
    fake.secrets.get.return_value = "test-key"
    monkeypatch.setattr(api_client, "dlt", fake)
    api_client.reset_rate_limit_circuit()
    yield fake
    api_client.reset_rate_limit_circuit()


def test_logs_only_the_quota_fields(caplog):
    payload = {
        "remainingCalls": 91234,
        "monthlyLimit": 125000,
        "resetAt": "2027-02-01T00:00:00.000Z",
        "email": "someone@example.com",
    }

    with (
        caplog.at_level(logging.INFO),
        patch.object(httpx.Client, "get", return_value=_response(payload=payload)),
    ):
        log_provider_quota()

    assert "remaining calls 91234 of 125000, reset 2027-02-01T00:00:00.000Z" in caplog.text
    assert "someone@example.com" not in caplog.text


@pytest.mark.parametrize(
    "outcome",
    [
        _response(401),
        _response(429),
        _response(503),
        httpx.ConnectTimeout("timed out"),
        _response(payload=[]),
    ],
    ids=["401", "429", "503", "timeout", "unexpected-shape"],
)
def test_every_failure_is_logged_after_one_attempt(outcome, caplog):
    with (
        patch.object(httpx.Client, "get", side_effect=[outcome]) as get,
        patch("src.pipelines.utils.api_client.time.sleep") as sleep,
    ):
        log_provider_quota()

    assert get.call_count == 1
    sleep.assert_not_called()
    assert "quota check failed" in caplog.text
    assert api_client._SHARED_BREAKER.consecutive == 0


def test_missing_api_key_does_not_raise(fake_dlt, caplog):
    fake_dlt.secrets.get.return_value = None

    log_provider_quota()

    assert "quota check failed (ValueError)" in caplog.text


def test_durable_mode_makes_no_request(monkeypatch):
    monkeypatch.setenv("CFBD_QUOTA_MODE", "durable")

    with patch.object(httpx.Client, "get") as get:
        log_provider_quota()

    get.assert_not_called()
