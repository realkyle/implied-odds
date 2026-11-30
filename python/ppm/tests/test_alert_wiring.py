"""How `ppm` wires the Discord push into its services (PLAN 2i): env var → notifier,
and `ppm monitor --test-notify`."""

from __future__ import annotations

import asyncio
import logging
from dataclasses import replace

import httpx
import pytest
from ppm import cli
from ppm.config import Settings
from ppm.monitor.notify import DiscordNotifier

TOKEN = "s3cr3t-T0KEN-do-not-log"
URL = f"https://discord.example/api/webhooks/123/{TOKEN}"


def settings(url: str | None) -> Settings:
    return replace(Settings.from_env(), discord_webhook_url=url)


def test_no_url_means_no_push():
    assert cli._discord(settings(None), httpx.AsyncClient()) is None


def test_a_url_gives_a_discord_notifier():
    assert isinstance(cli._discord(settings(URL), httpx.AsyncClient()), DiscordNotifier)


def test_a_malformed_url_is_logged_without_its_value_and_ignored(caplog):
    caplog.set_level(logging.ERROR, logger="ppm.monitor")
    bad = f"discord.example/{TOKEN}"  # pasted without https://
    assert cli._discord(settings(bad), httpx.AsyncClient()) is None
    assert "PPM_DISCORD_WEBHOOK_URL ignored" in caplog.text
    assert TOKEN not in caplog.text


@pytest.fixture
def webhook(monkeypatch):
    """Point `_discord` at a fake webhook answering with `status`; returns the requests."""
    requests: list[httpx.Request] = []
    status = {"code": 200}

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        return httpx.Response(status["code"])

    def fake_discord(s: Settings, client: httpx.AsyncClient):
        if not s.discord_webhook_url:
            return None
        mock = httpx.AsyncClient(transport=httpx.MockTransport(handler))
        return DiscordNotifier(s.discord_webhook_url, mock)

    monkeypatch.setattr(cli, "_discord", fake_discord)
    return requests, status


def test_test_notify_without_url_only_logs_and_exits_1(capsys, caplog):
    caplog.set_level(logging.ERROR, logger="ppm.monitor")
    assert asyncio.run(cli._monitor(settings(None), test_notify=True)) == 1
    assert "PPM_DISCORD_WEBHOOK_URL is not set" in capsys.readouterr().out
    assert "ALERT kind=test venue=monitor" in caplog.text


def test_test_notify_posts_once_and_reports_the_time(webhook, capsys):
    requests, _ = webhook
    assert asyncio.run(cli._monitor(settings(URL), test_notify=True)) == 0
    assert len(requests) == 1
    assert "discord posted the test push in " in capsys.readouterr().out


def test_test_notify_failure_exits_1_without_the_secret(webhook, capsys, caplog):
    _, status = webhook
    status["code"] = 500
    caplog.set_level(logging.WARNING, logger="ppm.monitor")
    assert asyncio.run(cli._monitor(settings(URL), test_notify=True)) == 1
    out = capsys.readouterr().out
    assert "discord push FAILED" in out
    assert TOKEN not in out and TOKEN not in caplog.text


def test_an_invalid_url_is_ignored_not_raised(caplog):
    """Review finding: an httpx.InvalidURL used to escape `_discord` (crash loop)."""
    caplog.set_level(logging.ERROR, logger="ppm.monitor")
    bad = f"https://discord.example:abc/{TOKEN}"  # httpx.InvalidURL
    assert cli._discord(settings(bad), httpx.AsyncClient()) is None
    assert TOKEN not in caplog.text


def test_httpx_request_logging_stays_muted():
    """httpx logs every request URL at INFO, and the webhook URL is a secret."""
    cli._configure_logging()
    assert logging.getLogger("httpx").getEffectiveLevel() >= logging.WARNING


def test_no_logger_sees_the_secret_even_at_debug(monkeypatch, caplog):
    """A real httpx client against a fake transport, every logger at DEBUG except the
    level `_configure_logging` sets for httpx: the token appears nowhere."""
    cli._configure_logging()
    caplog.set_level(logging.DEBUG)
    logging.getLogger("httpx").setLevel(logging.WARNING)  # what _configure_logging set
    real_client = httpx.AsyncClient

    def fake_client(*args, **kwargs):
        return real_client(transport=httpx.MockTransport(lambda r: httpx.Response(500)))

    monkeypatch.setattr(cli.httpx, "AsyncClient", fake_client)
    assert asyncio.run(cli._monitor(settings(URL), test_notify=True)) == 1
    assert "discord push failed (HTTP 500)" in caplog.text
    assert TOKEN not in caplog.text
