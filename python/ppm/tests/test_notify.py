from __future__ import annotations

import asyncio
import json
import logging

import httpx
import pytest
from ppm.monitor import notify
from ppm.monitor.notify import DiscordNotifier, FanoutNotifier, LogNotifier, discord_text
from ppm.monitor.watch import BackupAudit, Failing, Gap, ProbeAlert, Recovered, Silent

pytestmark = pytest.mark.anyio

T0 = 1_794_507_420_000  # 2026-11-12T18:17:00Z
SILENT = Silent("kalshi", T0, 150_000)


async def test_log_notifier_levels_and_lines(caplog):
    caplog.set_level(logging.INFO, logger="ppm.monitor")
    n = LogNotifier()
    for e in (
        Gap("deribit", T0, T0, 1, 61_200),
        SILENT,
        Failing("polymarket", T0, 3),
        Recovered("kalshi", "silent", 240_800),
    ):
        await n.notify(e)
    assert [(r.levelname, r.getMessage()) for r in caplog.records] == [
        (
            "WARNING",
            "GAP venue=deribit first=2026-11-12T18:17:00Z last=2026-11-12T18:17:00Z "
            "ticks=1 detected_after_s=61.2",
        ),
        ("ERROR", "ALERT kind=silent venue=kalshi last=2026-11-12T18:17:00Z silent_for_s=150.0"),
        ("ERROR", "ALERT kind=failing venue=polymarket first=2026-11-12T18:17:00Z ticks=3"),
        ("WARNING", "RECOVERED kind=silent venue=kalshi down_for_s=240.8"),
    ]


# A fake webhook URL: its "token" must never show up in a log line.
TOKEN = "s3cr3t-T0KEN-do-not-log"
URL = f"https://discord.example/api/webhooks/123/{TOKEN}"


class Webhook:
    """A fake Discord: answers each request with the next reply (the last one repeats).
    A reply is a status code, an `httpx.Response`, or an exception to raise."""

    def __init__(self, *replies) -> None:
        self.replies = list(replies) or [200]
        self.requests: list[httpx.Request] = []

    def __call__(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        reply = self.replies.pop(0) if len(self.replies) > 1 else self.replies[0]
        if isinstance(reply, Exception):
            raise reply
        return reply if isinstance(reply, httpx.Response) else httpx.Response(reply)


class Sleeps:
    def __init__(self) -> None:
        self.waits: list[float] = []

    async def __call__(self, seconds: float) -> None:
        self.waits.append(seconds)


def discord(hook: Webhook, url: str = URL) -> tuple[DiscordNotifier, httpx.AsyncClient, Sleeps]:
    client = httpx.AsyncClient(transport=httpx.MockTransport(hook))
    sleeps = Sleeps()
    return DiscordNotifier(url, client, sleep=sleeps), client, sleeps


def body(request: httpx.Request) -> dict:
    return json.loads(request.content)


def assert_no_secret(caplog) -> None:
    assert TOKEN not in caplog.text
    assert all(TOKEN not in str(r.args) for r in caplog.records)


async def test_discord_posts_alerts_and_recoveries_but_not_gaps():
    hook = Webhook(200)
    n, client, _ = discord(hook)
    async with client:
        await n.notify(Gap("deribit", T0, T0, 1, 61_000))
        await n.notify(SILENT)
        await n.notify(Recovered("kalshi", "silent", 1_000))
    assert len(hook.requests) == 2
    first = hook.requests[0]
    assert first.method == "POST"
    assert first.url.path == f"/api/webhooks/123/{TOKEN}"
    assert first.url.params["wait"] == "true"  # 200 = posted, not merely queued
    assert body(first) == {
        "content": "⚠️ " + SILENT.format(),
        "username": "ppm",
        "allowed_mentions": {"parse": []},  # no text can ever ping @everyone
    }
    assert (
        body(hook.requests[1])["content"] == "✅ RECOVERED kind=silent venue=kalshi down_for_s=1.0"
    )


async def test_discord_keeps_a_query_already_in_the_url():
    hook = Webhook(204)
    n, client, _ = discord(hook, URL + "?thread_id=42")
    async with client:
        assert await n.send(SILENT) is True
    params = hook.requests[0].url.params
    assert (params["thread_id"], params["wait"]) == ("42", "true")


def test_discord_text_is_capped_at_2000_characters():
    long = BackupAudit("x" * 5000)
    text = discord_text(long)
    assert len(text) == 2000 and text.endswith("…")
    assert text.startswith("⚠️ ALERT kind=backup-audit")
    assert discord_text(SILENT) == "⚠️ " + SILENT.format()  # short text untouched


@pytest.mark.parametrize(
    "reply",
    [
        500,
        502,
        400,
        httpx.ConnectTimeout("timed out"),
        httpx.ConnectError("connection refused"),
        httpx.ReadTimeout("read timed out"),
    ],
    ids=["http-500", "http-502", "http-400", "connect-timeout", "connect-error", "read-timeout"],
)
async def test_discord_failure_is_logged_not_raised_and_not_retried(reply, caplog):
    caplog.set_level(logging.WARNING, logger="ppm.monitor")
    hook = Webhook(reply)
    n, client, sleeps = discord(hook)
    async with client:
        assert await n.send(ProbeAlert()) is False
        await n.notify(SILENT)  # must not raise; not disabled by a transient failure
    assert len(hook.requests) == 2  # one request per event: no retry storm
    assert sleeps.waits == []
    assert len(caplog.records) == 2
    assert all("discord push failed" in r.getMessage() for r in caplog.records)
    assert_no_secret(caplog)


async def test_discord_429_is_retried_once_after_retry_after(caplog):
    caplog.set_level(logging.WARNING, logger="ppm.monitor")
    hook = Webhook(httpx.Response(429, json={"retry_after": 0.75, "global": False}), 200)
    n, client, sleeps = discord(hook)
    async with client:
        assert await n.send(SILENT) is True
    assert len(hook.requests) == 2 and sleeps.waits == [0.75]
    assert "one retry in 0.8 s" in caplog.text
    assert_no_secret(caplog)


async def test_discord_429_twice_gives_up_after_exactly_two_requests(caplog):
    caplog.set_level(logging.WARNING, logger="ppm.monitor")
    hook = Webhook(httpx.Response(429, json={"retry_after": 1.0}))
    n, client, sleeps = discord(hook)
    async with client:
        assert await n.send(SILENT) is False
        assert await n.send(SILENT) is False  # still enabled: a 429 is not permanent
    assert len(hook.requests) == 4 and sleeps.waits == [1.0, 1.0]
    assert "discord push failed (HTTP 429)" in caplog.text
    assert_no_secret(caplog)


@pytest.mark.parametrize(
    ("reply", "wait"),
    [
        (httpx.Response(429, json={"retry_after": 60.0}), 5.0),  # capped
        (httpx.Response(429, headers={"Retry-After": "2"}), 2.0),  # header fallback
        (httpx.Response(429, text="not json"), 1.0),  # nothing usable: 1 s
        (httpx.Response(429, json={"retry_after": "NaN"}), 1.0),
        (httpx.Response(429, json={"retry_after": -3}), 0.0),
    ],
    ids=["capped", "header", "no-info", "nan", "negative"],
)
async def test_discord_retry_wait_is_bounded(reply, wait):
    hook = Webhook(reply, 204)
    n, client, sleeps = discord(hook)
    async with client:
        assert await n.send(SILENT) is True
    assert sleeps.waits == [wait]


@pytest.mark.parametrize("status", [401, 403, 404])
async def test_a_rejected_webhook_disables_pushes_until_restart(status, caplog):
    caplog.set_level(logging.WARNING, logger="ppm.monitor")
    hook = Webhook(status)
    n, client, _ = discord(hook)
    async with client:
        assert await n.send(SILENT) is False
        for _ in range(5):
            await n.notify(SILENT)
    assert len(hook.requests) == 1  # Discord: stop using a webhook that answers 401/404
    assert f"discord webhook rejected (HTTP {status})" in caplog.text
    assert_no_secret(caplog)


def test_discord_rejects_a_non_https_url_without_echoing_it():
    with pytest.raises(ValueError) as err:
        DiscordNotifier(f"http://discord.example/{TOKEN}", httpx.AsyncClient())
    assert TOKEN not in str(err.value)
    with pytest.raises(ValueError):
        DiscordNotifier("", httpx.AsyncClient())


async def test_fanout_sends_to_every_notifier():
    got: list[list] = [[], []]

    class Into:
        def __init__(self, out: list) -> None:
            self.out = out

        async def notify(self, event) -> None:
            self.out.append(event)

    await FanoutNotifier([Into(got[0]), Into(got[1])]).notify(SILENT)
    assert got == [[SILENT], [SILENT]]


def test_a_crlf_pasted_url_still_works():
    """Review finding: a `.env` saved with CRLF leaves `\r` at the end of the value."""
    n = DiscordNotifier(URL + "\r", httpx.AsyncClient())
    assert n._url.path == f"/api/webhooks/123/{TOKEN}"


@pytest.mark.parametrize(
    "bad", [f"https://discord.example:abc/{TOKEN}", f"https://discord.example/{TOKEN}\x07"]
)
def test_an_invalid_url_is_a_value_error_without_the_secret(bad):
    """Review finding: httpx.InvalidURL isn't a ValueError, so it escaped `_discord` and
    would have crash-looped monitor, merger and backup."""
    with pytest.raises(ValueError) as err:
        DiscordNotifier(bad, httpx.AsyncClient())
    assert TOKEN not in str(err.value)


async def test_the_deadline_covers_the_whole_request(monkeypatch, caplog):
    """Review finding: httpx's `timeout=` is per phase; the deadline is for the request."""
    monkeypatch.setattr(notify, "DISCORD_TIMEOUT_S", 0.05)
    caplog.set_level(logging.WARNING, logger="ppm.monitor")

    async def hangs(request: httpx.Request) -> httpx.Response:
        await asyncio.sleep(10)
        return httpx.Response(200)

    client = httpx.AsyncClient(transport=httpx.MockTransport(hangs))
    async with client:
        started = asyncio.get_running_loop().time()
        assert await DiscordNotifier(URL, client).send(SILENT) is False
        assert asyncio.get_running_loop().time() - started < 1.0
    assert "discord push failed (TimeoutError)" in caplog.text
