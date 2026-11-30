"""Where monitor events go. Behind one small interface, so the channel can change (ntfy
→ Discord in PLAN 2i was one new class) without touching the detection logic.

- `LogNotifier`: always on. GAP → WARNING, ALERT → ERROR, RECOVERED → WARNING.
- `DiscordNotifier`: optional phone push via a Discord channel webhook, only for alerts
  and recoveries (a gap is a log line, not a reason to wake someone). The webhook URL
  contains its token, so anyone who has it can post to the channel: it lives in
  `PPM_DISCORD_WEBHOOK_URL`, never in git, and is never logged.
- `FanoutNotifier`: sends each event to several notifiers.

A notifier never raises: a failed push is logged, and monitoring carries on.
"""

from __future__ import annotations

import asyncio
import logging
import math
from collections.abc import Awaitable, Callable, Iterable
from typing import Protocol

import httpx

from ppm.monitor.watch import Event, Gap, Recovered

log = logging.getLogger("ppm.monitor")

DISCORD_TIMEOUT_S = 5.0
DISCORD_MAX_CHARS = 2000  # Discord's limit on a message's `content`
# A 429 is retried once, after Discord's `retry_after` but never longer than this: the
# monitor awaits each push inline, so the worst stall is timeout + wait + timeout ≈ 15 s,
# well below its 150 s silent threshold. DISCORD_TIMEOUT_S is a total deadline per request
# (`asyncio.timeout`): httpx's own `timeout=` applies to each phase (connect, write, read,
# pool) separately, so one request could take ~4× as long.
DISCORD_MAX_RETRY_WAIT_S = 5.0
# Discord asks clients to stop using a webhook that answers 401/404 (bad token, deleted
# webhook); 403 (no permission) is just as permanent. Repeating them counts towards the
# 10,000-invalid-requests-per-10-min IP ban.
DISCORD_REJECTED = frozenset({401, 403, 404})


class Notifier(Protocol):
    async def notify(self, event: Event) -> None: ...


class LogNotifier:
    def __init__(self, logger: logging.Logger = log) -> None:
        self._log = logger

    async def notify(self, event: Event) -> None:
        level = logging.ERROR if event.label == "ALERT" else logging.WARNING
        self._log.log(level, event.format())


def discord_text(event: Event) -> str:
    """The message: an emoji the eye catches in the notification, then the log line,
    cut to Discord's 2000 characters (a longer `content` is rejected with a 400)."""
    text = ("✅ " if isinstance(event, Recovered) else "⚠️ ") + event.format()
    if len(text) > DISCORD_MAX_CHARS:
        text = text[: DISCORD_MAX_CHARS - 1] + "…"
    return text


class DiscordNotifier:
    """POST alerts and recoveries to a Discord channel webhook as `{"content": …}`.

    - `?wait=true` makes Discord answer only once the message exists (200 + message),
      so "accepted" means "posted", not just "queued".
    - `allowed_mentions` is empty, so no text can ever ping @everyone.
    - 429 → one retry after `min(retry_after, 5 s)`; 5xx / timeouts → not retried (the
      line is in the log either way). 401/403/404 → disabled until the process restarts.

    `sleep` is injected so tests can check the wait without waiting."""

    def __init__(
        self,
        url: str,
        client: httpx.AsyncClient,
        sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
    ) -> None:
        url = url.strip()  # a CRLF paste into .env leaves a trailing \r
        if not url.startswith("https://"):
            # Never echo the value: it is a secret even when it's malformed.
            raise ValueError("Discord webhook URL must start with https://")
        # Merged into any query already there (e.g. `?thread_id=`): httpx's `params=`
        # argument would replace that query instead of adding to it.
        try:
            self._url = httpx.URL(url).copy_merge_params({"wait": "true"})
        except Exception:  # httpx.InvalidURL is not a ValueError; its text may hold the URL
            raise ValueError("Discord webhook URL is not a valid URL") from None
        self._client = client
        self._sleep = sleep
        self._disabled = False

    async def notify(self, event: Event) -> None:
        if isinstance(event, Gap):
            return
        await self.send(event)

    async def send(self, event: Event) -> bool:
        """Push one event. True if Discord posted it; failures are logged, never raised.
        Log lines name the exception type or HTTP status, never the URL."""
        if self._disabled:
            return False
        body = {
            "content": discord_text(event),
            "username": "ppm",
            "allowed_mentions": {"parse": []},
        }
        for attempt in range(2):
            try:
                async with asyncio.timeout(DISCORD_TIMEOUT_S):
                    response = await self._client.post(self._url, json=body)
            except Exception as exc:  # network, timeout, encoding: never crash the caller
                log.warning("discord push failed (%s): %s", type(exc).__name__, event.format())
                return False
            status = response.status_code
            if status < 300:
                return True
            if status == 429 and attempt == 0:
                wait = _retry_after_s(response)
                log.warning(
                    "discord rate-limited (HTTP 429); one retry in %.1f s: %s",
                    wait,
                    event.format(),
                )
                await self._sleep(wait)
                continue
            if status in DISCORD_REJECTED:
                self._disabled = True
                log.error(
                    "discord webhook rejected (HTTP %d); pushes disabled until restart: %s",
                    status,
                    event.format(),
                )
                return False
            log.warning("discord push failed (HTTP %d): %s", status, event.format())
            return False
        return False  # not reached: the second pass always returns


def _retry_after_s(response: httpx.Response) -> float:
    """Discord's wait before a retry, in seconds: the JSON `retry_after` (a float), else
    the `Retry-After` header, else 1 s; capped at DISCORD_MAX_RETRY_WAIT_S."""
    wait: float | None = None
    try:
        wait = float(response.json()["retry_after"])
    except Exception:  # no JSON, no field, not a number
        try:
            wait = float(response.headers["Retry-After"])
        except Exception:
            wait = None
    if wait is None or not math.isfinite(wait):
        wait = 1.0
    return min(max(wait, 0.0), DISCORD_MAX_RETRY_WAIT_S)


class FanoutNotifier:
    def __init__(self, notifiers: Iterable[Notifier]) -> None:
        self._notifiers = list(notifiers)

    async def notify(self, event: Event) -> None:
        for n in self._notifiers:
            await n.notify(event)
