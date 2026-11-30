from __future__ import annotations

import pytest
from ppm.config import Settings


def test_monitor_settings_from_env(monkeypatch):
    monkeypatch.setenv("PPM_MONITOR_VENUES", " deribit, kalshi ,")
    monkeypatch.setenv("PPM_DISCORD_WEBHOOK_URL", "")
    s = Settings.from_env()
    assert s.monitor_venues == ("deribit", "kalshi")
    assert s.discord_webhook_url is None  # empty means off
    assert (s.monitor_silent_ticks, s.monitor_failing_ticks) == (2.5, 3)
    monkeypatch.delenv("PPM_MONITOR_VENUES")
    assert Settings.from_env().monitor_venues is None


def test_the_webhook_url_is_read_but_never_shown_in_repr(monkeypatch):
    secret = "https://discord.example/api/webhooks/1/s3cr3t-T0KEN"
    monkeypatch.setenv("PPM_DISCORD_WEBHOOK_URL", secret)
    s = Settings.from_env()
    assert s.discord_webhook_url == secret
    assert "s3cr3t" not in repr(s) and "s3cr3t" not in str(s)


def test_stream_retention_from_env(monkeypatch):
    monkeypatch.delenv("PPM_STREAM_RETAIN_H", raising=False)
    assert Settings.from_env().stream_retain_ms == 12 * 3_600_000  # default 12 h
    monkeypatch.setenv("PPM_STREAM_RETAIN_H", "1.5")
    assert Settings.from_env().stream_retain_ms == 5_400_000


@pytest.mark.parametrize("bad", ["0", "-3", "nan", "twelve"])
def test_stream_retention_rejects_non_positive_or_garbage(monkeypatch, bad):
    monkeypatch.setenv("PPM_STREAM_RETAIN_H", bad)
    with pytest.raises(ValueError):
        Settings.from_env()
