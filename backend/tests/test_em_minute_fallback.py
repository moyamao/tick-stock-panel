"""em_minute 插件: 东财 kline 连接重置时降级新浪 1 分钟 K 线。"""
from __future__ import annotations

import io
import json
from datetime import datetime

import pytest

from app.plugins.em_minute import provider as em_minute


class _FakeResp:
    def __init__(self, body: bytes) -> None:
        self._body = body

    def read(self) -> bytes:
        return self._body

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False


SINA_BODY = (
    "/*<script>location.href='//sina.com';</script>*/\nvar _=("
    + json.dumps([
        {"day": "2026-12-24 09:31:00", "open": "11.93", "high": "12.85", "low": "11.90",
         "close": "12.85", "volume": "22683100", "amount": "278043189.92"},
        {"day": "2026-12-24 09:32:00", "open": "12.85", "high": "12.90", "low": "12.40",
         "close": "12.40", "volume": "31315500", "amount": "386581875.53"},
    ])
    + ");"
).encode("utf-8")


def test_sina_symbol_mapping():
    assert em_minute._sina_symbol("300608.SZ") == "sz300608"
    assert em_minute._sina_symbol("600519.SH") == "sh600519"
    assert em_minute._sina_symbol("920221.BJ") == "bj920221"
    assert em_minute._sina_symbol("bad") is None


def test_fetch_falls_back_to_sina_when_eastmoney_resets(monkeypatch):
    prov = em_minute.EmMinuteProvider()
    seen: list[str] = []

    def fake_urlopen(req, timeout=20):
        url = req.full_url
        seen.append(url)
        if "eastmoney.com" in url:
            raise ConnectionResetError("Remote end closed connection without response")
        return _FakeResp(SINA_BODY)

    monkeypatch.setattr(em_minute.urllib.request, "urlopen", fake_urlopen)
    rows = prov._fetch("300608.SZ", 1)

    assert any("eastmoney.com" in u for u in seen)
    assert any("sina.cn" in u for u in seen)
    assert [r["datetime"] for r in rows] == [
        datetime(2026, 12, 24, 9, 31), datetime(2026, 12, 24, 9, 32),
    ]
    # volume 股 → 手; amount 元 透传; 字段口径与东财一致
    assert rows[0]["volume"] == pytest.approx(226831.0)
    assert rows[0]["amount"] == pytest.approx(278043189.92)
    assert rows[0]["close"] == pytest.approx(12.85)
    prov.close()


def test_fetch_skips_eastmoney_during_cooldown(monkeypatch):
    prov = em_minute.EmMinuteProvider()
    prov._em_cooldown_until = em_minute.time.monotonic() + 60
    urls: list[str] = []

    def fake_urlopen(req, timeout=20):
        urls.append(req.full_url)
        return _FakeResp(SINA_BODY)

    monkeypatch.setattr(em_minute.urllib.request, "urlopen", fake_urlopen)
    rows = prov._fetch("300608.SZ", 1)

    assert rows and all("sina.cn" in u for u in urls)
    prov.close()


def test_fetch_returns_empty_when_both_sources_fail(monkeypatch):
    prov = em_minute.EmMinuteProvider()

    def fake_urlopen(req, timeout=20):
        raise ConnectionResetError("reset")

    monkeypatch.setattr(em_minute.urllib.request, "urlopen", fake_urlopen)
    assert prov._fetch("300608.SZ", 1) == []
    prov.close()
