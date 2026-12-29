"""速涨 36 秒窗口影子监控单测：窗口口径差异、事件字段、结果追踪落盘。"""
from __future__ import annotations

from datetime import datetime, timedelta, timezone
from pathlib import Path

import polars as pl
import pytest

from app.services import fast_rise, fast_rise_shadow
from app.services.hk_fast_rise import HK_TZ, HkFastRiseMonitor


def _at(h: int, m: int, s: int = 0) -> datetime:
    return datetime(2026, 12, 18, h, m, s, tzinfo=HK_TZ)


def _row(symbol: str, price: float, *, pct: float = 1.0, amount: float = 5e7,
         name: str | None = None, mkt_cap: float = 2e10) -> dict:
    return {
        "symbol": symbol, "name": name or f"票{symbol}", "price": price,
        "change_pct": pct, "amount": amount, "mkt_cap": mkt_cap,
    }


def test_shadow_36s_fires_when_60s_does_not(tmp_path: Path) -> None:
    """同一价格序列：10:01:06 时 36 秒窗口 +2.5% 达标，60 秒窗口基准停在更早的 10.1 只有 +1.5%。"""
    shadow = HkFastRiseMonitor(state_path=tmp_path / "shadow.json",
                               window_seconds=36, shadow=True)
    live = HkFastRiseMonitor(state_path=tmp_path / "live.json")
    ev_shadow: list[dict] = []
    ev_live: list[dict] = []
    for sec in range(0, 68, 2):
        t = _at(10, 0, 0) + timedelta(seconds=sec)
        if sec <= 8:
            price = 10.1          # 更早的高价：只会成为 60 秒窗口的基准
        elif sec < 66:
            price = 10.0
        else:
            price = 10.13         # 10:01:06 拉起 +1.3%（36 秒 1.2% 达标；60 秒窗口仅 +0.3%）
        rows = [_row("AAA", price)]
        ev_shadow += shadow.evaluate(rows, now=t)
        ev_live += live.evaluate(rows, now=t)

    assert [e["symbol"] for e in ev_shadow] == ["AAA"]
    assert ev_shadow[0]["window_seconds"] == 36
    assert ev_shadow[0]["window_ret"] == pytest.approx(0.013)
    assert ev_shadow[0]["window_ret_ref"] == pytest.approx(10.13 / 10.1 - 1, abs=1e-4)
    assert ev_live == []          # 实盘 60 秒口径同一时刻还没达标


def test_shadow_tracker_records_signal_and_outcomes(tmp_path: Path) -> None:
    tracker = fast_rise_shadow.ShadowTracker(tmp_path, "hk", horizons=(300, 1800))
    t0 = _at(10, 0, 0)
    tracker.record_signal(
        {"symbol": "AAA", "name": "票AAA", "price": 10.0, "window_ret": 0.021,
         "window_ret_ref": 0.015, "change_pct": 1.2, "amount": 5e7,
         "message": "不该进 JSONL"},
        t0,
    )
    # +60 秒观察一次：未到 horizon，只更新最大浮盈，不落 outcome
    tracker.observe({"AAA": 10.1}, t0 + timedelta(seconds=60))
    assert [r["type"] for r in fast_rise_shadow.read_records(tmp_path, "hk", "2026-12-18")] == ["signal"]
    # +5 分钟：补 300s outcome
    tracker.observe({"AAA": 10.3}, t0 + timedelta(seconds=300))
    # +30 分钟：补 1800s outcome（价格回落，最大浮亏与最大浮盈都要留住）
    tracker.observe({"AAA": 9.8}, t0 + timedelta(seconds=1800))

    rows = fast_rise_shadow.read_records(tmp_path, "hk", "2026-12-18")
    assert [r["type"] for r in rows] == ["signal", "outcome", "outcome"]
    sig, o5, o30 = rows
    assert sig["window_seconds"] == 36 and "message" not in sig
    assert sig["window_ret"] == pytest.approx(0.021)
    assert sig["window_ret_ref"] == pytest.approx(0.015)
    assert o5["horizon"] == 300
    assert o5["ret"] == pytest.approx(0.03)
    assert o5["max_up"] == pytest.approx(0.03)
    assert o30["horizon"] == 1800
    assert o30["ret"] == pytest.approx(-0.02)
    assert o30["max_up"] == pytest.approx(0.03)
    assert o30["max_dd"] == pytest.approx(-0.02)
    assert (tmp_path / "shadow" / "fast_rise_36s_hk_2026-12-18.jsonl").exists()


def test_shadow_tracker_skips_unknown_price(tmp_path: Path) -> None:
    """价格表缺该标的（停牌/漏报）时不补记、不崩。"""
    tracker = fast_rise_shadow.ShadowTracker(tmp_path, "us", horizons=(300,))
    t0 = _at(10, 0, 0)
    tracker.record_signal({"symbol": "AAA", "price": 10.0, "window_ret": 0.03}, t0)
    tracker.observe({"BBB": 5.0}, t0 + timedelta(seconds=300))
    rows = fast_rise_shadow.read_records(tmp_path, "us", "2026-12-18")
    assert [r["type"] for r in rows] == ["signal"]


def test_cn_shadow_monitor_uses_36s_label_and_ref(tmp_path: Path) -> None:
    """A 股影子实例：窗口 36 秒、消息写「36秒」、事件带 60 秒对照涨幅。"""
    data = tmp_path / "data"
    ext = data / "ext_data" / "ext_gn_ths"
    ext.mkdir(parents=True)
    syms = [f"00000{i}.SZ" for i in range(1, 7)]
    pl.DataFrame([(s, "AI算力") for s in syms], schema=["symbol", "所属概念"],
                 orient="row").write_parquet(ext / "part.parquet")
    mon = fast_rise.FastRiseMonitor(
        data, state_path=tmp_path / "shadow_state.json", window_seconds=36, shadow=True,
    )
    tz = timezone(timedelta(hours=8))
    t0 = datetime(2026, 12, 4, 9, 40, tzinfo=tz)
    flat = {s: 10.0 for s in syms}

    def snap(prices: dict[str, float]) -> pl.DataFrame:
        return pl.DataFrame([
            {"symbol": s, "name": s, "close": float(px),
             "change_pct": float(px) / 10.0 - 1, "amount": 5e8}
            for s, px in prices.items()
        ])

    for sec in range(0, 60, 10):
        mon.evaluate(snap(flat), now=t0 + timedelta(seconds=sec))
    burst = {s: 10.0 * 1.008 for s in syms}
    burst[syms[0]] = 10.4
    burst[syms[1]] = 10.35
    ev = mon.evaluate(snap(burst), now=t0 + timedelta(seconds=60))

    assert len(ev) == 2
    assert ev[0]["window_seconds"] == 36
    assert ev[0]["window_ret_ref"] == pytest.approx(ev[0]["window_ret"], abs=1e-4)
    assert "36秒" in ev[0]["message"]


def test_shadow_36s_uses_12pct_threshold(tmp_path: Path) -> None:
    """36 秒影子口径阈值 1.2%：+1.3% 触发；同样价格下 2.0% 的实例（不论窗口）不触发。"""
    shadow = HkFastRiseMonitor(
        state_path=tmp_path / "shadow.json", window_seconds=36, shadow=True,
        min_rise=fast_rise_shadow.SHADOW_MIN_RISE,
    )
    shadow_2pct = HkFastRiseMonitor(
        state_path=tmp_path / "shadow2.json", window_seconds=36, shadow=True,
        min_rise=0.02,
    )
    live = HkFastRiseMonitor(state_path=tmp_path / "live.json")
    assert shadow.status()["min_rise_pct"] == 1.2
    assert shadow_2pct.status()["min_rise_pct"] == 2.0
    assert live.status()["min_rise_pct"] == 2.0       # 实盘交易层恢复 2%
    assert live.status()["observe_min_rise_pct"] == 1.0

    ev_shadow: list[dict] = []
    ev_2pct: list[dict] = []
    ev_live: list[dict] = []
    for sec in range(0, 68, 2):
        t = _at(10, 0, 0) + timedelta(seconds=sec)
        price = 10.13 if sec >= 66 else 10.0
        rows = [_row("AAA", price)]
        ev_shadow += shadow.evaluate(rows, now=t)
        ev_2pct += shadow_2pct.evaluate(rows, now=t)
        ev_live += live.evaluate(rows, now=t)

    assert [e["symbol"] for e in ev_shadow] == ["AAA"]
    assert ev_shadow[0]["window_ret"] == pytest.approx(0.013)
    assert ev_shadow[0]["min_rise"] == pytest.approx(0.012)
    assert ev_2pct == []          # 同为 36 秒窗口但保留 2.0% 阈值 -> 不触发
    assert ev_live == []  # 实盘交易层阈值 2%，+1.3% 只进观察层记录不推送
    recs = live.pop_records()
    assert [(r["symbol"], r["layer"]) for r in recs] == [("AAA", "observe")]


def test_cn_shadow_uses_12pct_threshold_and_label(tmp_path: Path) -> None:
    """A 股影子：个股 +1.3% 在 1.2% 门槛下成信号，消息文案写「1.2%」，事件带 min_rise。"""
    data = tmp_path / "data"
    ext = data / "ext_data" / "ext_gn_ths"
    ext.mkdir(parents=True)
    syms = [f"00000{i}.SZ" for i in range(1, 7)]
    pl.DataFrame([(s, "AI算力") for s in syms], schema=["symbol", "所属概念"],
                 orient="row").write_parquet(ext / "part.parquet")
    tz = timezone(timedelta(hours=8))
    t0 = datetime(2026, 12, 4, 9, 40, tzinfo=tz)
    flat = {s: 10.0 for s in syms}

    def snap(prices: dict[str, float]) -> pl.DataFrame:
        return pl.DataFrame([
            {"symbol": s, "name": s, "close": float(px),
             "change_pct": float(px) / 10.0 - 1, "amount": 5e8}
            for s, px in prices.items()
        ])

    def run(mon: fast_rise.FastRiseMonitor) -> list[dict]:
        out: list[dict] = []
        for sec in range(0, 60, 10):
            out += mon.evaluate(snap(flat), now=t0 + timedelta(seconds=sec))
        burst = {s: 10.0 * 1.008 for s in syms}
        burst[syms[0]] = 10.13
        burst[syms[1]] = 10.13
        out += mon.evaluate(snap(burst), now=t0 + timedelta(seconds=60))
        return out

    mon = fast_rise.FastRiseMonitor(
        data, state_path=tmp_path / "s.json", window_seconds=36, shadow=True,
        min_rise=fast_rise_shadow.SHADOW_MIN_RISE,
    )
    ev = run(mon)
    assert len(ev) == 2
    assert "1.2%" in ev[0]["message"]
    assert ev[0]["min_rise"] == pytest.approx(0.012)

    # 同一序列下仍用 2.0% 门槛的影子实例不应触发
    mon2 = fast_rise.FastRiseMonitor(
        data, state_path=tmp_path / "s2.json", window_seconds=36, shadow=True,
    )
    assert run(mon2) == []


def test_signal_tracker_writes_separate_outcome_dir(tmp_path: Path) -> None:
    """实盘信号结果记录：写 signal_outcomes/fast_rise_60s_*，不混入 shadow/。"""
    tracker = fast_rise_shadow.signal_tracker(tmp_path, "cn", window_seconds=60)
    t0 = _at(10, 0, 0)
    tracker.record_signal(
        {"symbol": "AAA", "price": 10.0, "window_ret": 0.025, "window_seconds": 60,
         "amount_to_cap": 0.002, "mkt_cap": 1e10},
        t0,
    )
    tracker.observe({"AAA": 10.2}, t0 + timedelta(seconds=300))
    rows = fast_rise_shadow.read_records(
        tmp_path, "cn", "2026-12-18", window_seconds=60,
        subdir=fast_rise_shadow.MAIN_OUTCOME_SUBDIR,
    )
    assert [r["type"] for r in rows] == ["signal", "outcome"]
    assert rows[0]["window_seconds"] == 60
    assert rows[0]["amount_to_cap"] == pytest.approx(0.002)
    assert rows[1]["horizon"] == 300 and rows[1]["ret"] == pytest.approx(0.02)
    assert (tmp_path / "signal_outcomes" / "fast_rise_60s_cn_2026-12-18.jsonl").exists()
    assert not (tmp_path / "shadow").exists()


def test_cn_evaluate_records_live_signal_outcome(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """A 股 evaluate() 包装：实盘信号与 +5 分钟结果落 signal_outcomes，且不影响返回值。"""
    events = [{
        "symbol": "AAA", "name": "票AAA", "price": 10.0, "window_ret": 0.025,
        "window_seconds": 60, "amount_to_cap": 0.002, "message": "x",
    }]

    class _FakeMon:
        window_seconds = 60

        def __init__(self) -> None:
            self.calls = 0

        def evaluate(self, snapshot, now=None):
            self.calls += 1
            return list(events) if self.calls == 1 else []

    fake = _FakeMon()
    monkeypatch.setattr(fast_rise, "get_monitor", lambda data_dir: fake)
    tz = timezone(timedelta(hours=8))
    t0 = datetime(2026, 12, 18, 10, 0, tzinfo=tz)

    def snap(px: float) -> pl.DataFrame:
        return pl.DataFrame(
            [{"symbol": "AAA", "name": "票AAA", "close": px, "change_pct": 2.5, "amount": 1e8}],
            orient="row",
        )

    out = fast_rise.evaluate(snap(10.0), tmp_path, now=t0)
    assert out == events
    fast_rise.evaluate(snap(10.2), tmp_path, now=t0 + timedelta(seconds=300))
    rows = fast_rise_shadow.read_records(
        tmp_path, "cn", "2026-12-18", window_seconds=60,
        subdir=fast_rise_shadow.MAIN_OUTCOME_SUBDIR,
    )
    assert [r["type"] for r in rows] == ["signal", "outcome"]
    assert rows[0]["symbol"] == "AAA" and rows[0]["amount_to_cap"] == pytest.approx(0.002)
    assert rows[1]["ret"] == pytest.approx(0.02)


def test_signal_tracker_records_10m_and_close_outcomes(tmp_path: Path) -> None:
    """实盘记录器：+5/+10/+30 分钟以及收盘 close 结果，四档 horizon 都落盘。"""
    tracker = fast_rise_shadow.signal_tracker(
        tmp_path, "hk", window_seconds=60,
        horizons=fast_rise_shadow.MAIN_OUTCOME_HORIZONS, include_close=True,
    )
    assert tracker.horizons == (300, 600, 1800) and tracker.include_close
    t0 = _at(10, 0, 0)
    tracker.record_signal(
        {"symbol": "AAA", "name": "票AAA", "price": 10.0, "window_ret": 0.012,
         "window_seconds": 60},
        t0,
    )
    tracker.observe({"AAA": 10.2}, t0 + timedelta(seconds=300))   # +5m  +2%
    tracker.observe({"AAA": 10.3}, t0 + timedelta(seconds=600))   # +10m +3%
    tracker.observe({"AAA": 9.9}, t0 + timedelta(seconds=1800))   # +30m -1%
    # 尚未收盘：30 分钟结果已出，但信号仍留在队列等 close
    assert tracker._pending
    n_close = tracker.finalize_close({"AAA": 10.1}, _at(15, 59, 59))
    assert n_close == 1
    assert tracker._pending == []
    rows = fast_rise_shadow.read_records(
        tmp_path, "hk", "2026-12-18", window_seconds=60,
        subdir=fast_rise_shadow.MAIN_OUTCOME_SUBDIR,
    )
    signals = [r for r in rows if r["type"] == "signal"]
    outs = [r for r in rows if r["type"] == "outcome"]
    assert len(signals) == 1
    by_h = {r["horizon"]: r for r in outs}
    assert set(by_h) == {300, 600, 1800, "close"}
    assert by_h[300]["ret"] == pytest.approx(0.02)
    assert by_h[600]["ret"] == pytest.approx(0.03)
    assert by_h[1800]["ret"] == pytest.approx(-0.01)
    assert by_h["close"]["ret"] == pytest.approx(0.01)
    assert by_h["close"]["signal_time"] == "10:00:00"
    assert by_h["close"]["time"] == "15:59:59"
