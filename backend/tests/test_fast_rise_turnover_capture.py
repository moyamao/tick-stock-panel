"""速涨事件「窗口成交额 / 总市值」字段采集与入库口径单测 (三市场 + store)。"""
from __future__ import annotations

from datetime import datetime, timedelta, timezone
from pathlib import Path

import polars as pl
import pytest

from app.services import fast_rise, fast_rise_store
from app.services.hk_fast_rise import HK_TZ, HkFastRiseMonitor
from app.services.us_fast_rise import US_TZ, UsFastRiseMonitor

TZ = timezone(timedelta(hours=8))


def _hk_row(symbol: str, price: float, *, amount: float, pct: float = 1.0,
            mkt_cap: float = 2e10) -> dict:
    return {
        "symbol": symbol, "name": f"票{symbol}", "price": price,
        "change_pct": pct, "amount": amount, "mkt_cap": mkt_cap,
    }


def _us_row(symbol: str, price: float, *, amount: float, pct: float = 1.0,
            mkt_cap: float = 2e10) -> dict:
    return {
        "symbol": symbol, "name": f"票{symbol}", "price": price,
        "change_pct": pct, "amount": amount, "mkt_cap": mkt_cap,
    }


def test_hk_event_carries_window_amount_and_cap_ratio(tmp_path: Path) -> None:
    mon = HkFastRiseMonitor(state_path=tmp_path / "state.json")
    at = lambda s: datetime(2026, 12, 18, 10, 0, 0, tzinfo=HK_TZ) + timedelta(seconds=s)
    # 10:00:00 起累计成交额 1.0 亿；30 秒后拉到 10.3 (+3%)、累计成交额 1.3 亿 → 窗口增量 3000 万
    mon.evaluate([_hk_row("AAA", 10.0, amount=1.0e8)], now=at(0))
    mon.evaluate([_hk_row("AAA", 10.0, amount=1.0e8)], now=at(30))
    ev = mon.evaluate([_hk_row("AAA", 10.3, amount=1.3e8)], now=at(60))
    assert len(ev) == 1
    e = ev[0]
    assert e["window_seconds"] == 60
    assert e["mkt_cap"] == pytest.approx(2e10)
    assert e["window_amount"] == pytest.approx(3e7, rel=1e-6)
    assert e["amount_to_cap"] == pytest.approx(3e7 / 2e10, rel=1e-6)


def test_us_event_carries_window_amount_and_cap_ratio(tmp_path: Path) -> None:
    mon = UsFastRiseMonitor(state_path=tmp_path / "state.json")
    at = lambda s: datetime(2026, 12, 18, 10, 0, 0, tzinfo=US_TZ) + timedelta(seconds=s)
    mon.evaluate([_us_row("AAPL", 100.0, amount=2.0e8)], now=at(0))
    mon.evaluate([_us_row("AAPL", 100.0, amount=2.0e8)], now=at(30))
    ev = mon.evaluate([_us_row("AAPL", 103.0, amount=2.5e8, mkt_cap=5e11)], now=at(60))
    assert len(ev) == 1
    e = ev[0]
    assert e["window_seconds"] == 60
    assert e["mkt_cap"] == pytest.approx(5e11)
    assert e["window_amount"] == pytest.approx(5e7, rel=1e-6)
    assert e["amount_to_cap"] == pytest.approx(5e7 / 5e11, rel=1e-6)


def test_cn_event_carries_window_amount_and_cap_ratio(tmp_path: Path) -> None:
    data = tmp_path / "data"
    ext = data / "ext_data" / "ext_gn_ths"
    ext.mkdir(parents=True)
    inst = data / "instruments"
    inst.mkdir(parents=True)
    symbols = [f"00000{i}.SZ" for i in range(1, 7)]
    pl.DataFrame([(s, "AI算力") for s in symbols], schema=["symbol", "所属概念"]).write_parquet(
        ext / "part.parquet"
    )
    pl.DataFrame(
        [(s, 1.0e9) for s in symbols], schema=["symbol", "total_shares"]
    ).write_parquet(inst / "instruments.parquet")

    m = fast_rise.FastRiseMonitor(data, state_path=tmp_path / "state.json")
    base = datetime(2026, 12, 4, 9, 40, 0, tzinfo=TZ)

    def snap(prices: dict[str, float], amounts: dict[str, float]) -> pl.DataFrame:
        return pl.DataFrame([
            {
                "symbol": s, "name": f"票{s[:5]}", "close": px,
                "change_pct": px / 10.0 - 1.0, "amount": amounts.get(s, 1.0e8),
            }
            for s, px in prices.items()
        ])

    flat = {s: 10.0 for s in symbols}
    assert m.evaluate(snap(flat, {}), now=base) == []
    assert m.evaluate(snap(flat, {}), now=base + timedelta(seconds=30)) == []
    burst = {s: 10.08 for s in symbols}  # 其余票 +0.8%，让板块中位数为正
    burst[symbols[0]] = 10.4
    burst[symbols[1]] = 10.35
    amounts = {symbols[0]: 1.4e8, symbols[1]: 1.4e8}
    ev = m.evaluate(snap(burst, amounts), now=base + timedelta(seconds=60))
    assert len(ev) == 2
    e = ev[0]
    assert e["symbol"] == symbols[0]
    assert e["window_seconds"] == 60
    assert e["window_amount"] == pytest.approx(4e7, rel=1e-6)
    assert e["mkt_cap"] == pytest.approx(10.4 * 1e9, rel=1e-6)
    assert e["amount_to_cap"] == pytest.approx(4e7 / (10.4e9), abs=1e-8)


def test_store_build_rows_persists_turnover_fields_and_migration_columns() -> None:
    ev = {
        "ts": 1797570913000, "symbol": "03625", "name": "傅里叶", "price": 64.4,
        "window_ret": 0.0255, "change_pct": 29.84, "amount": 3e8,
        "window_minutes": 1, "window_seconds": 36, "mkt_cap": 2.4e10,
        "window_amount": 8.4e7, "amount_to_cap": 0.0035,
    }
    row = dict(zip(fast_rise_store._COLS, fast_rise_store._build_rows(
        "hk", "2026-12-18", [ev], currency="HKD")[0], strict=False))
    assert row["window_seconds"] == 36
    assert row["mkt_cap"] == pytest.approx(2.4e10)
    assert row["window_amount"] == pytest.approx(8.4e7)
    assert row["amount_to_cap"] == pytest.approx(0.0035)

    # 老事件无 window_seconds → 由 window_minutes 折算；缺市值字段写 NULL
    legacy = {"ts": 1797570913000, "symbol": "03625", "price": 1.0, "window_minutes": 1}
    lrow = dict(zip(fast_rise_store._COLS, fast_rise_store._build_rows(
        "hk", "2026-12-18", [legacy], currency="HKD")[0], strict=False))
    assert lrow["window_seconds"] == 60
    assert lrow["mkt_cap"] is None and lrow["window_amount"] is None
    assert lrow["amount_to_cap"] is None

    assert "amount_to_cap" in fast_rise_store._DDL
    assert any(name == "amount_to_cap" for name, _sql in fast_rise_store._ALTERS)
    assert "amount_to_cap=COALESCE(VALUES(amount_to_cap), amount_to_cap)" in fast_rise_store._INSERT_SQL
