"""早盘跟涨策略单测：门槛、排序、时段、去重。"""
from __future__ import annotations

from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import polars as pl

from app.services import follow_rise

TZ = timezone(timedelta(hours=8))
NOW = datetime(2026, 12, 3, 9, 45, tzinfo=TZ)


def _make_data_dir(root: Path) -> Path:
    data = root / "data"
    ext = data / "ext_data" / "ext_gn_ths"
    ext.mkdir(parents=True)
    concepts = [
        ("000001.SZ", "AI算力;国产软件"),
        ("000002.SZ", "AI算力"),
        ("000003.SZ", "AI算力"),
        ("000004.SZ", "AI算力"),
        ("000005.SZ", "AI算力"),
        ("000006.SZ", "AI算力"),
        ("000009.SZ", "其他概念"),
    ]
    pl.DataFrame(concepts, schema=["symbol", "所属概念"], orient="row").write_parquet(
        ext / "part.parquet"
    )

    # 近 20 个交易日历史；000003 成交额最大、000004 次之、000005 最小
    base = data / "kline_daily_enriched"
    amt = {"000001.SZ": 1e8, "000002.SZ": 2e8, "000003.SZ": 9e8,
           "000004.SZ": 5e8, "000005.SZ": 1e7, "000006.SZ": 1e8,
           "000009.SZ": 3e8}
    lu = {"000001.SZ": 0, "000002.SZ": 0, "000003.SZ": 2, "000004.SZ": 0,
          "000005.SZ": 0, "000006.SZ": 0, "000009.SZ": 0}
    rows = []
    for i in range(20):
        d = NOW.date() - timedelta(days=30 - i)
        for sym, a in amt.items():
            rows.append({
                "symbol": sym, "date": d, "amount": float(a),
                "turnover_rate": 2.0 + a / 1e8,
                "consecutive_limit_ups": lu[sym] if i == 10 else 0,
            })
    df = pl.DataFrame(rows)
    partition = base / f"date={NOW.date() - timedelta(days=1)}"
    partition.mkdir(parents=True)
    df.write_parquet(partition / "part.parquet")
    return data


def _snapshot() -> pl.DataFrame:
    rows = [
        # concept 内 2 只涨幅 >6% 强势股（涨停甲保留 consecutive_limit_ups=1，
        # 乙改为 7% 非涨停，验证新口径不依赖涨停标记）
        ("000001.SZ", "涨停甲", 0.10, 11.0, 5e8, 1),
        ("000002.SZ", "强势乙", 0.07, 22.0, 5e8, 0),
        # 3 只未涨透的候选；000005 成交额低于下限应被滤掉
        ("000003.SZ", "活跃甲", 0.02, 10.2, 3e8, 0),
        ("000004.SZ", "活跃乙", 0.01, 10.1, 3e8, 0),
        ("000005.SZ", "低流动性", 0.03, 10.3, 1e6, 0),
        ("000006.SZ", "陪跑", 0.03, 10.3, 3e8, 0),
        # 涨幅 >=4% 不该入选
        ("000009.SZ", "涨太多", 0.06, 10.6, 3e8, 0),
    ]
    return pl.DataFrame(rows, schema=[
        "symbol", "name", "change_pct", "close", "amount", "consecutive_limit_ups",
    ], orient="row")


def _monitor(root: Path) -> follow_rise.FollowRiseMonitor:
    return follow_rise.FollowRiseMonitor(_make_data_dir(root))


def test_selects_top2_active_laggards(tmp_path: Path) -> None:
    ev = _monitor(tmp_path).evaluate(_snapshot(), now=NOW)
    assert len(ev) == 2
    assert [e["symbol"] for e in ev] == ["000003.SZ", "000004.SZ"]
    assert all(e["rule_name"] == "跟涨策略" for e in ev)
    assert all(e["source"] == "strategy" and e["type"] == "new_entry" for e in ev)
    assert all("策略「跟涨策略」进入" in e["message"] for e in ev)
    assert all(e["sector_name"] == "AI算力" for e in ev)
    assert all(e["sector_limit_ups"] == 2 for e in ev)  # 字段沿用，语义=涨超6%家数
    assert ev[0]["activity_score"] >= ev[1]["activity_score"]


def test_outside_time_window(tmp_path: Path) -> None:
    m = _monitor(tmp_path)
    for t in (NOW.replace(hour=10, minute=5), NOW.replace(hour=9, minute=20),
              NOW.replace(hour=11, minute=0), NOW.replace(hour=14, minute=20),
              NOW.replace(hour=15, minute=5)):
        assert m.evaluate(_snapshot(), now=t) == []


def test_afternoon_window_and_independent_dedup(tmp_path: Path) -> None:
    m = _monitor(tmp_path)
    pm = NOW.replace(hour=14, minute=45)
    ev = m.evaluate(_snapshot(), now=pm)
    assert len(ev) == 2
    assert all(e["session"] == "pm" for e in ev)
    assert all("尾盘" in e["message"] for e in ev)
    # 同一票早盘已推过，尾盘仍应能推（两个时段各自独立桶）
    am = m.evaluate(_snapshot(), now=NOW)
    assert len(am) == 2
    assert all(e["session"] == "am" and "早盘" in e["message"] for e in am)
    # 同一时段重复轮询被去重
    assert m.evaluate(_snapshot(), now=NOW.replace(minute=55)) == []
    assert m.evaluate(_snapshot(), now=pm.replace(minute=50)) == []


def test_legacy_state_migrates_to_am_bucket(tmp_path: Path) -> None:
    data = _make_data_dir(tmp_path)
    state = data / "user_data" / "follow_rise_state.json"
    state.parent.mkdir(parents=True, exist_ok=True)
    state.write_text(
        '{"date": "2026-12-03", "symbols": ["000003.SZ", "000004.SZ"]}',
        encoding="utf-8",
    )
    m = follow_rise.FollowRiseMonitor(data)
    assert m.evaluate(_snapshot(), now=NOW) == []  # 旧状态被当作早盘桶
    assert len(m.evaluate(_snapshot(), now=NOW.replace(hour=14, minute=45))) == 2


def test_requires_two_strong_stocks(tmp_path: Path) -> None:
    """只有 1 只涨超6%时不触发；且涨幅 5% 不算强势（门槛 6%）。"""
    snap = _snapshot().with_columns(
        pl.when(pl.col("symbol") == "000002.SZ")
        .then(pl.lit(0.05)).otherwise(pl.col("change_pct"))
        .alias("change_pct")
    )
    assert _monitor(tmp_path).evaluate(snap, now=NOW) == []


def test_strong_stock_need_not_be_limit_up(tmp_path: Path) -> None:
    """两只票都没涨停标记、但都涨超6%，仍应触发（新口径）。"""
    snap = _snapshot().with_columns(pl.lit(0).alias("consecutive_limit_ups"))
    ev = _monitor(tmp_path).evaluate(snap, now=NOW)
    assert len(ev) == 2
    assert all(e["sector_limit_ups"] == 2 for e in ev)


def test_activity_debug() -> None:
    assert "20日额1.20亿" in follow_rise.activity_debug((1.2e8, 3.5, 2))
