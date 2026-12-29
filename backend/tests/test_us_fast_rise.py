"""美股速涨监控的纯逻辑测试 (不触网)。"""

from __future__ import annotations

import json
import math
import tempfile
from datetime import datetime, timedelta
from pathlib import Path

import pytest

from app.services import us_fast_rise as fr
from app.services.us_fast_rise import US_TZ, UsFastRiseMonitor


def _at(h: int, m: int, s: int = 0) -> datetime:
    """周五 2026-12-18 的美东时间。"""
    return datetime(2026, 12, 18, h, m, s, tzinfo=US_TZ)


def _row(symbol: str, price: float, *, pct: float = 1.0, amount: float = 5e7,
         name: str | None = None, mkt_cap: float = 2e10) -> dict:
    return {
        "symbol": symbol, "name": name or f"票{symbol}", "price": price,
        "change_pct": pct, "amount": amount, "mkt_cap": mkt_cap,
    }


@pytest.fixture(autouse=True)
def _fixed_clock(monkeypatch):
    """status() 内部取 datetime.now(): 固定到当日 10:05 (美东交易时段) 便于断言。"""
    class _FixedDT(datetime):
        @classmethod
        def now(cls, tz=None):
            return _at(10, 5, 0)

    monkeypatch.setattr(fr, "datetime", _FixedDT)


@pytest.fixture()
def state_path():
    with tempfile.TemporaryDirectory() as td:
        yield Path(td) / "fast_rise_state.json"


def test_no_signal_before_window_history_ready(state_path):
    mon = UsFastRiseMonitor(state_path=state_path)
    assert mon.status()["warming"] is True
    rows = [_row("AAPL", 100.0), _row("NVDA", 100.0)]
    assert mon.evaluate(rows, now=_at(10, 0, 0)) == []
    # 20 秒后直接拉 3%: 历史只有 20 秒 (<42 秒), 不能当作 1 分钟拉升
    jumped = [_row("AAPL", 103.0), _row("NVDA", 100.0)]
    assert mon.evaluate(jumped, now=_at(10, 0, 20)) == []
    assert mon.status()["warming"] is True
    # 50 秒后历史已达到 42 秒门槛, 窗口涨幅按最早价 100.0 起算 → 出信号
    ev = mon.evaluate(jumped, now=_at(10, 0, 50))
    assert [e["symbol"] for e in ev] == ["AAPL"]
    assert ev[0]["window_ret"] == pytest.approx(0.03)
    assert mon.status()["warming"] is False


def test_emits_top2_sorted_and_applies_filters(state_path):
    mon = UsFastRiseMonitor(state_path=state_path)
    base = [
        _row("AAA", 10.0, pct=1.0, amount=5e7),
        _row("BBB", 10.0, pct=-1.0, amount=6e8),
        _row("CCC", 10.0, pct=2.0, amount=2e6),    # 成交额 < 500万, 剔除
        _row("DDD", 10.0, pct=-8.0, amount=5e7),   # 当日跌幅 <= -6%, 剔除
        _row("EEE", 0.5, pct=5.0, amount=5e7),     # 股价 < $1, 剔除
    ]
    assert mon.evaluate(base, now=_at(10, 0, 0)) == []
    assert mon.evaluate(base, now=_at(10, 0, 10)) == []
    moved = [
        _row("AAA", 10.5, pct=1.0, amount=5e7),      # +5%
        _row("BBB", 10.25, pct=-1.0, amount=6e8),    # +2.5%
        _row("CCC", 10.4, pct=2.0, amount=2e6),
        _row("DDD", 10.5, pct=-8.0, amount=5e7),
        _row("EEE", 0.6, pct=5.0, amount=5e7),
    ]
    ev = mon.evaluate(moved, now=_at(10, 0, 50))
    assert [e["symbol"] for e in ev] == ["AAA", "BBB"]  # 按窗口涨幅降序, Top2
    assert ev[0]["window_ret"] == pytest.approx(0.05, abs=1e-4)
    assert ev[1]["window_ret"] == pytest.approx(0.025, abs=1e-4)
    assert ev[1]["tags"] == ["大票"]                    # 成交额 >= 5 亿美元
    assert ev[0]["day_kind"] == "强势延续"
    assert ev[1]["day_kind"] == "超跌反弹"


def test_no_repush_within_60s_and_acceleration_repush(state_path):
    mon = UsFastRiseMonitor(state_path=state_path)
    # 10:00:00-10:00:50 横盘 10.0 (建立窗口)
    for s in range(0, 60, 10):
        assert mon.evaluate([_row("AAA", 10.0)], now=_at(10, 0, 0) + timedelta(seconds=s)) == []
    # 10:01:00 拉到 10.30 (+3%) → 首次触发
    ev1 = mon.evaluate([_row("AAA", 10.3)], now=_at(10, 1, 0))
    assert len(ev1) == 1 and ev1[0]["window_ret"] == pytest.approx(0.03)
    # 10:01:10-10:01:50 同一价位: 窗口涨幅仍 3% 但 1 分钟内不重推
    for s in range(10, 60, 10):
        assert mon.evaluate([_row("AAA", 10.3)], now=_at(10, 1, 0) + timedelta(seconds=s)) == []
    # 10:02:00 窗口基准变成 10:01:00 的 10.30; 再拉到 10.75 (+4.37%, 比上次高 1.37 个点)
    ev2 = mon.evaluate([_row("AAA", 10.75)], now=_at(10, 2, 0))
    assert len(ev2) == 1
    assert ev2[0]["window_ret"] == pytest.approx(10.75 / 10.3 - 1, abs=1e-4)
    assert mon.status()["count"] == 2


def test_slow_steady_rise_repushes_only_on_3min_interval(state_path):
    """匀速 2%/分钟 上涨: 窗口收益一直 ~2% 没有「加速」, 只能每 3 分钟提醒一次。"""
    mon = UsFastRiseMonitor(state_path=state_path)
    t0 = _at(10, 0, 0)
    events: list[dict] = []
    for s in range(0, 241, 10):
        price = 10.0 * math.exp(0.02 * s / 60.0)
        events += mon.evaluate([_row("AAA", price)], now=t0 + timedelta(seconds=s))
    # 交易层阈值 2%: 10:00:50 窗口仅 +1.68% 不推; 10:01:00 达 2% 首次推, 之后 3 分钟一次
    assert [e["time"] for e in events] == ["10:01:00", "10:04:00"]
    assert mon.status()["count"] == 2


def test_session_boundaries_skip_open_first_minute_and_weekend(state_path):
    """美股 09:30 开盘, 只跳过第 1 分钟: 09:31 起评估; 16:00 收盘后不评估; 周末不评估。"""
    mon = UsFastRiseMonitor(state_path=state_path)
    # 09:30-09:31 开盘第 1 分钟: 不采样, 不出信号
    assert mon.evaluate([_row("AAA", 10.0)], now=_at(9, 30, 0)) == []
    assert mon.evaluate([_row("AAA", 10.6)], now=_at(9, 30, 50)) == []
    assert fr._session_key(_at(9, 30, 59)) is None  # 开盘第 1 分钟不算监控窗口
    # 16:01 收盘后: 不评估
    assert mon.evaluate([_row("AAA", 10.0)], now=_at(16, 1, 0)) == []
    # 周末: 不评估
    sat = datetime(2026, 12, 19, 10, 0, 0, tzinfo=US_TZ)
    assert fr._session_key(sat) is None
    assert mon.evaluate([_row("AAA", 10.0)], now=sat) == []
    # 09:31 起进入监控窗口 (开盘第 2 分钟)
    assert fr._session_key(_at(9, 31, 0)) == "2026-12-18:0"
    assert fr._session_key(_at(16, 0, 0)) == "2026-12-18:0"
    assert fr._session_key(_at(16, 1, 0)) is None


def test_day_limit_blocks_further_events(state_path, monkeypatch):
    monkeypatch.setattr(fr, "PUSH_QUOTA_ENABLED", True)   # 恢复配额开关验证旧上限逻辑
    mon = UsFastRiseMonitor(state_path=state_path)
    state_path.write_text(json.dumps({
        "date": "2026-12-18", "symbols": {}, "count": fr.MAX_PUSH_PER_DAY,
        "times": [], "events": [],
    }), encoding="utf-8")
    assert mon.evaluate([_row("AAA", 10.0)], now=_at(10, 0, 0)) == []
    events = mon.evaluate([_row("AAA", 10.5)], now=_at(10, 1, 0))
    assert events == []
    assert mon.status()["count"] == fr.MAX_PUSH_PER_DAY


def test_status_persists_events_across_instances(state_path):
    mon = UsFastRiseMonitor(state_path=state_path)
    assert mon.evaluate([_row("NVDA", 100.0, pct=0.5, amount=2e8)], now=_at(10, 0, 0)) == []
    events = mon.evaluate(
        [_row("NVDA", 103.0, pct=0.5, amount=2e8, name="英伟达")], now=_at(10, 1, 0)
    )
    assert len(events) == 1
    # 新实例 (模拟后端重启) 读同一份落盘状态
    again = UsFastRiseMonitor(state_path=state_path)
    st = again.status()
    assert st["count"] == 1
    assert st["date"] == "2026-12-18"
    assert st["session_active"] is True
    assert st["scope"] == "market"
    assert st["min_rise_pct"] == 2.0
    assert st["observe_min_rise_pct"] == 1.0
    assert st["min_amount"] == 5e6
    assert st["top_turnover_n"] == fr.TOP_TURNOVER_N == 800
    assert st["events"][0]["symbol"] == "NVDA"
    assert st["events"][0]["name"] == "英伟达"
    assert st["events"][0]["window_ret"] == pytest.approx(0.03)
    assert st["events"][0]["day_kind"] == "强势延续"
    # 落盘的是别的日期: 当日按空白状态处理
    state_path.write_text(json.dumps({
        "date": "2026-12-17", "symbols": {}, "count": 9, "times": [], "events": [],
    }), encoding="utf-8")
    assert again.status()["count"] == 0


def test_fetch_quotes_maps_tencent_fields(monkeypatch):
    monkeypatch.setattr(fr.us_market, "_tx_all_rows", lambda: [
        {"f12": "NVDA", "f14": "英伟达", "f2": 140.5, "f3": 2.1, "f6": 3.2e9},
        {"f12": "AAPL", "f14": "苹果", "f2": None, "f3": 0.5, "f6": 1.0},
        {"f12": "", "f14": "空", "f2": 10.0, "f3": 1.0, "f6": 1e7},
    ])
    rows = fr._fetch_quotes()
    assert len(rows) == 1
    assert rows[0]["symbol"] == "NVDA"
    assert rows[0]["name"] == "英伟达"
    assert rows[0]["price"] == 140.5
    assert rows[0]["change_pct"] == 2.1
    assert rows[0]["amount"] == 3.2e9


def test_fetch_quotes_tolerates_placeholder_market_cap(monkeypatch):
    """f20 为非数值占位符时按未知市值 (0) 放行, 不丢这只票。"""
    monkeypatch.setattr(fr.us_market, "_tx_all_rows", lambda: [
        {"f12": "NVDA", "f14": "英伟达", "f2": 140.5, "f3": 2.1, "f6": 3.2e9, "f20": "-"},
    ])
    rows = fr._fetch_quotes()
    assert len(rows) == 1
    assert rows[0]["mkt_cap"] == 0.0


def test_turnover_top_n_gate_filters_low_ranked_movers(state_path, monkeypatch):
    """当日累计成交额必须进全市场 Top N: 成交额过 500 万但排名不够的票不推。"""
    monkeypatch.setattr(fr, "TOP_TURNOVER_N", 3)
    mon = UsFastRiseMonitor(state_path=state_path)
    base = [
        _row("BIG1", 10.0, amount=6e8),
        _row("AAA", 10.0, amount=5e8),    # 第 2 名, 放行
        _row("BIG3", 10.0, amount=4e8),   # 第 3 名 = 门槛
        _row("LOW", 10.0, amount=3.5e8),  # 第 4 名
        _row("LOW2", 10.0, amount=2.5e8),
    ]
    assert mon.evaluate(base, now=_at(10, 0, 0)) == []
    assert mon.evaluate(base, now=_at(10, 0, 10)) == []
    moved = [
        _row("BIG1", 10.0, amount=6e8),
        _row("AAA", 10.5, amount=5e8),
        _row("BIG3", 10.0, amount=4e8),
        _row("LOW", 10.6, amount=3.5e8),
        _row("LOW2", 10.7, amount=2.5e8),
    ]
    events = mon.evaluate(moved, now=_at(10, 1, 0))
    assert [e["symbol"] for e in events] == ["AAA"]
    assert events[0]["amount_rank"] == 2


def test_market_cap_gate_filters_micro_caps(state_path, monkeypatch):
    """总市值门槛 (美股 5 亿美元): 低于门槛不推, 等于门槛放行, 市值未知 (0) 不误杀。"""
    monkeypatch.setattr(fr, "TOP_TURNOVER_N", 10)  # 排名闸门放开, 单测市值门槛
    mon = UsFastRiseMonitor(state_path=state_path)
    base = [
        _row("BIG", 10.0, amount=6e8, mkt_cap=5e10),   # 大市值, 放行
        _row("EDGE", 10.0, amount=5e8, mkt_cap=5e8),  # 等于门槛, 放行
        _row("TINY", 10.0, amount=4e8, mkt_cap=5e8 * 0.9),  # 略低于门槛, 剔除
        _row("SMALL", 10.0, amount=3.5e8, mkt_cap=5e8 * 0.2),  # 微盘, 剔除
        _row("NA", 10.0, amount=3e8, mkt_cap=0.0),     # 市值未知, 放行
    ]
    assert mon.evaluate(base, now=_at(10, 0, 0)) == []
    assert mon.evaluate(base, now=_at(10, 0, 10)) == []
    moved = [
        _row("BIG", 10.0, amount=6e8, mkt_cap=5e10),
        _row("EDGE", 10.3, amount=5e8, mkt_cap=5e8),
        _row("TINY", 10.4, amount=4e8, mkt_cap=5e8 * 0.9),
        _row("SMALL", 10.5, amount=3.5e8, mkt_cap=5e8 * 0.2),
        _row("NA", 10.2, amount=3e8, mkt_cap=0.0),
    ]
    events = mon.evaluate(moved, now=_at(10, 1, 0))
    assert sorted(e["symbol"] for e in events) == ["EDGE", "NA"]
    assert mon.status()["min_market_cap"] == fr.MIN_MARKET_CAP == 5e8


def test_30min_quota_strict_cap_no_overflow(state_path, monkeypatch):
    """任意 30 分钟最多 N 条: 配额只剩 1 个名额时, 一轮 2 只候选也只能推 1 条, 不溢出。"""
    monkeypatch.setattr(fr, "PUSH_QUOTA_ENABLED", True)   # 配额默认已关闭, 这里显式开启验证上限逻辑
    monkeypatch.setattr(fr, "TOP_TURNOVER_N", 10)
    monkeypatch.setattr(fr, "MAX_PUSH_PER_30MIN", 8)  # 用小配额验严格上限逻辑
    now = _at(10, 1, 0)
    times = [int((now - timedelta(seconds=30 * (i + 1))).timestamp()) for i in range(7)]
    state_path.write_text(json.dumps({
        "date": "2026-12-18", "symbols": {}, "count": 7, "times": times, "events": [],
    }), encoding="utf-8")
    mon = UsFastRiseMonitor(state_path=state_path)
    base = [_row("AAA", 10.0, amount=5e7), _row("BBB", 10.0, amount=5e7)]
    assert mon.evaluate(base, now=_at(10, 0, 0)) == []
    moved = [_row("AAA", 10.3, amount=5e7), _row("BBB", 10.4, amount=5e7)]
    events = mon.evaluate(moved, now=now)
    assert len(events) == 1  # 只剩 1 个名额, 推涨幅最大的 BBB
    assert events[0]["symbol"] == "BBB"
    assert mon.status()["count"] == 8
    # 配额满后整轮静默
    assert mon.evaluate(moved, now=_at(10, 2, 0)) == []
    assert mon.status()["count"] == 8


def test_30min_quota_raised_to_15():
    """30 分钟滚动配额常量保留为 15，但 2026-12-28 起配额总开关关闭。"""
    assert fr.MAX_PUSH_PER_30MIN == 15
    assert fr.PUSH_QUOTA_ENABLED is False


def test_open_5min_does_not_consume_30min_quota(state_path, monkeypatch):
    """开盘 5 分钟 (09:31-09:36) 内的推送不写入 times, 不占 30 分钟滚动配额。"""
    monkeypatch.setattr(fr, "PUSH_QUOTA_ENABLED", True)   # 配额默认已关闭, 这里显式开启验证旧逻辑
    monkeypatch.setattr(fr, "TOP_TURNOVER_N", 10)
    monkeypatch.setattr(fr, "MAX_PUSH_PER_30MIN", 1)  # 配额压成 1 条, 便于观察
    assert fr.in_open_exempt(_at(9, 31, 0)) is True
    assert fr.in_open_exempt(_at(9, 35, 59)) is True
    assert fr.in_open_exempt(_at(9, 36, 0)) is False
    mon = UsFastRiseMonitor(state_path=state_path)
    names = ("AAA", "BBB", "CCC", "DDD")
    prices = {n: 10.0 for n in names}
    spikes = {(9, 32, 0): ("AAA", 10.3), (9, 33, 0): ("BBB", 10.4),
              (9, 38, 0): ("CCC", 10.5), (9, 39, 0): ("DDD", 10.6)}
    events: list[dict] = []
    t0 = _at(9, 31, 0)
    for s in range(0, 10 * 60 + 1, 10):
        now = t0 + timedelta(seconds=s)
        hit = spikes.get((now.hour, now.minute, now.second))
        if hit:
            prices[hit[0]] = hit[1]
        rows = [_row(n, prices[n], amount=5e7) for n in names]
        events += mon.evaluate(rows, now=now)
    assert [e["symbol"] for e in events] == ["AAA", "BBB", "CCC"]
    state = json.loads(state_path.read_text(encoding="utf-8"))
    assert len(state["times"]) == 1  # 开盘内 AAA/BBB 不占配额, 只有开盘后的 CCC 写入
    assert state["count"] == 3


def test_one_pct_observe_layer_records_only_and_two_pct_emits(state_path):
    assert fr.OBSERVE_MIN_RISE == 0.01 and fr.MIN_RISE == 0.02
    mon = UsFastRiseMonitor(state_path=state_path)
    assert mon.evaluate([_row("AAA", 100.0), _row("BBB", 100.0)], now=_at(10, 0, 0)) == []
    events = mon.evaluate(
        [_row("AAA", 101.1), _row("BBB", 103.0)], now=_at(10, 1, 0),
    )
    assert [e["symbol"] for e in events] == ["BBB"]  # 只有 +3% 交易层展示/推送
    assert events[0]["layer"] == "trade"
    records = mon.pop_records()
    assert [(r["symbol"], r["layer"]) for r in records] == [("BBB", "trade"), ("AAA", "observe")]
    st = mon.status()
    assert st["min_rise_pct"] == 2.0 and st["observe_min_rise_pct"] == 1.0


def test_quota_disabled_keeps_top2_push_but_records_all(state_path):
    """数量配额取消: 全天/30分钟/单票次数不再拦；每轮仍只推前 2，其余全部记录。"""
    assert fr.PUSH_QUOTA_ENABLED is False
    mon = UsFastRiseMonitor(state_path=state_path)
    names = ("AAA", "BBB", "CCC", "DDD")
    base = [_row(n, 100.0) for n in names]
    assert mon.evaluate(base, now=_at(10, 0, 0)) == []
    moved = [
        _row("AAA", 101.2),
        _row("BBB", 102.5),
        _row("CCC", 104.0),
        _row("DDD", 101.5),
    ]
    events = mon.evaluate(moved, now=_at(10, 1, 0))
    assert [e["symbol"] for e in events] == ["CCC", "BBB"]   # 交易层只推 Top2
    records = mon.pop_records()
    assert [e["symbol"] for e in records] == ["CCC", "BBB", "DDD", "AAA"]  # 其余照记
    assert [e["layer"] for e in records] == ["trade", "trade", "observe", "observe"]
    state = json.loads(state_path.read_text(encoding="utf-8"))
    state["count"] = 999
    state["times"] = [int(_at(10, 0, 30).timestamp())] * 50
    state["symbols"] = {}   # 清掉落盘的冷却状态，只看 count/times 是否还拦
    state_path.write_text(json.dumps(state), encoding="utf-8")
    mon._record_last.clear()   # 同时清内存里的 60s 记录冷却，便于观察本轮
    ev2 = mon.evaluate(moved, now=_at(10, 1, 5))
    assert [e["symbol"] for e in ev2] == ["CCC", "BBB"]
    assert len(mon.pop_records()) == 4
    # 10 秒后同价：CCC/BBB 在 60s 推送冷却内不重复；观察层 DDD/AAA 永不推
    ev3 = mon.evaluate(moved, now=_at(10, 1, 15))
    assert ev3 == []


def test_observe_layer_never_emits_and_legacy_state_filtered(state_path):
    mon = UsFastRiseMonitor(state_path=state_path)
    assert mon.evaluate([_row("AAA", 100.0)], now=_at(10, 0, 0)) == []
    assert mon.evaluate([_row("AAA", 101.5)], now=_at(10, 1, 0)) == []  # +1.5% 观察层
    recs = mon.pop_records()
    assert [(r["symbol"], r["layer"]) for r in recs] == [("AAA", "observe")]
    legacy = {
        "date": "2026-12-18", "symbols": {"AAA": {"n": 1, "last_ts": 1, "last_ret": 0.012}},
        "count": 2, "times": [],
        "events": [
            {"ts": 1, "time": "10:00:01", "symbol": "AAA", "name": "A", "price": 10.1,
             "window_ret": 0.012, "change_pct": 1.0, "amount": 5e7, "day_kind": "强势延续",
             "tags": [], "window_minutes": 1},
        ],
    }
    state_path.write_text(json.dumps(legacy), encoding="utf-8")
    st = UsFastRiseMonitor(state_path=state_path).status()
    assert st["events"] == [] and st["count"] == 0
