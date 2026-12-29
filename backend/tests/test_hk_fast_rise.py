"""港股速涨监控的纯逻辑测试 (不触网)。"""

from __future__ import annotations

import json
import math
import tempfile
from datetime import datetime, timedelta
from pathlib import Path

import pytest

from app.services import hk_fast_rise as fr
from app.services.hk_fast_rise import HK_TZ, HkFastRiseMonitor


def _at(h: int, m: int, s: int = 0) -> datetime:
    """周五 2026-12-18 的香港时间。"""
    return datetime(2026, 12, 18, h, m, s, tzinfo=HK_TZ)


def _row(symbol: str, price: float, *, pct: float = 1.0, amount: float = 5e7,
         name: str | None = None, mkt_cap: float = 2e10) -> dict:
    return {
        "symbol": symbol, "name": name or f"票{symbol}", "price": price,
        "change_pct": pct, "amount": amount, "mkt_cap": mkt_cap,
    }


@pytest.fixture(autouse=True)
def _fixed_clock(monkeypatch):
    """status() 内部取 datetime.now(): 固定到当日 10:05 (交易时段) 便于断言。"""
    class _FixedDT(datetime):
        @classmethod
        def now(cls, tz=None):
            return _at(10, 5, 0)

    monkeypatch.setattr(fr, "datetime", _FixedDT)
    # 全市场名单(30s 本地缓存)是进程级状态，逐用例清空，避免上一条用例的名单串到本次
    fr._universe_cache.update({"ts": 0.0, "rows": []})


@pytest.fixture()
def state_path():
    with tempfile.TemporaryDirectory() as td:
        yield Path(td) / "fast_rise_state.json"


def test_no_signal_before_window_history_ready(state_path):
    mon = HkFastRiseMonitor(state_path=state_path)
    assert mon.status()["warming"] is True
    rows = [_row("00700", 10.0), _row("00005", 10.0)]
    assert mon.evaluate(rows, now=_at(10, 0, 0)) == []
    # 20 秒后直接拉 3%: 历史只有 20 秒 (<42 秒), 不能当作 1 分钟拉升
    jumped = [_row("00700", 10.3), _row("00005", 10.0)]
    assert mon.evaluate(jumped, now=_at(10, 0, 20)) == []
    assert mon.status()["warming"] is True
    # 50 秒后历史已达到 42 秒门槛, 窗口涨幅按最早价 10.0 起算 → 出信号
    ev = mon.evaluate(jumped, now=_at(10, 0, 50))
    assert [e["symbol"] for e in ev] == ["00700"]
    assert ev[0]["window_ret"] == pytest.approx(0.03)
    assert mon.status()["warming"] is False


def test_emits_top2_sorted_and_applies_filters(state_path):
    mon = HkFastRiseMonitor(state_path=state_path)
    base = [
        _row("AAA", 10.0, pct=1.0, amount=5e7),
        _row("BBB", 10.0, pct=-1.0, amount=1.5e9),
        _row("CCC", 10.0, pct=2.0, amount=5e6),    # 成交额 < 1000万保底, 剔除
        _row("DDD", 10.0, pct=-8.0, amount=5e7),   # 当日跌幅 <= -6%, 剔除
        _row("EEE", 0.5, pct=5.0, amount=5e7),     # 股价 < HK$1, 剔除
    ]
    assert mon.evaluate(base, now=_at(10, 0, 0)) == []
    assert mon.evaluate(base, now=_at(10, 0, 10)) == []
    moved = [
        _row("AAA", 10.5, pct=1.0, amount=5e7),    # +5%
        _row("BBB", 10.25, pct=-1.0, amount=1.5e9),  # +2.5%
        _row("CCC", 10.4, pct=2.0, amount=5e6),
        _row("DDD", 10.5, pct=-8.0, amount=5e7),
        _row("EEE", 0.6, pct=5.0, amount=5e7),
    ]
    events = mon.evaluate(moved, now=_at(10, 1, 0))
    assert [e["symbol"] for e in events] == ["AAA", "BBB"]  # 按窗口涨幅降序, 最多 2 只
    first, second = events
    assert first["window_ret"] == pytest.approx(0.05)
    assert first["day_kind"] == "强势延续"
    assert first["tags"] == []
    assert second["window_ret"] == pytest.approx(0.025, abs=1e-4)
    assert second["day_kind"] == "超跌反弹"
    assert second["tags"] == ["大票"]  # 成交额 >= 10 亿港元
    assert first["time"] == "10:01:00"
    assert first["price"] == 10.5
    assert isinstance(first["amount"], (int, float))
    assert first["amount_rank"] == 2  # 全市场成交额: BBB 1.5e9 > AAA 5e7 (并列 3 只取最优名次)
    assert second["amount_rank"] == 1


def test_no_repush_within_60s_and_acceleration_repush(state_path):
    mon = HkFastRiseMonitor(state_path=state_path)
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
    mon = HkFastRiseMonitor(state_path=state_path)
    t0 = _at(10, 0, 0)
    events: list[dict] = []
    for s in range(0, 241, 10):
        price = 10.0 * math.exp(0.02 * s / 60.0)
        events += mon.evaluate([_row("AAA", price)], now=t0 + timedelta(seconds=s))
    # 交易层阈值 2%: 10:00:50 窗口仅 +1.68% 不推; 10:01:00 达 2% 首次推, 之后 3 分钟一次
    assert [e["time"] for e in events] == ["10:01:00", "10:04:00"]
    assert mon.status()["count"] == 2


def test_lunch_break_clears_buffer(state_path):
    mon = HkFastRiseMonitor(state_path=state_path)
    assert mon.evaluate([_row("AAA", 10.0)], now=_at(11, 59, 0)) == []
    assert mon.evaluate([_row("AAA", 10.0)], now=_at(11, 59, 30)) == []
    # 午间休市: 不评估, 不出信号
    assert mon.evaluate([_row("AAA", 10.6)], now=_at(12, 30, 0)) == []
    # 13:00 下午开盘: 缓冲已清空, 不能拿上午收盘价当 1 分钟基准
    assert mon.evaluate([_row("AAA", 10.6)], now=_at(13, 0, 10)) == []
    assert mon.status()["warming"] is True


def test_day_limit_blocks_further_events(state_path, monkeypatch):
    monkeypatch.setattr(fr, "PUSH_QUOTA_ENABLED", True)   # 恢复配额开关验证旧上限逻辑
    mon = HkFastRiseMonitor(state_path=state_path)
    state_path.write_text(json.dumps({
        "date": "2026-12-18", "symbols": {}, "count": fr.MAX_PUSH_PER_DAY,
        "times": [], "events": [],
    }), encoding="utf-8")
    assert mon.evaluate([_row("AAA", 10.0)], now=_at(10, 0, 0)) == []
    events = mon.evaluate([_row("AAA", 10.5)], now=_at(10, 1, 0))
    assert events == []
    assert mon.status()["count"] == fr.MAX_PUSH_PER_DAY


def test_status_persists_events_across_instances(state_path):
    mon = HkFastRiseMonitor(state_path=state_path)
    assert mon.evaluate([_row("00700", 10.0, pct=0.5, amount=2e8)], now=_at(10, 0, 0)) == []
    events = mon.evaluate(
        [_row("00700", 10.3, pct=0.5, amount=2e8, name="腾讯控股")], now=_at(10, 1, 0)
    )
    assert len(events) == 1
    # 新实例 (模拟后端重启) 读同一份落盘状态
    again = HkFastRiseMonitor(state_path=state_path)
    st = again.status()
    assert st["count"] == 1
    assert st["date"] == "2026-12-18"
    assert st["session_active"] is True
    assert st["scope"] == "market"
    assert st["min_rise_pct"] == 2.0      # 交易层(展示/推送)门槛
    assert st["observe_min_rise_pct"] == 1.0  # 观察层(仅记录)门槛
    assert st["min_amount"] == fr.MIN_AMOUNT == 1e7  # 极低保底, 真正把关的是成交额排名
    assert st["top_turnover_n"] == fr.TOP_TURNOVER_N == 220  # ≈ 8000 万港元 (实测 212~217 名)
    assert st["turnover_cutoff"] == 0  # 快照不足 N 只, 不设排名门槛
    assert st["events"][0]["symbol"] == "00700"
    assert st["events"][0]["name"] == "腾讯控股"
    assert st["events"][0]["window_ret"] == pytest.approx(0.03)
    assert st["events"][0]["day_kind"] == "强势延续"
    # 落盘的是别的日期: 当日按空白状态处理
    state_path.write_text(json.dumps({
        "date": "2026-12-17", "symbols": {}, "count": 9, "times": [], "events": [],
    }), encoding="utf-8")
    assert again.status()["count"] == 0


def test_fetch_quotes_maps_tencent_fields(monkeypatch):
    monkeypatch.setattr(fr.hk_market, "_all_market_rows", lambda: [
        {"f12": "00700"}, {"f12": "00005"}, {"f12": "00700"}, {"f12": ""},
    ])
    seen_codes: list[str] = []

    def fake_batch(codes):
        seen_codes.extend(codes)
        return {
            "00700": {"f2": 340.8, "f3": -0.35, "f6": 2.2e9, "f14": "腾讯控股"},
            "00005": {"f2": None, "f3": 1.0, "f6": 1.0, "f14": "汇丰控股"},
        }

    monkeypatch.setattr(fr.hk_market, "realtime_quote_map", fake_batch)
    rows = fr._fetch_quotes()
    assert seen_codes == ["00700", "00005"]  # 去重保序
    assert len(rows) == 1
    assert rows[0]["symbol"] == "00700"
    assert rows[0]["name"] == "腾讯控股"
    assert rows[0]["price"] == 340.8
    assert rows[0]["change_pct"] == -0.35
    assert rows[0]["amount"] == 2.2e9


def test_fetch_quotes_tolerates_placeholder_market_cap(monkeypatch):
    """东财停牌/无报价行的 f20 是 "-": 不能让整轮轮询抛 ValueError。"""
    monkeypatch.setattr(fr.hk_market, "_all_market_rows", lambda: [
        {"f12": "00700", "f20": 4.0e12},
        {"f12": "09997", "f20": "-"},
    ])
    monkeypatch.setattr(fr.hk_market, "realtime_quote_map", lambda codes: {
        "00700": {"f2": 340.8, "f3": -0.35, "f6": 2.2e9, "f14": "腾讯控股"},
        "09997": {"f2": 5.0, "f3": 1.0, "f6": 1.0, "f14": "康基医疗"},
    })
    rows = fr._fetch_quotes()
    by_sym = {r["symbol"]: r for r in rows}
    assert by_sym["00700"]["mkt_cap"] == 4.0e12
    assert by_sym["09997"]["mkt_cap"] == 0.0  # 未知市值, evaluate 里按放行处理


def test_turnover_top_n_gate_filters_low_ranked_movers(state_path, monkeypatch):
    """当日累计成交额必须进全市场 Top N: 成交额过 2000 万但排名不够的票不推。"""
    monkeypatch.setattr(fr, "TOP_TURNOVER_N", 3)
    mon = HkFastRiseMonitor(state_path=state_path)
    base = [
        _row("BIG1", 10.0, amount=6e8),
        _row("AAA", 10.0, amount=5e8),    # 第 2 名, 放行
        _row("BIG3", 10.0, amount=4e8),   # 第 3 名 = 门槛
        _row("LOW", 10.0, amount=3.5e8),  # 第 4 名, 排名不够
        _row("LOW2", 10.0, amount=2.5e8),
    ]
    assert mon.evaluate(base, now=_at(10, 0, 0)) == []
    assert mon.evaluate(base, now=_at(10, 0, 10)) == []
    moved = [
        _row("BIG1", 10.0, amount=6e8),
        _row("AAA", 10.5, amount=5e8),    # +5%
        _row("BIG3", 10.0, amount=4e8),
        _row("LOW", 10.6, amount=3.5e8),  # +6%, 排名第 4 → 剔除
        _row("LOW2", 10.7, amount=2.5e8),  # +7%, 排名第 5 → 剔除
    ]
    events = mon.evaluate(moved, now=_at(10, 1, 0))
    assert [e["symbol"] for e in events] == ["AAA"]
    assert events[0]["amount_rank"] == 2


def test_rank_gate_is_rank_based_not_absolute_amount(state_path, monkeypatch):
    """门槛看实时成交额排名而不是固定金额: 早盘成交额整体小, 排名够就放行。"""
    monkeypatch.setattr(fr, "TOP_TURNOVER_N", 3)
    mon = HkFastRiseMonitor(state_path=state_path)
    base = [
        _row("BIG1", 10.0, amount=3e7),   # 早盘: 全场都没到 8000 万
        _row("AAA", 10.0, amount=2.5e7),  # 第 2 名, 放行 (远低于 8000 万)
        _row("BIG3", 10.0, amount=2e7),   # 第 3 名 = 门槛
        _row("LOW", 10.0, amount=1.5e7),  # 第 4 名 → 剔除
        _row("TINY", 10.0, amount=9e6),   # 低于 1000 万极低保底
    ]
    assert mon.evaluate(base, now=_at(9, 40, 0)) == []
    assert mon.evaluate(base, now=_at(9, 40, 10)) == []
    moved = [
        _row("BIG1", 10.0, amount=3e7),
        _row("AAA", 10.5, amount=2.5e7),
        _row("BIG3", 10.0, amount=2e7),
        _row("LOW", 10.6, amount=1.5e7),
        _row("TINY", 10.7, amount=9e6),
    ]
    events = mon.evaluate(moved, now=_at(9, 41, 0))
    assert [e["symbol"] for e in events] == ["AAA"]
    assert events[0]["amount_rank"] == 2
    st = mon.status()
    assert st["turnover_cutoff"] == 2e7  # 第 3 名成交额即当前门槛


def test_session_starts_at_second_minute_after_open():
    """港股 09:30 开盘, 只跳过第 1 分钟: 09:31 起进入监控窗口, 12:00 午休, 13:00 复市。"""
    assert fr._session_key(_at(9, 30, 0)) is None
    assert fr._session_key(_at(9, 30, 59)) is None
    assert fr._session_key(_at(9, 31, 0)) == "2026-12-18:0"
    assert fr._session_key(_at(12, 0, 0)) == "2026-12-18:0"
    assert fr._session_key(_at(12, 0, 1)) is None
    assert fr._session_key(_at(13, 0, 0)) == "2026-12-18:1"


def test_market_cap_gate_filters_micro_caps(state_path, monkeypatch):
    """总市值门槛 (港股 20 亿港元): 低于门槛不推, 等于门槛放行, 市值未知 (0) 不误杀。"""
    monkeypatch.setattr(fr, "TOP_TURNOVER_N", 10)  # 排名闸门放开, 单测市值门槛
    mon = HkFastRiseMonitor(state_path=state_path)
    base = [
        _row("BIG", 10.0, amount=6e8, mkt_cap=5e10),   # 大市值, 放行
        _row("EDGE", 10.0, amount=5e8, mkt_cap=2e9),  # 等于门槛, 放行
        _row("TINY", 10.0, amount=4e8, mkt_cap=2e9 * 0.9),  # 略低于门槛, 剔除
        _row("SMALL", 10.0, amount=3.5e8, mkt_cap=2e9 * 0.2),  # 微盘, 剔除
        _row("NA", 10.0, amount=3e8, mkt_cap=0.0),     # 市值未知, 放行
    ]
    assert mon.evaluate(base, now=_at(10, 0, 0)) == []
    assert mon.evaluate(base, now=_at(10, 0, 10)) == []
    moved = [
        _row("BIG", 10.0, amount=6e8, mkt_cap=5e10),
        _row("EDGE", 10.3, amount=5e8, mkt_cap=2e9),
        _row("TINY", 10.4, amount=4e8, mkt_cap=2e9 * 0.9),
        _row("SMALL", 10.5, amount=3.5e8, mkt_cap=2e9 * 0.2),
        _row("NA", 10.2, amount=3e8, mkt_cap=0.0),
    ]
    events = mon.evaluate(moved, now=_at(10, 1, 0))
    assert sorted(e["symbol"] for e in events) == ["EDGE", "NA"]
    assert mon.status()["min_market_cap"] == fr.MIN_MARKET_CAP == 2e9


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
    mon = HkFastRiseMonitor(state_path=state_path)
    base = [_row("AAA", 10.0, amount=5e8), _row("BBB", 10.0, amount=5e8)]
    assert mon.evaluate(base, now=_at(10, 0, 0)) == []
    moved = [_row("AAA", 10.3, amount=5e8), _row("BBB", 10.4, amount=5e8)]
    events = mon.evaluate(moved, now=now)
    assert len(events) == 1
    assert events[0]["symbol"] == "BBB"
    assert mon.status()["count"] == 8
    assert mon.evaluate(moved, now=_at(10, 2, 0)) == []
    assert mon.status()["count"] == 8


def test_30min_quota_raised_to_15():
    """30 分钟滚动配额常量保留为 15，但 2026-12-28 起配额总开关关闭。"""
    assert fr.MAX_PUSH_PER_30MIN == 15
    assert fr.PUSH_QUOTA_ENABLED is False


def test_open_5min_does_not_consume_30min_quota(state_path, monkeypatch):
    """开盘 5 分钟 (09:31-09:36, 午市 13:00-13:05) 内的推送不占 30 分钟滚动配额。"""
    monkeypatch.setattr(fr, "PUSH_QUOTA_ENABLED", True)   # 配额默认已关闭, 这里显式开启验证旧逻辑
    monkeypatch.setattr(fr, "TOP_TURNOVER_N", 10)
    monkeypatch.setattr(fr, "MAX_PUSH_PER_30MIN", 1)
    assert fr.in_open_exempt(_at(9, 31, 0)) is True
    assert fr.in_open_exempt(_at(9, 35, 59)) is True
    assert fr.in_open_exempt(_at(9, 36, 0)) is False
    assert fr.in_open_exempt(_at(13, 2, 0)) is True   # 午市开盘前 5 分钟同样不占
    assert fr.in_open_exempt(_at(13, 5, 0)) is False
    mon = HkFastRiseMonitor(state_path=state_path)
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
        rows = [_row(n, prices[n], amount=5e8) for n in names]
        events += mon.evaluate(rows, now=now)
    assert [e["symbol"] for e in events] == ["AAA", "BBB", "CCC"]
    state = json.loads(state_path.read_text(encoding="utf-8"))
    assert len(state["times"]) == 1
    assert state["count"] == 3


def test_records_all_one_pct_candidates_beyond_top2_and_cooldown(state_path):
    """1 分钟 1% 观察层：全部候选都进记录（不只推送 Top2），同票 60s 内不重复记。"""
    assert fr.OBSERVE_MIN_RISE == 0.01 and fr.MIN_RISE == 0.02
    mon = HkFastRiseMonitor(state_path=state_path)
    base = [_row("AAA", 10.0), _row("BBB", 10.0), _row("CCC", 10.0), _row("DDD", 10.0)]
    assert mon.evaluate(base, now=_at(10, 0, 0)) == []
    moved = [
        _row("AAA", 10.12),   # +1.2%
        _row("BBB", 10.25),   # +2.5%
        _row("CCC", 10.40),   # +4.0%
        _row("DDD", 10.08),   # +0.8% 不入记录
    ]
    events = mon.evaluate(moved, now=_at(10, 1, 0))
    assert [e["symbol"] for e in events] == ["CCC", "BBB"]  # 只推交易层(≥2%) Top2
    assert all(e["layer"] == "trade" for e in events)
    records = mon.pop_records()
    assert [e["symbol"] for e in records] == ["CCC", "BBB", "AAA"]  # 全部 ≥1% 都记录
    assert [e["layer"] for e in records] == ["trade", "trade", "observe"]
    assert all(events[i] is records[i] for i in range(2))  # 推送事件复用记录对象
    assert records[0]["window_seconds"] == 60
    assert all(e["window_ret"] >= 0.01 for e in records)
    # 10 秒后同价：AAA 是观察层不会推；60s 记录冷却内也不重复记
    assert mon.evaluate(moved, now=_at(10, 1, 10)) == []
    assert mon.pop_records() == []


def test_records_continue_even_after_push_day_quota(state_path, monkeypatch):
    """配额开启时：推送配额用完后，全量记录仍继续（只影响推送，不影响样本采集）。"""
    monkeypatch.setattr(fr, "PUSH_QUOTA_ENABLED", True)
    state_path.write_text(json.dumps({
        "date": "2026-12-18", "symbols": {}, "count": fr.MAX_PUSH_PER_DAY,
        "times": [], "events": [],
    }), encoding="utf-8")
    mon = HkFastRiseMonitor(state_path=state_path)
    assert mon.evaluate([_row("AAA", 10.0)], now=_at(10, 0, 0)) == []
    ev = mon.evaluate([_row("AAA", 10.2)], now=_at(10, 1, 0))
    assert ev == []  # 推送被全天上限拦住
    records = mon.pop_records()
    assert [r["symbol"] for r in records] == ["AAA"]
    assert records[0]["window_ret"] == pytest.approx(0.02)


def test_quota_disabled_keeps_top2_push_but_records_all(state_path):
    """数量配额取消: 全天/30分钟/单票次数不再拦；每轮仍只推前 2，其余全部记录。"""
    assert fr.PUSH_QUOTA_ENABLED is False
    mon = HkFastRiseMonitor(state_path=state_path)
    names = ("AAA", "BBB", "CCC", "DDD", "EEE")
    base = [_row(n, 10.0) for n in names]
    assert mon.evaluate(base, now=_at(10, 0, 0)) == []
    moved = [
        _row("AAA", 10.12),   # +1.2%
        _row("BBB", 10.25),   # +2.5%
        _row("CCC", 10.40),   # +4.0%
        _row("DDD", 10.15),   # +1.5%
        _row("EEE", 10.33),   # +3.3%
    ]
    events = mon.evaluate(moved, now=_at(10, 1, 0))
    assert [e["symbol"] for e in events] == ["CCC", "EEE"]   # 交易层只推 Top2
    records = mon.pop_records()
    assert [e["symbol"] for e in records] == ["CCC", "EEE", "BBB", "DDD", "AAA"]  # 其余照记
    assert [e["layer"] for e in records] == ["trade", "trade", "trade", "observe", "observe"]
    # 状态里的 count 远超旧全天上限、times 塞满旧 30 分钟配额, 也不拦推送
    state = json.loads(state_path.read_text(encoding="utf-8"))
    state["count"] = 999
    state["times"] = [int(_at(10, 0, 30).timestamp())] * 50
    state["symbols"] = {}   # 清掉落盘的冷却状态，只看 count/times 是否还拦
    state_path.write_text(json.dumps(state), encoding="utf-8")
    mon._record_last.clear()   # 同时清内存里的 60s 记录冷却，便于观察本轮
    ev2 = mon.evaluate(moved, now=_at(10, 1, 5))
    assert [e["symbol"] for e in ev2] == ["CCC", "EEE"]      # count=999/times 满也不拦，仍只推 Top2
    assert len(mon.pop_records()) == 5
    # 10 秒后同价：CCC/EEE 在 60s 推送冷却内不重复；交易层未推过的 BBB 补推，观察层 DDD/AAA 永不推
    ev3 = mon.evaluate(moved, now=_at(10, 1, 15))
    assert [e["symbol"] for e in ev3] == ["BBB"]


def test_observe_layer_never_emits_and_trade_crossing_records_both(state_path):
    """1%~2% 只记录不展示；同一票 60s 内从 1% 冲到 2% 要补一条 trade 记录并进 events。"""
    mon = HkFastRiseMonitor(state_path=state_path)
    assert mon.evaluate([_row("AAA", 10.0)], now=_at(10, 0, 0)) == []
    ev1 = mon.evaluate([_row("AAA", 10.15)], now=_at(10, 1, 0))  # +1.5% 观察层
    assert ev1 == []
    rec1 = mon.pop_records()
    assert [(r["symbol"], r["layer"]) for r in rec1] == [("AAA", "observe")]
    ev2 = mon.evaluate([_row("AAA", 10.25)], now=_at(10, 1, 20))  # +2.5% 交易层
    assert [e["symbol"] for e in ev2] == ["AAA"]
    assert ev2[0]["layer"] == "trade"
    rec2 = mon.pop_records()
    assert [(r["symbol"], r["layer"]) for r in rec2] == [("AAA", "trade")]
    assert mon.status()["count"] == 1
    assert [e["symbol"] for e in mon.status()["events"]] == ["AAA"]


def test_legacy_state_with_observe_events_is_filtered_and_saved(state_path):
    """旧状态文件里混入的 1% 观察事件: 读取时过滤并写回, 不展示也不给执行桥消费。"""
    legacy = {
        "date": "2026-12-18", "symbols": {"AAA": {"n": 1, "last_ts": 1, "last_ret": 0.012}},
        "count": 3, "times": [int(_at(10, 0, 0).timestamp())],
        "events": [
            {"ts": 1, "time": "10:00:01", "symbol": "AAA", "name": "A", "price": 10.1,
             "window_ret": 0.012, "change_pct": 1.0, "amount": 5e7, "day_kind": "强势延续",
             "tags": [], "window_minutes": 1},
            {"ts": 2, "time": "10:00:02", "symbol": "BBB", "name": "B", "price": 10.2,
             "window_ret": 0.021, "change_pct": 1.0, "amount": 5e7, "day_kind": "强势延续",
             "tags": [], "window_minutes": 1},
        ],
    }
    state_path.write_text(json.dumps(legacy), encoding="utf-8")
    mon = HkFastRiseMonitor(state_path=state_path)
    st = mon.status()
    assert [e["symbol"] for e in st["events"]] == ["BBB"]
    assert st["count"] == 1
    saved = json.loads(state_path.read_text(encoding="utf-8"))
    assert [e["symbol"] for e in saved["events"]] == ["BBB"]
    assert saved["symbols"] == {}
