"""「速涨」单测：窗口涨幅、板块广度、刷新节奏、创新高重推、缓冲不足。"""
from __future__ import annotations

from datetime import datetime, timedelta, timezone
from pathlib import Path

import polars as pl

from app.services import fast_rise

TZ = timezone(timedelta(hours=8))
DAY = datetime(2026, 12, 4, 9, 40, tzinfo=TZ)   # 连续竞价内（09:31 起算）
PREV_CLOSE = 10.0
SYMBOLS = [f"00000{i}.SZ" for i in range(1, 7)]  # 6 只同概念，满足成员>=5


def _data_dir(root: Path) -> Path:
    data = root / "data"
    ext = data / "ext_data" / "ext_gn_ths"
    ext.mkdir(parents=True)
    concepts = [(s, "AI算力") for s in SYMBOLS]
    pl.DataFrame(concepts, schema=["symbol", "所属概念"], orient="row").write_parquet(
        ext / "part.parquet"
    )
    return data


def _monitor(root: Path) -> fast_rise.FastRiseMonitor:
    data = _data_dir(root)
    return fast_rise.FastRiseMonitor(data, state_path=root / "state.json")


def _snap(prices: dict[str, float]) -> pl.DataFrame:
    rows = [
        {
            "symbol": sym,
            "name": f"票{sym[:5]}",
            "close": float(px),
            "change_pct": float(px) / PREV_CLOSE - 1,
            "amount": 5e8,
        }
        for sym, px in prices.items()
    ]
    return pl.DataFrame(rows)


def _flat() -> dict[str, float]:
    return {s: PREV_CLOSE for s in SYMBOLS}


def _feed(m: fast_rise.FastRiseMonitor, minutes: int, prices: dict[str, float]) -> None:
    """把分钟 0..minutes 都喂一遍（同一价格），用于把缓冲填起来。"""
    for i in range(minutes + 1):
        m.evaluate(_snap(prices), now=DAY + timedelta(minutes=i))


def _burst(base: dict[str, float], risers: dict[str, float],
           others: float = 0.008) -> dict[str, float]:
    """构造「板块普涨 + 个别票拉升」：非拉升票统一小涨 others（默认 +0.8%），
    让板块中位数为正，满足广度门槛。"""
    out = {s: PREV_CLOSE * (1 + others) for s in base}
    out.update(risers)
    return out


def test_two_stocks_surge_triggers_top2(tmp_path: Path) -> None:
    m = _monitor(tmp_path)
    _feed(m, 3, _flat())                     # 分钟 0-3 横盘
    burst = _burst(_flat(), {
        SYMBOLS[0]: 10.4,                    # +4%
        SYMBOLS[1]: 10.35,                   # +3.5%
        SYMBOLS[2]: 10.15,                   # 只有 +1.5%，不达标
    })
    ev = m.evaluate(_snap(burst), now=DAY + timedelta(minutes=4))

    assert len(ev) == 2
    assert ev[0]["symbol"] == SYMBOLS[0]      # 按窗口涨幅降序
    assert ev[1]["symbol"] == SYMBOLS[1]
    assert ev[0]["rule_name"] == "速涨"
    assert ev[0]["sector_name"] == "AI算力"
    assert ev[0]["sector_rapid_count"] == 2
    assert ev[0]["window_ret"] > 0.039
    assert f"{fast_rise.WINDOW_MINUTES}分钟" in ev[0]["message"]


def test_single_stock_not_enough(tmp_path: Path) -> None:
    m = _monitor(tmp_path)
    _feed(m, 3, _flat())
    assert m.evaluate(_snap(_burst(_flat(), {SYMBOLS[0]: 10.5})),
                      now=DAY + timedelta(minutes=4)) == []


def test_narrow_move_rejected(tmp_path: Path) -> None:
    """只有 2 只暴动、其余板块成员不动：不是板块普涨，不推。"""
    m = _monitor(tmp_path)
    _feed(m, 3, _flat())
    only_two = dict(_flat())
    only_two[SYMBOLS[0]] = 10.4
    only_two[SYMBOLS[1]] = 10.4
    assert m.evaluate(_snap(only_two), now=DAY + timedelta(minutes=4)) == []


def test_outside_session_silent(tmp_path: Path) -> None:
    m = _monitor(tmp_path)
    _feed(m, 3, _flat())
    burst = _burst(_flat(), {SYMBOLS[0]: 10.4, SYMBOLS[1]: 10.4})
    assert m.evaluate(_snap(burst), now=DAY.replace(hour=12, minute=0)) == []


def test_session_starts_at_second_minute_after_open(tmp_path: Path) -> None:
    """A 股 09:30 开盘, 只跳过开盘第 1 分钟: 09:31 起采样评估, 09:30 不出信号。"""
    from datetime import time as dtime

    from app.services.fast_rise import _in_session

    assert _in_session(dtime(9, 30, 0)) is False
    assert _in_session(dtime(9, 30, 59)) is False
    assert _in_session(dtime(9, 31, 0)) is True
    m = _monitor(tmp_path)
    _feed(m, 3, _flat())
    burst = _burst(_flat(), {SYMBOLS[0]: 10.4, SYMBOLS[1]: 10.4})
    assert m.evaluate(_snap(burst), now=DAY.replace(hour=9, minute=30)) == []


def test_one_minute_refresh_and_acceleration(tmp_path: Path) -> None:
    """滚动 1 分钟窗口:基准价每分钟前移,所以「继续加速」= 这一分钟涨得比上一分钟更多。"""
    m = _monitor(tmp_path)
    _feed(m, 3, _flat())
    burst = _burst(_flat(), {SYMBOLS[0]: 10.4, SYMBOLS[1]: 10.4})   # 1 分钟 +4%
    assert len(m.evaluate(_snap(burst), now=DAY + timedelta(minutes=4))) == 2

    # 30 秒后:1 分钟闸门内,哪怕涨得更高也不重推
    higher = _burst(_flat(), {SYMBOLS[0]: 10.55, SYMBOLS[1]: 10.55})
    assert m.evaluate(_snap(higher), now=DAY + timedelta(minutes=4, seconds=30)) == []
    # 满 1 分钟且继续加速(窗口涨幅 4% -> 5%) -> 立刻补一条。
    # 滚动窗口下板块广度看的也是「这一分钟」: 其余成员要维持普涨, 否则中位数归零被挡。
    acc = _burst(_flat(), {SYMBOLS[0]: 10.92, SYMBOLS[1]: 10.92}, others=0.011)
    ev = m.evaluate(_snap(acc), now=DAY + timedelta(minutes=5))
    assert len(ev) == 2
    assert ev[0]["window_ret"] >= 0.049

    # 满 1 分钟但只是横住(窗口涨幅归零、板块也不涨了) -> 不推,等 3 分钟周期提醒
    assert m.evaluate(_snap(acc), now=DAY + timedelta(minutes=6)) == []


def test_new_high_repush_before_interval(tmp_path: Path) -> None:
    m = _monitor(tmp_path)
    _feed(m, 3, _flat())
    burst = _burst(_flat(), {SYMBOLS[0]: 10.4, SYMBOLS[1]: 10.4})
    assert len(m.evaluate(_snap(burst), now=DAY + timedelta(minutes=4))) == 2

    # 下一分钟继续加速（窗口涨幅 4% -> 5.3%），允许提前重推
    acc = _burst(_flat(), {SYMBOLS[0]: 10.95, SYMBOLS[1]: 10.95}, others=0.011)
    ev = m.evaluate(_snap(acc), now=DAY + timedelta(minutes=5))
    assert len(ev) == 2
    assert ev[0]["window_ret"] >= 0.052


def test_insufficient_buffer(tmp_path: Path) -> None:
    m = _monitor(tmp_path)
    # 只有 30 秒历史，不足窗口 60s 的 70%(42s) -> 不出信号
    m.evaluate(_snap(_flat()), now=DAY)
    burst = _burst(_flat(), {SYMBOLS[0]: 10.4, SYMBOLS[1]: 10.4})
    assert m.evaluate(_snap(burst), now=DAY + timedelta(seconds=30)) == []
    # 满 42 秒后同一批价格就该出信号（否则是「漏」而不是「等」）
    assert len(m.evaluate(_snap(burst), now=DAY + timedelta(seconds=50))) == 2


def test_daily_cap_per_symbol(tmp_path: Path) -> None:
    m = _monitor(tmp_path)
    _feed(m, 3, _flat())
    now = DAY + timedelta(minutes=4)
    total = 0
    p0 = p1 = 10.4
    p_other = PREV_CLOSE * 1.008               # 板块其余成员: 每分钟续涨 0.3%
    for step in range(12):
        pct = 0.03 + 0.005 * step             # 每分钟涨 3%、3.5%、4%…（持续加速）
        p0 = round(p0 * (1 + pct), 3)
        p1 = round(p1 * (1 + pct), 3)
        prices = {s: p_other for s in SYMBOLS}
        prices[SYMBOLS[0]] = p0
        prices[SYMBOLS[1]] = p1
        ev = m.evaluate(_snap(prices), now=now + timedelta(minutes=step))
        total += len(ev)
        p_other = round(p_other * 1.003, 4)
    assert 0 < total <= 2 * fast_rise.MAX_PUSH_PER_SYMBOL


def test_mild_rebound_pushed(tmp_path: Path) -> None:
    """个股当日 -5%、1 分钟内反抽 3.3%：超跌反弹，该推，并标出类型。"""
    m = _monitor(tmp_path)
    low = {s: 9.2 for s in SYMBOLS}            # 当日 -8%（窗口起点）
    _feed(m, 3, low)
    rebound = {s: 9.5 for s in SYMBOLS}        # 1 分钟 +3.3%，当日 -5%
    ev = m.evaluate(_snap(rebound), now=DAY + timedelta(minutes=4))
    assert len(ev) == 2
    assert ev[0]["day_kind"] == "超跌反弹"
    assert -0.06 < ev[0]["change_pct"] < 0
    assert "超跌反弹" in ev[0]["message"]


def test_crash_rebound_rejected(tmp_path: Path) -> None:
    """个股当日 -7.2%、反抽 3.1%：已破 -6% 下限，属崩盘反抽，不推。"""
    m = _monitor(tmp_path)
    low = {s: 9.0 for s in SYMBOLS}            # 当日 -10%
    _feed(m, 3, low)
    rebound = {s: 9.28 for s in SYMBOLS}       # 1 分钟 +3.1%，当日 -7.2%
    assert m.evaluate(_snap(rebound), now=DAY + timedelta(minutes=4)) == []


def test_crashed_sector_needs_wider_breadth(tmp_path: Path) -> None:
    """板块整体跌 2.6%、只有 2 只票动（板块窗口中位 +0.4%）：广度不够，不推；
    同样的广度在没重挫的板块里就推。"""
    m = _monitor(tmp_path)
    low = {s: 9.7 for s in SYMBOLS}            # 当日 -3%
    _feed(m, 3, low)
    # 2 只拉到 +3.3%，其余 4 只只 +0.25% -> 板块窗口中位数 0.25%
    # （过了 0.18% 的普涨线，但没过重挫板块要求的 0.36%）
    thin = {s: 9.7 * 1.0025 for s in SYMBOLS}  # 当日 -2.75%，属重挫板块
    thin[SYMBOLS[0]] = 9.7 * 1.033
    thin[SYMBOLS[1]] = 9.7 * 1.033
    assert m.evaluate(_snap(thin), now=DAY + timedelta(minutes=4)) == []

    # 同一批价格，但板块当日是红的（不是重挫板块）-> 0.18% 的普涨线就够
    m2 = _monitor(tmp_path / "up")
    base = {s: PREV_CLOSE for s in SYMBOLS}
    _feed(m2, 3, base)
    up = {s: PREV_CLOSE * 1.0025 for s in SYMBOLS}
    up[SYMBOLS[0]] = PREV_CLOSE * 1.035
    up[SYMBOLS[1]] = PREV_CLOSE * 1.035
    ev = m2.evaluate(_snap(up), now=DAY + timedelta(minutes=4))
    assert len(ev) == 2
    assert ev[0]["day_kind"] == "强势延续"


def test_up_stock_preferred_over_rebound(tmp_path: Path) -> None:
    """同板块里既有红盘票、又有深跌反抽票：红盘票优先占名额。"""
    m = _monitor(tmp_path)
    base = {s: 9.4 for s in SYMBOLS}           # 当日 -6%
    _feed(m, 3, base)
    prices = {s: 9.4 * 1.033 for s in SYMBOLS}  # 全员 +3.3%
    prices[SYMBOLS[5]] = 10.2                   # 这只当日 +2%，窗口 +8.5%
    prices[SYMBOLS[0]] = 9.85                   # 这只当日 -1.5%，窗口 +4.8%
    ev = m.evaluate(_snap(prices), now=DAY + timedelta(minutes=4))
    assert len(ev) == 2
    assert ev[0]["symbol"] == SYMBOLS[5]        # 红盘优先，哪怕窗口涨幅不是最高
    assert ev[0]["day_kind"] == "强势延续"


def test_only_top_tier_concept_pushed(tmp_path: Path) -> None:
    """两个板块同时满足，只推拉升只数最多的那一档，不拿次强板块凑数。"""
    data = tmp_path / "data"
    ext = data / "ext_data" / "ext_gn_ths"
    ext.mkdir(parents=True)
    strong = [f"60000{i}.SH" for i in range(1, 7)]
    weak = [f"00000{i}.SZ" for i in range(1, 7)]
    rows = [(s, "强板块") for s in strong] + [(s, "弱板块") for s in weak]
    pl.DataFrame(rows, schema=["symbol", "所属概念"], orient="row").write_parquet(
        ext / "part.parquet"
    )
    m = fast_rise.FastRiseMonitor(data, state_path=tmp_path / "state.json")
    flat = {s: 10.0 for s in strong + weak}

    def snap(prices):
        return pl.DataFrame([
            {"symbol": s, "close": p, "change_pct": p / 10.0 - 1, "amount": 5e8}
            for s, p in prices.items()
        ])

    for i in range(4):
        m.evaluate(snap(flat), now=DAY + timedelta(minutes=i))
    burst = {s: 10.08 for s in strong + weak}
    for s in strong[:3]:           # 强板块 3 只拉升
        burst[s] = 10.4
    for s in weak[:2]:             # 弱板块 2 只拉升
        burst[s] = 10.4
    ev = m.evaluate(snap(burst), now=DAY + timedelta(minutes=4))
    assert len(ev) == 2
    assert {e["sector_name"] for e in ev} == {"强板块"}


def test_records_all_two_pct_candidates_beyond_top2_and_cooldown(tmp_path: Path) -> None:
    """全量记录：>=2% 的候选全部进 records（不只推送 Top2），同票 60s 内不重复记。"""
    m = _monitor(tmp_path)
    _feed(m, 3, _flat())
    burst = _burst(_flat(), {
        SYMBOLS[0]: 10.4,    # +4.0%
        SYMBOLS[1]: 10.35,   # +3.5%
        SYMBOLS[2]: 10.25,   # +2.5%
        SYMBOLS[3]: 10.12,   # +1.2% 不达标
    })
    ev = m.evaluate(_snap(burst), now=DAY + timedelta(minutes=4))
    assert len(ev) == 2
    records = m.pop_records()
    assert [r["symbol"] for r in records] == [SYMBOLS[0], SYMBOLS[1], SYMBOLS[2]]
    assert all(ev[i] is records[i] for i in range(2))     # 推送事件复用记录对象
    assert all(r["window_ret"] >= 0.02 for r in records)
    assert all(r["window_seconds"] == 60 for r in records)
    assert records[0]["sector_name"] == "AI算力"           # 推送票带上板块信息
    assert records[2]["candidate_rank"] == 0              # 未推送 -> 落库 NULL
    assert m.pop_records() == []
    # 10 秒后同价：60s 记录冷却内不重复记
    m.evaluate(_snap(burst), now=DAY + timedelta(minutes=4, seconds=10))
    assert m.pop_records() == []


def test_records_include_non_concept_stock_and_exclude_crash_rebound(tmp_path: Path) -> None:
    """全市场口径：不在概念表里的 >=2% 票也记录；当日 <=-6% 的崩盘反抽不记录。"""
    extra = "300001.SZ"   # 不在 AI算力 概念表里
    crash = "300002.SZ"   # 当日 -10% 反抽，应被 MIN_DAY_PCT 过滤
    base = _snap(_flat())
    base = pl.concat([
        base,
        pl.DataFrame([
            {"symbol": extra, "name": "票300001", "close": 10.0, "change_pct": 0.0, "amount": 5e8},
            {"symbol": crash, "name": "票300002", "close": 9.0, "change_pct": -0.10, "amount": 5e8},
        ]),
    ])
    m2 = _monitor(tmp_path / "b")
    for i in range(4):
        m2.evaluate(base, now=DAY + timedelta(minutes=i))
    burst = _snap(_burst(_flat(), {SYMBOLS[0]: 10.4, SYMBOLS[1]: 10.4}))
    burst = pl.concat([
        burst,
        pl.DataFrame([
            {"symbol": extra, "name": "票300001", "close": 10.3, "change_pct": 0.03, "amount": 5e8},
            {"symbol": crash, "name": "票300002", "close": 9.25, "change_pct": -0.075, "amount": 5e8},
        ]),
    ])
    m2.evaluate(burst, now=DAY + timedelta(minutes=4))
    recs = m2.pop_records()
    syms = [r["symbol"] for r in recs]
    assert extra in syms
    assert crash not in syms
    assert all(r["window_ret"] >= 0.02 for r in recs)


def test_queue_records_flushes_batch_to_store(monkeypatch) -> None:
    """满 200 条立即批量写库（market=cn, currency=CNY），写成功后清空缓冲。"""
    calls: list[tuple] = []

    def fake_save(market, day, events, *, currency=""):
        calls.append((market, day, len(events), currency))
        return True

    from app.services import fast_rise_store

    monkeypatch.setattr(fast_rise_store, "save_events", fake_save)
    monkeypatch.setattr(fast_rise, "_record_buf", [])
    monkeypatch.setattr(fast_rise, "_record_buf_day", "")
    monkeypatch.setattr(fast_rise, "_record_buf_at", 0.0)
    recs = [{"symbol": f"{i:06d}.SZ", "ts": 1} for i in range(200)]
    fast_rise._queue_records(recs, DAY)
    assert calls == [("cn", "2026-12-04", 200, "CNY")]
    assert fast_rise._record_buf == []
