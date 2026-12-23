"""美股看盘服务的纯逻辑测试 (不触网)。

外部接口全部 monkeypatch 掉: 这里验证的是口径 (涨跌幅不用 f170)、榜单过滤、
涨跌家数的二分边界, 以及当日实时线的拼接条件 —— 这几处最容易静默算错。
"""

from __future__ import annotations

import json
import urllib.error
from datetime import datetime

import pytest

from app.services import us_intraday_curve as uc
from app.services import us_market as um
from app.services.us_market import US_TZ


@pytest.fixture(autouse=True)
def _clear_cache(monkeypatch):
    monkeypatch.setattr(um, "_universe_disk_path", lambda: None)
    um._cache.clear()
    um._secid_cache.clear()
    # 熔断状态是全局的: 不清会让后面的用例静默走短路分支, 变成假绿
    um._em_state.update(streak=0, until=0.0, cool=um._EM_COOLDOWN)
    um._universe_state.update(
        ts=0.0, value=None, source=None, fail_until=0.0, last_error=None, disk_loaded=False,
    )
    yield
    um._cache.clear()
    um._secid_cache.clear()
    um._em_state.update(streak=0, until=0.0, cool=um._EM_COOLDOWN)
    um._universe_state.update(
        ts=0.0, value=None, source=None, fail_until=0.0, last_error=None, disk_loaded=False,
    )


def _row(
    code: str, price: float, prev: float, *, amount: float = 1e8, name: str = "X", cap: float = 1e9,
) -> dict:
    return {
        "f2": price, "f3": 999.0, "f4": price - prev, "f5": 1000.0, "f6": amount,
        "f8": 1.0, "f12": code, "f13": 105, "f14": name, "f15": price, "f16": price,
        "f17": prev, "f18": prev, "f20": cap, "f21": cap, "f170": 12345, "f124": 1,
    }


def test_quote_row_computes_pct_from_price_not_f170():
    """f170 在 stock/get 里是 0.01% 单位, 直接用会放大 100 倍, 必须自己算。"""
    item = um._quote_row(_row("AAPL", 110.0, 100.0))
    assert item["change_pct"] == pytest.approx(10.0)
    assert item["change"] == pytest.approx(10.0)
    assert item["market"] == "NASDAQ"


def test_quote_row_handles_missing_prev_close():
    item = um._quote_row({"f12": "NEW", "f2": 5.0, "f18": 0})
    assert item["change_pct"] is None


def test_norm_symbol_strips_us_suffix():
    assert um._norm_symbol("aapl") == "AAPL"
    assert um._norm_symbol("AAPL.US") == "AAPL"


def test_secid_keeps_explicit_market_prefix():
    assert um._secid("105.AAPL") == "105.AAPL"
    assert um._secid("107.SPY") == "107.SPY"


def test_secid_maps_known_index_code_without_network():
    assert um._secid("SPX") == "100.SPX"
    assert um._secid("IWM") == "107.IWM"


def _mkt(code: str, pct: float, *, price: float | None = None,
         amount: float = 1e8, cap: float = 1e9, volume: float = 1e6) -> dict:
    """构造一行全市场数据 (东财 f 字段口径, 且 f3 与 f2/f18 自洽)。

    与 `_row` 的区别: `_row` 故意把 f3 填成 999 用来验证 `_quote_row` 不信 f3;
    全市场扫描的几个统计函数 (榜单/涨跌家数/情绪取样) 直接读 f3, 所以这里必须自洽。
    """
    prev = price / (1 + pct / 100.0) if price is not None else 100.0
    last = price if price is not None else prev * (1 + pct / 100.0)
    return {
        "f2": last, "f3": pct, "f5": volume, "f6": amount, "f8": 1.0,
        "f12": code, "f13": 105, "f14": code, "f18": prev, "f20": cap, "f21": cap,
    }


def test_ranking_filters_penny_and_illiquid(monkeypatch):
    rows = [
        _mkt("PENNY", 100.0, price=0.4),            # 股价 < $1
        _mkt("THIN", 25.0, price=5.0, amount=1e5),  # 成交额 < $2M
        _mkt("GOOD1", 11.1, price=10.0),
        _mkt("GOOD2", 11.1, price=20.0),
    ]
    monkeypatch.setattr(um, "_all_market_rows", lambda: rows)
    out = um.ranking("gainers")
    assert [r["symbol"] for r in out] == ["GOOD1", "GOOD2"]


def test_ranking_sorts_full_universe_not_just_first_pages(monkeypatch):
    """榜单从全量排序: 第 101 名开始的强势股也要能上榜 (旧实现只翻 4 页会漏)。"""
    rows = [_mkt(f"P{i}", 0.5, price=0.5) for i in range(100)]
    rows += [_mkt(f"G{i}", 30.0 - i, price=30.0) for i in range(100)]
    monkeypatch.setattr(um, "_all_market_rows", lambda: rows)
    out = um.ranking("gainers")
    assert len(out) == 30
    assert out[0]["symbol"] == "G0"
    assert out[0]["change_pct"] == pytest.approx(30.0)


def test_breadth_counts_from_full_rows(monkeypatch):
    """零轴两侧直接计数, 不再依赖分页二分。"""
    rows = ([_mkt(f"U{i}", 5.0) for i in range(100)]
            + [_mkt(f"u{i}", 1.0) for i in range(100)]
            + [_mkt(f"f{i}", 0.0) for i in range(40)]
            + [_mkt(f"D{i}", -2.0) for i in range(50)])
    monkeypatch.setattr(um, "_all_market_rows", lambda: rows)
    out = um.compute_breadth()
    assert out["total"] == 290
    assert out["up"] == 200
    assert out["flat"] == 40
    assert out["down"] == 50
    assert out["up_pct"] == pytest.approx(68.97, abs=0.01)


def test_breadth_handles_all_up_and_all_down(monkeypatch):
    monkeypatch.setattr(um, "_all_market_rows", lambda: [_mkt(f"S{i}", 3.0) for i in range(240)])
    out = um.compute_breadth()
    assert (out["up"], out["flat"], out["down"]) == (240, 0, 0)

    monkeypatch.setattr(um, "_all_market_rows", lambda: [_mkt(f"S{i}", -3.0) for i in range(240)])
    out = um.compute_breadth()
    assert (out["up"], out["flat"], out["down"]) == (0, 0, 240)


def test_breadth_distribution_matches_ashare_bands(monkeypatch):
    """涨跌分布 8 档与 A 股看板同口径 (左闭右开, 0 归 0~1%), 并给出平均/中位与 ±3% 强势家数。"""
    rows = [
        _mkt("A", 6.0), _mkt("B", 4.0), _mkt("C", 2.0), _mkt("D", 0.5),
        _mkt("E", 0.0), _mkt("F", -0.5), _mkt("G", -2.0), _mkt("H", -4.0), _mkt("I", -6.0),
    ]
    monkeypatch.setattr(um, "_all_market_rows", lambda: rows)
    out = um.compute_breadth()
    dist = {r["label"]: r["count"] for r in out["distribution"]}
    assert dist == {
        "<-5%": 1, "-5~-3%": 1, "-3~-1%": 1, "-1~0%": 1,
        "0~1%": 2, "1~3%": 1, "3~5%": 1, ">5%": 1,
    }
    assert sum(r["count"] for r in out["distribution"]) == out["total"] == 9
    assert out["median_pct"] == pytest.approx(0.0)
    assert out["avg_pct"] == pytest.approx(0.0, abs=0.01)
    assert out["strong_up"] == 2
    assert out["strong_down"] == 2
    assert out["strong_threshold"] == 3.0


def test_breadth_distribution_half_open_boundaries(monkeypatch):
    """边界值归属: 5.0 → >5%, 3.0 → 3~5%, -1.0 → -1~0%, -3.0 → -3~-1%, -5.0 → -5~-3%。"""
    rows = [_mkt("A", 5.0), _mkt("B", 3.0), _mkt("C", 1.0), _mkt("D", -1.0), _mkt("E", -3.0), _mkt("F", -5.0)]
    monkeypatch.setattr(um, "_all_market_rows", lambda: rows)
    dist = {r["label"]: r["count"] for r in um.compute_breadth()["distribution"]}
    assert dist == {
        "<-5%": 0, "-5~-3%": 1, "-3~-1%": 1, "-1~0%": 1,
        "0~1%": 0, "1~3%": 1, "3~5%": 1, ">5%": 1,
    }


@pytest.mark.parametrize(
    ("hour", "minute", "weekday", "expected"),
    [
        (3, 0, 2, "closed"),
        (9, 0, 2, "pre"),
        (9, 30, 2, "open"),
        (15, 59, 2, "open"),
        (16, 1, 2, "post"),
        (20, 30, 2, "closed"),
        (10, 0, 5, "closed"),
    ],
)
def test_market_state_boundaries(hour, minute, weekday, expected):
    # 2026-11-23 是周一, +weekday 取对应星期
    now = datetime(2026, 11, 23 + weekday, hour, minute, tzinfo=US_TZ)
    assert um.market_state(now)["state"] == expected


def test_append_live_bar_skips_without_volume(monkeypatch):
    bars = [{"date": "2026-11-25", "open": 1, "high": 1, "low": 1, "close": 1, "volume": 1}]
    assert um._append_live_bar(bars, {"price": 10.0, "volume": 0}) is False
    assert len(bars) == 1


def test_append_live_bar_appends_once_per_day():
    bars = [{"date": "2026-11-25", "open": 1, "high": 1, "low": 1, "close": 1, "volume": 1}]
    quote = {"price": 12.0, "open": 11.0, "high": 12.5, "low": 10.8, "volume": 500, "amount": 6000.0}
    assert um._append_live_bar(bars, quote) is True
    assert bars[-1]["live"] is True
    assert bars[-1]["close"] == 12.0
    # 同一天再调用不应重复追加
    assert um._append_live_bar(bars, quote) is False
    assert len(bars) == 2


def _tx_quote_fields(**over):
    fields = [""] * 40
    fields[1] = "苹果"
    fields[2] = "AAPL.OQ"
    fields[3] = "358.87"
    fields[4] = "355.58"
    fields[5] = "358.21"
    fields[6] = "6847293"
    fields[30] = "2026-11-27 10:42:00"
    fields[32] = "0.93"
    fields[33] = "358.90"
    fields[34] = "355.64"
    fields[37] = "2448313534"
    for key, value in over.items():
        fields[int(key[1:])] = value
    return fields


def test_parse_tencent_quote_drops_exchange_suffix():
    row = um._parse_tencent_quote(_tx_quote_fields())
    # 报价里是 AAPL.OQ, 对外必须还原成裸代码, 否则前端 symbol 比较会失配
    assert row["symbol"] == "AAPL"
    assert row["price"] == 358.87
    assert row["prev_close"] == 355.58
    assert row["amount"] == 2448313534.0
    assert row["quote_time"] == "2026-11-27 10:42:00"


def test_parse_tencent_quote_falls_back_to_computed_pct():
    # 腾讯偶尔不给 f32 涨跌幅, 此时按现价/昨收自行计算
    row = um._parse_tencent_quote(_tx_quote_fields(f32=""))
    assert row["change_pct"] == pytest.approx((358.87 / 355.58 - 1) * 100, rel=1e-6)


def test_session_minutes_covers_us_session():
    minutes = um._session_minutes()
    assert len(minutes) == um.US_SESSION_MINUTES == 390
    assert minutes[0] == "09:30"
    assert minutes[-1] == "15:59"
    assert "12:00" in minutes  # 美股中午不休市, 这点与 A 股不同


def test_intraday_diffs_cumulative_volume_and_stops_at_last_bar(monkeypatch):
    monkeypatch.setattr(um, "_tencent_code", lambda symbol: "usAAPL.OQ")

    def fake_json(url, timeout=12.0):
        # 缺 09:31 (停牌/无成交), 且只到 09:33 —— 不能把后面的分钟补成平价
        rows = ["0930 100.0 1000", "0932 101.0 1500", "0933 102.0 2500"]
        return {"data": {"usAAPL.OQ": {
            "data": {"data": rows, "date": "20261127"},
            "qt": {"usAAPL.OQ": _tx_quote_fields(f3="102.0", f4="99.0")},
        }}}

    monkeypatch.setattr(um, "_http_json_url", fake_json)
    out = um._intraday_from_tencent("AAPL")

    assert out["date"] == "2026-11-27"
    assert out["prev_close"] == 99.0
    assert [b["time"] for b in out["bars"]] == ["09:30", "09:31", "09:32", "09:33"]
    assert [b["volume"] for b in out["bars"]] == [1000.0, 0.0, 500.0, 1000.0]
    # 缺分钟沿用前一分钟价格, 保证均价线连续
    assert out["bars"][1]["price"] == 100.0
    assert out["bars"][-1]["cum_volume"] == 2500.0
    assert out["bars"][-1]["cum_amount"] == 1000 * 100 + 500 * 101 + 1000 * 102
    assert out["avg"] == pytest.approx(out["bars"][-1]["cum_amount"] / 2500)
    assert out["high"] == 102.0
    assert out["low"] == 100.0


def test_daily_from_tencent_reads_open_close_high_low_order(monkeypatch):
    monkeypatch.setattr(um, "_tencent_code", lambda symbol: "usAAPL.OQ")

    def fake_json(url, timeout=12.0):
        # 腾讯顺序是 开/收/高/低, 与 OHLC 的 开/高/低/收 不同, 极易写错
        rows = [
            ["2026-11-25", "353.48", "355.58", "356.75", "345.13", "54285255", {}, "0.37", "19139139269", "", "0.00"],
            ["2026-11-27", "358.21", "358.55", "358.90", "355.64", "6491264", {}, "0.04", "2320911413", "", "0.04"],
        ]
        return {"data": {"usAAPL.OQ": {"day": rows}}}

    monkeypatch.setattr(um, "_http_json_url", fake_json)
    bars = um._daily_from_tencent("AAPL", 30)
    assert len(bars) == 2
    assert bars[0]["open"] == 353.48 and bars[0]["close"] == 355.58
    assert bars[0]["high"] == 356.75 and bars[0]["low"] == 345.13
    assert bars[0]["amount"] == 19139139269.0
    assert bars[0]["change_pct"] is None  # 首根没有前收, 不编造涨跌幅
    assert bars[1]["change_pct"] == pytest.approx((358.55 / 355.58 - 1) * 100, rel=1e-4)


# ── 情绪动量取样: 必须剔掉微盘妖股 ─────────────────────────────────────
def test_sentiment_sample_drops_micro_cap_rockets(monkeypatch):
    """涨幅榜头部常被市值几千万的微盘股占满 (实测前 20 只中位市值 0.03B、前 10 均值
    +64%), 直接用均值会把动量维顶到 100。过滤市值后取中位数才代表主流资金。"""
    rows = [
        _mkt("TINY1", 200.0, cap=5e7),      # +200%, 市值 $50M → 必须剔
        _mkt("TINY2", 120.0, cap=8e7),      # +120%, 市值 $80M → 必须剔
        _mkt("MID1", 10.0, cap=3e9),
        _mkt("MID2", 8.0, cap=5e9),
        _mkt("MID3", 4.0, cap=4e9),
        _mkt("DN1", -5.0, cap=4e9),
        _mkt("DN2", -3.0, cap=6e9),
        _mkt("DN3", -2.0, cap=3e9),
    ]
    monkeypatch.setattr(um, "_all_market_rows", lambda: rows)

    out = um.sentiment_sample()
    assert out["n_gain"] == 3
    assert out["n_lose"] == 3
    assert out["gain_pct"] == pytest.approx(8.0)    # 中位数, 不是 +68% 的均值
    assert out["lose_pct"] == pytest.approx(-3.0)
    assert out["mid_pct"] == pytest.approx(2.5)


def test_sentiment_sample_drops_illiquid_mid_caps(monkeypatch):
    """有市值但没成交量的中盘股同样剔除 —— 无量拉升不代表主流资金。"""
    rows = [
        _mkt("THIN", 30.0, cap=5e9, amount=1e6),  # 成交额 $1M < 2000 万
        _mkt("OK1", 10.0, cap=3e9, amount=5e7),
        _mkt("OK2", 5.0, cap=3e9, amount=5e7),
        _mkt("OK3", 2.0, cap=3e9, amount=5e7),
    ]
    monkeypatch.setattr(um, "_all_market_rows", lambda: rows)

    out = um.sentiment_sample()
    assert out["n_gain"] == 3
    assert out["gain_pct"] == pytest.approx(5.0)   # 无量那只没把中位数拉高
    assert out["lose_pct"] is None       # 跌榜无样本
    assert out["mid_pct"] is None        # 两侧缺一 → 不给中点, 避免半截结论


def test_sentiment_sample_ignores_negative_in_gain_side(monkeypatch):
    """全市场普跌时涨榜不能拿绿盘充数 —— 只收 pct > 0 的样本。"""
    rows = [_mkt(f"N{i}", -1.0 * (i + 1), cap=5e9, amount=5e7) for i in range(10)]
    monkeypatch.setattr(um, "_all_market_rows", lambda: rows)
    out = um.sentiment_sample()
    assert out["gain_pct"] is None
    assert out["lose_pct"] is not None


def test_sentiment_sample_requires_minimum_symbols(monkeypatch):
    """样本不足 3 只时返回 None, 由前端按中性处理, 不能用 1~2 只编出一个分数。"""
    rows = [_mkt("ONLY", 10.0, cap=3e9), _mkt("DN", -5.0, cap=3e9)]
    monkeypatch.setattr(um, "_all_market_rows", lambda: rows)

    out = um.sentiment_sample()
    assert out["n_gain"] == 1
    assert out["gain_pct"] is None
    assert out["mid_pct"] is None


# ── 成交量对比: 分子分母必须同源, 且要认半日市 ──────────────────────────────
def _vol_rows(days: int = 21, base: float = 100.0, last: float = 40.0):
    """前 days-1 天基准量 + 最后一根 (当日) 量。"""
    rows = [(f"2026-10-{i + 1:02d}", base) for i in range(days - 1)]
    rows.append(("2026-11-27", last))
    return rows


def _patch_volume(monkeypatch, *, pct=100.0, minutes=390, rows=None, state="closed"):
    rows = rows or _vol_rows()
    monkeypatch.setattr(um, "market_state", lambda: {"state": state, "et_date": "2026-11-27"})
    monkeypatch.setattr(um, "_session_progress", lambda _s: pct)
    monkeypatch.setattr(um, "_tx_index_session", lambda _c: {"minutes": minutes})
    monkeypatch.setattr(um, "_tencent_index_volumes", lambda _c, count=45: rows)


def _patch_curve(monkeypatch, *, seq=50.0, days=20, curves=None):
    """注入一条线性累计曲线 (share = seq/390), 让 pace 的整除关系可直接验算。

    只替数据不替逻辑: `available()` / `pace()` 仍走真实代码, 这样测的是
    「曲线怎么用」而不是「桩怎么算」。
    """
    curve = tuple(i / 390 for i in range(391))
    state = {"mtime": 1, "curves": curves if curves is not None else {"SPX": curve},
             "days": {"SPX": days} if curves is None else {}, "n_days": days,
             "from": "2026-11-01", "to": "2026-11-27"}
    monkeypatch.setattr(uc, "_STATE", state)
    monkeypatch.setattr(uc, "_ensure", lambda: None)
    monkeypatch.setattr(uc, "seq_now", lambda _dt=None: seq)


def _clear_curve(monkeypatch):
    """模拟「曲线还没攒够样本」: 空曲线 + 空天数。"""
    monkeypatch.setattr(uc, "_STATE", {"mtime": 1, "curves": {}, "days": {},
                                       "n_days": 0, "from": "", "to": ""})
    monkeypatch.setattr(uc, "_ensure", lambda: None)
    monkeypatch.setattr(uc, "seq_now", lambda _dt=None: 50.0)


def test_volume_stats_uses_same_source_for_numerator_and_baseline(monkeypatch):
    """分子必须取腾讯最后一根, 不能混东财 f5 —— 实测东财 100.NDX 的 f5 是纳指综合
    量级 (47 亿股), 拿它比腾讯 usNDX 的 18 亿均量会算出 2.6 倍假放量。"""
    _patch_volume(monkeypatch)
    out = um.volume_stats()

    assert out["avg_ratio"] == pytest.approx(0.4)
    item = out["items"][0]
    assert item["volume"] == pytest.approx(40.0)     # 最后一根, 不是均量
    assert item["baseline"] == pytest.approx(100.0)  # 前 20 根, 不含当日
    assert item["ratio"] == pytest.approx(0.4)
    assert item["is_today"] is True


def test_volume_stats_recognises_half_day(monkeypatch):
    """半日市 13:00 就收盘, 分时累计量停在 250/390 分钟。若仍按钟表 100% 折算,
    节奏倍数会被系统性低估一半 —— 必须把进度截到真实收盘点。"""
    _patch_volume(monkeypatch, pct=100.0, minutes=250, state="open")
    _patch_curve(monkeypatch, seq=250.0)
    out = um.volume_stats()

    assert out["half_day"] is True
    assert out["session_pct"] == pytest.approx(250 / 390 * 100, abs=0.1)
    # 分母用「250 分钟时的典型累计占比」= 250/390, 与半日市的真实进度一致
    assert out["items"][0]["pace_ratio"] == pytest.approx(0.4 / (250 / 390), abs=0.01)
    assert out["items"][0]["typical_share"] == pytest.approx(250 / 390 * 100, abs=0.1)
    assert out["pace_basis"] == "curve"


def test_volume_stats_does_not_mistake_normal_day_for_half_day(monkeypatch):
    """盘中 10 点时量本来就只走了 8%, 光看 minutes < 390 会把每天都判成半日市。"""
    _patch_volume(monkeypatch, pct=8.0, minutes=31, state="open")
    _patch_curve(monkeypatch, seq=31.0)
    out = um.volume_stats()

    assert out["half_day"] is False
    assert out["session_pct"] == pytest.approx(8.0)
    # 曲线口径下「太早」按分钟序号判, 不再按时间百分比: seq=31 已够
    assert out["items"][0]["pace_ratio"] == pytest.approx(0.4 / (31 / 390), abs=0.05)

    # 开盘头 1 分钟 (seq<1.5) 不给: 那根含集合竞价, 单个 tick 的误差会被放大
    um._cache.clear()
    _patch_curve(monkeypatch, seq=1.0)
    assert um.volume_stats()["items"][0]["pace_ratio"] is None


def test_volume_stats_no_linear_fallback_when_curve_missing(monkeypatch):
    """曲线未建成时不许拿「时间进度」顶替分母 —— 那是把早盘量放大 2~4 倍的元凶。"""
    _patch_volume(monkeypatch, pct=11.3, minutes=44, state="open")
    _clear_curve(monkeypatch)
    um._cache.clear()
    out = um.volume_stats()

    assert out["pace_basis"] is None
    item = out["items"][0]
    assert item["pace_ratio"] is None
    assert item["typical_share"] is None
    # 只保留「累计 ÷ 中位量」这个不做任何折算的口径
    assert item["ratio"] == pytest.approx(0.4)
    assert out["avg_ratio"] == pytest.approx(0.4)
    assert out["curve"]["available"] is False


def test_volume_stats_skips_index_without_history(monkeypatch):
    _patch_volume(monkeypatch, rows=[("2026-11-27", 40.0)])
    out = um.volume_stats()

    assert out["items"] == []
    assert out["avg_ratio"] is None
    assert set(out["errors"]) == {"SPX", "NDX", "DJIA"}


# ── 换手 / 量比 / 60日趋势: 全市场分布统计 ──────────────────────────────────
def _patch_activity(monkeypatch, rows, *, half_day=False, pct=100.0):
    monkeypatch.setattr(um, "_all_market_rows", lambda: rows)
    monkeypatch.setattr(um, "_session_info", lambda: {
        "state": {"state": "closed"}, "pct": pct, "minutes": 390,
        "half_day": half_day, "errors": {},
    })


def _act(f8=None, f10=None, f24=None, f25=None, f3=None):
    row = {"f8": f8, "f10": f10, "f24": f24, "f25": f25, "f3": f3}
    return {k: v for k, v in row.items() if v is not None}


def test_activity_median_ignores_micro_cap_outliers(monkeypatch):
    """换手率均值毫无意义: 实测全市场均值 9.64% 而中位仅 0.43%, 差 22 倍 ——
    微盘股换手动辄几百个点。宁可只给中位数, 不能给一个会被极端值带偏的平均值。"""
    _patch_activity(monkeypatch, [
        _act(f8=0.4), _act(f8=0.5), _act(f8=0.6), _act(f8=800.0),
    ])
    out = um.activity_stats()

    assert out["turnover"]["median"] == pytest.approx(0.55)
    assert out["turnover"]["n"] == 4
    assert "avg" not in out["turnover"]


def test_activity_high_turnover_and_vol_ratio_shares(monkeypatch):
    rows = [
        _act(f8=6.0, f10=1.8),   # 高换手 + 放量
        _act(f8=5.0, f10=1.5),   # 阈值含等号
        _act(f8=1.0, f10=0.6),   # 缩量
        _act(f8=0.5, f10=0.7),   # 缩量边界, 含等号
    ]
    _patch_activity(monkeypatch, rows)
    out = um.activity_stats()

    assert out["turnover"]["high_count"] == 2
    assert out["turnover"]["high_pct"] == pytest.approx(50.0)
    assert out["vol_ratio"]["high_pct"] == pytest.approx(50.0)
    assert out["vol_ratio"]["low_pct"] == pytest.approx(50.0)


def test_activity_half_day_rescales_vol_ratio(monkeypatch):
    """11-27 半日市: 量比中位 0.41、86% 个股「缩量」—— 分母是全天均量而分子只走了
    250/390 的时间, 这是折算问题不是市场问题。半日市必须还原成全天等效。"""
    rows = [_act(f8=1.0, f10=0.4), _act(f8=1.0, f10=0.4)]
    _patch_activity(monkeypatch, rows, half_day=True, pct=50.0)
    out = um.activity_stats()

    assert out["vol_ratio"]["adjusted"] is True
    assert out["vol_ratio"]["median"] == pytest.approx(0.8)
    # 折算前 100% 会被判成缩量, 折算后 0.8 > 0.7 不再是缩量
    assert out["vol_ratio"]["low_pct"] == pytest.approx(0.0)


def test_activity_trend_buckets_are_half_open(monkeypatch):
    """分档必须左闭右开, 否则 0% 会同时落进两个桶, 合计超过 100%。"""
    rows = [
        _act(f24=-40.0), _act(f24=-30.0), _act(f24=-15.0),
        _act(f24=0.0), _act(f24=15.0), _act(f24=30.0),
    ]
    _patch_activity(monkeypatch, rows)
    out = um.activity_stats()
    counts = [b["count"] for b in out["trend"]["buckets"]]

    assert counts == [1, 1, 1, 1, 1, 1]      # 边界值各归入其右侧桶, 六个样本正好一桶一个
    assert sum(counts) == len(rows)          # 不漏不重
    assert out["trend"]["up60_pct"] == pytest.approx(33.3)    # 15 / 30 两个 > 0
    assert out["trend"]["strong60_pct"] == pytest.approx(16.7)  # 仅 30 达到 ≥20


# ── 加权 / 等权背离 ────────────────────────────────────────────────────────
def _drow(code: str, pct: float, cap: float, name: str = "X") -> dict:
    return {"f12": code, "f14": name, "f3": pct, "f20": cap}


def test_dispatch_equal_weight_excludes_micro_caps(monkeypatch):
    """等权必须剔微盘。实测 11-27 全样本均值 1.99% 而中位 1.12%: 差异全在几只
    +200% 的微盘股上, 直接拿全样本均值当「个股体感」会把普涨读成狂热。"""
    rows = [
        _drow("BIG1", 2.0, 800e9),
        _drow("BIG2", -1.0, 400e9),
        _drow("MID1", 5.0, 5e9),
        _drow("TINY", 200.0, 5e7),   # 微盘妖股, 只能进加权 (权重近零) 与中位, 不能进等权
    ]
    monkeypatch.setattr(um, "_all_market_rows", lambda: rows)
    out = um.dispatch_stats()

    total = 800e9 + 400e9 + 5e9 + 5e7
    weighted = (800e9 * 2 + 400e9 * -1 + 5e9 * 5 + 5e7 * 200) / total
    assert out["weighted_pct"] == pytest.approx(weighted, abs=1e-3)
    assert out["equal_n"] == 3
    assert out["equal_pct"] == pytest.approx((2.0 - 1.0 + 5.0) / 3, abs=1e-3)
    assert out["median_pct"] == pytest.approx(3.5)          # (-1, 2, 5, 200) → 3.5
    # 加权远低于等权: 大票跌, 小票暴涨 —— 正是「窄幅」的反面
    assert out["divergence"] < -0.9


def test_dispatch_contribution_is_weight_times_pct(monkeypatch):
    """贡献度 = 市值权重 × 涨跌幅, 单位是「百分点」, 不是涨跌幅本身。
    前 10 只贡献之和可以直接与加权涨幅相除, 得出「靠几家撑起来」。"""
    rows = [_drow("A", 10.0, 90e9), _drow("B", -2.0, 10e9)]
    monkeypatch.setattr(um, "_all_market_rows", lambda: rows)
    out = um.dispatch_stats()

    assert out["weighted_pct"] == pytest.approx(0.9 * 10 + 0.1 * -2, abs=1e-3)
    assert out["top"][0]["symbol"] == "A"
    assert out["top"][0]["contrib"] == pytest.approx(9.0, abs=1e-3)
    assert out["bottom"][0]["symbol"] == "B"
    assert out["bottom"][0]["contrib"] == pytest.approx(-0.2, abs=1e-3)


def test_dispatch_cap_weighted_breadth_differs_from_count_breadth(monkeypatch):
    """「上涨市值占比」与「上涨家数占比」是两个数: 前者高后者低 = 大票撑着。"""
    rows = [_drow("BIG", 1.0, 900e9), _drow("S1", -1.0, 30e9), _drow("S2", -1.0, 30e9)]
    monkeypatch.setattr(um, "_all_market_rows", lambda: rows)
    out = um.dispatch_stats()

    assert out["cap_up_pct"] == pytest.approx(900 / 960 * 100, abs=0.1)
    assert out["count_up_pct"] == pytest.approx(100 / 3, abs=0.1)


def test_strip_dual_class_keeps_primary_ticker():
    """多股份类别只留成交额最大的主代码; 同名但市值差很多的不同公司不合并。"""
    rows = [
        {"f12": "GOOGL", "f14": "谷歌-A", "f6": 6.4e9, "f20": 3564e9},
        {"f12": "GOOG", "f14": "谷歌-C", "f6": 3.8e9, "f20": 3516e9},
        {"f12": "FOXA", "f14": "福克斯公司-A", "f6": 306e6, "f20": 41.5e9},
        {"f12": "FOX", "f14": "福克斯公司-B", "f6": 48e6, "f20": 37.1e9},
        {"f12": "UBSI", "f14": "联合银行", "f6": 40e6, "f20": 5.5e9},
        {"f12": "UNB", "f14": "联合银行", "f6": 0.08e6, "f20": 0.11e9},
        {"f12": "SPCE", "f14": "维珍银河", "f6": 7e6, "f20": 0.17e9},
        {"f12": "SPFI", "f14": "维珍银河", "f6": 5e6, "f20": 0.69e9},
    ]
    kept = {r["f12"] for r in um._strip_dual_class(rows)}
    assert kept == {"GOOGL", "FOXA", "UBSI", "UNB", "SPCE", "SPFI"}


def test_strip_dual_class_dedupes_same_symbol_prefix_match():
    """腾讯批量报价按前缀会带回同公司另一类别且挂在同一 f12 下: 留成交额大的那条。"""
    rows = [
        {"f12": "HEI", "f14": "海科航空", "f6": 144e6, "f20": 48.4e9},
        {"f12": "HEI", "f14": "海科航空", "f6": 117e6, "f20": 35.7e9},
        {"f12": "BRK", "f14": "伯克希尔", "f6": 133e6, "f20": 1243e9},
        {"f12": "BRK", "f14": "伯克希尔B", "f6": 2221e6, "f20": 1241e9},
    ]
    kept = um._strip_dual_class(rows)
    assert [(r["f12"], r["f14"]) for r in kept] == [("HEI", "海科航空"), ("BRK", "伯克希尔B")]


def test_dispatch_does_not_double_count_dual_class(monkeypatch):
    """GOOGL/GOOG 各报全公司市值, 不剔除等于把 Alphabet 权重翻倍。"""
    rows = [
        {"f12": "GOOGL", "f14": "谷歌-A", "f3": 1.0, "f6": 6.4e9, "f20": 3564e9},
        {"f12": "GOOG", "f14": "谷歌-C", "f3": 0.0, "f6": 3.8e9, "f20": 3516e9},
        {"f12": "XYZ", "f14": "其他公司", "f3": 0.0, "f6": 1e9, "f20": 100e9},
    ]
    monkeypatch.setattr(um, "_tx_all_rows", lambda: rows)
    um._cache.clear()
    out = um.dispatch_stats()
    assert out["n"] == 2
    assert out["weighted_pct"] == pytest.approx(3564 / 3664, abs=1e-3)
    assert out["top"][0]["symbol"] == "GOOGL"
    assert out["top"][0]["contrib"] == pytest.approx(3564 / 3664, abs=1e-3)
    assert "GOOG" not in [x["symbol"] for x in out["top"]]
    um._cache.clear()


# ── VIX 与期限结构 ─────────────────────────────────────────────────────────
def _quotes(vix=23.81, vix9d=24.1, vix3m=23.82, vvix=107.84, time="2026-11-27T13:15:00"):
    def node(last):
        return {"last": last, "high": last * 1.1, "low": last * 0.9, "time": time}
    return ({"vix": node(vix), "vix9d": node(vix9d), "vix3m": node(vix3m), "vvix": node(vvix)}, {})


def test_vix_prev_close_from_history_not_realtime_field(monkeypatch):
    """CBOE 实时 JSON 的 prev_day_close 实测返回当前价 (23.81), 用它算会得到 -18.8%,
    真实是 26.80 → 23.81 = -11.16%。前收只能从历史日线取。"""
    um._cache_put("vol_quotes", _quotes())
    monkeypatch.setattr(um, "_vix_history", lambda: [
        ("2026-11-25", 25.0), ("2026-11-26", 26.80), ("2026-11-27", 23.81),
    ])
    out = um.volatility_stats()

    assert out["vix"]["prev"] == pytest.approx(26.80)
    assert out["vix"]["change"] == pytest.approx(-2.99, abs=0.01)
    assert out["vix"]["change_pct"] == pytest.approx(-11.16, abs=0.01)
    assert out["prev_source"] == "cboe_history"


def test_vix_prev_close_when_history_lags_today(monkeypatch):
    """盘中历史日线还没写入当日 bar 时, 最后一根就是前收 —— 不能再去取倒数第二根。"""
    um._cache_put("vol_quotes", _quotes())
    monkeypatch.setattr(um, "_vix_history", lambda: [("2026-11-25", 25.0), ("2026-11-26", 26.80)])
    out = um.volatility_stats()

    assert out["vix"]["prev"] == pytest.approx(26.80)


def test_vix_falls_back_to_sina_when_history_missing(monkeypatch):
    """历史未就绪时不能只显示一个没有涨跌的绝对值, 用新浪兜底并标明来源。"""
    um._cache_put("vol_quotes", _quotes())
    monkeypatch.setattr(um, "_vix_history", lambda: [])
    monkeypatch.setattr(um, "_sina_vix", lambda: {"prev": 26.81, "last": 23.81})
    out = um.volatility_stats()

    assert out["prev_source"] == "sina_fallback"
    assert out["vix"]["prev"] == pytest.approx(26.81)


@pytest.mark.parametrize("vix3m,state", [
    (20.0, "backwardation"),   # 23.81/20 = 1.19 倒挂
    (23.82, "flat"),           # 1.000 临界 (11-27 实测值)
    (30.0, "contango"),        # 0.79 正价差
])
def test_term_structure_three_states(monkeypatch, vix3m, state):
    """1.05/0.98 两条阈值是分界: 11-27 恰好 0.9996, 不能简单二分成「平静」。"""
    um._cache_put("vol_quotes", _quotes(vix3m=vix3m))
    monkeypatch.setattr(um, "_vix_history", lambda: [("2026-11-27", 23.81)])
    out = um.volatility_stats()

    assert out["term"]["state"] == state
    assert out["term"]["ratio"] == pytest.approx(23.81 / vix3m, abs=1e-3)


def test_vix_ma20_and_one_year_percentile_exclude_today(monkeypatch):
    """20日均与一年分位都不能把当日算进去, 否则「均线上方」会自我实现。"""
    hist = [(f"2026-01-{i + 1:02d}", 10.0 + i) for i in range(20)]  # 10..29
    hist.append(("2026-11-27", 100.0))                                # 当日暴涨
    um._cache_put("vol_quotes", _quotes(vix=100.0))
    monkeypatch.setattr(um, "_vix_history", lambda: hist)
    out = um.volatility_stats()

    assert out["vix"]["ma20"] == pytest.approx(19.5)      # (10..29) 均值, 不含 100
    assert out["vix"]["pct_1y"] == pytest.approx(100.0)   # 高于全部历史


def test_activity_today_counts_pm5_moves(monkeypatch):
    """家数只说「多少只涨」, 不说涨多少: 补 ±5% 家数与中位涨跌幅才能区分
    「普涨」和「多数微涨、少数暴涨」。阈值含等号。"""
    _patch_activity(monkeypatch, [
        _act(f3=6.0), _act(f3=5.0), _act(f3=-5.0), _act(f3=0.0), _act(f3=2.0),
    ])
    out = um.activity_stats()

    assert out["today"]["up5_count"] == 2
    assert out["today"]["down5_count"] == 1
    assert out["today"]["median"] == pytest.approx(2.0)
    assert out["today"]["up5_pct"] == pytest.approx(40.0)


def test_index_ma_uses_last_close_and_full_window(monkeypatch):
    """MA 必须用最近 N 根(含当日未收盘 bar)算, 偏离 = 现价÷MA−1; 不足 21 根直接跳过。"""
    def fake_daily(code: str, days: int):
        base = 100.0 if code == "QQQ" else 200.0
        # 前 40 根 100/200, 之后 10 根 110/220 -> MA20 = 105/210, MA50 = 102/204
        prices = [base] * 40 + [base * 1.1] * 10
        return [{"date": f"2026-01-{i + 1:02d}", "close": p, "high": p, "low": p, "open": p}
                for i, p in enumerate(prices)]

    monkeypatch.setattr(um, "_daily_from_tencent", fake_daily)
    rows = {r["symbol"]: r for r in um.index_ma_stats()}

    assert set(rows) == {"QQQ", "SPY"}
    assert rows["QQQ"]["last"] == pytest.approx(110.0)
    assert rows["QQQ"]["ma20"] == pytest.approx(105.0)
    assert rows["QQQ"]["dev20"] == pytest.approx(110 / 105 * 100 - 100, abs=0.01)
    assert rows["QQQ"]["dev50"] == pytest.approx(110 / 102 * 100 - 100, abs=0.01)
    assert rows["SPY"]["ma20"] == pytest.approx(210.0)


# ── QQQ / SPY 成分广度 ────────────────────────────────────────────────────

def _mini_xlsx(rows: list[tuple[str, str, str]]) -> bytes:
    """造一个最小 xlsx: 三列 (Name/Ticker/CUSIP), 够 _xlsx_tickers 解析就行。"""
    import io
    import zipfile
    from xml.sax.saxutils import escape

    shared: list[str] = []

    def sid(text: str) -> int:
        if text not in shared:
            shared.append(text)
        return shared.index(text)

    body = []
    for i, row in enumerate(rows, start=1):
        cells = "".join(
            f'<c r="{col}{i}" t="s"><v>{sid(val)}</v></c>'
            for col, val in zip("ABC", row)
        )
        body.append(f'<row r="{i}">{cells}</row>')
    sheet = (
        '<?xml version="1.0" encoding="UTF-8"?>'
        '<worksheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main">'
        f'<sheetData>{"".join(body)}</sheetData></worksheet>'
    )
    strings = (
        '<?xml version="1.0" encoding="UTF-8"?>'
        '<sst xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main">'
        + "".join(f"<si><t>{escape(t)}</t></si>" for t in shared)
        + "</sst>"
    )
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        zf.writestr("xl/sharedStrings.xml", strings)
        zf.writestr("xl/worksheets/sheet1.xml", sheet)
    return buf.getvalue()


def test_xlsx_tickers_skips_disclaimer_rows():
    """SSGA 文件尾部大段免责声明, 只有带 9 位 CUSIP 的行才是持仓。"""
    raw = _mini_xlsx([
        ("Name", "Ticker", "Identifier"),
        ("APPLE INC", "AAPL", "037833100"),
        ("BERKSHIRE HATHAWAY INC CL B", "BRK.B", "084670702"),
        ("The performance data quoted represents past performance.", "here", "x"),
        ("CASH", "USD", "-"),
    ])
    assert um._xlsx_tickers(raw) == ["AAPL", "BRK.B"]


def test_qqq_constituents_reads_nasdaq_rows(monkeypatch):
    rows = [{"symbol": f"T{i:02d}"} for i in range(100)]
    monkeypatch.setattr(um, "_json_with_headers",
                        lambda *a, **k: {"data": {"data": {"rows": rows}}})
    out = um._qqq_constituents()
    assert len(out) == 100 and out[0] == "T00"


def test_qqq_constituents_rejects_short_list(monkeypatch):
    """名单只剩几十只说明接口改版了, 宁可报错也不要拿残名单去算广度。"""
    monkeypatch.setattr(um, "_json_with_headers",
                        lambda *a, **k: {"data": {"data": {"rows": [{"symbol": "AAPL"}]}}})
    with pytest.raises(um.UsMarketError):
        um._qqq_constituents()


def test_constituent_breadth_excludes_missing_bars():
    """腾讯取不到的代码(如双重上市)不进分母, 否则占比会被压低。"""
    flags = {
        "AAPL": {"ma20": True, "ma50": False, "date": "2026-11-27"},
        "MSFT": {"ma20": False, "ma50": True, "date": "2026-11-27"},
        "NVDA": {"ma20": True, "ma50": True, "date": "2026-11-27"},
    }
    out = um._summarize_constituent(["AAPL", "MSFT", "NVDA", "MISSING"], ["AAPL", "MSFT"], flags, "official")

    qqq, spy = out["groups"]
    assert qqq["total"] == 2 and qqq["scanned"] == 2
    assert qqq["ma20_up"] == 1 and qqq["ma20_pct"] == pytest.approx(50.0)
    assert spy["total"] == 4 and spy["scanned"] == 3
    assert spy["ma20_up"] == 2 and spy["ma20_pct"] == pytest.approx(66.7)
    assert spy["ma50_pct"] == pytest.approx(66.7)
    assert out["date"] == "2026-11-27" and out["source"] == "official"


def test_constituent_breadth_all_missing_raises():
    with pytest.raises(um.UsMarketError):
        um._summarize_constituent(["AAA"], ["AAA"], {}, "official")


def test_constituent_lists_fall_back_to_cap_proxy(monkeypatch):
    """官方文件拿不到时退化成市值前 N, 并把 source 标出来, 不能静默当官方。"""
    monkeypatch.setattr(um, "_spy_constituents", lambda: (_ for _ in ()).throw(um.UsMarketError("blocked")))
    monkeypatch.setattr(um, "_qqq_constituents", lambda: (_ for _ in ()).throw(um.UsMarketError("blocked")))
    ranked = [{"f12": f"S{i:03d}", "f20": 1e12 - i * 1e9} for i in range(600)]
    monkeypatch.setattr(um, "_all_market_rows", lambda: ranked)
    monkeypatch.setattr(um, "_const_list_cache", {"ts": 0.0, "spy": [], "qqq": [], "source": "official"})

    spy, qqq, source = um._constituent_lists()
    assert source == "cap_proxy"
    assert len(spy) == 500 and len(qqq) == 100


# ── 恐慌贪婪指数 ───────────────────────────────────────────────────────────
class _FakeResp:
    def __init__(self, payload: bytes):
        self._payload = payload

    def read(self) -> bytes:
        return self._payload

    def __enter__(self) -> "_FakeResp":
        return self

    def __exit__(self, *exc) -> bool:
        return False


def _fg_payload(score=24.89, rating="extreme fear", hist_scores=None, drop=()):
    """拼一个最小可用的 CNN 返回体。hist_scores 决定一年分位, drop 用来模拟子项缺失。"""
    hist = [{"x": 1.0, "y": s, "rating": rating} for s in (hist_scores or [10.0, 30.0, 50.0])]
    body = {
        "fear_and_greed": {
            "score": score,
            "rating": rating,
            "timestamp": "2026-11-27T23:59:59+00:00",
            "previous_close": 15.5967,
            "previous_1_week": 18.5873,
            "previous_1_month": 32.8857,
            "previous_1_year": 17.6571,
        },
        "fear_and_greed_historical": {"data": hist},
    }
    for key, _label in um._FG_INDICATORS:
        if key in drop:
            continue
        body[key] = {"score": 19.0, "rating": "extreme fear"}
    return body


def test_fear_greed_parses_score_rating_and_indicators(monkeypatch):
    """当日值 24.9 属于 extreme fear; 7 项子指标都要带中文评级。"""
    raw = json.dumps(_fg_payload()).encode()
    monkeypatch.setattr(um.urllib.request, "urlopen", lambda *a, **k: _FakeResp(raw))

    out = um.fear_greed_stats()

    assert out["score"] == pytest.approx(24.9)
    assert out["rating_cn"] == "极度恐慌"
    assert out["prev_close"] == pytest.approx(15.6)
    assert len(out["indicators"]) == 7
    assert out["indicators"][0]["rating_cn"] == "极度恐慌"


def test_fear_greed_percentile_uses_one_year_and_skips_missing(monkeypatch):
    """一年分位只看最近 252 点; 缺失的子项直接跳过, 不能补 0。"""
    # 300 个点: 前 48 个是高位 (不会进入 252 窗口), 后 252 个都低于 24.89 → 分位 100
    scores = [90.0] * 48 + [10.0] * 252
    raw = json.dumps(_fg_payload(hist_scores=scores, drop=("junk_bond_demand",))).encode()
    monkeypatch.setattr(um.urllib.request, "urlopen", lambda *a, **k: _FakeResp(raw))

    out = um.fear_greed_stats()

    assert out["pct_1y"] == pytest.approx(100.0)
    assert out["high_1y"] == pytest.approx(10.0)   # 高位那 48 点被窗口切掉
    assert len(out["indicators"]) == 6


def test_fear_greed_survives_418_bot_block(monkeypatch):
    """CNN 会返回 418 "I'm a teapot. You're a bot."; 整块降级为 None, 不能拖垮 overview。"""
    def boom(*_a, **_k):
        raise urllib.error.HTTPError(um._FG_URL, 418, "teapot", None, None)

    monkeypatch.setattr(um.urllib.request, "urlopen", boom)

    assert um.fear_greed_stats() is None


def test_fear_greed_returns_none_without_score(monkeypatch):
    raw = json.dumps({"fear_and_greed": {}}).encode()
    monkeypatch.setattr(um.urllib.request, "urlopen", lambda *a, **k: _FakeResp(raw))

    assert um.fear_greed_stats() is None


# ── 52 周位置 ──────────────────────────────────────────────────────────────
def _bars(prices: list[float]) -> list[dict]:
    return [
        {"date": f"2026-{(i // 28) + 1:02d}-{(i % 28) + 1:02d}",
         "open": p, "close": p, "high": p * 1.01, "low": p * 0.99,
         "volume": 1000, "amount": 1000.0}
        for i, p in enumerate(prices)
    ]


def test_position_percentile_and_drawdown(monkeypatch):
    """分位 = (现价 − 52周最低) ÷ (最高 − 最低)。用最高/最低而非收盘价, 与常见口径一致。"""
    bars = _bars([100.0] * 60 + [200.0] + [100.0] * 60)
    monkeypatch.setattr(um, "_daily_from_tencent", lambda _s, _d: bars)
    item = um._scan_position("TEST")

    hi, lo = 200.0 * 1.01, 100.0 * 0.99
    last = 100.0
    assert item["pos"] == pytest.approx((last - lo) / (hi - lo) * 100, abs=0.1)
    assert item["dd"] == pytest.approx((last / hi - 1) * 100, abs=0.01)


def test_position_ma_flags(monkeypatch):
    """站上均线用严格大于: 恰好等于均价值算「未站上」, 避免横盘时一半样本被算成站上。"""
    rising = _bars([100.0] * 200 + [200.0] * 60)
    monkeypatch.setattr(um, "_daily_from_tencent", lambda _s, _d: rising)
    assert um._scan_position("UP")["ma200"] is True

    falling = _bars([200.0] * 200 + [100.0] * 60)
    monkeypatch.setattr(um, "_daily_from_tencent", lambda _s, _d: falling)
    assert um._scan_position("DOWN")["ma200"] is False


def test_position_skips_short_history(monkeypatch):
    """次新股日K不足 60 根时跳过, 不能拿 20 天数据编出「52周分位」。"""
    monkeypatch.setattr(um, "_daily_from_tencent", lambda _s, _d: _bars([100.0] * 30))
    assert um._scan_position("NEW") is None


def test_position_returns_pending_while_scanning(monkeypatch):
    """冷启动必须立刻返回进度而不是阻塞请求 —— 300 次日K要 15 秒, 卡住首屏不可接受。"""
    um._position_state["value"] = None
    um._position_state["ts"] = 0.0
    um._position_state["pending"] = True     # 假装线程在跑
    out = um.position_stats()

    assert out["pending"] is True
    assert out["universe"] == um._POSITION_UNIVERSE
    um._position_state["pending"] = False


# ===== 东财限流时的降级链路 =====
# 2026-11-30 实测: 东财按 IP 掐掉 push2 后, 所有 /api/qt/* 都回
# RemoteDisconnected, 原来 overview 会把这些异常拼成一句 503 让整页黑屏。
# 下面三处是替代路径, 必须保证「东财挂了不等于页面挂了」。


def _tx_line(code: str, name: str, price: float, prev: float, pct: float) -> str:
    fields = [""] * 40
    fields[0] = "200"
    fields[1] = name
    fields[2] = code
    fields[3] = f"{price}"
    fields[4] = f"{prev}"
    fields[5] = f"{price}"
    fields[6] = "1000"
    fields[30] = "2026-11-27 13:38:39"
    fields[31] = f"{price - prev:.2f}"
    fields[32] = f"{pct:.2f}"
    fields[33] = f"{price}"
    fields[34] = f"{prev}"
    return f'v_{code.split(".")[0]}="' + "~".join(fields) + '";'


def _tx_index_payload() -> str:
    return "\n".join([
        _tx_line("usINX", "标普500", 7297.49, 7182.78, 1.60),
        _tx_line("usNDX", "纳斯达克100", 26726.39, 26046.90, 2.61),
        _tx_line("usDJI", "道琼斯", 50774.94, 50182.95, 1.18),
        _tx_line("usIWM", "罗素2000ETF-iShares", 273.79, 268.87, 1.83),
    ])


def test_indices_falls_back_to_tencent(monkeypatch):
    """东财不通时四只指数必须仍在, 且标注来源, 否则首行与侧栏一起空白。"""

    def reset(*_a, **_k):
        raise ConnectionResetError("Remote end closed connection without response")

    monkeypatch.setattr(um, "_indices_from_eastmoney", reset)
    monkeypatch.setattr(um, "_http_text", lambda *a, **k: _tx_index_payload())
    out = um.indices()
    assert [r["code"] for r in out] == ["SPX", "NDX", "DJIA", "IWM"]
    assert all(r["source"] == "tencent" for r in out)
    assert out[0]["price"] == pytest.approx(7297.49)
    assert out[0]["change_pct"] == pytest.approx(1.60)
    assert out[3]["proxy"] is True


def test_indices_falls_back_to_last_good_snapshot(monkeypatch):
    """两个源都挂时回退上次成功值, 而不是抛错让 overview 记一笔空。"""

    def reset(*_a, **_k):
        raise ConnectionResetError("reset")

    monkeypatch.setattr(um, "_indices_from_eastmoney", reset)
    monkeypatch.setattr(um, "_indices_from_tencent", reset)
    um._cache_put("indices", [{"code": "SPX", "price": 7000.0}])
    out = um.indices()
    assert out == [{"code": "SPX", "price": 7000.0}]


def test_em_json_opens_circuit_after_repeated_resets(monkeypatch):
    """连续重置后必须短路 —— 否则每轮 overview 13 个区块各重试 3 次, 越打越死。"""
    calls: list[int] = []

    def reset(*_a, **_k):
        calls.append(1)
        raise ConnectionResetError("reset")

    monkeypatch.setattr(um, "_http_json", reset)
    monkeypatch.setattr(um.time, "sleep", lambda _s: None)
    um._em_state.update(streak=0, until=0.0, cool=um._EM_COOLDOWN)

    for _ in range(um._EM_FAIL_STREAK):
        with pytest.raises(ConnectionResetError):
            um._em_json("https://push2.example/api/qt/x", {})
    assert len(calls) == um._EM_FAIL_STREAK * 3  # 每次 3 次尝试

    with pytest.raises(um.UsMarketError):
        um._em_json("https://push2.example/api/qt/x", {})
    assert len(calls) == um._EM_FAIL_STREAK * 3  # 冷却期内没有再打上游


def test_scan_ttl_relaxes_when_market_closed(monkeypatch):
    """休市放宽缓存: 全市场 56 页按 60s 反复扫是这次被限流的直接原因。"""
    monkeypatch.setattr(um, "market_state", lambda *a, **k: {"state": "closed"})
    assert um._scan_ttl(120.0, 300.0) == 300.0
    monkeypatch.setattr(um, "market_state", lambda *a, **k: {"state": "open"})
    assert um._scan_ttl(120.0, 300.0) == 120.0


# ===== 腾讯主源 / 东财降级 (2026-11-30 东财 push2 整段 RST 后新增) =====
# 东财挂掉不是代码问题, 但页面不能跟着黑屏 —— 全市场扫描改走腾讯批量报价,
# 东财那套分页逻辑保留为兜底。下面覆盖: 字段映射、名单过滤、降级切换。

def _tx_fields(**kw) -> list[str]:
    """构造一条腾讯报价字段数组 (长度 64, 下标与模块常量对齐)。"""
    f = [""] * 64
    f[0] = "200"
    f[1] = kw.get("name", "Test Inc.")
    f[2] = kw.get("full", "TEST.OQ")
    f[3] = str(kw.get("price", 10.0))
    f[4] = str(kw.get("prev", 9.0))
    f[5] = str(kw.get("open", 9.5))
    f[6] = str(kw.get("volume", 1_000_000))
    f[30] = "2026-11-27 15:59:59"
    f[31] = str(kw.get("change", 1.0))
    f[32] = str(kw.get("pct", 11.11))
    f[33] = str(kw.get("high", 10.2))
    f[34] = str(kw.get("low", 9.4))
    f[37] = str(kw.get("amount", 10_000_000))
    f[38] = str(kw.get("turnover", 0.75))
    f[39] = "30.0"
    f[62] = str(kw.get("total_sh", 2_000_000_000))
    f[63] = str(kw.get("float_sh", 1_500_000_000))
    return f


def test_tx_row_maps_to_eastmoney_fields():
    """腾讯字段 → 东财 f 字段, 让下游三个统计函数零改动复用。"""
    row = um._tx_em_row(_tx_fields(), None)
    assert row is not None
    assert row["f12"] == "TEST"
    assert row["f13"] == 105                   # .OQ → NASDAQ
    assert row["f2"] == pytest.approx(10.0)
    assert row["f3"] == pytest.approx(11.11)
    assert row["f6"] == pytest.approx(1e7)     # 成交额
    assert row["f8"] == pytest.approx(0.75)    # 换手率
    # 市值必须是「现价 × 股本」: 腾讯不给市值, 只给股本
    assert row["f20"] == pytest.approx(10.0 * 2e9)
    assert row["f21"] == pytest.approx(10.0 * 1.5e9)


def test_tx_row_marks_market_by_suffix():
    assert um._tx_em_row(_tx_fields(full="IBM.N"), None)["f13"] == 106
    assert um._tx_em_row(_tx_fields(full="SPY.AM"), None)["f13"] == 107
    # 未知后缀不该让整行丢掉, 只是市场标注为空
    assert um._tx_em_row(_tx_fields(full="X.ZZ"), None)["f13"] is None


def test_tx_row_merges_daily_perf():
    """日K派生的量比/60日/YTD 要挂到对应行上; 没有就留 None 而不是 0。"""
    perf = {"TEST": {"vol_ratio": 1.8, "chg60": 12.5, "chg_ytd": -4.0}}
    row = um._tx_em_row(_tx_fields(), perf)
    assert row["f10"] == pytest.approx(1.8)
    assert row["f24"] == pytest.approx(12.5)
    assert row["f25"] == pytest.approx(-4.0)
    bare = um._tx_em_row(_tx_fields(), None)
    assert bare["f10"] is None and bare["f24"] is None


def test_tx_row_rejects_zero_price():
    assert um._tx_em_row(_tx_fields(price=0.0), None) is None


def test_universe_drops_etf_and_spac_warrants(monkeypatch):
    """名单过滤: sector 空的是 ETF/优先股, .WS 是 SPAC 权证, 都会把家数灌水。"""
    rows = [
        {"symbol": "AAPL", "sector": "Technology"},
        {"symbol": "BRK.B", "sector": "Finance"},      # 分股不能误杀
        {"symbol": "SPY", "sector": ""},               # ETF
        {"symbol": "AAC.WS", "sector": "Finance"},     # SPAC 权证
        {"symbol": "ABCDW", "sector": "Finance"},      # 长代码 W 结尾
    ]
    monkeypatch.setattr(um, "_http_json_headers", lambda *a, **k: {"data": {"rows": rows}})
    monkeypatch.setattr(um, "_UNIVERSE_MIN", 1, raising=False)
    codes = um._fetch_nasdaq_universe()
    assert codes == ["AAPL", "BRK.B"]


def test_all_market_rows_falls_back_to_eastmoney(monkeypatch):
    """腾讯整体不可用时必须回落东财, 不能让 overview 直接 503。"""
    def boom():
        raise ConnectionResetError("tencent down")
    monkeypatch.setattr(um, "_tx_all_rows", boom)
    monkeypatch.setattr(um, "_em_all_rows", lambda: [{"f12": "EM", "f2": 1.0, "f3": 2.0}])
    um._cache.clear()
    rows = um._all_market_rows()
    assert rows == [{"f12": "EM", "f2": 1.0, "f3": 2.0}]
    assert um._cache_peek("all_rows_src") == "eastmoney"


def test_all_market_rows_prefers_tencent(monkeypatch):
    monkeypatch.setattr(um, "_tx_all_rows", lambda: [{"f12": "TX", "f3": 1.0}])
    monkeypatch.setattr(um, "_em_all_rows", lambda: (_ for _ in ()).throw(AssertionError("不该走东财")))
    um._cache.clear()
    rows = um._all_market_rows()
    assert rows == [{"f12": "TX", "f3": 1.0}]
    assert um._cache_peek("all_rows_src") == "tencent"


def test_perf_one_computes_chg60_and_vol_ratio(monkeypatch):
    """60日涨幅取第 -61 根, 5日均量取不含当日的前 5 根。"""
    bars = []
    for i in range(70):
        bars.append([f"2026-01-{i%28+1:02d}", "1", str(100.0 + i), "1", "1", "1000"])
    bars[-1][2] = "170.0"     # 现价 170, 60 天前 (index 9) = 109
    monkeypatch.setattr(um, "_tx_daily_bars", lambda full, days: bars)
    out = um._perf_one("usTEST.OQ", 0.5)
    assert out["chg60"] == pytest.approx((170.0 / 109.0 - 1) * 100, abs=0.01)
    # 量比 = 当日量 / (前5日均量 × 进度); 全 1000 → 1/0.5 = 2.0
    assert out["vol_ratio"] == pytest.approx(2.0)


def test_perf_one_returns_none_when_bars_too_short(monkeypatch):
    monkeypatch.setattr(um, "_tx_daily_bars", lambda full, days: [["2026-01-01", "1", "1", "1", "1", "1"]])
    assert um._perf_one("usTEST.OQ", 1.0) is None


def test_perf_snapshot_is_non_blocking(monkeypatch):
    """日K派生要 20s 以上, 首次请求必须立刻返回 None 而不是卡住首屏。"""
    um._perf_state.update(pending=True, ts=0.0, value=None)
    called: list[int] = []
    monkeypatch.setattr(um, "_refresh_perf_async", lambda rows: called.append(1))
    assert um._perf_snapshot([{"f12": "A"}]) is None
    assert not called          # pending 中不重复触发


# ── 基准窗口与统计量: 与 A 股看板统一为「63 个交易日 / 中位」 ──────────────
def test_volume_baseline_is_a_quarter_of_medians(monkeypatch):
    """窗口统一为 63 个交易日, 统计量用中位。

    均值会被期权到期日/指数调整日的单日巨量抬高, 之后两三周都被误读成缩量;
    中位数抗这种尖峰。A 股同期基准同样用中位, 两边口径必须一致。
    """
    rows = [(f"2026-{1 + i // 28:02d}-{1 + i % 28:02d}", 100.0) for i in range(63)]
    rows.append(("2026-11-27", 40.0))
    rows[10] = (rows[10][0], 1000.0)          # 单日巨量尖峰: 均量会变成 114
    _patch_volume(monkeypatch, rows=rows)

    out = um.volume_stats()
    item = out["items"][0]

    assert out["baseline_days"] == 63
    assert item["days"] == 63
    assert item["baseline"] == pytest.approx(100.0)   # 中位, 不被尖峰带走
    assert item["ratio"] == pytest.approx(0.4)


# ── 全市场名单: 磁盘快照 / 失败冷却 / overview 总截止 (2026-12-18) ──────────
def test_universe_persists_snapshot_and_reuses_it_after_restart(monkeypatch):
    """Nasdaq 可达时把名单落盘; 进程重启且上游不可达时直接用快照, 不再空等超时。"""
    import tempfile
    from pathlib import Path as _Path

    path = _Path(tempfile.mkdtemp()) / "us_cache" / "universe.json"
    monkeypatch.setattr(um, "_universe_disk_path", lambda: path)
    monkeypatch.setattr(um, "_UNIVERSE_MIN", 3, raising=False)
    monkeypatch.setattr(um, "_fetch_nasdaqtrader_universe", lambda: ["AAPL", "MSFT", "NVDA"])
    monkeypatch.setattr(
        um, "_fetch_nasdaq_universe",
        lambda: (_ for _ in ()).throw(AssertionError("Trader 成功时不该回落到 screener")),
    )

    assert um._us_universe() == ["AAPL", "MSFT", "NVDA"]
    assert path.exists()

    # 模拟进程重启: 清掉内存态, 上游直接不可达
    um._universe_state.update(
        ts=0.0, value=None, source=None, fail_until=0.0, last_error=None, disk_loaded=False,
    )
    for name in ("_fetch_nasdaqtrader_universe", "_fetch_nasdaq_universe"):
        monkeypatch.setattr(
            um, name, lambda: (_ for _ in ()).throw(ConnectionResetError("blocked")),
        )
    assert um._us_universe() == ["AAPL", "MSFT", "NVDA"]
    assert um._universe_state["source"] in ("nasdaqtrader", "nasdaq", "disk")


def test_universe_failure_cools_down_instead_of_waiting_every_call(monkeypatch):
    """上游挂掉后 2 分钟内直接短路: 否则 7 个并发区块各等 15s 超时, 首屏必超 30s。"""
    calls: list[int] = []

    def boom():
        calls.append(1)
        raise ConnectionResetError("blocked")

    monkeypatch.setattr(um, "_fetch_nasdaqtrader_universe", boom)
    monkeypatch.setattr(um, "_fetch_nasdaq_universe", boom)
    with pytest.raises(um.UsMarketError):
        um._us_universe()
    with pytest.raises(um.UsMarketError):
        um._us_universe()
    assert len(calls) == 2  # 两个源各试一次, 冷却期内不再重试
    assert "blocked" in str(um._universe_state["last_error"])
    assert um._universe_state["fail_until"] > 0


def test_universe_stale_snapshot_served_when_refresh_fails(monkeypatch):
    """快照过期但上游不可达: 沿用旧表 (而不是让全市场区块整块空白)。"""
    import tempfile
    from pathlib import Path as _Path

    path = _Path(tempfile.mkdtemp()) / "universe.json"
    path.write_text(json.dumps({"ts": 1.0, "source": "nasdaq", "codes": ["AAPL", "MSFT", "NVDA"]}),
                    encoding="utf-8")
    monkeypatch.setattr(um, "_universe_disk_path", lambda: path)
    monkeypatch.setattr(um, "_UNIVERSE_MIN", 3, raising=False)
    for name in ("_fetch_nasdaqtrader_universe", "_fetch_nasdaq_universe"):
        monkeypatch.setattr(
            um, name, lambda: (_ for _ in ()).throw(ConnectionResetError("blocked")),
        )
    assert um._us_universe() == ["AAPL", "MSFT", "NVDA"]
    assert um._universe_state["fail_until"] > 0


def test_overview_deadline_returns_stale_instead_of_hanging(monkeypatch):
    """慢区块不能把整轮 overview 拖过前端 30s 超时: 到点回退 stale, 其余照常返回。"""
    import time as _time

    def slow():
        _time.sleep(0.5)
        return [{"code": "SPX", "source": "tencent"}]

    monkeypatch.setattr(um, "_OVERVIEW_DEADLINE", 0.05)
    monkeypatch.setattr(um, "indices", slow)
    um._cache["indices"] = (um._now(), [{"code": "SPX", "source": "tencent", "price": 7000.0}])
    monkeypatch.setattr(um, "ranking", lambda kind: [])
    monkeypatch.setattr(um, "sentiment_sample", lambda: {})
    monkeypatch.setattr(um, "volume_stats", lambda: {})
    monkeypatch.setattr(um, "activity_stats", lambda: {})
    monkeypatch.setattr(um, "dispatch_stats", lambda: {})
    monkeypatch.setattr(um, "volatility_stats", lambda: {})
    monkeypatch.setattr(um, "fear_greed_stats", lambda: {})
    monkeypatch.setattr(um, "index_ma_stats", lambda: [])
    monkeypatch.setattr(um, "constituent_breadth", lambda: {})
    monkeypatch.setattr(um, "position_stats", lambda: {})
    monkeypatch.setattr(um, "market_state", lambda: {"state": "closed"})
    monkeypatch.setattr(um, "breadth", lambda: {})

    out = um.overview()
    # 指数区块超时, 回退到上次成功值, 并在 errors 中明确标注
    assert out["indices"][0]["price"] == 7000.0
    assert "超时" in out["errors"]["indices"]
    assert "indices" in out["stale"]
