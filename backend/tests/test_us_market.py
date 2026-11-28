"""美股看盘服务的纯逻辑测试 (不触网)。

外部接口全部 monkeypatch 掉: 这里验证的是口径 (涨跌幅不用 f170)、榜单过滤、
涨跌家数的二分边界, 以及当日实时线的拼接条件 —— 这几处最容易静默算错。
"""

from __future__ import annotations

import json
import urllib.error
from datetime import datetime

import pytest

from app.services import us_market as um
from app.services.us_market import US_TZ


@pytest.fixture(autouse=True)
def _clear_cache():
    um._cache.clear()
    um._secid_cache.clear()
    yield
    um._cache.clear()
    um._secid_cache.clear()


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


def test_ranking_filters_penny_and_illiquid(monkeypatch):
    rows = [
        _row("PENNY", 0.4, 0.2),            # 股价 < $1
        _row("THIN", 5.0, 4.0, amount=1e5),  # 成交额 < $2M
        _row("GOOD1", 10.0, 9.0),
        _row("GOOD2", 20.0, 18.0),
    ]
    monkeypatch.setattr(
        um, "_rank_page",
        lambda page, size, fid, order: (len(rows), rows) if page == 1 else (len(rows), []),
    )
    out = um.ranking("gainers")
    assert [r["symbol"] for r in out] == ["GOOD1", "GOOD2"]


def test_ranking_pages_until_limit(monkeypatch):
    """第一页全是仙股时, 必须继续翻页, 不能返回空榜。"""
    page1 = [_row(f"P{i}", 0.5, 0.4) for i in range(100)]
    page2 = [_row(f"G{i}", 30.0, 25.0) for i in range(100)]

    def fake(page, size, fid, order):
        return 200, (page1 if page == 1 else page2)

    monkeypatch.setattr(um, "_rank_page", fake)
    out = um.ranking("gainers")
    assert len(out) == 30
    assert out[0]["symbol"] == "G0"


def _breadth_page_source(values: list[float]):
    total = len(values)

    def fake(page: int, size: int, fid: str, order: int):
        start = (page - 1) * size
        chunk = values[start:start + size]
        return total, [{"f3": v, "f12": f"S{i}", "f14": "x"} for i, v in enumerate(chunk)]

    return fake


def test_breadth_counts_across_partial_page(monkeypatch):
    """零轴落在一页的中间: 必须从该页开始累加, 而不是从上一页。"""
    values = ([5.0] * 100) + ([1.0] * 100) + ([0.5] * 60) + ([0.0] * 40) + ([-2.0] * 50)
    monkeypatch.setattr(um, "_rank_page", _breadth_page_source(values))
    out = um.compute_breadth()
    assert out["total"] == 350
    assert out["up"] == 260
    assert out["flat"] == 40
    assert out["down"] == 50
    assert out["up_pct"] == pytest.approx(74.29, abs=0.01)


def test_breadth_handles_all_up_and_all_down(monkeypatch):
    monkeypatch.setattr(um, "_rank_page", _breadth_page_source([3.0] * 240))
    out = um.compute_breadth()
    assert (out["up"], out["flat"], out["down"]) == (240, 0, 0)

    um._cache.clear()
    monkeypatch.setattr(um, "_rank_page", _breadth_page_source([-3.0] * 240))
    out = um.compute_breadth()
    assert (out["up"], out["flat"], out["down"]) == (0, 0, 240)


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
def _two_sided_source(gain_rows, lose_rows):
    def fake(page: int, size: int, fid: str, order: int):
        rows = gain_rows if order == 1 else lose_rows
        return len(rows), (rows if page == 1 else [])
    return fake


def test_sentiment_sample_drops_micro_cap_rockets(monkeypatch):
    """涨幅榜头部常被市值几千万的微盘股占满 (实测前 20 只中位市值 0.03B、前 10 均值
    +64%), 直接用均值会把动量维顶到 100。过滤市值后取中位数才代表主流资金。"""
    gain = [
        _row("TINY1", 3.0, 1.0, cap=5e7),      # +200%, 市值 $50M → 必须剔
        _row("TINY2", 2.2, 1.0, cap=8e7),      # +120%, 市值 $80M → 必须剔
        _row("MID1", 110.0, 100.0, cap=3e9),   # +10%
        _row("MID2", 108.0, 100.0, cap=5e9),   # +8%
        _row("MID3", 104.0, 100.0, cap=4e9),   # +4%
    ]
    lose = [
        _row("DN1", 95.0, 100.0, cap=4e9),     # -5%
        _row("DN2", 97.0, 100.0, cap=6e9),     # -3%
        _row("DN3", 98.0, 100.0, cap=3e9),     # -2%
    ]
    monkeypatch.setattr(um, "_rank_page", _two_sided_source(gain, lose))

    out = um.sentiment_sample()
    assert out["n_gain"] == 3
    assert out["n_lose"] == 3
    assert out["gain_pct"] == pytest.approx(8.0)    # 中位数, 不是 +68% 的均值
    assert out["lose_pct"] == pytest.approx(-3.0)
    assert out["mid_pct"] == pytest.approx(2.5)


def test_sentiment_sample_drops_illiquid_mid_caps(monkeypatch):
    """有市值但没成交量的中盘股同样剔除 —— 无量拉升不代表主流资金。"""
    gain = [
        _row("THIN", 130.0, 100.0, cap=5e9, amount=1e6),  # 成交额 $1M < 2000 万
        _row("OK1", 110.0, 100.0, cap=3e9, amount=5e7),
        _row("OK2", 105.0, 100.0, cap=3e9, amount=5e7),
        _row("OK3", 102.0, 100.0, cap=3e9, amount=5e7),
    ]
    monkeypatch.setattr(um, "_rank_page", _two_sided_source(gain, []))

    out = um.sentiment_sample()
    assert out["n_gain"] == 3
    assert out["gain_pct"] == pytest.approx(5.0)   # 无量那只没把中位数拉高
    assert out["lose_pct"] is None       # 跌榜无样本
    assert out["mid_pct"] is None        # 两侧缺一 → 不给中点, 避免半截结论


def test_sentiment_sample_requires_minimum_symbols(monkeypatch):
    """样本不足 3 只时返回 None, 由前端按中性处理, 不能用 1~2 只编出一个分数。"""
    gain = [_row("ONLY", 110.0, 100.0, cap=3e9)]
    lose = [_row("DN", 95.0, 100.0, cap=3e9)]
    monkeypatch.setattr(um, "_rank_page", _two_sided_source(gain, lose))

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


def _patch_volume(monkeypatch, *, pct=100.0, minutes=390, rows=None):
    rows = rows or _vol_rows()
    monkeypatch.setattr(um, "market_state", lambda: {"state": "closed", "et_date": "2026-11-27"})
    monkeypatch.setattr(um, "_session_progress", lambda _s: pct)
    monkeypatch.setattr(um, "_tx_index_session", lambda _c: {"minutes": minutes})
    monkeypatch.setattr(um, "_tencent_index_volumes", lambda _c, count=45: rows)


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
    _patch_volume(monkeypatch, pct=100.0, minutes=250)
    out = um.volume_stats()

    assert out["half_day"] is True
    assert out["session_pct"] == pytest.approx(250 / 390 * 100, abs=0.1)
    assert out["items"][0]["pace_ratio"] == pytest.approx(0.4 / (250 / 390), abs=0.01)


def test_volume_stats_does_not_mistake_normal_day_for_half_day(monkeypatch):
    """盘中 10 点时量本来就只走了 8%, 光看 minutes < 390 会把每天都判成半日市。"""
    _patch_volume(monkeypatch, pct=8.0, minutes=31)
    out = um.volume_stats()

    assert out["half_day"] is False
    assert out["session_pct"] == pytest.approx(8.0)
    # 时段太早 (不足 8%) 不给节奏倍数, 免得用 1~2 分钟的噪声推出全天结论
    assert out["items"][0]["pace_ratio"] is not None  # 8% 刚好够
    _patch_volume(monkeypatch, pct=3.0, minutes=12)
    um._cache.clear()
    assert um.volume_stats()["items"][0]["pace_ratio"] is None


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
