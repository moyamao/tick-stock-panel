"""港股看盘服务的纯逻辑测试 (不触网)。

外部接口全部 monkeypatch 掉: 这里验证的是口径 —— 零成交标的过滤 (港股约一半
列表是停牌/零成交壳股)、午间休市 330 分钟分时、腾讯日K第 8 位成交额、量能 63
日中位、VHSI 分位、情绪指数合成与落盘, 以及新浪备用源的字段映射。
"""

from __future__ import annotations

import json
import tempfile
from datetime import datetime
from pathlib import Path

import pytest

from app.services import hk_market as hk
from app.services.hk_market import HK_TZ


@pytest.fixture(autouse=True)
def _clear_cache(monkeypatch):
    monkeypatch.setattr(hk, "_rows_disk_path", lambda: None)
    monkeypatch.setattr(hk, "_fg_history_path", lambda: None)
    monkeypatch.setattr(hk, "_curve_history_path", lambda: None)
    monkeypatch.setattr(hk, "_fetch_curve_days", lambda code: {})
    monkeypatch.setattr(hk, "_curve_db_load", lambda limit_days=20: {})
    monkeypatch.setattr(hk, "_curve_db_save", lambda days: True)
    hk._curve_state.update(
        curves={}, days={}, latest={}, errors={}, ts=0.0, **{"from": "", "to": ""}
    )
    hk._cache.clear()
    hk._em_state.update(streak=0, until=0.0, cool=hk._EM_COOLDOWN)
    hk._position_state.update(pending=False, ts=0.0, value=None, error=None, progress=(0, 0))
    hk._const_state.update(pending=False, ts=0.0, value=None, error=None, progress=(0, 0))
    yield
    hk._cache.clear()
    hk._curve_state.update(
        curves={}, days={}, latest={}, errors={}, ts=0.0, **{"from": "", "to": ""}
    )
    hk._em_state.update(streak=0, until=0.0, cool=hk._EM_COOLDOWN)
    hk._position_state.update(pending=False, ts=0.0, value=None, error=None, progress=(0, 0))
    hk._const_state.update(pending=False, ts=0.0, value=None, error=None, progress=(0, 0))


def _row(
    code: str, pct: float, *, amount: float = 1e8, price: float = 10.0,
    cap: float = 1e9, turnover: float = 1.0, vol_ratio: float = 1.0,
    name: str = "X",
) -> dict:
    """东财港股列表一行 (f 字段口径)。amount=0 模拟停牌/零成交。"""
    return {
        "f2": price, "f3": pct, "f4": pct * price / 100, "f5": 1e6, "f6": amount,
        "f8": turnover, "f10": vol_ratio, "f12": code, "f13": 128, "f14": name,
        "f15": price, "f16": price, "f17": price, "f18": price, "f20": cap, "f21": cap,
        "f24": 5.0, "f25": 10.0, "f124": 1,
    }


def _tx_fields(**overrides) -> list[str]:
    fields = [""] * 40
    fields[1] = overrides.get("name", "腾讯控股")
    fields[2] = overrides.get("code", "00700")
    fields[3] = str(overrides.get("price", 380.0))
    fields[4] = str(overrides.get("prev", 375.0))
    fields[5] = str(overrides.get("open", 376.0))
    fields[6] = str(overrides.get("volume", 123456))
    fields[30] = overrides.get("time", "2026/12/18 10:05:00")
    fields[31] = str(overrides.get("change", 5.0))
    fields[32] = str(overrides.get("pct", 1.33))
    fields[33] = str(overrides.get("high", 382.0))
    fields[34] = str(overrides.get("low", 374.0))
    fields[37] = str(overrides.get("amount", 123456789.0))
    return fields


# ===== 代码归一与字段映射 =====
def test_norm_symbol_variants():
    assert hk._norm_symbol("700") == "00700"
    assert hk._norm_symbol("hk00700") == "00700"
    assert hk._norm_symbol("0700.HK") == "00700"
    assert hk._norm_symbol("HSI") == "HSI"
    assert hk._norm_symbol("vHSI") == "VHSI"


def test_tx_code_and_em_secid():
    assert hk._tx_code("00700") == "hk00700"
    assert hk._tx_code("HSI") == "hkHSI"
    assert hk._em_secid("00700") == "128.00700"
    assert hk._em_secid("HSI") == "100.HSI"
    with pytest.raises(hk.HkMarketError):
        hk._em_secid("BAD")


def test_parse_tencent_quote_maps_hk_fields():
    item = hk._parse_tencent_quote(_tx_fields())
    assert item["symbol"] == "00700"
    assert item["name"] == "腾讯控股"
    assert item["price"] == pytest.approx(380.0)
    assert item["change_pct"] == pytest.approx(1.33)
    assert item["amount"] == pytest.approx(123456789.0)
    assert item["quote_time"] == "2026/12/18 10:05:00"


def test_parse_tencent_quote_falls_back_to_computed_pct():
    fields = _tx_fields(pct="")
    item = hk._parse_tencent_quote(fields)
    assert item["change_pct"] == pytest.approx((380.0 / 375.0 - 1) * 100)


# ===== 交易时段 =====
@pytest.mark.parametrize(
    ("hour", "minute", "weekday", "expected"),
    [
        (8, 59, 0, "closed"),
        (9, 0, 0, "pre"),
        (9, 29, 0, "pre"),
        (9, 30, 0, "open"),
        (11, 59, 0, "open"),
        (12, 0, 0, "break"),
        (12, 59, 0, "break"),
        (13, 0, 0, "open"),
        (15, 59, 0, "open"),
        (16, 0, 0, "closed"),
        (10, 0, 5, "closed"),
    ],
)
def test_market_state_boundaries(hour, minute, weekday, expected):
    # 2026-12-14 是周一
    day = 14 + weekday
    now = datetime(2026, 12, day, hour, minute, tzinfo=HK_TZ)
    assert hk.market_state(now)["state"] == expected


def test_market_state_break_label():
    now = datetime(2026, 12, 18, 12, 30, tzinfo=HK_TZ)
    state = hk.market_state(now)
    assert state["state"] == "break"
    assert state["label"] == "午间休市"


def test_session_minutes_covers_330_without_lunch():
    minutes = hk._session_minutes()
    assert len(minutes) == hk.HK_SESSION_MINUTES == 330
    assert minutes[0] == "09:30"
    assert minutes[149] == "11:59"
    assert minutes[150] == "13:00"
    assert minutes[-1] == "15:59"
    assert "12:00" not in minutes and "12:30" not in minutes


def test_session_progress_break_and_close(monkeypatch):
    assert hk._session_progress({"state": "break"}) == pytest.approx(150 / 330 * 100, abs=0.1)
    assert hk._session_progress({"state": "pre"}) == 0.0

    class _AfterClose(datetime):
        @classmethod
        def now(cls, tz=None):
            return datetime(2026, 12, 18, 16, 30, tzinfo=HK_TZ)

    monkeypatch.setattr(hk, "datetime", _AfterClose)
    assert hk._session_progress({"state": "closed"}) == 100.0


# ===== 零成交过滤与广度 =====
def test_traded_rows_drops_zero_amount():
    rows = [
        _row("00001", 1.0, amount=1e8),
        _row("00002", 0.0, amount=0.0),
        _row("00003", -1.0, amount=None),
    ]
    out = hk._traded_rows(rows)
    assert [r["f12"] for r in out] == ["00001"]


def test_compute_breadth_filters_zero_amount_and_counts(monkeypatch):
    rows = [
        _row("00001", 4.0, amount=1e8),
        _row("00002", -1.5, amount=5e7),
        _row("00003", 0.0, amount=1e7),
        _row("00004", 4.0, amount=0.0),      # 零成交: 不得计入
        _row("00005", -8.0, amount=0.0),     # 零成交: 不得计入
    ]
    monkeypatch.setattr(hk, "_all_market_rows", lambda: rows)
    b = hk.compute_breadth()
    assert b["total"] == 3
    assert (b["up"], b["down"], b["flat"]) == (1, 1, 1)
    assert b["up_pct"] == pytest.approx(33.33, abs=0.01)
    assert b["median_pct"] == pytest.approx(0.0)
    assert b["avg_pct"] == pytest.approx(0.83, abs=0.01)
    assert b["strong_up"] == 1
    assert b["strong_down"] == 0
    assert sum(d["count"] for d in b["distribution"]) == 3


def test_pct_band_rows_half_open_boundaries():
    values = [-5.0, -3.0, -1.0, 0.0, 1.0, 3.0, 5.0]
    bands = {d["label"]: d["count"] for d in hk._pct_band_rows(values)}
    assert bands["<-5%"] == 0
    assert bands["-5~-3%"] == 1   # -5 含
    assert bands["-3~-1%"] == 1
    assert bands["-1~0%"] == 1
    assert bands["0~1%"] == 1
    assert bands["1~3%"] == 1
    assert bands["3~5%"] == 1
    assert bands[">5%"] == 1      # 5 含


# ===== 榜单 =====
def test_ranking_filters_penny_and_illiquid(monkeypatch):
    rows = [
        _row("00001", 5.0, price=0.5, amount=1e8),      # 细价股: 剔除
        _row("00002", 4.0, price=10.0, amount=1e6),     # 成交额不足: 剔除
        _row("00003", 3.0, price=10.0, amount=1e8),
        _row("00004", 8.0, price=20.0, amount=5e7),
        _row("00005", 9.0, price=20.0, amount=0.0),     # 零成交: 剔除
    ]
    monkeypatch.setattr(hk, "_all_market_rows", lambda: rows)
    out = hk.ranking("gainers")
    assert [r["symbol"] for r in out] == ["00004", "00003"]


def test_ranking_sorts_by_amount_for_turnover(monkeypatch):
    rows = [
        _row("00001", 1.0, amount=5e7),
        _row("00002", 1.0, amount=9e8),
        _row("00003", 1.0, amount=2e8),
    ]
    monkeypatch.setattr(hk, "_all_market_rows", lambda: rows)
    out = hk.ranking("turnover")
    assert [r["symbol"] for r in out] == ["00002", "00003", "00001"]


# ===== 活跃度 / 背离 =====
def test_activity_stats_only_counts_traded_rows(monkeypatch):
    rows = [
        _row("00001", 1.0, amount=1e8, turnover=6.0, vol_ratio=2.0),
        _row("00002", 2.0, amount=1e8, turnover=4.0, vol_ratio=1.8),
        _row("00003", 0.0, amount=0.0, turnover=0.0, vol_ratio=0.0),  # 零成交不计
        _row("00004", 0.0, amount=0.0, turnover=99.0, vol_ratio=99.0),
    ]
    monkeypatch.setattr(hk, "_all_market_rows", lambda: rows)
    a = hk.activity_stats()
    assert a["total"] == 2
    assert a["turnover"]["n"] == 2
    assert a["turnover"]["median"] == pytest.approx(5.0)
    assert a["turnover"]["high_count"] == 1
    assert a["vol_ratio"]["n"] == 2
    assert a["vol_ratio"]["median"] == pytest.approx(1.9)
    assert a["today"]["up5_count"] == 0
    assert a["trend"]["n"] == 2
    assert a["trend"]["up60_pct"] == 100.0


def test_dispatch_stats_excludes_zero_amount(monkeypatch):
    rows = [
        _row("00001", 2.0, amount=1e8, cap=1e11),
        _row("00002", 1.0, amount=1e8, cap=1e11),
        _row("00003", -5.0, amount=0.0, cap=1e11),   # 零成交: 不拉低等权/加权
    ]
    monkeypatch.setattr(hk, "_all_market_rows", lambda: rows)
    d = hk.dispatch_stats()
    assert d["n"] == 2
    assert d["equal_n"] == 2
    assert d["weighted_pct"] == pytest.approx(1.5, abs=0.01)
    assert d["equal_pct"] == pytest.approx(1.5, abs=0.01)
    assert d["median_pct"] == pytest.approx(1.5, abs=0.01)
    assert d["divergence"] == pytest.approx(0.0, abs=0.01)
    assert d["count_up_pct"] == 100.0


def test_dispatch_equal_weight_excludes_small_caps(monkeypatch):
    rows = [
        _row("00001", 10.0, cap=2e10, amount=1e8),
        _row("00002", -10.0, cap=5e9, amount=1e8),   # 低于 100 亿: 不进等权
    ]
    monkeypatch.setattr(hk, "_all_market_rows", lambda: rows)
    d = hk.dispatch_stats()
    assert d["equal_n"] == 1
    assert d["equal_pct"] == pytest.approx(10.0)
    assert d["weighted_pct"] == pytest.approx((10.0 * 2e10 - 10.0 * 5e9) / 2.5e10)


def test_strip_rmb_counters_dedupes_dual_counter(monkeypatch):
    """双柜台 (0xxxx 港币柜台 + 8xxxx 人民币柜台) 只保留港币柜台, 避免同公司被算两次。"""
    rows = [
        _row("00700", 5.0, cap=3.3e12, amount=1e10),
        _row("80700", 5.5, cap=2.8e12, amount=1e7),
        _row("09988", 4.0, cap=1.7e12, amount=3e9),
        _row("89988", 4.0, cap=1.4e12, amount=1e6),
        _row("80016", 0.0, cap=1e11, amount=0.0),
    ]
    kept = hk._strip_rmb_counters(rows)
    assert [r["f12"] for r in kept] == ["00700", "09988"]

    monkeypatch.setattr(hk, "_em_all_rows", lambda: rows)
    monkeypatch.setattr(hk, "_save_rows_disk", lambda r: None)
    hk._cache.clear()
    assert [r["f12"] for r in hk._all_market_rows()] == ["00700", "09988"]
    hk._cache.clear()


def test_dispatch_contribution_has_no_dual_counter_duplicate(monkeypatch):
    rows = [
        _row("00700", 5.0, cap=3.3e12, amount=1e10),
        _row("80700", 5.5, cap=2.8e12, amount=1e7),
    ]
    monkeypatch.setattr(hk, "_em_all_rows", lambda: rows)
    monkeypatch.setattr(hk, "_save_rows_disk", lambda r: None)
    hk._cache.clear()
    d = hk.dispatch_stats()
    assert d["weighted_pct"] == pytest.approx(5.0)
    assert [x["symbol"] for x in d["top"]] == ["00700"]
    assert d["top10_contrib"] == pytest.approx(5.0)
    hk._cache.clear()


# ===== 情绪取样 =====
def test_sentiment_sample_drops_small_cap_and_illiquid(monkeypatch):
    rows = [
        _row("00001", 3.0, cap=5e9, amount=1e8),
        _row("00002", 2.0, cap=5e9, amount=1e8),
        _row("00007", 1.0, cap=5e9, amount=1e8),
        _row("00003", 9.0, cap=1e9, amount=1e8),     # 市值不足 20 亿
        _row("00004", 8.0, cap=5e9, amount=1e7),     # 成交额不足 2000 万
        _row("00005", -2.0, cap=5e9, amount=1e8),
        _row("00006", -1.5, cap=5e9, amount=1e8),
        _row("00008", -1.0, cap=5e9, amount=1e8),
    ]
    monkeypatch.setattr(hk, "_all_market_rows", lambda: rows)
    s = hk.sentiment_sample()
    assert s["n_gain"] == 3
    assert s["n_lose"] == 3
    assert s["gain_pct"] == pytest.approx(2.0)
    assert s["lose_pct"] == pytest.approx(-1.5)
    assert s["mid_pct"] == pytest.approx(0.25)


def test_sentiment_sample_allows_missing_cap_from_sina(monkeypatch):
    rows = [
        {**_row("00001", 3.0, amount=1e8), "f20": None},
        {**_row("00002", 2.0, amount=1e8), "f20": None},
        {**_row("00003", 1.0, amount=1e8), "f20": None},
        {**_row("00004", -2.0, amount=1e8), "f20": None},
        {**_row("00005", -1.0, amount=1e8), "f20": None},
        {**_row("00006", -1.0, amount=1e8), "f20": None},
    ]
    monkeypatch.setattr(hk, "_all_market_rows", lambda: rows)
    s = hk.sentiment_sample()
    assert s["n_gain"] == 3 and s["n_lose"] == 3
    assert s["mid_pct"] == pytest.approx((2.0 + -1.0) / 2)


# ===== 分时 / 日K =====
def test_intraday_diffs_cumulative_amount_and_volume(monkeypatch):
    full = "hk00700"
    payload = {
        "data": {
            full: {
                "data": {
                    "date": "20261218",
                    "data": [
                        "0930 380.0 100 38000",
                        "0931 381.0 300 114200",
                        "1300 382.0 500 190500",
                    ],
                },
                "qt": {full: _tx_fields()},
            }
        }
    }
    monkeypatch.setattr(hk, "_http_json_url", lambda url, timeout=10.0: payload)
    out = hk._intraday_from_tencent("00700")
    bars = out["bars"]
    assert out["date"] == "2026-12-18"
    assert bars[0]["time"] == "09:30"
    assert bars[1]["time"] == "09:31"
    assert bars[1]["volume"] == pytest.approx(200.0)
    assert bars[1]["amount"] == pytest.approx(76200.0)
    assert bars[1]["cum_amount"] == pytest.approx(114200.0)
    assert bars[1]["avg"] == pytest.approx(114200.0 / 300.0)
    # 午休 12:00-12:59 不产生分钟, 13:00 直接接上
    times = [b["time"] for b in bars]
    assert "12:00" not in times
    assert times[times.index("11:59") + 1] == "13:00"
    # 11:59 之前无成交的分钟用最后价补, 量为 0
    gap = next(b for b in bars if b["time"] == "10:00")
    assert gap["volume"] == 0.0
    assert gap["price"] == pytest.approx(381.0)


def test_daily_from_tencent_reads_ohlc_and_amount_wan(monkeypatch):
    full = "hk00700"
    payload = {
        "data": {
            full: {
                "qfqday": [
                    ["2026-12-16", "370.0", "372.0", "374.0", "368.0", "1000", {}, "0.1", "37200"],
                    ["2026-12-17", "372.0", "375.0", "377.0", "371.0", "1200", {}, "0.1", "45000"],
                ]
            }
        }
    }
    monkeypatch.setattr(hk, "_http_json_url", lambda url, timeout=15.0: payload)
    bars = hk._daily_from_tencent("00700", 60)
    assert len(bars) == 2
    assert bars[0]["open"] == 370.0 and bars[0]["close"] == 372.0
    assert bars[0]["high"] == 374.0 and bars[0]["low"] == 368.0
    assert bars[0]["amount"] == pytest.approx(3.72e8)
    assert bars[1]["change_pct"] == pytest.approx((375.0 / 372.0 - 1) * 100, abs=0.01)


def test_tencent_index_amounts_uses_col8_not_col5(monkeypatch):
    payload = {
        "data": {
            "hkHSI": {
                "day": [
                    ["2026-12-17", "22000", "22100", "22200", "21900", "999999", {}, "0", "1900000"],
                ]
            }
        }
    }
    monkeypatch.setattr(hk, "_http_json_url", lambda url, timeout=15.0: payload)
    rows = hk._tencent_index_amounts("hkHSI", 5)
    assert rows == [("2026-12-17", 1900000 * 10000.0)]


# ===== 量能 / 波动率 =====
def test_volume_stats_ratio_vs_63d_median_and_no_pace_intraday(monkeypatch):
    hist = [(f"2026-09-{i:02d}", 100.0) for i in range(1, 32)]
    hist += [(f"2026-10-{i:02d}", 100.0) for i in range(1, 32)]
    hist += [("2026-12-18", 250.0)]
    monkeypatch.setattr(hk, "_tencent_index_amounts", lambda full, count=73: hist)
    monkeypatch.setattr(
        hk,
        "market_state",
        lambda: {"state": "open", "label": "盘中", "hk_date": "2026-12-18",
                 "hk_time": "2026-12-18 10:00:00", "et_date": "2026-12-18"},
    )
    monkeypatch.setattr(hk, "_session_progress", lambda state: 10.0)
    out = hk.volume_stats()
    item = out["items"][0]
    assert item["is_today"] is True
    assert item["ratio"] == pytest.approx(2.5)
    assert item["pace_ratio"] is None      # 盘中不给折算, 避免早盘虚高
    assert out["avg_ratio"] == pytest.approx(2.5)
    assert out["baseline_days"] == 63
    assert out["curve"]["available"] is False
    assert out["curve"]["points"] == hk.HK_SESSION_MINUTES + 1


def test_volume_stats_after_close_gives_pace(monkeypatch):
    hist = [("2026-09-01", 100.0)] * 62 + [("2026-12-18", 150.0)]
    monkeypatch.setattr(hk, "_tencent_index_amounts", lambda full, count=73: hist)
    monkeypatch.setattr(
        hk,
        "market_state",
        lambda: {"state": "closed", "label": "休市", "hk_date": "2026-12-18",
                 "hk_time": "2026-12-18 16:30:00", "et_date": "2026-12-18"},
    )
    monkeypatch.setattr(hk, "_session_progress", lambda state: 100.0)
    out = hk.volume_stats()
    item = out["items"][0]
    assert item["pace_ratio"] == pytest.approx(1.5)
    assert item["typical_share"] == pytest.approx(100.0)


def test_volatility_stats_vhsi_percentile_excludes_today(monkeypatch):
    bars = [{"date": f"2026-01-{i:02d}", "close": 20.0} for i in range(1, 21)]
    bars.append({"date": "2026-12-18", "close": 18.0})
    monkeypatch.setattr(hk, "tencent_quote", lambda symbol: {
        "symbol": "VHSI", "price": 18.0, "prev_close": 19.0,
        "high": 18.5, "low": 17.5, "quote_time": "2026/12/18 10:00:00",
    })
    monkeypatch.setattr(hk, "_daily_from_tencent", lambda symbol, days: bars)
    out = hk.volatility_stats()
    v = out["vix"]
    assert v["last"] == 18.0
    assert v["prev"] == pytest.approx(19.0)
    assert v["pct_1y"] == pytest.approx(0.0)
    assert v["ma20"] == pytest.approx(20.0)
    assert out["term"]["label"] == "无期限数据"


# ===== 情绪指数合成 =====
def test_fear_greed_stats_composite_and_persist(monkeypatch):
    tmp = Path(tempfile.mkdtemp()) / "fear_greed_history.json"
    monkeypatch.setattr(hk, "_fg_history_path", lambda: tmp)
    monkeypatch.setattr(
        hk,
        "market_state",
        lambda: {"state": "open", "label": "盘中", "hk_date": "2026-12-18",
                 "hk_time": "2026-12-18 10:00:00", "et_date": "2026-12-18"},
    )
    out = hk.fear_greed_stats(
        indices=[{"code": "HSI", "change_pct": 1.0}, {"code": "HSTECH", "change_pct": 2.0}],
        breadth_data={"up_pct": 65.0, "avg_pct": 1.5},
        volume={"avg_ratio": 1.0},
        volatility={"vix": {"pct_1y": 10.0}},
        index_ma=[{"symbol": "HSI", "dev20": 2.5}],
        position={"pos_median": 50.0},
    )
    by_key = {i["key"]: i["score"] for i in out["indicators"]}
    assert by_key["momentum"] == pytest.approx(75.0)
    assert by_key["breadth"] == pytest.approx(75.0)
    assert by_key["strength"] == pytest.approx(75.0)
    assert by_key["volume"] == pytest.approx(50.0)
    assert by_key["volatility"] == pytest.approx(90.0)
    assert by_key["position"] == pytest.approx(50.0)
    assert by_key["risk"] == pytest.approx(75.0)
    assert out["score"] == pytest.approx((75 + 75 + 75 + 50 + 90 + 50 + 75) / 7, abs=0.1)
    assert out["source"] == "hk_composite"
    assert out["prev_close"] is None  # 冷启动第一天没有前值
    saved = json.loads(tmp.read_text(encoding="utf-8"))
    assert saved[-1]["date"] == "2026-12-18"
    # 同日重复请求覆盖当天分数, 不追加
    hk._cache.clear()
    hk.fear_greed_stats(
        indices=[{"code": "HSI", "change_pct": -1.0}, {"code": "HSTECH", "change_pct": -2.0}],
        breadth_data={"up_pct": 30.0, "avg_pct": -1.5},
        volume={"avg_ratio": 0.5},
        volatility={"vix": {"pct_1y": 90.0}},
        index_ma=[{"symbol": "HSI", "dev20": -2.5}],
        position={"pos_median": 50.0},
    )
    saved = json.loads(tmp.read_text(encoding="utf-8"))
    assert len(saved) == 1
    assert saved[-1]["score"] < out["score"]


def test_fear_greed_volume_dim_paces_intraday_ratio(monkeypatch):
    monkeypatch.setattr(
        hk,
        "market_state",
        lambda: {"state": "open", "label": "盘中", "hk_date": "2026-12-18",
                 "hk_time": "2026-12-18 10:00:00", "et_date": "2026-12-18"},
    )
    out = hk.fear_greed_stats(volume={"avg_ratio": 0.25, "session_pct": 25.0})
    by_key = {i["key"]: i["score"] for i in out["indicators"]}
    # 0.25 / 0.25 = 1.0× → 量能维度 50 分, 而不是按 0.25× 算成 0 分
    assert by_key["volume"] == pytest.approx(50.0)


def test_fear_greed_missing_inputs_default_to_50(monkeypatch):
    monkeypatch.setattr(
        hk,
        "market_state",
        lambda: {"state": "open", "label": "盘中", "hk_date": "2026-12-18",
                 "hk_time": "2026-12-18 10:00:00", "et_date": "2026-12-18"},
    )
    out = hk.fear_greed_stats()
    assert out["score"] == pytest.approx(50.0)
    assert out["rating"] == "neutral"
    assert all(i["score"] == 50.0 for i in out["indicators"])


# ===== 备用源 =====
def test_sina_to_row_maps_fields():
    row = hk._sina_to_row({
        "symbol": "00700", "name": "腾讯控股", "lasttrade": "380.0", "prevclose": "375.0",
        "open": "376.0", "high": "382.0", "low": "374.0", "volume": "1000",
        "amount": "5e7", "pricechange": "5.0", "changepercent": "1.33", "market_value": "0",
    })
    assert row["f12"] == "00700"
    assert row["f2"] == 380.0
    assert row["f3"] == pytest.approx(1.33)
    assert row["f6"] == pytest.approx(5e7)
    assert row["f20"] is None      # market_value=0 视为缺失
    assert row["f8"] is None and row["f10"] is None


def test_sina_all_rows_paginates_until_empty(monkeypatch):
    pages = {
        1: [{"symbol": f"{i:05d}", "name": "X", "lasttrade": "10", "amount": "100"} for i in range(1, 4)],
        2: [{"symbol": f"{i:05d}", "name": "X", "lasttrade": "10", "amount": "100"} for i in range(4, 6)],
    }
    monkeypatch.setattr(hk, "_sina_page", lambda pn: pages.get(pn, []))
    monkeypatch.setattr(hk, "_tx_quote_batches", lambda codes: {
        "00001": {"f8": 1.23, "f20": 5e10, "f21": 4e10},
    })
    monkeypatch.setattr(hk, "_ROWS_DISK_MIN", 3)
    rows = hk._sina_all_rows()
    assert len(rows) == 5
    # 腾讯补全的字段覆盖新浪缺省, 未被补全的保持新浪原值
    assert rows[0]["f8"] == 1.23
    assert rows[0]["f20"] == 5e10
    assert rows[0]["f21"] == 4e10
    assert rows[1]["f8"] is None
    assert rows[1]["f2"] == 10.0


def test_all_market_rows_falls_back_to_sina_then_disk(monkeypatch):
    monkeypatch.setattr(hk, "_em_all_rows", lambda: (_ for _ in ()).throw(hk.HkMarketError("boom")))
    monkeypatch.setattr(hk, "_sina_all_rows", lambda: [_row("00001", 1.0)] * 3)
    monkeypatch.setattr(hk, "_save_rows_disk", lambda rows: None)
    rows = hk._all_market_rows()
    assert len(rows) == 3
    assert hk._cache_peek("all_rows_src") == "sina"

    hk._cache.clear()
    monkeypatch.setattr(hk, "_sina_all_rows", lambda: (_ for _ in ()).throw(hk.HkMarketError("sina down")))
    monkeypatch.setattr(hk, "_load_rows_disk", lambda: [_row("00002", 2.0)] * 2)
    rows = hk._all_market_rows()
    assert rows[0]["f12"] == "00002"
    assert hk._cache_peek("all_rows_src") == "snapshot"


def test_em_cooldown_short_circuits(monkeypatch):
    calls = {"n": 0}

    def fail(url, params, timeout=12.0):
        calls["n"] += 1
        raise ConnectionResetError("reset")

    monkeypatch.setattr(hk, "_http_json", fail)
    for _ in range(3):
        with pytest.raises(Exception):
            hk._em_json("http://x", {}, attempts=1)
    assert hk._em_available() is False
    with pytest.raises(hk.HkMarketError, match="冷却"):
        hk._em_json("http://x", {})
    assert calls["n"] == 3


# ===== 趋势强度样本兜底 =====
def _mk_bars(n: int, *, start_year: int = 2025) -> list[dict]:
    bars = []
    for i in range(n):
        # 最后一年切成跨年: 前半 2025, 后半 2026, 保证有上一年末收盘
        year = start_year if i < n - 100 else start_year + 1
        day = i % 28 + 1
        month = (i // 28) % 12 + 1
        bars.append({
            "date": f"{year}-{month:02d}-{day:02d}",
            "open": 10.0, "close": 10.0 + i * 0.1, "high": 11.0, "low": 9.0,
            "volume": 1e6, "amount": 1e7, "change_pct": None,
        })
    bars.sort(key=lambda b: b["date"])
    return bars


def test_scan_position_computes_chg60_and_ytd(monkeypatch):
    bars = _mk_bars(120)
    monkeypatch.setattr(hk, "_daily_from_tencent", lambda symbol, days: bars)
    item = hk._scan_position("00700")
    assert item is not None
    last = bars[-1]["close"]
    base60 = bars[-61]["close"]
    assert item["chg60"] == pytest.approx((last / base60 - 1) * 100, abs=1e-6)
    prev_year = [b for b in bars if b["date"][:4] < bars[-1]["date"][:4]][-1]
    assert item["ytd"] == pytest.approx((last / prev_year["close"] - 1) * 100, abs=1e-6)


def test_scan_position_short_history_has_no_chg60(monkeypatch):
    bars = _mk_bars(60)
    monkeypatch.setattr(hk, "_daily_from_tencent", lambda symbol, days: bars)
    item = hk._scan_position("00700")
    assert item is not None
    assert item["chg60"] is None
    assert item["ytd"] is None  # 全部同一年, 无上一年末收盘


def test_sample_trend_reads_position_state(monkeypatch):
    assert hk._sample_trend() is None
    hk._position_state["value"] = {"trend": {"n": 0}}
    assert hk._sample_trend() is None
    trend = {"n": 300, "up60_pct": 55.0, "source": "sample", "universe": 300}
    hk._position_state["value"] = {"trend": trend}
    assert hk._sample_trend() == trend


# ===== 日内成交额累积占比曲线 =====
def test_curve_seq_maps_hk_session_with_lunch_gap():
    assert hk._curve_seq("09:30") == 0
    assert hk._curve_seq("09:31") == 1
    assert hk._curve_seq("11:59") == 149
    assert hk._curve_seq("12:00") == 150
    assert hk._curve_seq("13:01") == 151
    assert hk._curve_seq("16:00") == hk.HK_SESSION_MINUTES
    assert hk._curve_seq("13:00") is None
    assert hk._curve_seq("08:00") is None
    assert hk._curve_seq("bad") is None


def _curve_trends(date: str, *, full: bool = True) -> list[str]:
    """按东财实际标签构造分时行: 09:30-11:59 + 12:00 + 13:01-16:00 共 331 根。"""
    labels: list[str] = []
    for idx in range(hk._HK_MORNING_MINUTES):
        m = 9 * 60 + 30 + idx
        labels.append(f"{m // 60:02d}:{m % 60:02d}")
    labels.append("12:00")
    for idx in range(hk._HK_AFTERNOON_MINUTES):
        m = 13 * 60 + 1 + idx
        labels.append(f"{m // 60:02d}:{m % 60:02d}")
    rows: list[str] = []
    for seq, label in enumerate(labels):
        if not full and seq >= 150:
            break
        rows.append(f"{date} {label},0,100,100,100,1000,{(seq + 1) * 1e6},0")
    return rows


def test_parse_curve_days_builds_monotonic_cumulative_share():
    trends = _curve_trends("2026-12-17") + _curve_trends("2026-12-16")
    days = hk._parse_curve_days(trends)
    assert set(days) == {"2026-12-17", "2026-12-16"}
    curve = days["2026-12-17"]
    assert len(curve) == hk.HK_SESSION_MINUTES + 1
    assert curve[0] > 0
    assert curve[-1] == 1.0
    assert all(curve[i] <= curve[i + 1] for i in range(len(curve) - 1))
    # 12:00 与 13:01 之间只是时间跳变, 占比不应出现缺口/倒退
    assert curve[150] > curve[149] > 0 and curve[151] >= curve[150]


def test_parse_curve_days_drops_half_day_and_garbage():
    trends = _curve_trends("2026-12-24", full=False) + ["bad", "2026-12-23 xx:xx,0,0,0,0,0,0,0"]
    assert hk._parse_curve_days(trends) == {}


def test_curve_seq_now_handles_lunch_and_bounds():
    def at(hh, mm):
        return hk._curve_seq_now(datetime(2026, 12, 18, hh, mm, tzinfo=hk.HK_TZ))

    assert at(9, 0) == 0.0
    assert at(9, 35) == pytest.approx(5.0)
    assert at(12, 0) == pytest.approx(150.0)
    assert at(12, 30) == pytest.approx(150.0)
    assert at(13, 0) == pytest.approx(150.0)
    assert at(13, 30) == pytest.approx(180.0)
    assert at(16, 30) == pytest.approx(330.0)


def test_volume_stats_uses_curve_pace(monkeypatch):
    curve = [i / 330 for i in range(331)]
    curve[0] = 0.01
    hk._curve_state.update(
        curves={"HSI": curve, "HSTECH": curve, "HSCEI": curve},
        days={"HSI": 4, "HSTECH": 4, "HSCEI": 4},
        errors={}, ts=hk.time.time(), **{"from": "2026-12-14", "to": "2026-12-17"},
    )
    amounts = {"HSI": 0.30, "HSTECH": 0.60, "HSCEI": 0.50}
    monkeypatch.setattr(hk, "_tencent_index_amounts", lambda full, count=73: [
        ("2026-08-01", 1e11),
    ] * 22 + [
        ("2026-12-16", 1e11), ("2026-12-17", 1e11),
        ("2026-12-18", 1e11 * amounts[full.removeprefix("hk")]),
    ])
    monkeypatch.setattr(
        hk, "market_state",
        lambda: {"state": "open", "label": "盘中", "hk_date": "2026-12-18",
                 "hk_time": "2026-12-18 10:30:00", "et_date": "2026-12-18"},
    )
    monkeypatch.setattr(hk, "_session_progress", lambda state: 18.2)
    monkeypatch.setattr(hk, "_curve_seq_now", lambda now=None: 60.0)
    out = hk.volume_stats()
    # 10:30 对应的典型累计占比 = 60/330 ≈ 18.18%, 节奏 = ratio / share
    expected_share = curve[60]
    for item, ratio in zip(out["items"], (0.30, 0.60, 0.50), strict=True):
        assert item["ratio"] == pytest.approx(ratio, abs=1e-3)
        assert item["pace_ratio"] == pytest.approx(ratio / expected_share, abs=1e-3)
        assert item["typical_share"] == pytest.approx(expected_share * 100, abs=0.1)
    assert out["pace_basis"] == "curve"
    assert out["avg_ratio"] == pytest.approx(0.50 / expected_share, abs=1e-3)
    assert out["curve"]["available"] is True
    assert out["curve"]["n_days"] == 4
    assert out["curve"]["source"] == "eastmoney_trends2"


def test_registers_more_days_into_history_and_takes_median(monkeypatch):
    saved = {}

    def fake_load():
        return {}

    def fake_save(history):
        saved.update(history)

    fetched = {
        "HSI": {"2026-12-16": [0.5] * 330 + [1.0], "2026-12-17": [0.2] * 330 + [1.0]},
        "HSTECH": {"2026-12-17": [0.3] * 330 + [1.0]},
    }
    monkeypatch.setattr(hk, "_load_curve_history", fake_load)
    monkeypatch.setattr(hk, "_save_curve_history", fake_save)
    monkeypatch.setattr(hk, "_fetch_curve_days", lambda code: fetched.get(code, {}))
    state = hk._refresh_curves()
    assert saved["HSI"]["2026-12-16"][0] == 0.5
    assert state["curves"]["HSI"][0] == pytest.approx(0.35)  # 两日中位 = 均值
    assert "HSTECH" not in state["curves"]  # 仅 1 日, 未达 2 日门槛
    assert state["days"]["HSTECH"] == 1


def test_refresh_curves_merges_db_ledger_and_writes_only_missing_days(monkeypatch):
    """MySQL 账本比本地 JSON 全: 并入后补齐本地, 只把库里还没有的日期写回库。"""
    local_saved: dict = {}
    db_saved: dict = {}
    db_hist = {
        "HSI": {
            "2026-12-15": [0.3] * 330 + [1.0],
            "2026-12-16": [0.4] * 330 + [1.0],
        },
    }
    fetched = {"HSI": {"2026-12-17": [0.5] * 330 + [1.0]}}

    def fake_db_save(days):
        db_saved.update(days)
        return True

    monkeypatch.setattr(hk, "_load_curve_history", lambda: {})
    monkeypatch.setattr(hk, "_save_curve_history", lambda h: local_saved.update(h))
    monkeypatch.setattr(hk, "_curve_db_load", lambda limit_days=20: db_hist)
    monkeypatch.setattr(hk, "_curve_db_save", fake_db_save)
    monkeypatch.setattr(hk, "_fetch_curve_days", lambda code: fetched.get(code, {}))

    state = hk._refresh_curves()
    assert state["days"]["HSI"] == 3
    assert state["latest"]["HSI"] == "2026-12-17"
    assert state["curves"]["HSI"][0] == pytest.approx(0.4)  # 15/16/17 三日中位
    # 本地 JSON 补齐了账本里的两天
    assert sorted(local_saved["HSI"]) == ["2026-12-15", "2026-12-16", "2026-12-17"]
    # 只有库里没有的 12-17 被写回 MySQL (15/16 不重复写)
    assert list(db_saved) == ["HSI"]
    assert list(db_saved["HSI"]) == ["2026-12-17"]


def test_refresh_curves_backfills_existing_local_history_to_db(monkeypatch):
    """首次上线/断库期间: 本地 JSON 已有、MySQL 里还没有的日期要补写落库。"""
    local = {
        "HSI": {"2026-12-16": [0.4] * 330 + [1.0], "2026-12-17": [0.5] * 330 + [1.0]},
        "HSTECH": {"2026-12-17": [0.6] * 330 + [1.0]},
    }
    db_saved: dict = {}
    monkeypatch.setattr(hk, "_load_curve_history", lambda: {k: dict(v) for k, v in local.items()})
    monkeypatch.setattr(hk, "_save_curve_history", lambda h: None)
    monkeypatch.setattr(hk, "_curve_db_load", lambda limit_days=20: {})
    monkeypatch.setattr(hk, "_curve_db_save", lambda days: db_saved.update(days) or True)

    state = hk._refresh_curves()
    assert sorted(db_saved["HSI"]) == ["2026-12-16", "2026-12-17"]
    assert list(db_saved["HSTECH"]) == ["2026-12-17"]
    assert state["days"]["HSI"] == 2


def test_refresh_curves_force_bypasses_ttl(monkeypatch):
    """采集线程用 force=True 绕过 30 分钟 TTL, 当天样本齐了 latest 要更新。"""
    fetched_calls: list[str] = []

    def fake_fetch(code):
        fetched_calls.append(code)
        return {"2026-12-18": [0.5] * 330 + [1.0]} if code == "HSI" else {}

    fresh = [0.5] * 330 + [1.0]
    hk._curve_state.update(
        curves={"HSI": fresh, "HSTECH": fresh, "HSCEI": fresh},
        days={"HSI": 2, "HSTECH": 2, "HSCEI": 2},
        latest={"HSI": "2026-12-17", "HSTECH": "2026-12-17", "HSCEI": "2026-12-17"},
        errors={}, ts=hk.time.time(), **{"from": "2026-12-16", "to": "2026-12-17"},
    )
    monkeypatch.setattr(hk, "_load_curve_history", lambda: {})
    monkeypatch.setattr(hk, "_save_curve_history", lambda h: None)
    monkeypatch.setattr(hk, "_fetch_curve_days", fake_fetch)
    state = hk._refresh_curves()  # 未过 TTL, 不重拉
    assert fetched_calls == []
    state = hk._refresh_curves(force=True)
    assert sorted(fetched_calls) == ["HSCEI", "HSI", "HSTECH"]
    assert state["latest"]["HSI"] == "2026-12-18"


def test_fear_greed_volume_dim_does_not_double_scale_when_curve_used(monkeypatch):
    monkeypatch.setattr(
        hk, "market_state",
        lambda: {"state": "open", "label": "盘中", "hk_date": "2026-12-18",
                 "hk_time": "2026-12-18 10:30:00", "et_date": "2026-12-18"},
    )
    out = hk.fear_greed_stats(
        volume={"avg_ratio": 1.0, "session_pct": 18.2, "pace_basis": "curve"},
    )
    by_key = {i["key"]: i["score"] for i in out["indicators"]}
    # 已是节奏倍数 1.0×, 不应再按 18.2% 线性放大成 5.5×
    assert by_key["volume"] == pytest.approx(50.0)


# ===== 实时报价 (新浪 rt_hk 主源, 腾讯 qt 只兜底: 港股实测滞后 ~15 分钟) =====
_SINA_RT_LINE = (
    'var hq_str_rt_hk02687="ABLE DIGITAL,卓越睿新,30.560,29.660,47.220,28.920,43.280,'
    '13.620,45.920,43.200,43.280,555619494.000,14405000,18.130,0.000,374.600,28.300,'
    '2026/12/18,14:13:30,30|3,N|Y|Y,0.000|0.000|0.000,0|||0.000|0.000|0.000, |0,Y";'
)


def test_parse_sina_rt_line_maps_fields():
    row = hk._parse_sina_rt_line(_SINA_RT_LINE)
    assert row["symbol"] == "02687"
    assert row["name"] == "卓越睿新"
    assert row["price"] == 43.28
    assert row["prev_close"] == 29.66
    assert row["open"] == 30.56
    assert row["high"] == 47.22
    assert row["low"] == 28.92
    assert row["volume"] == 14405000.0
    assert row["amount"] == 555619494.0
    assert row["change"] == 13.62
    assert row["change_pct"] == pytest.approx(45.92)
    assert row["quote_time"] == "2026/12/18 14:13:30"


def test_parse_sina_rt_line_handles_index_and_empty():
    line = (
        'var hq_str_rt_hkHSI="HSI,恒生指数,22043.610,21872.670,22194.420,21961.400,21993.189,'
        '120.520,0.550,0.000,0.000,117003835.753,7008473329,0.000,0.000,28056.100,21714.370,'
        '2026/12/18,14:13:31,,,,,,";'
    )
    row = hk._parse_sina_rt_line(line)
    assert row["symbol"] == "HSI"
    assert row["price"] == pytest.approx(21993.189)
    assert hk._parse_sina_rt_line('var hq_str_rt_hk99999="";') is None


def test_sina_rt_quotes_batches_normalizes_and_skips_failed(monkeypatch):
    calls: list[str] = []

    def fake_http(url, *, timeout=12.0, encoding="utf-8", headers=None):
        calls.append(url)
        assert headers is not None and "Referer" in headers
        return _SINA_RT_LINE + '\nvar hq_str_rt_hk99999="";\n'

    monkeypatch.setattr(hk, "_http_text", fake_http)
    monkeypatch.setattr(hk, "_SINA_RT_BATCH", 2)
    got = hk._sina_rt_quotes(["2687", "00700", "02687"])
    assert list(got) == ["02687"]
    assert got["02687"]["price"] == 43.28
    # 700/00700/02687 归一化去重后 2 个, 一批就够
    assert len(calls) == 1 and "rt_hk00700" in calls[0] and "rt_hk02687" in calls[0]


def test_quotes_prefers_sina_realtime_then_tencent_fallback(monkeypatch):
    monkeypatch.setattr(hk, "_sina_rt_quotes", lambda codes: {
        "00700": {"symbol": "00700", "name": "腾讯控股", "price": 340.6, "prev_close": 342.0,
                  "open": 343.4, "high": 347.6, "low": 339.6, "volume": 8847712.0,
                  "amount": 3034311537.9, "change": -1.4, "change_pct": -0.409,
                  "quote_time": "2026/12/18 14:13:28"},
    })
    monkeypatch.setattr(hk, "_tx_batch_quotes", lambda codes: (_ for _ in ()).throw(AssertionError("不应回退腾讯")))
    rows = hk.quotes(["00700"])
    assert rows[0]["price"] == 340.6 and rows[0]["quote_time"] == "2026/12/18 14:13:28"

    hk._cache.clear()
    monkeypatch.setattr(hk, "_sina_rt_quotes", lambda codes: {})
    monkeypatch.setattr(hk, "_tx_batch_quotes", lambda codes: [{"symbol": "00700", "price": 339.8}])
    rows = hk.quotes(["00700"])
    assert rows[0]["price"] == 339.8


def test_realtime_quote_map_shapes_rows_and_falls_back_when_sina_thin(monkeypatch):
    monkeypatch.setattr(hk, "_sina_rt_quotes", lambda codes: {
        "02687": {"symbol": "02687", "name": "卓越睿新", "price": 43.28, "prev_close": 29.66,
                  "open": 30.56, "high": 47.22, "low": 28.92, "volume": 14405000.0,
                  "amount": 555619494.0, "change": 13.62, "change_pct": 45.92,
                  "quote_time": "2026/12/18 14:13:30"},
    })
    monkeypatch.setattr(hk, "_tx_quote_batches", lambda codes: (_ for _ in ()).throw(AssertionError("覆盖过半不应回退")))
    got = hk.realtime_quote_map(["02687", "00700"])
    assert got["02687"]["f2"] == 43.28
    assert got["02687"]["f3"] == pytest.approx(45.92)
    assert got["02687"]["f6"] == 555619494.0
    assert got["02687"]["f14"] == "卓越睿新"

    monkeypatch.setattr(hk, "_sina_rt_quotes", lambda codes: {})
    monkeypatch.setattr(hk, "_tx_quote_batches", lambda codes: {"00700": {"f2": 339.8, "f3": -0.6, "f6": 2.8e9, "f14": "腾讯控股"}})
    got = hk.realtime_quote_map(["00700"])
    assert got["00700"]["f2"] == 339.8


def test_sina_all_rows_does_not_override_realtime_fields_with_delayed_tencent(monkeypatch):
    page = [{"symbol": "00700", "name": "腾讯控股", "lasttrade": "340.6", "changepercent": "-0.41",
             "pricechange": "-1.4", "prevclose": "342", "open": "343.4", "high": "347.6",
             "low": "339.6", "volume": "8847712", "amount": "3034311537", "market_value": "3.2e12"}]
    monkeypatch.setattr(hk, "_sina_page", lambda pn: page if pn == 1 else [])
    monkeypatch.setattr(hk, "_tx_quote_batches", lambda codes: {
        "00700": {"f2": 339.8, "f3": -0.64, "f6": 2.85e9, "f8": 1.56, "f20": 3.1e12, "f21": 3.0e12},
    })
    monkeypatch.setattr(hk, "_ROWS_DISK_MIN", 1)
    rows = hk._sina_all_rows()
    row = rows[0]
    assert row["f2"] == 340.6          # 新浪实时价不被腾讯滞后价覆盖
    assert row["f3"] == pytest.approx(-0.41)
    assert row["f6"] == pytest.approx(3034311537.0)
    assert row["f8"] == 1.56           # 新浪没有的字段仍由腾讯补
    assert row["f21"] == 3.0e12


def test_indices_prefer_sina_realtime(monkeypatch):
    sina = {
        "HSI": {"symbol": "HSI", "name": "恒生指数", "price": 21993.19, "prev_close": 21872.67,
                "open": 22043.61, "high": 22194.42, "low": 21961.4, "volume": 0.0,
                "amount": 0.0, "change": 120.52, "change_pct": 0.55, "quote_time": "2026/12/18 14:13:31"},
        "HSTECH": {"symbol": "HSTECH", "name": "恒生科技指数", "price": 3541.59, "prev_close": 3553.97,
                   "open": 3586.64, "high": 3618.8, "low": 3533.3, "volume": 0.0,
                   "amount": 0.0, "change": -12.38, "change_pct": -0.35, "quote_time": "2026/12/18 14:13:30"},
        "HSCEI": {"symbol": "HSCEI", "name": "国企指数", "price": 7583.68, "prev_close": 7552.71,
                  "open": 7600.0, "high": 7620.0, "low": 7560.0, "volume": 0.0,
                  "amount": 0.0, "change": 30.97, "change_pct": 0.41, "quote_time": "2026/12/18 14:13:30"},
        "HSCCI": {"symbol": "HSCCI", "name": "红筹指数", "price": 3775.57, "prev_close": 3764.0,
                  "open": 3770.0, "high": 3780.0, "low": 3760.0, "volume": 0.0,
                  "amount": 0.0, "change": 11.57, "change_pct": 0.31, "quote_time": "2026/12/18 14:13:30"},
    }
    monkeypatch.setattr(hk, "_sina_rt_quotes", lambda codes: {c: sina[c] for c in codes if c in sina})
    monkeypatch.setattr(hk, "_http_text", lambda *a, **k: (_ for _ in ()).throw(AssertionError("新浪齐了不该请求腾讯")))
    out = hk._indices_from_tencent()
    assert [r["code"] for r in out] == ["HSI", "HSTECH", "HSCEI", "HSCCI"]
    assert out[0]["price"] == pytest.approx(21993.19)
    assert out[0]["source"] == "sina" and out[0]["market"] == "INDEX"
    assert out[0]["name"] == "恒生指数"


def test_indices_fill_missing_from_tencent(monkeypatch):
    sina = {"HSI": {"symbol": "HSI", "name": "恒生指数", "price": 21993.19, "prev_close": 21872.67,
                    "open": 22043.61, "high": 22194.42, "low": 21961.4, "volume": 0.0,
                    "amount": 0.0, "change": 120.52, "change_pct": 0.55, "quote_time": "2026/12/18 14:13:31"}}
    monkeypatch.setattr(hk, "_sina_rt_quotes", lambda codes: {c: sina[c] for c in codes if c in sina})
    tx_fields = _tx_fields()
    monkeypatch.setattr(hk, "_http_text", lambda *a, **k: 'v_hkHSTECH="' + "~".join(tx_fields) + '";\n')
    out = hk._indices_from_tencent()
    assert len(out) == 2
    assert out[0]["source"] == "sina"
    assert out[1]["code"] == "HSTECH" and out[1]["source"] == "tencent"
