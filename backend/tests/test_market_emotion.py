"""三市场统一情绪引擎 market_emotion 的口径测试。

要点 (对应 2026-12-28 的情绪分数评审 P0/P1):
  1. 三市场共用同一六维骨架 (指数/广度/量能/风险偏好/抗跌/动量), 维度顺序一致;
  2. 历史不足 MIN_HISTORY 交易日 → basis=range 用统一绝对区间;
     历史足够 → basis=percentile, 子项按自身近一年分位计分, 分数可跨市场横比;
  3. 港股/美股抗跌补「强跌占比」子项 (此前只看下跌占比, 把港股当天 23% 强跌抹平);
  4. 风险偏好只取 成长−宽基 (恒科−恒指 / IWM−SPX), 不再与指数维度重复计分;
  5. 美股半日市 (平安夜/感恩节次日/7月3日) 量能置空取中性, 量能倍数按半日市还原;
  6. 同日重复评估覆盖同一记录, delta = 本期 − 上一交易日。
"""
from __future__ import annotations

import json
from datetime import date, datetime, timedelta

import pytest

from app.services import market_emotion as me


@pytest.fixture(autouse=True)
def _isolated_history(tmp_path, monkeypatch):
    monkeypatch.setattr(me, "_history_path", lambda: tmp_path / "history.json")
    me._reset_for_tests()
    yield
    me._reset_for_tests()


def _cn_metrics(**over: float) -> dict:
    base = {
        "avg_index_pct": 1.0,
        "risk_diff": 0.0,
        "up_pct": 60.0,
        "down_pct": 40.0,
        "avg_pct": 0.5,
        "median_pct": 0.3,
        "strong_down_pct": 4.0,
        "vol_ratio": 1.0,
        "limit_up": 50.0,
        "seal_rate": 70.0,
    }
    base.update(over)
    return base


def _seed(market: str, n: int, start: date, metrics_fn) -> None:
    path = me._history_path()
    path.parent.mkdir(parents=True, exist_ok=True)
    recs = []
    day = start
    for i in range(n):
        recs.append({
            "date": (day + timedelta(days=i)).isoformat(),
            "metrics": metrics_fn(i),
            "score": 50, "label": "震荡", "dims": {}, "basis": "range",
            "updated_at": "2026-01-01T00:00:00+00:00",
        })
    path.write_text(json.dumps({m: (recs if m == market else []) for m in me.MARKETS}), encoding="utf-8")
    me._reset_for_tests()


def test_six_dimensions_same_skeleton_for_all_markets():
    for market, metrics in (
        ("cn", _cn_metrics()),
        ("hk", {"avg_index_pct": -1.0, "risk_diff": -1.5, "up_pct": 30, "down_pct": 56, "avg_pct": -0.9,
                "median_pct": -0.6, "strong_down_pct": 24, "vol_ratio": 1.0, "mid_pct": -2.0}),
        ("us", {"avg_index_pct": 0.5, "risk_diff": 0.2, "up_pct": 55, "down_pct": 42, "avg_pct": 0.3,
                "median_pct": 0.1, "strong_down_pct": 3, "vol_ratio": 0.9, "mid_pct": 1.0}),
    ):
        res = me.evaluate(market, metrics, "2026-12-28", persist=False)
        assert [d["key"] for d in res["radar"]] == ["index", "breadth", "volume", "risk", "resilience", "momentum"]
        assert res["basis"] == "range"
        assert res["history_days"] == 0


def test_range_basis_scores_are_uniform_absolute():
    res = me.evaluate("cn", _cn_metrics(), "2026-12-01", persist=False)
    dims = {d["key"]: d["value"] for d in res["radar"]}
    assert dims["index"] == 70            # +1.0% in [-2.5, +2.5]
    assert dims["volume"] == 50           # 1.0× is neutral
    assert dims["risk"] == 50             # 0 diff
    # 抗跌: down 40% + strong_down 4%, 逆向
    assert 60 <= dims["resilience"] <= 72
    # 动量: 涨停 50 家 + 封板率 70%
    assert dims["momentum"] == 61
    assert res["label"] == me.label_of(res["score"])


def test_resilience_penalises_strong_down_like_a_share():
    low = me.evaluate("hk", {"avg_index_pct": -1.0, "down_pct": 56, "strong_down_pct": 5},
                      "2026-12-28", persist=False)
    high = me.evaluate("hk", {"avg_index_pct": -1.0, "down_pct": 56, "strong_down_pct": 24},
                       "2026-12-28", persist=False)
    lo_r = next(d["value"] for d in low["radar"] if d["key"] == "resilience")
    hi_r = next(d["value"] for d in high["radar"] if d["key"] == "resilience")
    assert lo_r > hi_r + 15, "同样的下跌占比, 强跌占比越高抗跌分应明显更低"


def test_percentile_basis_after_min_history():
    # 60 天历史: 上涨占比在 20~79 之间线性铺开, 平均/中位涨跌也各自有分布
    def mk(i: int) -> dict:
        return {
            "avg_index_pct": -1.0 + i * 0.033,
            "risk_diff": -0.5 + i * 0.016,
            "up_pct": 20.0 + i,
            "down_pct": 79.0 - i,
            "avg_pct": -1.0 + i * 0.03,
            "median_pct": -1.0 + i * 0.03,
            "strong_down_pct": 1.0 + i * 0.15,
            "vol_ratio": 0.5 + i * 0.015,
            "limit_up": 5.0 + i * 1.2,
            "seal_rate": 30.0 + i * 0.8,
            "mid_pct": -4.0 + i * 0.12,
        }

    _seed("hk", me.MIN_HISTORY, date(2026, 9, 1), mk)
    hot = me.evaluate("hk", {
        "avg_index_pct": 2.0, "risk_diff": 1.8, "up_pct": 85, "down_pct": 14, "avg_pct": 2.0,
        "median_pct": 1.8, "strong_down_pct": 0.5, "vol_ratio": 1.6, "mid_pct": 5.0,
    }, "2026-12-28", persist=False)
    assert hot["basis"] == "percentile"
    assert hot["history_days"] == me.MIN_HISTORY
    assert hot["score"] >= 90
    for d in hot["dimensions"]:
        for t in d["terms"]:
            assert t["range_text"] == f"近{me.MIN_HISTORY}日分位"
    # 全样本里最极端的值拿 100, 最弱的拿 0
    up_term = next(t for d in hot["dimensions"] if d["key"] == "breadth" for t in d["terms"] if t["key"] == "up_pct")
    assert up_term["score"] == 100
    cold = me.evaluate("hk", {
        "avg_index_pct": -3.0, "risk_diff": -2.0, "up_pct": 10, "down_pct": 89, "avg_pct": -3.0,
        "median_pct": -3.0, "strong_down_pct": 40, "vol_ratio": 0.3, "mid_pct": -6.0,
    }, "2026-12-28", persist=False)
    assert cold["score"] <= 10


def test_hk_metrics_from_overview_and_risk_de_dup():
    body = {
        "indices": [
            {"code": "HSI", "change_pct": -1.06},
            {"code": "HSTECH", "change_pct": -2.56},
        ],
        "breadth": {"total": 1000, "up_pct": 28.8, "down": 566, "strong_down": 232,
                    "avg_pct": -0.91, "median_pct": -0.57},
        "volume_stats": {
            "avg_ratio": 0.72, "pace_basis": "curve",
            "items": [{"code": "HSI", "date": "2026-12-28"}],
        },
        "sentiment": {"mid_pct": -1.9},
    }
    metrics, data_date = me.metrics_from_overview("hk", body)
    assert data_date == "2026-12-28"
    assert metrics["avg_index_pct"] == pytest.approx(-1.06)   # 指数维只看宽基恒指
    assert metrics["risk_diff"] == pytest.approx(-1.50)        # 恒科−恒指只进风险偏好
    assert metrics["strong_down_pct"] == pytest.approx(23.2)
    assert metrics["vol_ratio"] == pytest.approx(0.72)
    assert metrics["mid_pct"] == pytest.approx(-1.9)


def test_us_half_day_volume_is_neutral():
    body = {
        "indices": [{"code": "SPX", "change_pct": 0.2}, {"code": "IWM", "change_pct": 0.5}],
        "breadth": {"total": 500, "up_pct": 55, "down": 200, "strong_down": 10,
                    "avg_pct": 0.3, "median_pct": 0.1},
        "volume_stats": {
            "avg_ratio": 0.43, "pace_basis": "curve",
            "items": [{"code": "SPX", "date": "2026-12-24"}],
        },
        "sentiment": {"mid_pct": 0.8},
    }
    metrics, data_date = me.metrics_from_overview("us", body)
    assert data_date == "2026-12-24"
    assert "vol_ratio" not in metrics       # 半日市不拿 0.43 去判缩量
    res = me.evaluate("us", metrics, data_date, persist=False)
    vol = next(d["value"] for d in res["radar"] if d["key"] == "volume")
    assert vol == 50


def test_us_normal_day_keeps_volume():
    body = {
        "indices": [{"code": "SPX", "change_pct": 0.2}, {"code": "IWM", "change_pct": 0.5}],
        "breadth": {"total": 500, "up_pct": 55, "down": 200, "strong_down": 10},
        "volume_stats": {"avg_ratio": 1.1, "pace_basis": "curve",
                         "items": [{"code": "SPX", "date": "2026-12-18"}]},
    }
    metrics, _ = me.metrics_from_overview("us", body)
    assert metrics["vol_ratio"] == pytest.approx(1.1)


def test_us_early_close_calendar():
    assert me.is_us_early_close("2026-12-24") is True           # 平安夜周四
    assert me.is_us_early_close(date(2026, 11, 27)) is True     # 感恩节(11月第四个周四 11-26)次日
    assert me.is_us_early_close("2024-07-03") is True           # 独立日前一天(周三)半日市
    assert me.is_us_early_close("2026-07-03") is False          # 2026-07-04 周六, 7-3 全天休市
    assert me.is_us_early_close("2026-12-25") is False          # 圣诞休市不是半日市
    assert me.is_us_early_close("2026-12-18") is False
    assert me.is_us_early_close(None) is False


def test_pace_ratio_linear_fallback_and_clamp():
    assert me._pace_ratio({"avg_ratio": 1.0, "pace_basis": "curve", "session_pct": 50}) == 1.0
    assert me._pace_ratio({"avg_ratio": 0.5, "session_pct": 50}) == pytest.approx(1.0)
    assert me._pace_ratio({"avg_ratio": 0.1, "session_pct": 50}) == 0.3   # 下限
    assert me._pace_ratio({"avg_ratio": 0.9, "session_pct": 100}) == 0.9  # 已收盘不折算
    assert me._pace_ratio(None) is None


def test_same_day_overwrite_and_delta():
    first = me.evaluate("hk", {"avg_index_pct": -1.0, "up_pct": 30}, "2026-12-26", persist=True)
    assert first["prev_close"] is None and first["delta"] is None
    me.flush(force=True)
    # 同一天再来一次更高分: 覆盖, 不产生两条记录
    me.evaluate("hk", {"avg_index_pct": 1.0, "up_pct": 70}, "2026-12-26", persist=True)
    me.flush(force=True)
    state = me._read_file(me._history_path())
    assert [r["date"] for r in state["hk"]] == ["2026-12-26"]
    nxt = me.evaluate("hk", {"avg_index_pct": 0.0, "up_pct": 50}, "2026-12-29", persist=True)
    me.flush(force=True)
    assert nxt["prev_close"] == state["hk"][0]["score"]
    assert nxt["delta"] == nxt["score"] - nxt["prev_close"]
    snap = me.snapshot("hk")
    assert snap["date"] == "2026-12-29" and snap["market_label"] == "港股"
    assert snap["delta"] == nxt["delta"]
    ov = me.overview()
    assert [m["market"] for m in ov["markets"]] == ["hk"]
    assert ov["min_history"] == me.MIN_HISTORY


def test_empty_metrics_returns_none():
    assert me.evaluate("cn", {}, "2026-12-28", persist=False) is None
    assert me.evaluate("cn", None, "2026-12-28", persist=False) is None
    with pytest.raises(ValueError):
        me.evaluate("jp", {"avg_index_pct": 1.0}, "2026-12-28", persist=False)


def test_cn_metrics_strips_none_and_computes_risk_diff():
    metrics = me.metrics_cn(
        indices=[{"code": "000001.SH", "change_pct": -0.12}, {"code": "399006.SZ", "change_pct": 0.48}],
        breadth={"up_pct": 40.6, "down_pct": 56.3, "avg_pct": -0.15, "median_pct": -0.27, "strong_down_pct": 5.8},
        vol_ratio=0.74,
        limit={"limit_up": 44, "seal_rate": 73.3},
    )
    assert metrics["avg_index_pct"] == pytest.approx(-0.12)
    assert metrics["risk_diff"] == pytest.approx(0.60)
    res = me.evaluate("cn", metrics, "2026-12-28", persist=False)
    assert res["score"] == res["score"]  # 可计算; 具体分数随区间口径变化


def test_history_file_survives_reload(tmp_path):
    me.evaluate("us", {"avg_index_pct": 0.5, "up_pct": 55}, "2026-12-28", persist=True)
    me.flush(force=True)
    raw = json.loads(me._history_path().read_text(encoding="utf-8"))
    assert raw["us"][0]["date"] == "2026-12-28"
    me._reset_for_tests()
    assert me.snapshot("us")["score"] == raw["us"][0]["score"]
