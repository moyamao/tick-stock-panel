"""成交额历史基准: 近 N 个交易日日均对比与盘中折算。

背景: 看板「成交额」只显示 1.56 万亿这类绝对额，没有参照无法判断量能水位。
本模块提供近一年日均/中位/分位，并给出当日相对基准的偏离。

关键约束（本测试守护）:
  - 基准不得包含当日自身，否则今天就成了自己的参照
  - 盘中当日累计未完成，必须折算成全天等效额，否则会系统性显示为大比例缩量
  - **折算必须用日内 U 型曲线，不能用「已过分钟 / 240」线性外推**：
    A 股 09:31-10:00 这 30 分钟就成交全天约 33%，线性折算会把早盘放大 2~4 倍，
    把缩量行情渲染成巨量（回归测试见 test_intraday_uses_curve_not_linear）
  - 早盘前几分钟折算因子过大，宁可返回 None 也不给错数
  - 无历史数据时返回空基准而非抛错（不能拖垮整个总览接口）
"""
from __future__ import annotations

from datetime import date, datetime, timedelta
from datetime import timezone

import polars as pl
import pytest

from app.services import intraday_curve as ic
from app.services import turnover_baseline as tb

CN = timezone(timedelta(hours=8))


def _cn(h: int, m: int, s: int = 0, day: int = 23) -> datetime:
    return datetime(2026, 11, day, h, m, s, tzinfo=CN)


def _write_day(root, day: date, amounts: list[float]) -> None:
    d = root / "kline_daily" / f"date={day.isoformat()}"
    d.mkdir(parents=True, exist_ok=True)
    pl.DataFrame({
        "symbol": [f"{i:06d}.SZ" for i in range(len(amounts))],
        "amount": amounts,
    }).write_parquet(d / "part.parquet")


def _build_history(root, base_day: date, daily: list[float]) -> None:
    for i, amt in enumerate(daily):
        _write_day(root, base_day + timedelta(days=i), [amt / 2, amt / 2])


# ---------------------------------------------------------------- 曲线本身


def test_curve_shape_is_valid() -> None:
    """241 点、单调不减、末位归一到 1。"""
    assert len(ic.CUM_SHARE) == 241
    assert ic.CUM_SHARE[0] > 0            # 09:30 竞价已有成交
    assert ic.CUM_SHARE[-1] == pytest.approx(1.0)
    for a, b in zip(ic.CUM_SHARE, ic.CUM_SHARE[1:]):
        assert b >= a - 1e-12, "累积占比必须单调不减"


def test_curve_is_u_shaped_with_heavy_open() -> None:
    """早盘 30 分钟占比要显著高于其时间占比（12.5%），否则曲线退化成线性。"""
    share_top30 = ic.cum_share(30)
    assert share_top30 > 0.25, f"09:31-10:00 累计占比仅 {share_top30:.1%}，曲线疑似退化为线性"
    # 前 30 分钟的时间占比只有 12.5%，实际成交占比应是它的 2 倍以上
    assert share_top30 / (30 / 240) > 2.0


def test_trading_seq_boundaries() -> None:
    """交易序号口径: 09:30=0, 11:30=120, 午休=120, 13:01=121, 15:00=240。"""
    assert ic.trading_seq(_cn(9, 29)) == 0.0
    assert ic.trading_seq(_cn(9, 30)) == 0.0
    assert ic.trading_seq(_cn(9, 31)) == pytest.approx(1.0)
    assert ic.trading_seq(_cn(10, 0)) == pytest.approx(30.0)
    assert ic.trading_seq(_cn(11, 30)) == pytest.approx(120.0)
    assert ic.trading_seq(_cn(12, 15)) == pytest.approx(120.0)   # 午休冻结
    assert ic.trading_seq(_cn(13, 0)) == pytest.approx(120.0)
    assert ic.trading_seq(_cn(13, 1)) == pytest.approx(121.0)
    assert ic.trading_seq(_cn(15, 0)) == pytest.approx(240.0)
    assert ic.trading_seq(_cn(16, 0)) == pytest.approx(240.0)
    # 周末视为收盘后，避免量能显示为 0 折算
    assert ic.trading_seq(datetime(2026, 11, 22, 10, 0, tzinfo=CN)) == 240.0


def test_cum_share_interpolates_and_clamps() -> None:
    """序号越界要夹紧，不能抛 IndexError；分数序号线性插值。"""
    assert ic.cum_share(-5) == ic.CUM_SHARE[0]
    assert ic.cum_share(300) == 1.0
    mid = ic.cum_share(30.5)
    assert min(ic.CUM_SHARE[30], ic.CUM_SHARE[31]) <= mid <= max(ic.CUM_SHARE[30], ic.CUM_SHARE[31])


def test_estimate_rejects_very_early() -> None:
    """09:31 折算因子 25x，噪声会被放大到无意义 → 不估算。"""
    est = ic.estimate_full_day(1e9, 1)
    assert est["reliable"] is False
    assert est["reason"] == "too_early"
    assert est["implied_total"] is None


def test_estimate_ok_after_open30m() -> None:
    """10:00 累计 5000 亿 → 全天等效约 1.5 万亿（线性会给出 4 万亿）。"""
    est = ic.estimate_full_day(5000e8, 30)
    assert est["reliable"] is True
    assert est["implied_total"] / 1e12 == pytest.approx(1.501, abs=0.02)


# ---------------------------------------------------------------- 与基准比较


def test_intraday_uses_curve_not_linear(tmp_path) -> None:
    """核心回归：10:00 的折算必须远低于「已过分钟/240」的线性外推。

    线性: 5000 / (30/240) = 4.0 万亿
    曲线: 5000 / 0.3331  = 1.50 万亿
    若有人把折算改回线性，这里会立刻炸。
    """
    start = date(2026, 1, 1)
    _build_history(tmp_path, start, [1.5e12, 1.5e12])
    today = start + timedelta(days=2)

    out = tb.build_baseline(tmp_path, today, 5000e8, now=_cn(10, 0))
    assert out["intraday"] is True
    assert out["pace_reliable"] is True
    assert out["paced_amount"] / 1e12 == pytest.approx(1.50, abs=0.03)
    linear = 5000e8 / (30 / 240)
    assert out["paced_amount"] < linear * 0.5, "折算退化成线性了"
    # 折算后应与基准基本持平，而不是线性口径的 +167%
    assert abs(out["vs_avg_pct"]) < 10


def test_intraday_vs_avg_sign_is_right(tmp_path) -> None:
    """曲线折算后偏离方向要正确：早盘清淡 → 应显示缩量，而不是放量。"""
    start = date(2026, 1, 1)
    _build_history(tmp_path, start, [2.0e12, 2.0e12])
    today = start + timedelta(days=2)

    # 10:00 只成交 3000 亿 → 全天等效 0.9 万亿 → 相对 2 万亿基准约 -55%
    out = tb.build_baseline(tmp_path, today, 3000e8, now=_cn(10, 0))
    assert out["vs_avg_pct"] < -40
    assert out["percentile"] == pytest.approx(0.0)


def test_too_early_returns_none_not_garbage(tmp_path) -> None:
    """09:31 不给折算值：宁可返回 None，也不能给 25 倍放大的假数字。"""
    start = date(2026, 1, 1)
    _build_history(tmp_path, start, [1.0e12])
    today = start + timedelta(days=1)

    out = tb.build_baseline(tmp_path, today, 1e9, now=_cn(9, 31))
    assert out["intraday"] is True
    assert out["pace_reliable"] is False
    assert out["vs_avg_pct"] is None
    assert out["paced_amount"] is None


def test_after_close_does_not_scale(tmp_path) -> None:
    """收盘后不折算，直接用当日总额。"""
    start = date(2026, 1, 1)
    _build_history(tmp_path, start, [400.0, 400.0])
    today = start + timedelta(days=2)

    out = tb.build_baseline(tmp_path, today, 200.0, now=_cn(16, 0))
    assert out["intraday"] is False
    assert out["paced_amount"] is None
    assert out["vs_avg_pct"] == pytest.approx(-50.0)


def test_before_open_does_not_divide_by_zero(tmp_path) -> None:
    """开盘前：不折算（会除零），返回 None。"""
    start = date(2026, 1, 1)
    _build_history(tmp_path, start, [100.0])
    today = start + timedelta(days=1)

    out = tb.build_baseline(tmp_path, today, 0.0, now=_cn(9, 0))
    assert out["intraday"] is False
    assert out["vs_avg_pct"] is None


def test_elapsed_minutes_backward_compatible(tmp_path) -> None:
    """旧接口 elapsed_minutes 视为交易分钟序号，仍走曲线。"""
    start = date(2026, 1, 1)
    _build_history(tmp_path, start, [1.0e12, 1.0e12])
    today = start + timedelta(days=2)

    out = tb.build_baseline(tmp_path, today, 4.0e12, elapsed_minutes=120)
    # 11:30 累计占比 64.6% → 4.0/0.646 ≈ 6.19 万亿
    assert out["paced_amount"] / 1e12 == pytest.approx(6.19, abs=0.05)
    assert out["pace_share"] == pytest.approx(ic.cum_share(120))


def test_now_takes_precedence_over_elapsed(tmp_path) -> None:
    """同时传入时以 now 为准。"""
    start = date(2026, 1, 1)
    _build_history(tmp_path, start, [1.0e12, 1.0e12])
    today = start + timedelta(days=2)

    out = tb.build_baseline(tmp_path, today, 4000e8, now=_cn(10, 0), elapsed_minutes=200)
    assert out["elapsed_minutes"] == pytest.approx(30.0)


# ---------------------------------------------------------------- 基准统计


def test_baseline_excludes_the_day_itself(tmp_path) -> None:
    """基准是「当日之前」的均值，当日成交额不参与。"""
    start = date(2026, 1, 1)
    _build_history(tmp_path, start, [100.0, 200.0, 300.0, 900.0])
    today = start + timedelta(days=3)

    stats = tb.baseline_stats(tmp_path, today, days=250)
    assert stats["days"] == 3
    assert stats["avg"] == pytest.approx(200.0)
    assert stats["end"] == (start + timedelta(days=2)).isoformat()


def test_vs_avg_pct_and_percentile(tmp_path) -> None:
    """当日高于全部历史 → 分位 100%，偏离为正。"""
    start = date(2026, 1, 1)
    _build_history(tmp_path, start, [100.0, 200.0, 300.0])
    today = start + timedelta(days=3)

    out = tb.build_baseline(tmp_path, today, 400.0)
    assert out["vs_avg_pct"] == pytest.approx((400 / 200 - 1) * 100)
    assert out["percentile"] == pytest.approx(100.0)
    assert out["intraday"] is False


def test_empty_history_returns_empty_baseline(tmp_path) -> None:
    """没有任何历史分区时不抛错，返回可用的空结构。"""
    today = date(2026, 1, 1)
    (tmp_path / "kline_daily").mkdir(parents=True, exist_ok=True)

    out = tb.build_baseline(tmp_path, today, 1.0e12)
    assert out["days"] == 0
    assert out["vs_avg_pct"] is None
    assert out["percentile"] is None


def test_multi_file_partition_is_summed(tmp_path) -> None:
    """单日分区含 merged + hist 多个文件时必须全部计入（不能只看一个）。"""
    d = tmp_path / "kline_daily" / "date=2026-01-01"
    d.mkdir(parents=True)
    pl.DataFrame({"symbol": ["000001.SZ"], "amount": [100.0]}).write_parquet(d / "part-merged-0.parquet")
    pl.DataFrame({"symbol": ["000002.SZ"], "amount": [50.0]}).write_parquet(d / "part-hist-0.parquet")

    df = tb.load_daily_turnover(tmp_path, date(2026, 1, 2), days=10)
    assert df.height == 1
    assert df["total_amount"][0] == pytest.approx(150.0)


def test_curve_meta_reports_source_window() -> None:
    """口径必须可追溯：接口要能说出曲线来自哪个窗口。"""
    m = ic.curve_meta()
    assert m["n_days"] > 0
    assert m["window_start"] < m["window_end"]


# ---------------------------------------------------------------- 窗口口径

def test_default_window_is_one_quarter(tmp_path) -> None:
    """默认基准窗口必须是一个季度（63 个交易日），且长窗口固定 250 日。

    250 日窗口会让指标长期喊「缩量」：本地实测最近 60 个交易日有 98% 的日子
    读数 <0.9（2025-11~2026-06 日均 2.2~2.4 万亿，2026-08 后降到 1.6~1.7 万亿），
    指标失去区分度。窗口若被改回一年，这里会立刻炸。
    """
    assert tb.DEFAULT_DAYS == 63
    assert tb.LONG_DAYS == 250

    start = date(2026, 1, 1)
    _build_history(tmp_path, start, [1.5e12] * 30)
    today = start + timedelta(days=30)

    out = tb.build_baseline(tmp_path, today, 1.5e12)
    assert out["window_days"] == 63
    assert out["long_days"] == 250
    assert out["days"] == 30          # 实际样本只有 30 天
    assert out["percentile_1y"] is not None


def test_percentile_1y_reads_the_long_window(tmp_path) -> None:
    """量能中枢下移时，季度分位与一年分位必须给出不同结论。

    这正是把两个口径分开的原因：2026-12-02 那天，季度口径 1.06×（平量），
    一年口径 0.78×（缩量）。若 percentile_1y 误用了季度窗口，两个数会一样。
    """
    start = date(2025, 1, 1)
    old = [2.0e12] * 300
    recent = [1.0e12 * (1 + 0.03 * ((i % 7) - 3)) for i in range(70)]
    _build_history(tmp_path, start, old + recent)
    today = start + timedelta(days=370)

    out = tb.build_baseline(tmp_path, today, 1.0e12)
    assert out["days"] == 63
    # 季度窗口全是 1 万亿附近的量 → 今天处在中间
    assert 25 <= out["percentile"] <= 60
    # 一年窗口里 180 天是 2 万亿 → 今天落在低位
    assert out["percentile_1y"] < 40
