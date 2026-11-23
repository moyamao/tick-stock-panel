"""逐分钟累计成交额基准的回归测试。

重点守护三件事：
1. 累积曲线在 n=240 必须等于当日全天额（口径与日线对齐）
2. 同期比不外推 —— 收盘后不得退化成「拿全天额比半天基准」
3. 分钟分区少于日线时必须水平校准，否则基准系统性偏高
"""
from __future__ import annotations

from datetime import date, datetime

import polars as pl
import pytest

from app.services import minute_baseline as mb

TD = date(2026, 11, 23)


def _write_minute_day(root, day: str, per_minute: list[float]) -> None:
    """写一天的 1m 分区：per_minute 长度为 240（09:31 起），第 i 项是 09:31+i 的额。"""
    d = root / "kline_minute" / f"date={day}"
    d.mkdir(parents=True, exist_ok=True)
    rows = []
    for i, amt in enumerate(per_minute):
        t = 571 + i if i < 120 else 781 + (i - 120)
        rows.append({
            "symbol": "600519.SH",
            "datetime": datetime(2000, 1, 1, t // 60, t % 60),
            "amount": float(amt),
        })
    pl.DataFrame(rows).write_parquet(d / "part.parquet")


def _write_daily(root, day: str, amount: float) -> None:
    d = root / "kline_daily" / f"date={day}"
    d.mkdir(parents=True, exist_ok=True)
    pl.DataFrame({"symbol": ["600519.SH"], "amount": [float(amount)]}).write_parquet(
        d / "part.parquet"
    )


def _seed(root, n_days: int, amount: float = 1e12, shape: str = "flat",
          jitter: float = 0.0) -> list[str]:
    """生成 n_days 个交易日，返回日期列表。

    jitter 给每日总额加一点差异：完全相同的日子会让分位退化成边界值，
    无法检验分位逻辑。
    """
    days: list[str] = []
    for i in range(n_days):
        day = f"2026-01-{i + 1:02d}" if i < 31 else f"2026-02-{i - 30:02d}"
        amt = amount * (1.0 + jitter * (i - (n_days - 1) / 2))
        if shape == "flat":
            per = [amt / 240] * 240
        else:  # 早盘集中
            per = [amt / 240 * 3] * 30 + [amt / 240 * 0.55] * 210
        _write_minute_day(root, day, per)
        _write_daily(root, day, sum(per))
        days.append(day)
    return days


def test_cum_curve_ends_at_daily_total(tmp_path):
    total = 1.2e12
    _seed(tmp_path, 3, total)
    df = mb.load_daily_cum_curves(tmp_path, TD, 10)

    assert df["date"].n_unique() == 3
    assert df["n"].max() == 240
    # 每天 241 个点，n=240 的累计必须等于总和
    for day in df["date"].unique().to_list():
        sub = df.filter(pl.col("date") == day).sort("n")
        assert sub.height == mb.TRADING_MINUTES
        assert sub["cum"][-1] == pytest.approx(total, rel=1e-9)
        assert sub["total"][0] == pytest.approx(total, rel=1e-9)


def test_cum_is_monotonic(tmp_path):
    _seed(tmp_path, 4, 8e11)
    df = mb.load_daily_cum_curves(tmp_path, TD, 10)
    diffs = df.sort(["date", "n"]).with_columns(
        pl.col("cum").diff().over("date").alias("d")
    ).filter(pl.col("d").is_not_null())
    assert (diffs["d"] >= 0).all()


def test_missing_minutes_filled_with_zero(tmp_path):
    """缺少 09:30 竞价根时补 0，不能让 n 错位。"""
    d = tmp_path / "kline_minute" / "date=2026-01-05"
    d.mkdir(parents=True)
    pl.DataFrame({
        "symbol": ["600519.SH"] * 240,
        "datetime": [datetime(2000, 1, 1, (571 + i) // 60, (571 + i) % 60) for i in range(240)],
        "amount": [1e8] * 240,
    }).write_parquet(d / "part.parquet")
    _write_daily(tmp_path, "2026-01-05", 240 * 1e8)

    df = mb.load_daily_cum_curves(tmp_path, TD, 10)
    assert df["n"].n_unique() == mb.TRADING_MINUTES
    # n=0 是补的 0，n=1 才是第一根真实成交
    assert float(df.filter(pl.col("n") == 0)["cum"][0]) == 0.0
    assert float(df.filter(pl.col("n") == 1)["cum"][0]) == pytest.approx(1e8)


def test_window_dates_excludes_end_date(tmp_path):
    _seed(tmp_path, 3, 1e12)
    dates = mb.window_dates(tmp_path, date(2026, 1, 3), 10)
    assert dates == ["2026-01-01", "2026-01-02"]


def test_build_and_compare_same_minute(tmp_path):
    _seed(tmp_path, 30, 1e12, shape="flat", jitter=0.001)
    curve = mb.build(tmp_path, TD, 250, use_disk_cache=False)
    assert curve is not None
    assert curve["n_days"] == 30

    # 均匀形状：10:00（n=30）累计应为 30/240
    n = 30
    cum = 1e12 * n / 240
    out = mb.compare_same_minute(cum, n, curve)
    assert out["available"] is True
    assert out["ratio"] == pytest.approx(1.0, rel=1e-2)
    assert out["percentile"] == pytest.approx(50.0, abs=12.0)
    assert out["time"] == "10:00"
    assert out["n_days"] == 30


def test_compare_ratio_scales_linearly(tmp_path):
    """同一时点，累计越高比值越大，且与累计成正比（不外推）。"""
    _seed(tmp_path, 30, 1e12, shape="flat")
    curve = mb.build(tmp_path, TD, 250, use_disk_cache=False)
    base = 1e12 * 30 / 240
    a = mb.compare_same_minute(base * 0.5, 30, curve)
    b = mb.compare_same_minute(base * 1.5, 30, curve)
    assert b["ratio"] / a["ratio"] == pytest.approx(3.0, rel=1e-6)
    assert a["position"] == "below_p25"
    assert b["position"] == "above_p75"


def test_closed_market_returns_not_available(tmp_path):
    """收盘后同期基准退化为全天基准，不得冒充「同期」给结论。"""
    _seed(tmp_path, 30, 1e12, shape="flat")
    curve = mb.build(tmp_path, TD, 250, use_disk_cache=False)
    out = mb.compare_same_minute(5e11, 240, curve)
    assert out["available"] is False
    assert out["reason"] == "closed"


def test_too_early_rejected(tmp_path):
    _seed(tmp_path, 30, 1e12, shape="flat")
    curve = mb.build(tmp_path, TD, 250, use_disk_cache=False)
    out = mb.compare_same_minute(1e9, 1, curve)
    assert out["available"] is False
    assert out["reason"] == "too_early"


def test_no_baseline(tmp_path):
    out = mb.compare_same_minute(1e12, 30, None)
    assert out["available"] is False
    assert out["reason"] == "no_baseline"


def test_absent_minute_partitions_are_calibrated(tmp_path):
    """分钟分区少于日线时（本地缺 28/250 天），必须把水平校准回全样本。

    若不校准，基准会按「有分钟的那批日子」算，系统性偏高。
    """
    days = _seed(tmp_path, 20, 1.0e12, shape="flat")
    # 再补 5 天只有日线、没有分钟数据的「缩量日」
    for i in range(5):
        day = f"2026-03-{i + 1:02d}"
        _write_daily(tmp_path, day, 2e11)
        days.append(day)

    curve = mb.build(tmp_path, TD, 250, use_disk_cache=False)
    assert curve["n_days"] == 20  # 分钟样本只有 20 天
    # 全样本日均 = (20 * 1e12 + 5 * 2e11) / 25 = 8.4e11
    assert curve["full_sample_avg"] == pytest.approx(8.4e11, rel=1e-6)
    assert curve["calibration"] == pytest.approx(0.84, rel=1e-6)
    assert curve["daily_total"][0] == pytest.approx(0.84e12, rel=1e-6)


def test_calibration_skipped_when_absurd(tmp_path):
    """校准系数离谱时宁可不校准，也不引入假精度。"""
    _seed(tmp_path, 10, 1.0e12, shape="flat")
    for i in range(10):
        _write_daily(tmp_path, f"2026-04-{i + 1:02d}", 1e14)  # 100 倍差
    curve = mb.build(tmp_path, TD, 250, use_disk_cache=False)
    assert curve["calibration"] == 1.0


def test_disk_cache_roundtrip(tmp_path):
    _seed(tmp_path, 25, 1e12, shape="flat")
    first = mb.build(tmp_path, TD, 250, use_disk_cache=True)
    mb.clear_cache()
    second = mb.build(tmp_path, TD, 250, use_disk_cache=True)
    assert second is not None
    assert second["n_days"] == first["n_days"]
    assert second["calibration"] == pytest.approx(first["calibration"], rel=1e-9)
    # 分位点必须完整保留，否则重启后分位会漂移
    for n in (0, 30, 120, 240):
        assert mb._at(second["cum_p50"], n) == pytest.approx(
            mb._at(first["cum_p50"], n), rel=1e-9
        )


def test_percentile_from_quantiles_monotonic():
    qvals = [1e11, 2e11, 5e11, 8e11, 1.2e12, 1.5e12, 1.8e12]
    vals = [mb._percentile_from_quantiles(v, qvals) for v in
            [5e10, 1e11, 3e11, 8e11, 1e12, 1.5e12, 2e12, 1e13]]
    assert vals == sorted(vals)
    assert vals[0] >= 0
    assert vals[-1] <= 100
    assert mb._percentile_from_quantiles(8e11, qvals) == pytest.approx(50.0, abs=0.1)


def test_seq_to_time_edges():
    assert mb._seq_to_time(0) == "09:30"
    assert mb._seq_to_time(1) == "09:31"
    assert mb._seq_to_time(120) == "11:30"
    assert mb._seq_to_time(121) == "13:01"
    assert mb._seq_to_time(240) == "15:00"


def test_empty_data_returns_none(tmp_path):
    (tmp_path / "kline_daily").mkdir()
    (tmp_path / "kline_minute").mkdir()
    assert mb.build(tmp_path, TD, 250, use_disk_cache=False) is None
