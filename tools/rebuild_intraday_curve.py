#!/usr/bin/env python3
"""重建 A 股日内成交额累积曲线（U 型），写入 backend/app/services/_intraday_curve_data.py。

用法（在项目根目录）：
    cd backend && .venv/bin/python ../tools/rebuild_intraday_curve.py
    cd backend && .venv/bin/python ../tools/rebuild_intraday_curve.py --days 180 --dry-run

为什么要重算：早盘成交占比长期漂移（2016 年 21.7% → 2026 年 33.5%），
半年左右重算一次，能让盘中折算保持 2% 量级的中位误差。
"""
from __future__ import annotations

import argparse
import glob
import sys
from pathlib import Path

import polars as pl

ROOT = Path(__file__).resolve().parent.parent
DATA_DIR = ROOT / "data" / "kline_minute"
OUT_PATH = ROOT / "backend" / "app" / "services" / "_intraday_curve_data.py"


def trading_seq(tmin: int) -> int:
    """tmin(当天分钟数) -> 交易分钟序号 0..240。

    09:30 竞价 = 0；09:31..11:30 = 1..120；13:01..15:00 = 121..240。
    午休不占序号，因此 241 个点等间距。
    """
    if tmin <= 570:
        return 0
    if tmin <= 690:
        return tmin - 570
    return 120 + (tmin - 780)


def load_days(parts: list[str]) -> pl.DataFrame:
    """逐日读取 1m 分区，返回 date/tmin/cum_amt 的长表。"""
    frames = []
    for p in parts:
        q = (
            pl.scan_parquet(f"{p}/part.parquet")
            .select(["datetime", "amount"])
            .with_columns(
                (pl.col("datetime").dt.hour().cast(pl.Int32) * 60
                 + pl.col("datetime").dt.minute().cast(pl.Int32)).alias("tmin")
            )
            .group_by("tmin")
            .agg(pl.col("amount").sum().alias("amt"))
            .sort("tmin")
            .collect()
        )
        q = q.with_columns(pl.col("amt").cum_sum().alias("cum_amt"))
        frames.append(q.with_columns(pl.lit(Path(p).name[5:]).alias("date")))
    return pl.concat(frames)


def build_curve(daily_share: pl.DataFrame) -> pl.DataFrame:
    """按交易序号汇总成 241 点累积曲线（首尾归一）。"""
    g = (
        daily_share.group_by("tmin")
        .agg(pl.col("w").mean().alias("w"))
        .sort("tmin")
        .with_columns(pl.col("tmin").map_elements(trading_seq, return_dtype=pl.Int32).alias("n"))
        .group_by("n")
        .agg(pl.col("w").sum().alias("w"))
        .sort("n")
    )
    full = pl.DataFrame({"n": list(range(241))})
    g = full.join(g, on="n", how="left").with_columns(pl.col("w").fill_null(0.0))
    g = g.with_columns((pl.col("w") / pl.col("w").sum()).alias("w"))
    return g.with_columns(pl.col("w").cum_sum().alias("cum"))


def holdout_mae(daily_share: pl.DataFrame, days: list[str], total: pl.DataFrame) -> tuple[float, float]:
    """留出法：用其余日曲线预测每一天，返回(中位绝对误差%, P90%)。留一法成本高，
    这里按日轮换用「除本日外全部」建曲线，与线上实际用法一致。"""
    errs: list[float] = []
    for d in days:
        others = daily_share.filter(pl.col("date") != d)
        cm = dict(zip(build_curve(others)["n"].to_list(), build_curve(others)["cum"].to_list()))
        t_tot = float(total.filter(pl.col("date") == d)["total"][0])
        sub = daily_share.filter(pl.col("date") == d)
        for r in sub.iter_rows(named=True):
            n = trading_seq(r["tmin"])
            if n <= 0 or n >= 240:
                continue
            c = cm.get(n, 0.0)
            if c < 0.03:
                continue
            errs.append((r["cum_amt"] / c / t_tot - 1) * 100)
    e = pl.Series(errs)
    return float(e.abs().median()), float(e.abs().quantile(0.9))


def render(values: list[float], start: str, end: str, n_days: int) -> str:
    lines = []
    for i in range(0, len(values), 8):
        chunk = ", ".join(f"{v:.4f}" for v in values[i:i + 8])
        lines.append(f"    {chunk},")
    body = "\n".join(lines)
    return f'''"""A 股日内成交额累积分布（自动生成，请勿手工编辑）。

由 `tools/rebuild_intraday_curve.py` 生成。
窗口 {start} ~ {end}（{n_days} 个交易日），数据源 data/kline_minute 全市场 1m 成交额。

索引 = 交易分钟序号 n：
  n = 0        09:30 开盘集合竞价（已完成）
  n = 1..120   09:31 .. 11:30（上午连续竞价）
  n = 121..240 13:01 .. 15:00（下午连续竞价）
午休不占序号，故 241 个点等间距，末位恒为 1.0。
"""
from __future__ import annotations

BUILT_FROM = "{start}"
BUILT_TO = "{end}"
N_DAYS = {n_days}

CUM_SHARE: tuple[float, ...] = (
{body}
)
'''


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--days", type=int, default=120, help="回看交易日数（默认 120）")
    ap.add_argument("--dry-run", action="store_true", help="只打印统计，不写文件")
    args = ap.parse_args()

    parts = sorted(glob.glob(str(DATA_DIR / "date=*")))[-args.days:]
    if not parts:
        raise SystemExit(f"没有分钟数据: {DATA_DIR}")
    print(f"窗口: {Path(parts[0]).name[5:]} ~ {Path(parts[-1]).name[5:]}  ({len(parts)} 天)")

    df = load_days(parts)
    total = df.group_by("date").agg(pl.col("amt").sum().alias("total"))
    daily_share = df.join(total, on="date").with_columns((pl.col("amt") / pl.col("total")).alias("w"))
    days = sorted(daily_share["date"].unique().to_list())
    print(f"有效交易日 {len(days)}，日成交额 {total['total'].min()/1e12:.2f}~{total['total'].max()/1e12:.2f} 万亿")

    curve = build_curve(daily_share)
    vals = [float(v) for v in curve["cum"].to_list()]
    assert len(vals) == 241, len(vals)
    assert abs(vals[-1] - 1.0) < 1e-9, vals[-1]

    print("\n关键时点（当日累计成交额占比）:")
    for n in (0, 1, 15, 30, 60, 120, 180, 240):
        t = 570 + n if n <= 120 else 780 + (n - 120)
        print(f"  n={n:3d} ({t//60:02d}:{t%60:02d})  {vals[n]*100:6.2f}%   折算因子 {1/vals[n]:6.3f}x")

    med, p90 = holdout_mae(daily_share, days, total)
    print(f"\n留出法误差: 中位 {med:.2f}%  P90 {p90:.2f}%  （线性折算同口径约 29% / 192%）")

    if args.dry_run:
        print("\n[dry-run] 未写文件")
        return 0

    OUT_PATH.write_text(render(vals, days[0], days[-1], len(days)), encoding="utf-8")
    print(f"\n已写入 {OUT_PATH.relative_to(ROOT)}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
