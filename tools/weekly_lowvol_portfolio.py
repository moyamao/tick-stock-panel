#!/usr/bin/env python3
"""周线地量策略的组合净值回测：每周挑 top-N，等权持有 1/2 周，滚动计算收益。

独立于探针脚本，直接读探针落盘的逐笔 trades parquet，按周组装组合。
口径：
- 每周信号周 widx，选 top-N（按指定排序）
- 每笔收益 = 探针已算好的 ret（买入价到卖出价，含MA20止损）
- 组合周收益 = 当周所有选中票 ret 的等权平均
- 因持有 1~2 周且买入错开，这里按「信号周」归集收益（近似：资金在信号周的下一周初投入）
- 输出：累计净值、年化、MDD、胜率、分年度、与全市场等权对比

用法：
    backend/.venv/bin/python tools/weekly_lowvol_portfolio.py --in data/logs/wlv_full_strict_h1.parquet --topn 10 --sort bull_share
"""
from __future__ import annotations

import argparse
import math
from pathlib import Path

import polars as pl

ROOT = Path(__file__).resolve().parent.parent


def stats(name: str, weekly: pl.DataFrame, retcol: str) -> dict:
    """给定按周的组合收益序列，算净值指标。"""
    r = weekly.select(["wk", retcol]).drop_nulls().sort("wk")
    if r.is_empty():
        return {"name": name, "n": 0}
    rets = r[retcol].to_list()
    # 累计净值
    nav = 1.0
    peak = 1.0
    mdd = 0.0
    for x in rets:
        nav *= (1 + x / 100)
        peak = max(peak, nav)
        mdd = max(mdd, (peak - nav) / peak)
    n = len(rets)
    nyears = n / 52.0
    cagr = (nav ** (1 / nyears) - 1) * 100 if nyears > 0 and nav > 0 else float("nan")
    win = sum(1 for x in rets if x > 0) / n * 100
    return {
        "name": name, "n": n, "nav": nav, "cagr": cagr, "mdd": mdd * 100,
        "win": win, "mean": sum(rets) / n, "median": sorted(rets)[n // 2],
    }


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--in", dest="inp", required=True)
    ap.add_argument("--topn", type=int, nargs="+", default=[5, 10])
    ap.add_argument("--sort", default="bull_share",
                    choices=["bull_share", "vol_ratio", "wret"])
    ap.add_argument("--all", action="store_true", help="也输出全信号等权")
    args = ap.parse_args()

    p = Path(args.inp)
    if not p.is_absolute():
        p = ROOT / p
    df = pl.read_parquet(str(p))
    print(f"[info] {p.name}: {df.height:,} 笔 / {df['wk'].n_unique()} 周", flush=True)

    # 排序键
    if args.sort == "wret":
        df = df.with_columns(pl.col("wret").abs().alias("_k"))
    elif args.sort == "bull_share":
        df = df.with_columns((pl.col("bull_share") * -1).alias("_k"))
    else:
        df = df.with_columns(pl.col("vol_ratio").alias("_k"))

    combos = {}
    if args.all:
        combos["全信号等权"] = df.group_by("wk").agg(pl.col("ret").mean().alias("r"))
    for n in args.topn:
        tops = df.sort(["wk", "_k"]).group_by("wk").head(n)
        combos[f"top{n}"] = tops.group_by("wk").agg(pl.col("ret").mean().alias("r"))
    # 基准
    if "mkt_ret" in df.columns:
        combos["市场等权"] = df.group_by("wk").agg(pl.col("mkt_ret").first().alias("r"))

    print(f"\n{'='*88}")
    print(f"组合净值 (sort={args.sort}) —— 每笔ret含止损, 组合按信号周等权, 未扣交易成本")
    print("=" * 88)
    print(f"{'组合':<14}{'周数':>6}{'累计净值':>10}{'年化%':>9}{'MDD%':>8}{'周胜率%':>9}{'周均%':>8}{'周中位%':>9}")
    for name, w in combos.items():
        s = stats(name, w, "r")
        if s["n"] == 0:
            continue
        print(f"{name:<14}{s['n']:>6}{s['nav']:>10.3f}{s['cagr']:>+9.1f}{s['mdd']:>8.1f}"
              f"{s['win']:>9.1f}{s['mean']:>+8.3f}{s['median']:>+9.3f}")

    # 分年度（top 第一个）
    first = args.topn[0] if args.topn else None
    if first:
        w = combos[f"top{first}"].with_columns(pl.col("wk").dt.year().alias("y"))
        yr = w.group_by("y").agg(pl.col("r").mean().alias("r"), pl.len().alias("nw")).sort("y")
        print(f"\n--- top{first} 分年度（周均收益%）---")
        for row in yr.iter_rows(named=True):
            print(f"  {row['y']}  {row['r']:+.3f}%  ({row['nw']}周)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
