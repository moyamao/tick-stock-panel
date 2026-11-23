#!/usr/bin/env python3
"""低波动+地量策略的稳健性检验：因子剥离、成本敏感性、分市场状态、时间稳定性、显著性。

输入为探针落盘的逐笔 trades parquet（持有2周），按周组装 top-N 组合后统一分析。
用法:
    backend/.venv/bin/python tools/lowvol_robustness.py \
        full=data/logs/full_bm_lowamp30_h2.parquet \
        only_vol=data/logs/fac_lowvolonly_h2.parquet
"""
from __future__ import annotations

import argparse
import random
from pathlib import Path

import polars as pl

ROOT = Path(__file__).resolve().parent.parent


def nav(rets: list[float], cost: float = 0.0) -> float:
    v = 1.0
    for r in rets:
        v *= max(1 + r / 100 - cost, 1e-6)
    return v


def cagr(v: float, nweeks: int) -> float:
    return (v ** (52 / nweeks) - 1) * 100 if v > 0 and nweeks > 0 else float("nan")


def tstat(xs: list[float]) -> float:
    n = len(xs)
    if n < 2:
        return float("nan")
    m = sum(xs) / n
    sd = (sum((x - m) ** 2 for x in xs) / (n - 1)) ** 0.5
    return m / (sd / n ** 0.5) if sd > 0 else float("nan")


def mdd_of(rets: list[float], cost: float = 0.0) -> float:
    v = 1.0
    peak = 1.0
    mdd = 0.0
    for r in rets:
        v *= max(1 + r / 100 - cost, 1e-6)
        peak = max(peak, v)
        mdd = max(mdd, (peak - v) / peak)
    return mdd * 100


def load_top(path: Path, topn: int):
    df = pl.read_parquet(str(path))
    tops = df.sort(["wk", "bull_share"], descending=[False, True]).group_by("wk").head(topn)
    w = tops.group_by("wk").agg([
        pl.col("ret").mean().alias("r"),
        pl.col("mkt_ret").first().alias("mkt"),
        pl.col("wk").dt.year().first().alias("y"),
    ]).sort("wk")
    return df, w


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("specs", nargs="+", help="name=path 形式，可多个")
    ap.add_argument("--topn", type=int, default=5)
    ap.add_argument("--costs", type=float, nargs="+", default=[0.0, 0.001, 0.002, 0.003, 0.005])
    args = ap.parse_args()

    data = {}
    for spec in args.specs:
        name, path = spec.split("=", 1)
        p = Path(path)
        if not p.is_absolute():
            p = ROOT / p
        data[name] = load_top(p, args.topn)

    print("=" * 104)
    print(f"1. 因子剥离与显著性（top{args.topn}，持有2周，未扣成本）")
    print("=" * 104)
    print(f"{'变体':<16}{'信号数':>9}{'周数':>6}{'净值':>8}{'年化%':>8}{'MDD%':>7}"
          f"{'每笔%':>8}{'超额%':>8}{'周t':>7}{'笔t':>7}")
    for name, (df, w) in data.items():
        rets = w["r"].to_list()
        n = len(rets)
        v = nav(rets)
        print(f"{name:<16}{df.height:>9,}{n:>6}{v:>8.2f}{cagr(v, n):>+8.1f}"
              f"{mdd_of(rets):>7.1f}{df['ret'].mean():>+8.3f}"
              f"{(df['ret'] - df['mkt_ret']).mean():>+8.3f}"
              f"{tstat(rets):>7.2f}{tstat(df['ret'].to_list()):>7.2f}")

    print("\n" + "=" * 104)
    print("2. 成本敏感性（top5 净值，每次换仓双边成本）")
    print("=" * 104)
    hdr = f"{'变体':<16}" + "".join(f"{c * 100:>10.1f}%" for c in args.costs)
    print(hdr)
    for name, (df, w) in data.items():
        rets = w["r"].to_list()
        line = f"{name:<16}" + "".join(f"{nav(rets, c):>11.2f}" for c in args.costs)
        print(line)

    print("\n" + "=" * 104)
    print("3. 分市场状态（按持有期市场周收益分组；平均周收益%）")
    print("=" * 104)
    for name, (df, w) in data.items():
        w2 = w.with_columns(
            pl.when(pl.col("mkt") > 2).then(pl.lit("强势"))
              .when(pl.col("mkt") < -2).then(pl.lit("弱势"))
              .otherwise(pl.lit("震荡")).alias("regime")
        )
        print(f"--- {name} ---")
        for reg in ["强势", "震荡", "弱势"]:
            sub = w2.filter(pl.col("regime") == reg)
            if sub.is_empty():
                continue
            sr, sm = sub["r"].mean(), sub["mkt"].mean()
            print(f"  {reg}: {sub.height:>4}周  策略 {sr:+.3f}%  市场 {sm:+.3f}%  "
                  f"差 {sr - sm:+.3f}%  策略胜率 {(sub['r'] > 0).mean() * 100:.0f}%")

    print("\n" + "=" * 104)
    print("4. 分时间段（每段净值从1起算，格式 策略/市场）")
    print("=" * 104)
    periods = [(2012, 2015), (2016, 2019), (2020, 2023), (2024, 2026)]
    hdr = f"{'变体':<16}" + "".join(f"{a}-{b}".rjust(19) for a, b in periods)
    print(hdr)
    for name, (df, w) in data.items():
        line = f"{name:<16}"
        for a, b in periods:
            sub = w.filter((pl.col("y") >= a) & (pl.col("y") <= b))
            if sub.is_empty():
                line += "—".rjust(19)
                continue
            line += f"{nav(sub['r'].to_list()):.2f}/{nav(sub['mkt'].to_list()):.2f}".rjust(19)
        print(line)

    print("\n" + "=" * 104)
    print("5. Bootstrap 95%CI（周收益有放回抽样1000次，年化%）")
    print("=" * 104)
    random.seed(42)
    for name, (df, w) in data.items():
        rets = w["r"].to_list()
        n = len(rets)
        vals = [cagr(nav([random.choice(rets) for _ in range(n)]), n) for _ in range(1000)]
        vals.sort()
        pos = sum(1 for x in vals if x > 0) / len(vals) * 100
        print(f"{name:<16} 中位 {vals[500]:+.1f}%  95%CI [{vals[25]:+.1f}%, {vals[975]:+.1f}%]  "
              f"正年化概率 {pos:.1f}%")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
