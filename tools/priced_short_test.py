"""板块「已充分定价」后的次日反转检验（做空可行性）。

问题：盘前判定里「兑现中/已兑现」的正向方向，做多亏钱（卡样本 T+1 -2.82%，n=3）。
      那么反过来做空它，能不能赚钱？

口径（严格无前视）：
  - 信号：T-1 收盘时，概念板块的 5 日等权涨幅（只用 T-1 及之前的数据）；
  - 分组：每日按 5 日涨幅给概念排序，取 Top10%（已充分定价）/ Bot10% / 全市场中位；
  - 收益：T 日**开盘**融券卖出 → T+1 日**开盘**买券还券（open→open），
          A股可执行口径，不含融券费率；
  - 统计：先按日对概念等权，再对日序列求均值与 t 值（日级聚类，避免同日概念相关高估显著性）。

局限（必须一起看）：
  1. 不含融券成本（年化 8~10%）与券源可得性——真实做空龙头题材经常无券；
  2. 不含涨停无法建仓的样本（开盘一字板融不到券）；
  3. 做空收益分布右偏受限（跌停 -10% 封底），实际滑点比做多更差。
"""
from __future__ import annotations

import argparse
import re
import statistics as st
import math
from pathlib import Path

import polars as pl

DATA = Path(__file__).resolve().parent.parent / "data"
_SPLIT = re.compile(r"[;；]")


def load_panel(days: int) -> pl.DataFrame:
    parts = sorted((DATA / "kline_daily_enriched").glob("date=*/part.parquet"))[-days:]
    df = pl.concat([
        pl.read_parquet(p, columns=["symbol", "date", "open", "close", "amount"]) for p in parts
    ]).sort(["symbol", "date"])
    df = df.filter(pl.col("open") > 0, pl.col("close") > 0)
    # 5 日涨幅（T-1 可见）与前瞻收益（T 开盘 → T+1 开盘）
    df = df.with_columns([
        (pl.col("close") / pl.col("close").shift(5).over("symbol") - 1).alias("ret5"),
        (pl.col("open").shift(-1).over("symbol") / pl.col("open") - 1).alias("fwd_oo"),
        (pl.col("close").shift(-1).over("symbol") / pl.col("close") - 1).alias("fwd_cc"),
        (pl.col("open").shift(-1).over("symbol") / pl.col("close") - 1).alias("gap_next"),
    ])
    return df


def concept_map() -> pl.DataFrame:
    gn = pl.read_parquet(DATA / "ext_data/ext_gn_ths/part.parquet",
                         columns=["symbol", "所属概念"])
    rows = []
    for sym, raw in zip(gn["symbol"].to_list(), gn["所属概念"].to_list()):
        for c in _SPLIT.split(str(raw or "")):
            c = c.strip()
            if c:
                rows.append({"symbol": sym, "concept": c})
    return pl.DataFrame(rows)


def build(days: int, min_members: int) -> pl.DataFrame:
    df = load_panel(days)
    m = concept_map()
    joined = df.join(m, on="symbol", how="inner")
    agg = joined.group_by(["date", "concept"]).agg([
        pl.len().alias("n"),
        pl.col("ret5").mean().alias("ret5_c"),
        pl.col("fwd_oo").mean().alias("fwd_oo_c"),
        pl.col("fwd_cc").mean().alias("fwd_cc_c"),
        pl.col("gap_next").mean().alias("gap_c"),
    ])
    return agg.filter(pl.col("n") >= min_members, pl.col("ret5_c").is_not_null(),
                      pl.col("fwd_oo_c").is_not_null())


def bucket(agg: pl.DataFrame, q: float) -> pl.DataFrame:
    """每日横截面分位：Top/Bot 各 q。"""
    return agg.with_columns([
        pl.col("ret5_c").rank("ordinal").over("date").alias("_r"),
        pl.len().over("date").alias("_n"),
    ]).with_columns(
        (pl.col("_r") / pl.col("_n")).alias("_pct")
    ).with_columns(
        pl.when(pl.col("_pct") > 1 - q).then(pl.lit("top"))
        .when(pl.col("_pct") <= q).then(pl.lit("bot"))
        .otherwise(pl.lit("mid")).alias("grp")
    )


def tstat(xs: list[float]) -> float:
    if len(xs) < 2:
        return float("nan")
    sd = st.stdev(xs)
    return st.mean(xs) / (sd / math.sqrt(len(xs))) if sd > 0 else float("nan")


def by_day(sub: pl.DataFrame, col: str) -> list[float]:
    g = sub.group_by("date").agg(pl.col(col).mean().alias("v"))
    return [v for v in g["v"].to_list() if v is not None]


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--days", type=int, default=260, help="回看的交易日数")
    ap.add_argument("--q", type=float, default=0.10, help="分位比例，默认 Top/Bot 10%")
    ap.add_argument("--min-members", type=int, default=5)
    args = ap.parse_args()

    agg = build(args.days, args.min_members)
    b = bucket(agg, args.q)
    dates = sorted(b["date"].unique().to_list())
    print(f"[检验] {dates[0]} ~ {dates[-1]} 共 {len(dates)} 个交易日｜"
          f"概念-日样本 {b.height}｜分位 {args.q:.0%}")

    print(f"\n{'分组':<20}{'日数':>5}{'T开→T+1开':>12}{'t':>7}{'T收→T+1收':>12}{'次日高开':>10}")
    for tag, label in (("top", f"Top{args.q:.0%} 已定价"), ("mid", "中间"), ("bot", f"Bot{args.q:.0%} 未启动")):
        sub = b.filter(pl.col("grp") == tag)
        oo = by_day(sub, "fwd_oo_c")
        cc = by_day(sub, "fwd_cc_c")
        gp = by_day(sub, "gap_c")
        print(f"{label:<20}{len(oo):>5}{st.mean(oo)*100:>11.2f}%{tstat(oo):>7.2f}"
              f"{st.mean(cc)*100:>11.2f}%{st.mean(gp)*100:>9.2f}%")

    # 阈值口径：5日涨幅超过 X% 算「已充分定价」
    print(f"\n{'阈值':<14}{'日数':>5}{'概念数/日':>10}{'T开→T+1开':>12}{'t':>7}{'做空P&L':>10}")
    for thr in (0.10, 0.15, 0.20, 0.25):
        sub = agg.filter(pl.col("ret5_c") >= thr)
        oo = by_day(sub, "fwd_oo_c")
        if not oo:
            continue
        per = sub.group_by("date").len()["len"].mean()
        print(f"5日涨幅>={thr:.0%}{'':<4}{len(oo):>5}{per:>10.1f}"
              f"{st.mean(oo)*100:>11.2f}%{tstat(oo):>7.2f}{-st.mean(oo)*100:>9.2f}%")

    print("\n注：做空收益 = -上述收益，未扣融券费（年化8~10%，约每日0.03%）、未计券源不可得。")


if __name__ == "__main__":
    main()
