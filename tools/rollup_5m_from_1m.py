#!/usr/bin/env python3
"""从本地 1 分钟数据聚合出 5/15/30/60 分钟线。

用途：东财 push2his 挂掉后 kline_minute_5m 出现缺口（2026-11-19 实测
11-18 与 11-19 缺失），而 1 分钟数据已完整，直接本地重采样即可补齐，
不用再走外网。

口径：
  * 1m bar 的时间戳是「区间结束时刻」，09:31 表示 09:30:00–09:31:00
  * 1m 为 241 根/日：09:30 是独立集合竞价根，09:31~15:00 是 240 根连续竞价
  * 5m bar 09:35 = 09:30(竞价) + 09:31..09:35 共 6 根 1m 聚合，与东财 5m 对齐
  * volume 已经是「手」，直接求和；amount 求和
  * 落 .raw_basis 标记（原始价口径），与 1m 一致

用法：
  python tools/rollup_5m_from_1m.py                       # 缺哪几天补哪几天
  python tools/rollup_5m_from_1m.py --date 2026-11-19
  python tools/rollup_5m_from_1m.py --all                 # 全量重算（慢）
"""
from __future__ import annotations

import argparse
import glob
import os
from pathlib import Path

import polars as pl

ROOT = Path(__file__).resolve().parent.parent
DATA = ROOT / "data"
SRC = DATA / "kline_minute"


def target_dir(scale: int) -> Path:
    return DATA / ("kline_minute" if scale == 1 else f"kline_minute_{scale}m")


def rollup(df: pl.DataFrame, scale: int) -> pl.DataFrame:
    # 09:30 是集合竞价根（241 根口径）。它必须和 09:31 落进同一个桶:
    # 直接走通用公式的话 09:30-1s=09:29:59 → 取整 09:25 → 09:30, 会单独成一根
    # 「只有竞价的 09:30 bar」, 而 09:35 只剩 09:31~09:34 四根, 与东财 5m 口径不符。
    # 这里把 09:30 视同 09:31（竞价成交本就发生在 09:25 撮合、计入开盘首段）再分桶,
    # 对 5/15/30/60 各档都自动成立, 不用为每档硬编码桶边界。
    adj = (
        pl.when(pl.col("datetime").dt.time() == pl.time(9, 30, 0))
        .then(pl.col("datetime") + pl.duration(minutes=1))
        .otherwise(pl.col("datetime"))
    )
    # 端点对齐：t - 1s 后向下取整到 scale 分钟，再加 scale 分钟得到区间结束时刻
    bucket = (adj - pl.duration(seconds=1)).dt.truncate(f"{scale}m") + pl.duration(minutes=scale)
    return (
        df.with_columns(bucket.alias("bar_end"))
        .group_by(["symbol", "bar_end"])
        .agg([
            pl.col("open").first().alias("open"),
            pl.col("high").max().alias("high"),
            pl.col("low").min().alias("low"),
            pl.col("close").last().alias("close"),
            pl.col("volume").sum().alias("volume"),
            pl.col("amount").sum().alias("amount"),
        ])
        .rename({"bar_end": "datetime"})
        .with_columns(pl.col("datetime").dt.date().alias("date"))
        .select(["symbol", "datetime", "open", "high", "low", "close", "volume", "amount", "date"])
        .sort(["symbol", "datetime"])
    )


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--date", action="append", help="指定日期，可重复；默认自动补齐缺口")
    ap.add_argument("--scale", type=int, default=5, choices=[5, 15, 30, 60])
    ap.add_argument("--all", action="store_true", help="所有 1m 分区全部重算")
    args = ap.parse_args()

    srcs = sorted(glob.glob(str(SRC / "date=*" / "part.parquet")))
    if not srcs:
        raise SystemExit("没有 1 分钟分区")
    avail = {Path(p).parent.name.split("=")[1]: p for p in srcs}

    out_base = target_dir(args.scale)

    if args.date:
        todo = [d for d in args.date if d in avail]
    elif args.all:
        todo = sorted(avail)
    else:
        todo = [
            d for d in sorted(avail)
            if not os.path.exists(out_base / f"date={d}" / "part.parquet")
        ]

    if not todo:
        print(f"[skip] {args.scale}m 无缺口")
        return 0

    print(f"[info] 待聚合 {len(todo)} 天: {todo[0]} .. {todo[-1]}")
    for d in todo:
        df = pl.read_parquet(avail[d])
        agg = rollup(df, args.scale)
        out = out_base / f"date={d}"
        out.mkdir(parents=True, exist_ok=True)
        f = out / "part.parquet"
        agg.write_parquet(f, compression="zstd", compression_level=3)
        bars = agg.height // max(agg["symbol"].n_unique(), 1)
        print(f"  {d}  {agg.height:>9,} 行  {agg['symbol'].n_unique():>5} 只  ~{bars} 根/只")

    (out_base / ".raw_basis").touch(exist_ok=True)
    print(f"[ok] 写入 {out_base.relative_to(ROOT)}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
