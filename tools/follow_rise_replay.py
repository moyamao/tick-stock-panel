#!/usr/bin/env python3
"""用历史 5 分钟 K 线回放「早盘跟涨策略」，验证门槛与排序。

用法（在 tick-stock-panel 下）：
    backend/.venv/bin/python tools/follow_rise_replay.py --date 2026-12-02 --time 09:45

回放严格避免后视：历史活跃度只用到 as_of 前一交易日，快照只用到指定时刻的 5m bar。
"""
from __future__ import annotations

import argparse
import sys
from datetime import date, datetime, time, timedelta, timezone
from pathlib import Path

import polars as pl

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "backend"))

from app.price_limits import board_limit_pct  # noqa: E402
from app.services.follow_rise import (  # noqa: E402
    MAX_CANDIDATE_PCT, MIN_LIMIT_UPS, FollowRiseMonitor,
)

TZ = timezone(timedelta(hours=8))


def _prev_partition(base: Path, d: date) -> Path | None:
    parts = sorted(p for p in base.glob("date=*/part.parquet")
                   if date.fromisoformat(p.parent.name.split("=", 1)[1]) < d)
    return parts[-1] if parts else None


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--date", default="2026-12-02")
    ap.add_argument("--time", default="09:45")
    args = ap.parse_args()

    d = date.fromisoformat(args.date)
    hh, mm = (int(x) for x in args.time.split(":"))
    now = datetime(d.year, d.month, d.day, hh, mm, tzinfo=TZ)

    data = ROOT / "data"
    minute_path = data / "kline_minute_5m" / f"date={d.isoformat()}" / "part.parquet"
    if not minute_path.exists():
        print(f"[replay] 缺少 5m 数据: {minute_path}")
        return 1
    prev_path = _prev_partition(data / "kline_daily_enriched", d)
    if prev_path is None:
        print("[replay] 找不到上一交易日日线")
        return 1

    bars = pl.read_parquet(minute_path, columns=["symbol", "datetime", "close", "amount"])
    cutoff = datetime(d.year, d.month, d.day, hh, mm)
    bars = bars.filter(pl.col("datetime") <= cutoff)
    snap = bars.group_by("symbol").agg([
        pl.col("close").last().alias("close"),
        pl.col("amount").sum().alias("amount"),
    ])
    prev = pl.read_parquet(prev_path, columns=["symbol", "close"]).rename({"close": "prev_close"})
    snap = snap.join(prev, on="symbol", how="inner").with_columns(
        (pl.col("close") / pl.col("prev_close") - 1).alias("change_pct")
    )

    # 回放没有管道算好的 consecutive_limit_ups，用板块涨跌停幅度近似
    limits = {s: board_limit_pct(s) for s in snap["symbol"].to_list()}
    pcts = snap["change_pct"].to_list()
    symbols = snap["symbol"].to_list()
    lim = [int(p >= limits[s] - 0.002) for s, p in zip(symbols, pcts)]
    snap = snap.with_columns(pl.Series("consecutive_limit_ups", lim, dtype=pl.Int64))

    concept = pl.read_parquet(data / "ext_data" / "ext_gn_ths" / "part.parquet",
                              columns=["symbol", "股票简称"]).rename({"股票简称": "name"})
    snap = snap.join(concept, on="symbol", how="left")

    monitor = FollowRiseMonitor(data)
    events = monitor.evaluate(snap, now=now, as_of=d)

    lu = int(snap["consecutive_limit_ups"].sum())
    print(f"[replay] {d} {args.time}｜快照 {snap.height} 只｜近似涨停 {lu} 只"
          f"｜候选涨幅 <{MAX_CANDIDATE_PCT:.0%}｜触发门槛 {MIN_LIMIT_UPS} 家涨停")
    if not events:
        print("[replay] 无触发")
        return 0
    for e in events:
        print(f"  {e['symbol']} {e['name']} {e['change_pct']*100:+.2f}% "
              f"｜活跃度 {e['activity_score']:.2f}｜{e['message']}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
