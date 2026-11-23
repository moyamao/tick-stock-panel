#!/usr/bin/env python3
"""东财 5 分钟K 回补 —— 一次拿回最近 31 个交易日（全市场）。

东财 push2his 的 klt=5 端点单次最多吐 1488 根（约 31 个交易日），
无需鉴权、不认 beg/end，超出部分取不到。这是免费源里唯一能给到
「全市场 × 一个多月 × 5 分钟」的通道。

**落盘位置刻意与 1 分钟分开** (`data/kline_minute_5m/`)：
TSP 的 kline_minute 表没有粒度字段、隐含 1 分钟，5 分钟数据混进去会让
分时图和指标全部错位。TSP 不会读这个目录，它只是本地研究用的镜像。

字段与口径:
  * 字段顺序 时间,开,**收**,**高**,**低**,量(手),额(元)
  * fqt=0 原始价；volume 单位为「手」
  * 每个交易日 48 根（09:35-15:00）

用法:
  python tools/em_min5_backfill.py                # 全市场回补
  python tools/em_min5_backfill.py --limit 100    # 抽样验证
  python tools/em_min5_backfill.py --days 60      # 只保留最近 60 根/日 之外的天数(截断)
"""
from __future__ import annotations

import argparse
import json
import random
import threading
import time
import urllib.error
import urllib.request
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime
from pathlib import Path

import polars as pl

ROOT = Path(__file__).resolve().parent.parent
DATA = ROOT / "data"
OUT_DIR = DATA / "kline_minute_5m"  # 与 kline_minute(1min) 物理隔离
DAILY_DIR = DATA / "kline_daily"

UA = ("Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 "
      "(KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36")
API = ("https://push2his.eastmoney.com/api/qt/stock/kline/get"
       "?secid={secid}&fields1=f1,f2,f3&fields2=f51,f52,f53,f54,f55,f56,f57"
       "&klt=5&fqt=0&end=20500101&lmt=5000")

BARS_PER_DAY = 48


class RateLimiter:
    def __init__(self, rate: float) -> None:
        self._interval = 1.0 / rate
        self._next = time.monotonic()
        self._lock = threading.Lock()

    def wait(self) -> None:
        with self._lock:
            now = time.monotonic()
            delay = max(0.0, self._next - now)
            self._next = max(self._next, now) + self._interval
        if delay:
            time.sleep(delay)


def secid_of(symbol: str) -> str:
    code, _, mkt = symbol.partition(".")
    return f"{1 if mkt == 'SH' else 0}.{code}"


def fetch(symbol: str, limiter: RateLimiter) -> tuple[str, list[dict], str]:
    limiter.wait()
    req = urllib.request.Request(
        API.format(secid=secid_of(symbol)),
        headers={"User-Agent": UA, "Referer": "https://quote.eastmoney.com/"},
    )
    for attempt in range(3):
        try:
            with urllib.request.urlopen(req, timeout=25) as resp:
                payload = json.loads(resp.read().decode("utf-8", "ignore"))
            break
        except (urllib.error.URLError, TimeoutError, json.JSONDecodeError):
            if attempt == 2:
                return symbol, [], "error"
            time.sleep(1.5 * (attempt + 1))
    else:  # pragma: no cover
        return symbol, [], "error"

    klines = (payload.get("data") or {}).get("klines") or []
    if not klines:
        return symbol, [], "empty"

    rows: list[dict] = []
    for line in klines:
        p = line.split(",")
        if len(p) < 7:
            continue
        try:
            dt = datetime.strptime(p[0], "%Y-%m-%d %H:%M")
            rows.append({
                "symbol": symbol,
                "datetime": dt,
                "open": float(p[1]),
                "close": float(p[2]),
                "high": float(p[3]),
                "low": float(p[4]),
                "volume": float(p[5]),
                "amount": float(p[6]),
            })
        except ValueError:
            continue
    return (symbol, rows, "ok") if rows else (symbol, [], "empty")


def load_universe() -> list[str]:
    parts = sorted(DAILY_DIR.glob("date=*"))
    if not parts:
        raise SystemExit("找不到 data/kline_daily/date=* 分区")
    files = sorted(parts[-1].glob("*.parquet"))
    return sorted(pl.read_parquet([str(f) for f in files])["symbol"].unique().to_list())


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--limit", type=int, default=0)
    ap.add_argument("--workers", type=int, default=4)
    ap.add_argument("--rate", type=float, default=12.0)
    ap.add_argument("--dry-run", action="store_true")
    ap.add_argument("--merge", action="store_true",
                    help="与已有分区合并(默认覆盖)。回补历史后想保留更早的分区时打开")
    args = ap.parse_args()

    universe = load_universe()
    random.shuffle(universe)
    if args.limit:
        universe = universe[: args.limit]
    print(f"[info] 标的池 {len(universe)} 只, klt=5, workers={args.workers}, rate={args.rate}/s")

    limiter = RateLimiter(args.rate)
    t0 = time.time()
    by_symbol: list[tuple[str, list[dict], str]] = []
    done = 0
    with ThreadPoolExecutor(max_workers=args.workers) as pool:
        futures = [pool.submit(fetch, s, limiter) for s in universe]
        for fut in as_completed(futures):
            by_symbol.append(fut.result())
            done += 1
            if done % 500 == 0:
                el = time.time() - t0
                print(f"  ... {done}/{len(universe)}  {el:.0f}s  eta {el/done*(len(universe)-done):.0f}s", flush=True)

    buckets: dict[str, int] = defaultdict(int)
    day_rows: dict[str, list[dict]] = defaultdict(list)
    for sym, rows, status in by_symbol:
        buckets[status] += 1
        if status != "ok":
            continue
        for r in rows:
            day_rows[r["datetime"].strftime("%Y-%m-%d")].append(r)

    elapsed = time.time() - t0
    print(f"\n[stat] 耗时 {elapsed:.0f}s ({len(universe)/max(elapsed,1e-9):.1f} req/s)")
    for k, v in sorted(buckets.items(), key=lambda kv: -kv[1]):
        print(f"  {k:<8} {v}")
    if not day_rows:
        print("[fail] 没有任何数据")
        return 1

    days = sorted(day_rows)
    total = sum(len(v) for v in day_rows.values())
    print(f"[stat] {len(days)} 个交易日 {days[0]} ~ {days[-1]}, 共 {total:,} 行")

    if args.dry_run:
        for d in days[-3:]:
            print(f"  {d}: {len(day_rows[d]):,} 行 / {len({r['symbol'] for r in day_rows[d]})} 只")
        print("[dry-run] 跳过落盘")
        return 0

    OUT_DIR.mkdir(parents=True, exist_ok=True)
    written_rows = 0
    for d in days:
        df = pl.DataFrame(day_rows[d]).with_columns(
            pl.lit(d).str.to_date("%Y-%m-%d").alias("date")
        ).select(["symbol", "datetime", "open", "high", "low", "close", "volume", "amount", "date"])
        df = df.unique(subset=["symbol", "datetime"], keep="last")

        out_dir = OUT_DIR / f"date={d}"
        out_file = out_dir / "part.parquet"
        if args.merge and out_file.exists():
            old = pl.read_parquet(str(out_file))
            df = (
                pl.concat([old, df], how="diagonal_relaxed")
                .unique(subset=["symbol", "datetime"], keep="last")
                .sort(["symbol", "datetime"])
            )
        out_dir.mkdir(parents=True, exist_ok=True)
        df.write_parquet(out_file, compression="zstd", compression_level=3)
        written_rows += df.height

    size = sum(f.stat().st_size for f in OUT_DIR.rglob("*.parquet"))
    print(f"[ok] {len(days)} 个分区, {written_rows:,} 行 -> {OUT_DIR.relative_to(ROOT)}  "
          f"({size/1024/1024:.1f} MB)")
    print(f"[note] 1 分钟数据在 data/kline_minute, 两者物理隔离, TSP 只读前者")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
