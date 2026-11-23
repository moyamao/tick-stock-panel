#!/usr/bin/env python3
"""新浪分钟K 同步 —— 东财 push2his 不可用时的替补通道。

背景 (2026-11-19 实测):
  * 东财 push2his.eastmoney.com / push2.eastmoney.com 全部连接失败 (http 000),
    15:45 的定时同步挂掉, 当天 1 分钟分区没落盘。
  * 新浪 CN_MarketDataService.getKLineData 正常, scale=1 单次最多回 1023 根
    (约 4.3 个交易日), scale=5 同样 1023 根 (约 21 个交易日)。
  * 腾讯 ifzq.gtimg.cn 也可用, 留作第二备选。

口径对齐 em_minute_sync.py:
  * fqt=0 原始价, 落盘后写 .raw_basis 标记
  * volume 统一为「手」: 新浪返回的是「股」, 这里 /100
  * amount 单位元, 原样保留

用法:
  python tools/sina_minute_sync.py                       # 补今天 1m
  python tools/sina_minute_sync.py --scale 5             # 补今天 5m
  python tools/sina_minute_sync.py --date 2026-11-19     # 指定日期(须在 1023 根窗口内)
  python tools/sina_minute_sync.py --limit 30            # 验证用
"""
from __future__ import annotations

import argparse
import json
import random
import threading
import time
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import date as date_cls
from datetime import datetime
from pathlib import Path
import sys

import polars as pl

sys.path.insert(0, str(Path(__file__).resolve().parent))

ROOT = Path(__file__).resolve().parent.parent
DATA = ROOT / "data"

UA = ("Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 "
      "(KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36")

API = ("https://quotes.sina.cn/cn/api/json_v2.php/CN_MarketDataService.getKLineData"
       "?symbol={sym}&scale={scale}&ma=no&datalen=1023")

BARS_PER_DAY = {1: 240, 5: 48, 15: 16, 30: 8, 60: 4}


def out_dir_of(scale: int) -> Path:
    return DATA / ("kline_minute" if scale == 1 else f"kline_minute_{scale}m")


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


def sina_symbol(symbol: str) -> str:
    """TSP 的 000001.SZ / 600519.SH / 920000.BJ → 新浪的 sz000001 / sh600519 / bj920000。

    坑: 早先是 `'sh' if mkt == 'SH' else 'sz'`, 北交所 .BJ 落进 else 变成
    `sz920000`(深市根本没有 920 段) → 新浪返回空 → **356 只北交所全部抓空**。
    2026-11-19 那次的 356 只北交所缺口就是这么来的 (当晚用新浪补数, 一只没补上)。
    新浪实际支持 bj 前缀, 实测 bj920000 正常返回 1023 根。
    """
    code, _, mkt = symbol.partition(".")
    return {"SH": "sh", "BJ": "bj"}.get(mkt, "sz") + code


def fetch(symbol: str, target: str, scale: int, limiter: RateLimiter) -> tuple[str, list[dict], str]:
    """返回 (symbol, rows, status): ok / empty / stale / error:<msg>"""
    limiter.wait()
    url = API.format(sym=sina_symbol(symbol), scale=scale)
    req = urllib.request.Request(url, headers={"User-Agent": UA, "Referer": "https://finance.sina.com.cn/"})
    for attempt in range(3):
        try:
            with urllib.request.urlopen(req, timeout=20) as resp:
                payload = json.loads(resp.read().decode("utf-8", "ignore"))
            break
        except Exception as exc:  # noqa: BLE001
            if attempt == 2:
                return symbol, [], f"error:{type(exc).__name__}"
            time.sleep(1.0 * (attempt + 1))
    else:  # pragma: no cover
        return symbol, [], "error:retry"

    if not isinstance(payload, list) or not payload:
        return symbol, [], "empty"

    rows: list[dict] = []
    for item in payload:
        ts = str(item.get("day") or "")
        if not ts.startswith(target):
            continue
        try:
            rows.append({
                "symbol": symbol,
                "datetime": datetime.strptime(ts[:16], "%Y-%m-%d %H:%M"),
                "open": float(item["open"]),
                "high": float(item["high"]),
                "low": float(item["low"]),
                "close": float(item["close"]),
                "volume": float(item["volume"]) / 100.0,   # 股 -> 手
                "amount": float(item["amount"]),
            })
        except (KeyError, TypeError, ValueError):
            continue
    if not rows:
        return symbol, [], "stale"
    return symbol, rows, "ok"


def load_universe() -> list[str]:
    parts = sorted((DATA / "kline_daily").glob("date=*"))
    if not parts:
        raise SystemExit("找不到 data/kline_daily/date=* 分区")
    files = sorted(parts[-1].glob("*.parquet"))
    if not files:
        raise SystemExit(f"{parts[-1]} 下没有 parquet")
    df = pl.read_parquet([str(f) for f in files])
    return sorted(df["symbol"].unique().to_list())


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--date", default=date_cls.today().isoformat())
    ap.add_argument("--scale", type=int, default=1, choices=[1, 5, 15, 30, 60])
    ap.add_argument("--limit", type=int, default=0)
    ap.add_argument("--workers", type=int, default=6)
    ap.add_argument("--rate", type=float, default=15.0)
    ap.add_argument("--dry-run", action="store_true")
    ap.add_argument("--symbols-file",
                    help="只抓清单里的标的 (每行一个), 用于补缺口 —— "
                         "全市场重抓会让新浪数据覆盖掉东财已抓对的部分")
    args = ap.parse_args()

    target = args.date
    out_base = out_dir_of(args.scale)
    expect = BARS_PER_DAY[args.scale]

    if args.symbols_file:
        # 以清单为准, 不取交集: 清单里可能有日线标的池之外的老票/退市票
        want = [x.strip() for x in Path(args.symbols_file).read_text().split() if x.strip()]
        universe = sorted(set(want))
        print(f"[info] 按清单限定 {len(universe)} 只 (不取日线标的池)")
    else:
        universe = load_universe()
        random.shuffle(universe)
    if args.limit:
        universe = universe[: args.limit]
    print(f"[info] 新浪源 scale={args.scale}m 标的 {len(universe)} 只 目标日 {target} "
          f"workers={args.workers} rate={args.rate}/s", flush=True)

    limiter = RateLimiter(args.rate)
    t0 = time.time()
    results: list[tuple[str, list[dict], str]] = []
    done = 0
    with ThreadPoolExecutor(max_workers=args.workers) as pool:
        futures = {pool.submit(fetch, s, target, args.scale, limiter): s for s in universe}
        for fut in as_completed(futures):
            try:
                results.append(fut.result())
            except Exception as exc:  # noqa: BLE001
                results.append((futures[fut], [], f"error:{type(exc).__name__}"))
            done += 1
            if done % 500 == 0:
                el = time.time() - t0
                print(f"  ... {done}/{len(universe)} {el:.0f}s eta {el/done*(len(universe)-done):.0f}s", flush=True)

    buckets: dict[str, int] = {}
    rows_all: list[dict] = []
    short: list[tuple[str, int]] = []
    for sym, rows, status in results:
        key = "error" if status.startswith("error") else status
        buckets[key] = buckets.get(key, 0) + 1
        if status == "ok":
            rows_all.extend(rows)
            if len(rows) < expect:
                short.append((sym, len(rows)))

    el = time.time() - t0
    print(f"\n[stat] 耗时 {el:.0f}s ({len(universe)/max(el,1e-9):.1f} req/s)")
    for k, v in sorted(buckets.items(), key=lambda kv: -kv[1]):
        print(f"  {k:<16} {v}")
    if short:
        print(f"[warn] {len(short)} 只不足 {expect} 根 (停牌/新股), 前5: {short[:5]}")

    if not rows_all:
        print("[fail] 无数据落盘")
        return 1
    if args.dry_run:
        print(f"[dry-run] 将写入 {len(rows_all):,} 行")
        return 0

    df = pl.DataFrame(rows_all).with_columns(
        pl.col("datetime").dt.date().alias("date")
    ).select(["symbol", "datetime", "open", "high", "low", "close", "volume", "amount", "date"])
    df = df.unique(subset=["symbol", "datetime"], keep="last").sort(["symbol", "datetime"])

    # 新浪只返回"有成交的分钟", 零成交的分钟直接省略 → 各票根数不齐(238/239/235...)。
    # 东财是固定满根数、零成交给空 bar。这里补齐到 expect_bars(scale) 根, 与东财口径一致。
    # 补的是零量 bar, 量额守恒, 不制造虚假成交。
    before = df.height
    try:
        import minute_pad as _mp  # noqa: PLC0415

        # 必须按粒度过: minute_pad 早先硬编码 240 根(1 分钟口径), --scale 5 时
        # 也按 240 根补, 会把 5m 数据撑成 240 根/只 (2026-11-20 补 11-19 时踩过)。
        full = _mp.expect_bars(args.scale)
        df = _mp.pad(df, args.scale)
        n_full = (df.group_by("symbol").len()["len"] == full).sum()
        print(f"[pad] {before:,} -> {df.height:,} 行, {n_full}/{df['symbol'].n_unique()} 只对齐 {full} 根")
    except Exception as exc:  # noqa: BLE001
        print(f"[pad] 补齐失败, 保持原始根数: {exc}")

    out = out_base / f"date={target}"
    out.mkdir(parents=True, exist_ok=True)
    f = out / "part.parquet"

    # 防截断：当天分钟数据只增不减，只要已有分区存在就合并写入。
    # 原先的门槛是「已有只数 > 本次抓取 × 1.2」才合并，于是已有 5217 只、
    # 本次只抓回 5000 只（1.04 倍）时会直接覆盖，白丢 217 只。
    # keep="last" 保证同 (symbol, datetime) 以本次抓取为准。
    want = df["symbol"].n_unique()
    if f.exists():
        try:
            old = pl.read_parquet(f)
            have = old["symbol"].n_unique()
            df = (
                pl.concat([old, df], how="vertical_relaxed")
                .unique(subset=["symbol", "datetime"], keep="last")
                .sort(["symbol", "datetime"])
            )
            print(f"[merge] 已有 {have} 只 / 本次 {want} 只 -> "
                  f"{df.height:,} 行 / {df['symbol'].n_unique()} 只")
        except Exception as exc:  # noqa: BLE001
            print(f"[merge] 读取已有分区失败，按覆盖写入: {exc}")

    df.write_parquet(f, compression="zstd", compression_level=3)
    (out_base / ".raw_basis").touch(exist_ok=True)
    # 新浪 1m 首根是 09:31, 没有独立的 09:30 集合竞价根（东财 trends2 有）。
    # 打分区级标记: 事后能统计有多少天不是理想口径, 也让 em_minute_sync 的
    # 「整日替换」逻辑知道该重抓而不是 merge（读 datetime 列也能判, 标记是冗余保险）。
    if args.scale == 1:
        (out / ".no_auction").touch(exist_ok=True)
    print(f"[ok] {f}  {df.height:,} 行 / {df['symbol'].n_unique()} 只")

    # 写入后自检：TSP 服务内部的单股补拉 / 增量轮也会读-改-写同一分区，
    # 两边不共享写锁（_write_lock 是进程内的）。若在写入瞬间对方用了过期基底，
    # 会把整批行覆盖掉——2026-11-19 就出现过 121 万行被压成 1 只 240 行。
    # 这里等 3 秒回读，发现股票数掉了就重试一次并告警。
    import time as _t

    expect = df["symbol"].n_unique()
    for attempt in range(2):
        _t.sleep(3)
        try:
            got = pl.read_parquet(f, columns=["symbol"])["symbol"].n_unique()
        except Exception as exc:  # noqa: BLE001
            print(f"[verify] 回读失败: {exc}")
            got = -1
        if got >= expect * 0.9:
            print(f"[verify] 回读 {got} 只，写入稳定")
            return 0
        print(f"[verify] ⚠ 回读只有 {got} 只 / 预期 {expect} 只，疑似被并发写入覆盖，合并重写 ({attempt + 1}/2)")
        try:
            cur = pl.read_parquet(f)
            merged = (
                pl.concat([df, cur], how="diagonal_relaxed")
                .unique(subset=["symbol", "datetime"], keep="last")
                .sort(["symbol", "datetime"])
            )
            merged.write_parquet(f, compression="zstd", compression_level=3)
            print(f"[verify] 合并后 {merged.height:,} 行 / {merged['symbol'].n_unique()} 只")
        except Exception as exc:  # noqa: BLE001
            print(f"[verify] 合并重写失败: {exc}")
            df.write_parquet(f, compression="zstd", compression_level=3)

    print("[verify] ✗ 重写后仍被覆盖，请检查是否有 TSP 任务或面板分时正在写同一分区")
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
