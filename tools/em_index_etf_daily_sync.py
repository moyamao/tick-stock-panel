#!/usr/bin/env python3
"""用免费接口补指数 / ETF 日线, 并清理 quote_ts 污染。

为什么需要这个脚本:
  1. TickFlow 当前是 Free 档, `kline.daily.batch` 无权限(capabilities.json 的
     probe_log 记录 `✗ kline.daily.batch(无权限)`), 于是 daily_pipeline 里
     sync_and_persist_index_daily 走进 `if not capset.has(Cap.KLINE_DAILY_BATCH)`
     分支直接 return 0 —— 不报错、不落盘。kline_index_daily 因此只剩
     daily_bootstrap 按需补的那 8 只。
  2. 这 8 只由 _persist_index_frame 写入, raw 带 quote_ts 列, 与历史 243 天的
     8 列 schema 不一致 → 按目录 scan 直接抛
     "extra column in file outside of expected schema"。

双源:
  * eastmoney (klt=101): 有 amount。但 IP 高频后会被限流(http 000), 且
    指数 volume 单位是「手」, 本地存的是「股」, 需 ×100。
  * sina (scale=240): 稳定, 但没有 amount 字段; volume 数值与本地现有数据
    直接对应, 不用换算(2026-11-20 核对: 上证指数 41,291,275,500 vs 本地
    41,291,276,000; ETF 510050 8,913,511.98 vs 本地 8,913,512)。
  auto = 先探东财 1 只, 通了走东财(带 amount), 不通整体回退新浪。

字段顺序: 东财是 O-C-H-L, 不是 OHLC —— 这行注释是给未来改代码的人看的。

用法:
  python tools/em_index_etf_daily_sync.py --asset both --days 5
  python tools/em_index_etf_daily_sync.py --asset index --days 3 --source sina
  python tools/em_index_etf_daily_sync.py --asset etf --days 1 --dry-run
"""
from __future__ import annotations

import argparse
import glob
import json
import threading
import time
import urllib.request
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import date as date_cls
from datetime import timedelta
from pathlib import Path

import polars as pl

ROOT = Path(__file__).resolve().parent.parent
DATA = ROOT / "data"

COLS = ["symbol", "date", "open", "high", "low", "close", "volume", "amount"]

UA = ("Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 "
      "(KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36")
EM_API = ("https://push2his.eastmoney.com/api/qt/stock/kline/get"
          "?secid={secid}&fields1=f1,f2,f3&fields2=f51,f52,f53,f54,f55,f56,f57"
          "&klt=101&fqt=0&beg={beg}&end={end}")
SINA_API = ("https://quotes.sina.cn/cn/api/json_v2.php/CN_MarketDataService.getKLineData"
            "?symbol={sym}&scale=240&ma=no&datalen={n}")
# 日线 amount 的兜底来源: 新浪 1 分钟自带 amount, 聚合到日即为精确日成交额
# (2026-11-20 核对: 上证指数 636,909,060,096 vs 本地 636,909,060,000;
#  ETF 510050 2,559,604,160 vs 本地 2,559,604,171, 只差浮点累加)
SINA_1M_API = ("https://quotes.sina.cn/cn/api/json_v2.php/CN_MarketDataService.getKLineData"
               "?symbol={sym}&scale=1&ma=no&datalen=1023")

DIRS = {"index": "kline_index_daily", "etf": "kline_etf_daily"}
INSTR = {"index": "instruments_index", "etf": "instruments_etf"}
# 只有东财需要换算: 指数本地存「股」, 东财给「手」
EM_VOL_SCALE = {"index": 100.0, "etf": 1.0}
# 新浪日线的 volume 也是「股」: 指数本地就是股(不用换), ETF 本地是手(÷100)。
# 坑: 8,913,511.98 这种小数看着和本地的 8,913,512 一模一样, 其实已经是 ÷100
# 之后的结果 —— 2026-11-20 曾按原值写入, 把 ETF 成交量放大 100 倍。
SINA_VOL_SCALE = {"index": 1.0, "etf": 0.01}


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


def em_secid(symbol: str) -> str:
    code, _, mkt = symbol.partition(".")
    return f"{1 if mkt == 'SH' else 0}.{code}"


def sina_symbol(symbol: str) -> str:
    code, _, mkt = symbol.partition(".")
    return {"SH": "sh", "BJ": "bj"}.get(mkt, "sz") + code


def load_symbols(asset: str) -> list[str]:
    files = sorted(glob.glob(str(DATA / INSTR[asset] / "*.parquet")))
    if not files:
        raise SystemExit(f"找不到 {INSTR[asset]} 的 parquet, 无法确定标的池")
    return sorted(pl.read_parquet(files)["symbol"].unique().to_list())


def _get_json(url: str, referer: str, limiter: RateLimiter):
    limiter.wait()
    req = urllib.request.Request(url, headers={"User-Agent": UA, "Referer": referer})
    for attempt in range(3):
        try:
            with urllib.request.urlopen(req, timeout=20) as resp:
                return json.loads(resp.read().decode("utf-8", "ignore"))
        except Exception as exc:  # noqa: BLE001
            if attempt == 2:
                raise
            time.sleep(1.2 * (attempt + 1))
    return None


def fetch_em(symbol: str, asset: str, beg: str, end: str,
             days: set[str], limiter: RateLimiter) -> list[dict]:
    payload = _get_json(EM_API.format(secid=em_secid(symbol), beg=beg, end=end),
                        "https://quote.eastmoney.com/", limiter)
    klines = (payload.get("data") or {}).get("klines") or []
    scale = EM_VOL_SCALE[asset]
    rows = []
    for line in klines:
        p = line.split(",")
        if len(p) < 7 or p[0] not in days:
            continue
        try:
            rows.append({
                "symbol": symbol, "date": date_cls.fromisoformat(p[0]),
                # 东财: 时间,开,收,高,低,量,额
                "open": float(p[1]), "close": float(p[2]),
                "high": float(p[3]), "low": float(p[4]),
                "volume": float(p[5]) * scale, "amount": float(p[6]),
            })
        except (ValueError, IndexError):
            continue
    return rows


def fetch_sina(symbol: str, asset: str, days: set[str], datalen: int,
               limiter: RateLimiter) -> list[dict]:
    payload = _get_json(SINA_API.format(sym=sina_symbol(symbol), n=datalen),
                        "https://finance.sina.com.cn/", limiter)
    if not isinstance(payload, list):
        return []
    rows = []
    for item in payload:
        d = str(item.get("day") or "")[:10]
        if d not in days:
            continue
        try:
            rows.append({
                "symbol": symbol, "date": date_cls.fromisoformat(d),
                "open": float(item["open"]), "high": float(item["high"]),
                "low": float(item["low"]), "close": float(item["close"]),
                # 新浪给「股」: 指数本地即股, ETF 本地是手 → ÷100。
                # 手数取整: 891,351,198/100 会留下 8,913,511.98 和
                # 27,909,416.810000002 这类浮点尾巴, 而历史数据都是整数手。
                "volume": float(round(float(item["volume"]) * SINA_VOL_SCALE[asset])),
                "amount": None,   # 新浪日线不带成交额
            })
        except (KeyError, TypeError, ValueError):
            continue
    return rows


def probe_em(limiter: RateLimiter) -> bool:
    """花一个请求确认东财是否可用; 被限流时全线 http 000。"""
    try:
        fetch_em("000001.SH", "index", "20260101", "20500101", set(), limiter)
        return True
    except Exception:  # noqa: BLE001
        return False


def write_day(asset: str, day: str, rows: list[dict], dry_run: bool,
              keep_amount: bool = True) -> int:
    """把一个日期的数据 merge 进已有分区。

    读取时只取 COLS, 旧分区里的 quote_ts 因此被自然丢掉 —— 写出来的就是
    干净的 8 列 schema, 不需要再单独跑一次修复。
    """
    if not rows:
        return 0
    df = pl.DataFrame(rows, schema_overrides={"amount": pl.Float64}).select(COLS)
    out_dir = DATA / DIRS[asset] / f"date={day}"
    f = out_dir / "part.parquet"

    if f.exists():
        try:
            old = pl.read_parquet(str(f), columns=COLS)
            merged = (
                pl.concat([old, df], how="vertical_relaxed")
                .unique(subset=["symbol"], keep="last")   # 日线一天一只一行
                .sort("symbol")
                .select(COLS)
            )
            if keep_amount:
                # 新浪不带 amount, 不要用 null 盖掉已有分区里 TickFlow 写好的成交额
                amt = old.select(["symbol", "amount"]).rename({"amount": "amount_old"})
                merged = merged.join(amt, on="symbol", how="left").with_columns(
                    pl.when(pl.col("amount").is_null())
                    .then(pl.col("amount_old"))
                    .otherwise(pl.col("amount"))
                    .alias("amount")
                ).select(COLS)
            df = merged
        except Exception as exc:  # noqa: BLE001
            print(f"[warn] {asset} {day} 读取旧分区失败, 按覆盖写入: {exc}")

    n_amt = df["amount"].null_count()
    tail = f"  amount 空 {n_amt}" if n_amt else ""
    if dry_run:
        print(f"[dry-run] {asset} {day} 将写入 {df.height} 行 / "
              f"{df['symbol'].n_unique()} 只{tail}")
        return df.height

    out_dir.mkdir(parents=True, exist_ok=True)
    df.write_parquet(f, compression="zstd", compression_level=3)
    print(f"[ok] {asset} {day} {df.height:>5} 行 / {df['symbol'].n_unique():>5} 只{tail}")
    return df.height


def fetch_minute_amount(symbol: str, days: set[str],
                        limiter: RateLimiter) -> dict[str, float]:
    """用 1 分钟线聚合出日成交额。

    新浪日线接口不带 amount, 东财又被限流 —— 1 分钟线是唯一免费且精确的来源。
    """
    try:
        payload = _get_json(SINA_1M_API.format(sym=sina_symbol(symbol)),
                            "https://finance.sina.com.cn/", limiter)
    except Exception:  # noqa: BLE001
        return {}
    if not isinstance(payload, list):
        return {}
    agg: dict[str, float] = {}
    for x in payload:
        d = str(x.get("day") or "")[:10]
        if d not in days:
            continue
        try:
            agg[d] = agg.get(d, 0.0) + float(x["amount"])
        except (KeyError, TypeError, ValueError):
            continue
    return agg


def fill_amount(asset: str, days: set[str], symbols: list[str], *,
                workers: int, rate: float, dry_run: bool) -> None:
    """把日线分区里 amount 为空的行, 用 1 分钟聚合值补上。

    只填 null: 历史分区和 TickFlow 已写好的 amount 一律不动。
    """
    # 先扫目标分区, 只回填真正有空值的标的。原先无条件对全量标的拉 1 分钟
    # 数据, ETF 1,780 只白跑 223s/天, 既慢又白白增加被限流的概率。
    need: set[str] = set()
    for day in sorted(days):
        f = DATA / DIRS[asset] / f"date={day}" / "part.parquet"
        if not f.exists():
            continue
        try:
            cur = pl.read_parquet(str(f), columns=["symbol", "amount"])
        except Exception:  # noqa: BLE001 — 分区读不了就交给后面的写入逻辑兜
            continue
        need |= set(cur.filter(pl.col("amount").is_null())["symbol"].to_list())
    if not need:
        print(f"[skip] {asset} amount 无空值, 跳过回填")
        return
    symbols = sorted(need)

    limiter = RateLimiter(rate)
    got: dict[str, dict[str, float]] = {}
    lock = threading.Lock()
    done = 0
    t0 = time.time()
    with ThreadPoolExecutor(max_workers=workers) as pool:
        futs = {pool.submit(fetch_minute_amount, s, days, limiter): s for s in symbols}
        for fut in as_completed(futs):
            sym = futs[fut]
            try:
                m = fut.result()
            except Exception:  # noqa: BLE001
                m = {}
            if m:
                with lock:
                    got[sym] = m
            done += 1
            if done % 300 == 0:
                print(f"  ... amount {done}/{len(symbols)} {time.time()-t0:.0f}s", flush=True)

    print(f"[stat] amount 取到 {len(got)}/{len(symbols)} 只, 耗时 {time.time()-t0:.0f}s")
    if not got:
        return

    long = pl.DataFrame(
        {"symbol": [s for s, m in got.items() for _ in m],
         "day": [d for _, m in got.items() for d in m],
         "amt_new": [a for _, m in got.items() for a in m.values()]},
        schema_overrides={"amt_new": pl.Float64},
    )
    for day in sorted(long["day"].unique().to_list()):
        f = DATA / DIRS[asset] / f"date={day}" / "part.parquet"
        if not f.exists():
            continue
        cur = pl.read_parquet(str(f), columns=COLS)
        add = long.filter(pl.col("day") == day).select(["symbol", "amt_new"])
        out = cur.join(add, on="symbol", how="left").with_columns(
            pl.when(pl.col("amount").is_null() & pl.col("amt_new").is_not_null())
            .then(pl.col("amt_new"))
            .otherwise(pl.col("amount"))
            .alias("amount")
        ).select(COLS)
        before, after = cur["amount"].null_count(), out["amount"].null_count()
        if dry_run:
            print(f"[dry-run] fill amount {asset} {day}: 可补 {before-after} 行, 剩余空 {after}")
            continue
        out.write_parquet(f, compression="zstd", compression_level=3)
        print(f"[ok] fill amount {asset} {day} {out.height} 行, 补 {before-after}, 剩余空 {after}")


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--asset", choices=["index", "etf", "both"], default="both")
    ap.add_argument("--days", type=int, default=5, help="回补最近 N 个自然日")
    ap.add_argument("--source", choices=["auto", "em", "sina"], default="auto")
    ap.add_argument("--limit", type=int, default=0, help="只取前 N 只, 0=全部")
    ap.add_argument("--workers", type=int, default=4)
    ap.add_argument("--rate", type=float, default=8.0)
    ap.add_argument("--dry-run", action="store_true")
    ap.add_argument("--fill-amount", action="store_true",
                    help="日线 amount 为空的用新浪 1 分钟聚合补齐 (约 1 秒/只)")
    ap.add_argument("--only-fill-amount", action="store_true",
                    help="跳过日线拉取, 只做 amount 回填")
    args = ap.parse_args()

    assets = ["index", "etf"] if args.asset == "both" else [args.asset]
    today = date_cls.today()
    beg_d = today - timedelta(days=args.days + 4)   # 多留余量, 跳过周末
    days = {(beg_d + timedelta(days=i)).isoformat() for i in range((today - beg_d).days + 1)}

    limiter = RateLimiter(args.rate)
    source = args.source
    if source == "auto":
        source = "em" if probe_em(RateLimiter(3.0)) else "sina"
        print(f"[info] 自动选源 -> {source}"
              + ("  (东财被限流, 回退新浪; 本轮 amount 置空)" if source == "sina" else ""))

    for asset in assets:
        symbols = load_symbols(asset)
        if args.limit:
            symbols = symbols[: args.limit]

        if not args.only_fill_amount:
            print(f"\n[info] {asset}: {len(symbols)} 只, {beg_d} ~ {today}, "
                  f"源={source}, workers={args.workers} rate={args.rate}/s")

            t0 = time.time()
            buckets: dict[str, list[dict]] = {}
            lock = threading.Lock()
            stats: dict[str, int] = {}
            done = 0

            def one(sym: str) -> tuple[str, list[dict], str]:
                try:
                    if source == "em":
                        rows = fetch_em(sym, asset, beg_d.strftime("%Y%m%d"),
                                        today.strftime("%Y%m%d"), days, limiter)
                    else:
                        rows = fetch_sina(sym, asset, days, args.days * 2 + 10, limiter)
                    return sym, rows, ("ok" if rows else "stale")
                except Exception as exc:  # noqa: BLE001
                    return sym, [], f"error:{type(exc).__name__}"

            with ThreadPoolExecutor(max_workers=args.workers) as pool:
                futs = [pool.submit(one, s) for s in symbols]
                for fut in as_completed(futs):
                    sym, rows, status = fut.result()
                    key = status.split(":")[0]
                    stats[key] = stats.get(key, 0) + 1
                    with lock:
                        for r in rows:
                            buckets.setdefault(r["date"].isoformat(), []).append(r)
                    done += 1
                    if done % 300 == 0:
                        print(f"  ... {done}/{len(symbols)} {time.time()-t0:.0f}s", flush=True)

            print(f"[stat] 耗时 {time.time()-t0:.0f}s  " +
                  "  ".join(f"{k}={v}" for k, v in sorted(stats.items())))
            for day in sorted(buckets):
                write_day(asset, day, buckets[day], args.dry_run)

        if args.fill_amount or args.only_fill_amount:
            # 回填必须用全量标的, 不能受 --limit 影响
            print(f"\n[info] {asset}: 回填 amount (源=sina 1m)")
            fill_amount(asset, days, load_symbols(asset),
                        workers=args.workers, rate=args.rate, dry_run=args.dry_run)

    print("\n[done]")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
