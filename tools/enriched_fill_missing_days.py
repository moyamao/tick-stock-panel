#!/usr/bin/env python
"""补 `kline_daily_enriched` 里整天缺失的分区 (日线有、enriched 没有的交易日)。

背景:
    全表有 62 个交易日日线正常、enriched 整天空缺 (2016-12-16 ~ 2026-08-31, 约 28 万行)。
    成因是这些天的盘后管道没跑成功; date= 目录压根不存在, 不是文件损坏。

为什么不能直接用 run_pipeline(new_dates_only=True):
    1. 它的历史前缀走 `_load_recent_history(..., days=60)`, cutoff 是 **date.today()** 减 60
       天 —— 相对今天, 不是相对待补日期。补 2016 年的洞会拿 2026 年的数据当前缀。
    2. 它把 enriched 的历史前缀 (已是前复权价) 和当天原始日线拼在一起后又统一传 factors
       给 compute_enriched → 前缀被**二次复权**。最近 60 天通常无除权所以看不出来, 一旦
       区间内有除权就错。
    3. 全量 run_pipeline() 更不行: 它用本地 adj_factor (2016-11-24 才起), 会把上一轮用
       QDC 因子补好的 2011-2016 段整段重算成不复权, 直接毁掉那批数据。

本脚本的做法 (只读历史, 只写这 62 天):
    对每个缺失日 D:
      1. 读 daily 在 D 的原始日线 (全市场)
      2. 对这批票, 读 enriched 在 [D-260, D-1] 的行 —— 这些**已经是**正确的前复权价,
         直接当指标前缀, 不再过因子
      3. 只对 D 当天的原始日线应用一次复权 (factors 传全量, total_factor 落在全链末尾,
         前复权基准与既有 enriched 一致)
      4. concat 后 compute_enriched(factors=None) 算指标, 只取 date == D 的行落盘

    历史前缀不动、不重算, 所以 2011-2016 那批锚定数据不受影响。

写法: `date=D/part.parquet`, 与 run_pipeline 的命名一致; 这些目录本来就不存在, 属于纯新增,
不会覆盖任何既有数据。--rollback 只删本脚本产生的 part.parquet 与空目录。

用法:
    backend/.venv/bin/python tools/enriched_fill_missing_days.py --dry-run
    backend/.venv/bin/python tools/enriched_fill_missing_days.py
    backend/.venv/bin/python tools/enriched_fill_missing_days.py --rollback
"""
from __future__ import annotations

import argparse
import sys
import time
from datetime import date, timedelta
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "backend"))

import duckdb  # noqa: E402
import polars as pl  # noqa: E402

from app.indicators.pipeline import (  # noqa: E402
    ENRICHED_STORAGE_COLS,
    _apply_adj_factor,
    _load_factors,
    compute_enriched,
)
from app.parquet import (  # noqa: E402
    scan_daily_parquet,
    scan_enriched_parquet,
    scan_parquet_compat,
)
from app.share_capital import load_share_history  # noqa: E402

WARMUP_DAYS = 260           # 日历日; 约 175 交易日, 覆盖 MA60 且 EMA60 充分收敛
# kline_daily 里 volume/amount 存在 Int64 与 Float64 两种写法 (QDC 补入段 vs 网络源),
# allow-float 只会把 float 往 int 截断, 跨文件仍报 schema 冲突, 必须用 upcast 统一提升。
CAST = pl.ScanCastOptions(integer_cast="upcast")

# 指标计算只需要 8 列行情: kline_daily 里根本没有 raw_* (那是 enriched 才有的),
# raw_* 在最后单独覆写回真实原始价, 不能指望 compute_enriched 帮我们保留 ——
# 它会无条件把 raw_close 覆盖成传入的 close (此时已是复权价)。
BASE_COLS = ["symbol", "date", "open", "high", "low", "close", "volume", "amount"]

# 写入清单: 补完之后"缺口"就没法再算出来了, rollback 必须靠这份记录定位
MANIFEST = "_filled_missing_days.txt"

CASTS = {
    "open": pl.Float64, "high": pl.Float64, "low": pl.Float64, "close": pl.Float64,
    "volume": pl.Float64, "amount": pl.Float64,
    "raw_close": pl.Float64, "raw_high": pl.Float64, "raw_low": pl.Float64,
    "turnover_rate": pl.Float64,
    "consecutive_limit_ups": pl.UInt32, "consecutive_limit_downs": pl.UInt32,
    "quote_ts": pl.Int64,
}


def missing_days(data_dir: Path) -> list[date]:
    """日线有、enriched 缺的交易日 (enriched 侧看 date= 目录是否存在且非空)。"""
    daily = data_dir / "kline_daily"
    enr = data_dir / "kline_daily_enriched"
    have = {p.name.split("=", 1)[1] for p in enr.glob("date=*") if any(p.glob("*.parquet"))}
    days = []
    for p in daily.glob("date=*"):
        ds = p.name.split("=", 1)[1]
        if ds not in have and any(p.glob("*.parquet")):
            days.append(date.fromisoformat(ds))
    return sorted(days)


def _read(con: duckdb.DuckDBPyConnection, paths: list[Path], cols: list[str]) -> pl.DataFrame:
    """用 DuckDB 读一批 parquet 并统一为 Float64。

    polars 的 cast_options 只能处理整型之间或 float→int 的提升, 对
    "target Float64 / incoming Int64" 无解; kline_daily 与 enriched 里
    volume/amount 确实是两种写法并存, 所以这里交给 DuckDB 取 supertype。
    """
    if not paths:
        return pl.DataFrame()
    sel = ", ".join(
        f"CAST({c} AS DOUBLE) AS {c}" if c not in ("symbol", "date") else c for c in cols
    )
    arr = "[" + ", ".join("'" + p.as_posix() + "'" for p in paths) + "]"
    return con.sql(f"SELECT {sel} FROM read_parquet({arr})").pl()


def fill_day(
    con: duckdb.DuckDBPyConnection,
    d: date,
    data_dir: Path,
    factors: pl.DataFrame,
    instruments: pl.DataFrame,
    shares: pl.DataFrame,
) -> pl.DataFrame:
    """算出 d 这一天的 enriched 行 (历史前缀取自已既有 enriched, 不重算)。"""
    daily_part = data_dir / "kline_daily" / f"date={d.isoformat()}"
    raw = _read(con, sorted(daily_part.glob("*.parquet")), BASE_COLS)
    if raw.is_empty():
        return pl.DataFrame()
    # 复权前留一份真实原始价, 输出时覆写 raw_*
    truth = raw.select(
        pl.col("symbol"), pl.col("date"),
        pl.col("open").alias("_ro"), pl.col("high").alias("_rh"),
        pl.col("low").alias("_rl"), pl.col("close").alias("_rc"),
    )

    syms = raw["symbol"].unique().to_list()
    lo = d - timedelta(days=WARMUP_DAYS)

    # 只读需要的日期分区, 避免每次扫 3795 个文件
    enr_base = data_dir / "kline_daily_enriched"
    hist_paths: list[Path] = []
    for p in enr_base.glob("date=*"):
        ds = p.name.split("=", 1)[1]
        if lo <= date.fromisoformat(ds) < d:
            hist_paths.extend(sorted(p.glob("*.parquet")))
    hist = _read(con, hist_paths, BASE_COLS)
    hist = hist.filter(pl.col("symbol").is_in(syms))

    # 只对当天原始价复权一次; factors 传全量, 使 total_factor 落在因子链末尾,
    # 前复权基准与既有 enriched 相同。
    today = raw.select(BASE_COLS)
    if not factors.is_empty():
        avail = set(factors["symbol"].unique().to_list())
        adj_syms = [s for s in syms if s in avail]
        if adj_syms:
            adj_part = _apply_adj_factor(today.filter(pl.col("symbol").is_in(adj_syms)), factors)
            keep = [c for c in BASE_COLS if c in adj_part.columns]
            today = pl.concat(
                [adj_part.select(keep), today.filter(~pl.col("symbol").is_in(adj_syms))],
                how="diagonal_relaxed",
            )

    full = pl.concat([hist.select(BASE_COLS), today.select(BASE_COLS)], how="diagonal_relaxed")
    full = full.sort(["symbol", "date"])

    out = compute_enriched(full, factors=None, instruments=instruments, historical_shares=shares)
    if out.is_empty():
        return pl.DataFrame()
    out = out.filter(pl.col("date") == d)
    if out.is_empty():
        return pl.DataFrame()

    out = out.join(truth, on=["symbol", "date"], how="left").with_columns(
        pl.col("_rc").alias("raw_close"),
        pl.col("_rh").alias("raw_high"),
        pl.col("_rl").alias("raw_low"),
    ).drop(["_ro", "_rh", "_rl", "_rc"])

    for col in ("turnover_rate", "consecutive_limit_ups", "consecutive_limit_downs", "quote_ts"):
        if col not in out.columns:
            out = out.with_columns(pl.lit(None).alias(col))
    out = out.select([c for c in ENRICHED_STORAGE_COLS if c in out.columns])
    out = out.with_columns([pl.col(k).cast(t, strict=False) for k, t in CASTS.items()])
    return out.unique(subset=["symbol", "date"], keep="last").sort("symbol")


def run(data_dir: Path, *, dry_run: bool, only: list[str] | None) -> dict:
    days = missing_days(data_dir)
    if only:
        want = {date.fromisoformat(x) for x in only}
        days = [d for d in days if d in want]
    if not days:
        print("没有缺失的日期")
        return {"days": 0, "rows": 0}

    print(f"缺失交易日 {len(days)} 个: {days[0]} ~ {days[-1]}")

    if dry_run:
        total = 0
        for d in days:
            files = sorted((data_dir / "kline_daily" / f"date={d.isoformat()}").glob("*.parquet"))
            if files:
                total += _read(duckdb.connect(), files, ["symbol"]).height
        print(f"[dry-run] 预计 {total:,} 行 (日线侧行数, 停牌日会被过滤掉少量)")
        return {"days": len(days), "rows": total}

    con = duckdb.connect()
    factors = _load_factors(data_dir / "adj_factor" / "all.parquet")
    try:
        instruments = con.sql(
            f"SELECT * FROM read_parquet('{(data_dir / 'instruments').as_posix()}/**/*.parquet')"
        ).pl()
    except Exception as e:  # noqa: BLE001
        print(f"instruments 读取失败 (换手率/连板将为 NULL): {e}")
        instruments = pl.DataFrame()
    shares = load_share_history(data_dir)
    print(f"因子 {factors.height:,} 条 / instruments {instruments.height:,} 行 / 股本 {shares.height:,} 行")

    t0 = time.time()
    total = 0
    for i, d in enumerate(days, 1):
        out = fill_day(con, d, data_dir, factors, instruments, shares)
        if out.is_empty():
            print(f"  [{i}/{len(days)}] {d} 无产出 (全停牌?)")
            continue
        target = data_dir / "kline_daily_enriched" / f"date={d.isoformat()}" / "part.parquet"
        target.parent.mkdir(parents=True, exist_ok=True)
        out.write_parquet(target, compression="zstd")
        total += out.height
        print(f"  [{i}/{len(days)}] {d}  {out.height:,} 行  {time.time() - t0:.1f}s", flush=True)

    _record_manifest(data_dir, days)
    print(f"完成: {total:,} 行 / {len(days)} 天 / {time.time() - t0:.1f}s")
    return {"days": len(days), "rows": total}


def _record_manifest(data_dir: Path, days: list[date]) -> None:
    p = data_dir / MANIFEST
    old = set(p.read_text().split()) if p.exists() else set()
    old |= {d.isoformat() for d in days}
    p.write_text("\n".join(sorted(old)) + "\n")


def rollback(data_dir: Path) -> None:
    """只删本脚本写出的 part.parquet, 不碰 part-merged / part-hist。

    补完之后 date= 目录都在, missing_days() 已经算不出任何东西, 所以按 manifest 定位。
    """
    mp = data_dir / MANIFEST
    if not mp.exists():
        print(f"没有 {mp.name}, 不做任何删除")
        return
    n = 0
    for d in [date.fromisoformat(x) for x in mp.read_text().split()]:
        target = data_dir / "kline_daily_enriched" / f"date={d.isoformat()}" / "part.parquet"
        if target.exists():
            target.unlink()
            n += 1
        parent = target.parent
        if parent.exists() and not any(parent.iterdir()):
            parent.rmdir()
    print(f"已删除 {n} 个补齐文件 (依据 {mp.name} 的 {len(mp.read_text().split())} 个日期)")


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--data-dir", default=str(Path(__file__).resolve().parents[1] / "data"))
    ap.add_argument("--dry-run", action="store_true")
    ap.add_argument("--rollback", action="store_true")
    ap.add_argument("--only", nargs="*", help="只补指定日期, 如 --only 2021-04-26")
    args = ap.parse_args()
    data_dir = Path(args.data_dir)
    if args.rollback:
        rollback(data_dir)
        return
    run(data_dir, dry_run=args.dry_run, only=args.only)


if __name__ == "__main__":
    main()
