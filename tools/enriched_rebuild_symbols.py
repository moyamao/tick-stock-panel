#!/usr/bin/env python
"""对指定标的重算全历史 enriched (复权 + 指标), 并合并回既有日期分区。

为什么需要:
    550 只票在 2017-2024 的 enriched 几乎整段缺失 (daily 有 1943 行, enriched 只有 51 行,
    且这些票的 1943/51 数字完全一致 —— 是同一批写入中断, 不是数据问题)。合计缺 43.6 万行。
    其中 350 只本地 adj_factor 一条记录都没有, 另外 200 只只有 2016-11-24 之后的部分,
    所以先用 `tools/adj_factor_fill.py` 把因子链按 QDC 重建, 再跑本脚本。

为什么重算全历史而不是只补缺口:
    这 350 只原本无因子 → 既有 enriched 是不复权的。补完因子后整个复权基准都变了,
    只补缺口会让 2011-2016 (锚定补的) / 2017-2024 (新补) / 2025-2026 (旧的) 三段口径打架。
    统一重算才能保证票内一致。

注意: 对原本有因子的 200 只, 补 2011-2016 早期因子**不会**改变它们 2016 之后的前复权价 ——
    `adjusted = raw × cum_d / total`, 早期因子同时进 cum_d 和 total, 比值不变。已实测确认。

写回:
    每个受影响 date 分区, 读出全部 parquet → 剔除这批标的 → concat 新行 → **就地覆写
    目录里已有的那个文件名** (原子 replace, 不新建也不 unlink, 可重复运行幂等)。

回滚:
    本脚本**不再做文件级备份**。原因: enriched 是 `daily + adj_factor + instruments +
    shares` 的纯函数, 任何分区都能从源数据精确重算; 而文件备份一旦重复运行就会把
    「已经改写过的文件」当成备份收进去, 反而会还原出错数据 (实际踩过: 1.4GB 假备份)。
    真要回滚, 就 `--rollback` 打印受影响标的, 再用它们重跑一遍 (或跑 run_pipeline 全量)。

用法:
    backend/.venv/bin/python tools/enriched_rebuild_symbols.py --symbols-file xxx.txt --dry-run
    backend/.venv/bin/python tools/enriched_rebuild_symbols.py --symbols-file xxx.txt
    backend/.venv/bin/python tools/enriched_rebuild_symbols.py --rollback
"""
from __future__ import annotations

import argparse
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "backend"))

import duckdb  # noqa: E402
import polars as pl  # noqa: E402

from app.indicators.pipeline import (  # noqa: E402
    ENRICHED_STORAGE_COLS,
    _load_factors,
    compute_enriched,
)
from app.share_capital import load_share_history  # noqa: E402

BATCH = 60
MANIFEST = "_enriched_rebuild_symbols.txt"
START = "2011-01-04"
BASE_COLS = ["symbol", "date", "open", "high", "low", "close", "volume", "amount"]

CASTS = {
    "open": pl.Float64, "high": pl.Float64, "low": pl.Float64, "close": pl.Float64,
    "volume": pl.Float64, "amount": pl.Float64,
    "raw_close": pl.Float64, "raw_high": pl.Float64, "raw_low": pl.Float64,
    "turnover_rate": pl.Float64,
    "consecutive_limit_ups": pl.UInt32, "consecutive_limit_downs": pl.UInt32,
    "quote_ts": pl.Int64,
}


def _read(con: duckdb.DuckDBPyConnection, paths: list[Path], cols: list[str]) -> pl.DataFrame:
    if not paths:
        return pl.DataFrame()
    sel = ", ".join(
        f"CAST({c} AS DOUBLE) AS {c}" if c not in ("symbol", "date") else c for c in cols
    )
    arr = "[" + ", ".join("'" + p.as_posix() + "'" for p in paths) + "]"
    return con.sql(f"SELECT {sel} FROM read_parquet({arr})").pl()


def run(data_dir: Path, symbols: list[str], *, dry_run: bool) -> None:
    if not symbols:
        raise SystemExit("没有指定标的")
    con = duckdb.connect()
    con.execute("SET threads=6")

    daily_glob = data_dir / "kline_daily"
    enr_base = data_dir / "kline_daily_enriched"

    factors = _load_factors(data_dir / "adj_factor" / "all.parquet")
    covered = set(factors["symbol"].unique().to_list())
    no_factor = [s for s in symbols if s not in covered]
    print(f"标的 {len(symbols)} 只, 有因子 {len(symbols) - len(no_factor)} 只"
          + (f", **仍缺因子 {len(no_factor)} 只** (会算成不复权)" if no_factor else ""))

    if dry_run:
        syms = ", ".join("'" + s + "'" for s in symbols)
        n = con.sql(f"""
            SELECT count(*) FROM read_parquet('{daily_glob.as_posix()}/**/*.parquet')
            WHERE symbol IN ({syms})
        """).fetchone()[0]
        print(f"[dry-run] daily 侧共 {n:,} 行, 其中 enriched 现有 = "
              f"{con.sql(f'''SELECT count(*) FROM read_parquet('{enr_base.as_posix()}/**/*.parquet') WHERE symbol IN ({syms})''').fetchone()[0]:,} 行")
        return

    try:
        instruments = con.sql(
            f"SELECT * FROM read_parquet('{(data_dir / 'instruments').as_posix()}/**/*.parquet')"
        ).pl()
    except Exception as e:  # noqa: BLE001
        print(f"instruments 读取失败 (换手率/连板将缺失): {e}")
        instruments = pl.DataFrame()
    shares = load_share_history(data_dir)

    t0 = time.time()
    pieces: list[pl.DataFrame] = []
    for i in range(0, len(symbols), BATCH):
        batch = symbols[i:i + BATCH]
        syms_sql = ", ".join("'" + s + "'" for s in batch)
        raw = con.sql(f"""
            SELECT symbol, date, open, high, low, close, volume, amount
            FROM read_parquet('{daily_glob.as_posix()}/**/*.parquet')
            WHERE symbol IN ({syms_sql}) AND date >= DATE '{START}'
            ORDER BY symbol, date
        """).pl()
        if raw.is_empty():
            continue
        f_batch = factors.filter(pl.col("symbol").is_in(batch))
        try:
            out = compute_enriched(raw, factors=f_batch,
                                   instruments=instruments, historical_shares=shares)
        except Exception as e:  # noqa: BLE001
            print(f"  batch {i//BATCH} 失败: {e}")
            continue
        if out.is_empty():
            continue
        for col in ("turnover_rate", "consecutive_limit_ups", "consecutive_limit_downs", "quote_ts"):
            if col not in out.columns:
                out = out.with_columns(pl.lit(None).alias(col))
        out = out.select([c for c in ENRICHED_STORAGE_COLS if c in out.columns])
        out = out.with_columns([pl.col(k).cast(t, strict=False) for k, t in CASTS.items()])
        pieces.append(out)
        print(f"  算 {min(i+BATCH, len(symbols))}/{len(symbols)}  {out.height:,} 行  {time.time()-t0:.1f}s", flush=True)

    if not pieces:
        print("没有产出")
        return
    new = pl.concat(pieces, how="diagonal_relaxed").unique(subset=["symbol", "date"], keep="last")
    print(f"新算 {new.height:,} 行 / {new['symbol'].n_unique()} 只 / {new['date'].n_unique()} 天")
    print(f"计算阶段耗时 {time.time()-t0:.1f}s", flush=True)

    # ---- 按日合并 ----
    sym_list = list(new["symbol"].unique().to_list())
    store_cols = list(ENRICHED_STORAGE_COLS)

    t1 = time.time()
    touched = 0
    for date_df in new.partition_by("date", maintain_order=True):
        target_dir = enr_base / f"date={date_df['date'][0]}"
        if not target_dir.exists():
            target_dir.mkdir(parents=True, exist_ok=True)
        files = sorted(target_dir.glob("*.parquet"))
        if files:
            old = _read(con, files, store_cols)
            keep = old.filter(~pl.col("symbol").is_in(sym_list))
            merged = pl.concat([keep, date_df.select([c for c in store_cols if c in date_df.columns])],
                               how="diagonal_relaxed")
            # 就地覆写已有文件名, 而不是新建 part-rebuild-0 —— 目录里通常只有一个文件,
            # 覆写就没有 unlink, 既能重复运行幂等, 也不会撞上批量删除保护。
            out_name = files[0].name
        else:
            merged = date_df
            out_name = "part-rebuild-0.parquet"
        merged = merged.unique(subset=["symbol", "date"], keep="last").sort("symbol")
        merged = merged.with_columns([pl.col(k).cast(t, strict=False) for k, t in CASTS.items()])
        merged = merged.select([c for c in store_cols if c in merged.columns])
        out_path = target_dir / out_name
        tmp = out_path.with_suffix(".tmp")
        merged.write_parquet(tmp, compression="zstd")
        tmp.replace(out_path)
        for f in files:
            if f.name != out_name:
                f.unlink()
        touched += 1
        if touched % 500 == 0:
            print(f"  写回 {touched}/{new['date'].n_unique()} 分区  {time.time()-t1:.1f}s", flush=True)

    print(f"写回 {touched} 个分区 / 耗时 {time.time()-t1:.1f}s")

    # 记录本次改动的标的, 供 --rollback 提示重算范围
    manifest = data_dir / MANIFEST
    seen = set(manifest.read_text().split()) if manifest.exists() else set()
    seen.update(sym_list)
    manifest.write_text("\n".join(sorted(seen)) + "\n")
    print(f"受影响标的累计 {len(seen)} 只 → {manifest}")


def rollback(data_dir: Path) -> None:
    """给出回滚指引。enriched 是源数据的纯函数, 重算即回滚, 不需要文件级备份。"""
    manifest = data_dir / MANIFEST
    if not manifest.exists():
        print(f"没有 {MANIFEST}, 不知道改过哪些标的")
        return
    syms = manifest.read_text().split()
    print(f"本脚本累计重算过 {len(syms)} 只标的: {manifest}")
    print("回滚 = 用同一批标的重跑 (结果由 daily + adj_factor 唯一决定):")
    print(f"  backend/.venv/bin/python tools/enriched_rebuild_symbols.py --symbols-file {manifest}")
    print("如需连复权因子一起还原, 先还原 data/_adj_factor_backup/all.parquet 再重跑上面这条。")


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--data-dir", default=str(Path(__file__).resolve().parents[1] / "data"))
    ap.add_argument("--symbols", nargs="*")
    ap.add_argument("--symbols-file")
    ap.add_argument("--dry-run", action="store_true")
    ap.add_argument("--rollback", action="store_true")
    args = ap.parse_args()
    data_dir = Path(args.data_dir)
    if args.rollback:
        rollback(data_dir)
        return
    symbols = list(args.symbols or [])
    if args.symbols_file:
        symbols += [x.strip() for x in Path(args.symbols_file).read_text().split() if x.strip()]
    run(data_dir, symbols, dry_run=args.dry_run)


if __name__ == "__main__":
    main()
