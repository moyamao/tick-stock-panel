#!/usr/bin/env python
"""用 QDC 复权因子重建指定标的的 adj_factor 记录 (全历史链)。

用在哪里:
    有 550 只票在 2017-2024 的 enriched 严重缺失 (43.6 万行), 其中 350 只本地
    adj_factor 里**一条记录都没有**, 另 200 只只有 2016-11-24 之后的记录。
    要重算它们的 enriched, 必须先有覆盖全历史的因子链 —— 否则 2011-2016 段会被
    当成"无因子"算成不复权, 与 2016 之后断开。

口径:
    QDC 的 hfq_factor 是**累积后复权** (单调递增), 而本地 `_apply_adj_factor` 要的是
    **单次除权** pre/post 比值, 所以:
        ex_factor_i = hfq_i / hfq_{i-1}      首条 = 1.0
    已验证: 用该式重建后, cum_d/total 与 QDC 的 hfq_d/hfq_last 逐位相等
    (000001.SZ 2019-06-28 两侧都是 0.76842)。

安全性:
    只动传入的 symbol, 其余标的的记录原样保留。整份 all.parquet 先备份到
    `data/_adj_factor_backup/all.parquet`, `--rollback` 整份还原。
    QDC 独有的列 (dividend/bonus/allot/allot_price/prev_close) 写 NULL 不伪造。

用法:
    backend/.venv/bin/python tools/adj_factor_fill.py --symbols-file bad_syms.txt --dry-run
    backend/.venv/bin/python tools/adj_factor_fill.py --symbols-file bad_syms.txt
    backend/.venv/bin/python tools/adj_factor_fill.py --rollback
"""
from __future__ import annotations

import argparse
import shutil
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "backend"))

import duckdb  # noqa: E402
import polars as pl  # noqa: E402

from app import qdc_store  # noqa: E402

BACKUP = "_adj_factor_backup"
COLS = ["symbol", "trade_date", "ex_factor", "dividend", "bonus",
        "allot", "allot_price", "prev_close"]


def build_factors(con: duckdb.DuckDBPyConnection, symbols: list[str]) -> pl.DataFrame:
    path = (qdc_store.root() / "复权因子" / "all.parquet").as_posix()
    syms = ", ".join("'" + s + "'" for s in symbols)
    df = con.sql(f"""
        WITH f AS (
          SELECT {qdc_store._SYM_CASE_SQL} AS symbol,
                 CAST(d AS DATE) AS trade_date,
                 CAST(hfq_factor AS DOUBLE) AS hfq
          FROM read_parquet('{path}')
          WHERE {qdc_store._SYM_CASE_SQL} IN ({syms})
        )
        SELECT symbol, trade_date, hfq,
               lag(hfq) OVER (PARTITION BY symbol ORDER BY trade_date) AS prev_hfq
        FROM f ORDER BY symbol, trade_date
    """).pl()
    out = df.with_columns(
        (pl.col("hfq") / pl.col("prev_hfq")).fill_null(1.0).alias("ex_factor")
    ).select(
        pl.col("symbol"), pl.col("trade_date"), pl.col("ex_factor"),
        pl.lit(None, dtype=pl.Float64).alias("dividend"),
        pl.lit(None, dtype=pl.Float64).alias("bonus"),
        pl.lit(None, dtype=pl.Float64).alias("allot"),
        pl.lit(None, dtype=pl.Float64).alias("allot_price"),
        pl.lit(None, dtype=pl.Float64).alias("prev_close"),
    )
    return out.select(COLS)


def run(data_dir: Path, symbols: list[str], *, dry_run: bool) -> None:
    if not symbols:
        raise SystemExit("没有指定标的")
    target = data_dir / "adj_factor" / "all.parquet"
    old = pl.read_parquet(target)
    con = duckdb.connect()

    new = build_factors(con, symbols)
    if new.is_empty():
        raise SystemExit("QDC 里查不到这些标的的因子")

    missing = sorted(set(symbols) - set(new["symbol"].unique().to_list()))
    print(f"目标 {len(symbols)} 只, QDC 有因子 {new['symbol'].n_unique()} 只, 查不到 {len(missing)} 只")
    if missing:
        print("  查不到:", ", ".join(missing[:20]) + (" ..." if len(missing) > 20 else ""))

    old_syms = set(old["symbol"].unique().to_list())
    had = len(set(symbols) & old_syms)
    print(f"其中本地原本有因子 {had} 只 (将被全链替换), 原本没有 {len(symbols) - had} 只 (新增)")
    print(f"新因子 {new.height:,} 行, 日期 {new['trade_date'].min()} ~ {new['trade_date'].max()}")
    print(f"本地因子 {old.height:,} 行 / {len(old_syms)} 只, 替换后 "
          f"{old.height - old.filter(pl.col('symbol').is_in(symbols)).height + new.height:,} 行")

    if dry_run:
        # 抽样校验: ex_factor 累积乘积是否还原出 QDC 的 hfq 比例
        chk = new.filter(pl.col("symbol") == new["symbol"][0]).sort("trade_date").with_columns(
            pl.col("ex_factor").cum_prod().alias("cum")
        )
        q = con.sql(f"""
            SELECT CAST(d AS DATE) d, CAST(hfq_factor AS DOUBLE) h
            FROM read_parquet('{(qdc_store.root() / '复权因子' / 'all.parquet').as_posix()}')
            WHERE {qdc_store._SYM_CASE_SQL} = '{new['symbol'][0]}' ORDER BY d
        """).pl()
        if q.height == chk.height:
            diff = (chk["cum"] / q["h"]).to_list()
            print(f"[dry-run] {new['symbol'][0]} 因子链校验: cum/hfq 比值范围 "
                  f"{min(diff):.6f} ~ {max(diff):.6f} (应为常数)")
        return

    backup = data_dir / BACKUP
    backup.mkdir(exist_ok=True)
    if not (backup / "all.parquet").exists():
        shutil.copy2(target, backup / "all.parquet")
        print(f"已备份 → {backup / 'all.parquet'}")

    merged = pl.concat([old.filter(~pl.col("symbol").is_in(symbols)), new], how="diagonal_relaxed")
    merged = merged.sort(["symbol", "trade_date"])
    tmp = target.with_suffix(".tmp")
    merged.write_parquet(tmp, compression="zstd")
    tmp.replace(target)
    print(f"完成: 写入 {merged.height:,} 行 / {merged['symbol'].n_unique()} 只")


def rollback(data_dir: Path) -> None:
    src = data_dir / BACKUP / "all.parquet"
    if not src.exists():
        print("没有备份, 无法回滚")
        return
    shutil.copy2(src, data_dir / "adj_factor" / "all.parquet")
    print("已还原 adj_factor/all.parquet")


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
