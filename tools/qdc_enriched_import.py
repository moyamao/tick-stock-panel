#!/usr/bin/env python
"""用 QDC 复权因子生成 2011-01 ~ 2016-11 的 enriched 分区, 让前端图表能看到 15 年。

背景:
    `tools/qdc_daily_import.py` 把 2011-2016 的原始日线补进了 kline_daily, 但前端
    日K 读的是 kline_daily_enriched, 而 enriched 只到 2016-11-21, 那 11 年图表看不到。

复权口径 (关键):
    本地 `adj_factor` 只有 5243 只 / 35343 行, 且 1206 只标的的 enriched 完全没做复权
    (close == raw_close)。为不引入第三套基准, 这里直接复用系统自己的
    `compute_enriched()` —— 它和实时/盘后管道是同一份实现, 产出天然与既有分页同构。

    因子由 QDC 的 `hfq_factor` (累积后复权, 单调递增) 转换而来:
        ex_factor_i = hfq_i / hfq_{i-1}
    与 `_apply_adj_factor` 期望的"单次除权 pre/post 比值"一致。
    因为 factors 传的是**全量**(含 2016 之后), total_factor 落在最新一条上,
    前复权基准与既有 enriched 相同。已验证 000001.SZ 在 2016-11-18 得 0.73737,
    与既有 2016-11-21 的 0.7374 精确衔接。

字段取舍:
    turnover_rate / consecutive_limit_ups / consecutive_limit_downs 依赖**当时的**
    流通股本与涨跌停规则, QDC 不提供历史股本, 用今天的股本回推会失真, 因此留空
    (NULL) 而不是伪造。三列仍写出以保持 parquet schema 与既有分区一致。

用法:
    backend/.venv/bin/python tools/qdc_enriched_import.py --dry-run
    backend/.venv/bin/python tools/qdc_enriched_import.py
    backend/.venv/bin/python tools/qdc_enriched_import.py --rollback
"""
from __future__ import annotations

import argparse
import shutil
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "backend"))

import duckdb  # noqa: E402
import polars as pl  # noqa: E402

from app import qdc_store  # noqa: E402
from app.indicators.pipeline import ENRICHED_STORAGE_COLS, compute_enriched  # noqa: E402

START = "2011-01-04"
END = "2016-11-18"          # 既有 enriched 从 2016-11-21 开始, 补到前一天
BATCH_SYMBOLS = 400
STAGING = "_enriched_hist_import"

NULL_COLS = ["turnover_rate", "consecutive_limit_ups", "consecutive_limit_downs", "quote_ts"]


def _factor_frame(con: duckdb.DuckDBPyConnection) -> pl.DataFrame:
    """QDC hfq (累积) → ex_factor (单次除权比例)。"""
    path = (qdc_store.root() / "复权因子" / "all.parquet").as_posix()
    fac = con.sql(f"""
        SELECT {qdc_store._SYM_CASE_SQL} AS symbol,
               CAST(d AS DATE) AS trade_date,
               CAST(hfq_factor AS DOUBLE) AS hfq
        FROM read_parquet('{path}')
    """).pl()
    return (
        fac.sort(["symbol", "trade_date"])
        .with_columns((pl.col("hfq") / pl.col("hfq").shift(1).over("symbol")).alias("ex_factor"))
        .with_columns(pl.col("ex_factor").fill_null(pl.col("hfq")))
        .select(["symbol", "trade_date", "ex_factor"])
    )


def _classify(con: duckdb.DuckDBPyConnection, enriched_glob: str, factors: pl.DataFrame) -> dict[str, str]:
    """判定每只票既有 enriched 的复权状态, 决定补入段怎么算。

    只看**衔接点**而不是全段: 补入段紧挨着 2016-11-21, 只要那一天的口径对得上,
    跨过去就不会跳空。全段统计会被中途某次除权前后的偏差稀释, 导致该跳的没跳开。

    - "adj"  衔接点 actual ≈ QDC 算出的 calc → 补入段用 QDC 因子
    - "raw"  衔接点 actual ≈ 1 (从未复权)   → 补入段也不复权
    - "skip" 都对不上 (部分复权/基准不明)   → 不补, 避免制造跳空
    """
    fac_path = (qdc_store.root() / "复权因子" / "all.parquet").as_posix()
    df = con.sql(f"""
        WITH f AS (
          SELECT {qdc_store._SYM_CASE_SQL} AS symbol, CAST(d AS DATE) d, CAST(hfq_factor AS DOUBLE) hfq
          FROM read_parquet('{fac_path}')
        ),
        f2 AS (SELECT symbol, d, hfq, max(hfq) OVER (PARTITION BY symbol) AS hfq_last FROM f),
        e AS (
          -- 每只票在 2016-11-21 之后的第一条, 就是补入段的直接邻居
          SELECT symbol, min(date) AS anchor
          FROM read_parquet('{enriched_glob}')
          WHERE date >= DATE '2016-11-21' AND raw_close > 0
          GROUP BY 1
        ),
        v AS (
          SELECT a.symbol, a.anchor,
                 x."close" / nullif(x.raw_close, 0) AS actual
          FROM e a JOIN read_parquet('{enriched_glob}') x
            ON x.symbol = a.symbol AND x.date = a.anchor AND x.raw_close > 0
        ),
        j AS (SELECT v.symbol, v.actual, f2.hfq / f2.hfq_last AS calc
              FROM v ASOF LEFT JOIN f2 ON v.symbol = f2.symbol AND v.anchor >= f2.d)
        SELECT symbol, actual, calc FROM j
    """).pl()
    modes: dict[str, str] = {}
    for row in df.iter_rows(named=True):
        actual, calc = row["actual"], row["calc"]
        if calc is None or actual is None:
            modes[row["symbol"]] = "skip"
        elif abs(actual - calc) < 0.0005:
            modes[row["symbol"]] = "adj"
        elif abs(actual - 1.0) < 0.0005:
            modes[row["symbol"]] = "raw"
        else:
            modes[row["symbol"]] = "skip"
    return modes


def rollback(data_dir: Path) -> int:
    removed = 0
    for p in (data_dir / "kline_daily_enriched").rglob("part-hist-*.parquet"):
        p.unlink()
        removed += 1
    for d in (data_dir / "kline_daily_enriched").glob("date=*"):
        if d.is_dir() and not any(d.iterdir()):
            d.rmdir()
    print(f"已删除 {removed} 个 part-hist 文件")
    return removed


def run(data_dir: Path, *, dry_run: bool) -> dict:
    if qdc_store.root() is None:
        raise SystemExit("未接入 QDC 历史库")

    daily_glob = (data_dir / "kline_daily" / "**" / "*.parquet").as_posix()
    con = duckdb.connect()
    con.execute("SET threads=6")

    todo_days = con.sql(f"""
        SELECT count(DISTINCT date) FROM read_parquet('{daily_glob}')
        WHERE date BETWEEN DATE '{START}' AND DATE '{END}'
    """).fetchone()[0]
    n_rows = con.sql(f"""
        SELECT count(*) FROM read_parquet('{daily_glob}')
        WHERE date BETWEEN DATE '{START}' AND DATE '{END}'
    """).fetchone()[0]
    print(f"待生成: {n_rows:,} 行 / {todo_days} 个交易日 ({START} ~ {END})")

    done = {p.parent.name.removeprefix("date=")
            for p in (data_dir / "kline_daily_enriched").rglob("part-hist-*.parquet")}
    if done:
        print(f"已完成 {len(done)} 天, 跳过")

    if dry_run or n_rows == 0:
        return {"rows": int(n_rows), "days": todo_days}

    factors = _factor_frame(con)
    print(f"复权因子: {factors.height:,} 条 / {factors['symbol'].n_unique()} 只")

    enriched_glob = (data_dir / "kline_daily_enriched" / "**" / "*.parquet").as_posix()
    modes = _classify(con, enriched_glob, factors)
    from collections import Counter
    print("既有复权状态:", dict(Counter(modes.values())))

    staging = data_dir / STAGING
    if staging.exists():
        shutil.rmtree(staging)
    staging.mkdir(parents=True)

    all_symbols = [r[0] for r in con.sql(f"""
        SELECT DISTINCT symbol FROM read_parquet('{daily_glob}')
        WHERE date BETWEEN DATE '{START}' AND DATE '{END}' ORDER BY 1
    """).fetchall()]
    symbols = [s for s in all_symbols if modes.get(s, "adj") != "skip"]
    skipped = len(all_symbols) - len(symbols)
    print(f"标的 {len(all_symbols)} 只, 补 {len(symbols)} 只, 跳过口径混乱 {skipped} 只")
    print(f"每批 {BATCH_SYMBOLS}")

    t0 = time.time()
    written_rows = 0
    n_batches = (len(symbols) + BATCH_SYMBOLS - 1) // BATCH_SYMBOLS
    for i in range(0, len(symbols), BATCH_SYMBOLS):
        batch = symbols[i : i + BATCH_SYMBOLS]
        raw = con.sql(f"""
            SELECT symbol, date, open, high, low, close, volume, amount
            FROM read_parquet('{daily_glob}')
            WHERE symbol IN ({', '.join(repr(s) for s in batch)})
              AND date BETWEEN DATE '{START}' AND DATE '{END}'
            ORDER BY symbol, date
        """).pl()
        if raw.is_empty():
            continue
        adj_syms = [s for s in batch if modes.get(s, "adj") == "adj"]
        raw_syms = [s for s in batch if modes.get(s) == "raw"]
        pieces: list[pl.DataFrame] = []
        if adj_syms:
            pieces.append(compute_enriched(
                raw.filter(pl.col("symbol").is_in(adj_syms)),
                factors=factors.filter(pl.col("symbol").is_in(adj_syms)),
            ))
        if raw_syms:
            # 既有段是原始价, 补入段也不复权, 保证同一只票前后一致
            pieces.append(compute_enriched(raw.filter(pl.col("symbol").is_in(raw_syms))))
        out = pl.concat([p for p in pieces if not p.is_empty()], how="diagonal_relaxed") if pieces else pl.DataFrame()
        if out.is_empty():
            continue
        # 上游 kline_daily 若残留重复 (网络源与 hist 并存过), 重复会原样传下来
        out = out.unique(subset=["symbol", "date"], keep="last")
        for col in NULL_COLS:
            if col not in out.columns:
                out = out.with_columns(pl.lit(None).alias(col))
        # 列类型必须与既有分区逐列一致: polars scan_parquet 跨文件 schema 冲突会抛错,
        # 而 _scan_daily_symbol 把异常吞成空表 → 接口误判"无数据"→ 转去网络源重拉,
        # 既污染 kline_daily(重复行) 又让补齐白做。
        out = out.select([c for c in ENRICHED_STORAGE_COLS if c in out.columns]).with_columns(
            pl.col("open").cast(pl.Float64),            pl.col("high").cast(pl.Float64),
            pl.col("low").cast(pl.Float64),
            pl.col("close").cast(pl.Float64),
            pl.col("volume").cast(pl.Float64),
            pl.col("amount").cast(pl.Float64),
            pl.col("raw_close").cast(pl.Float64),
            pl.col("raw_high").cast(pl.Float64),
            pl.col("raw_low").cast(pl.Float64),
            pl.col("turnover_rate").cast(pl.Float64),
            pl.col("consecutive_limit_ups").cast(pl.UInt32, strict=False),
            pl.col("consecutive_limit_downs").cast(pl.UInt32, strict=False),
            pl.col("quote_ts").cast(pl.Int64, strict=False),
        )
        part = staging / f"batch_{i // BATCH_SYMBOLS:04d}.parquet"
        out.write_parquet(part, compression="zstd")
        written_rows += out.height
        print(f"  batch {i // BATCH_SYMBOLS + 1}/{n_batches}"
              f"  {out.height:,} 行  {time.time() - t0:.1f}s", flush=True)

    # 归位: 按 date 分区写出 (一天可能有多个 batch 的票)
    print("按日期归位…")
    con.execute(f"""
        CREATE OR REPLACE TABLE hist_enriched AS
        SELECT * FROM read_parquet('{(staging / "*.parquet").as_posix()}', union_by_name=true)
    """)
    moved = 0
    for part in con.sql("SELECT DISTINCT date FROM hist_enriched ORDER BY 1").fetchall():
        day = str(part[0])
        if day in done:
            continue
        target_dir = data_dir / "kline_daily_enriched" / f"date={day}"
        target_dir.mkdir(parents=True, exist_ok=True)
        con.execute(f"""
            COPY (SELECT * FROM hist_enriched WHERE date = DATE '{day}')
            TO '{(target_dir / "part-hist-0.parquet").as_posix()}'
            (FORMAT PARQUET, COMPRESSION ZSTD)
        """)
        moved += 1
    shutil.rmtree(staging, ignore_errors=True)

    print(f"完成: {written_rows:,} 行 / {moved} 个分区 / {time.time() - t0:.1f}s")
    return {"rows": written_rows, "partitions": moved}


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--data-dir", default=str(qdc_store._PROJECT_ROOT / "data"))
    ap.add_argument("--dry-run", action="store_true")
    ap.add_argument("--rollback", action="store_true")
    args = ap.parse_args()
    data_dir = Path(args.data_dir)
    if args.rollback:
        rollback(data_dir)
        return
    run(data_dir, dry_run=args.dry_run)


if __name__ == "__main__":
    main()
