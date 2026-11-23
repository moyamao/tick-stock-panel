#!/usr/bin/env python
"""给本地 adj_factor 补「2016-11-24 之前」缺失的除权事件 (前缀), 不整链替换。

为什么要:
    本地 `data/adj_factor/all.parquet` 的绝大多数标的**只从 2016-11-24 起**才有除权
    事件 (fuyao 事件 dump 的起点), 而 QDC 有 2011 甚至 1990 起的完整事件链。
    后果: 用本地因子算 2011-2016 的前复权 ≈ 不复权。
        600703.SH 2011-01-13 真实前复权 7.602 (= QDC), 只用本地链算出来 42.88。
    这也是 5,043 只标的 2011-2016 复权价错乱的根因。

为什么只补前缀、不整链替换:
    1. 本地 2016-11-24 之后的每条事件都带 dividend/bonus/allot/prev_close 明细
       (fuyao 事件 dump + 涨跌停自检), 整链换成 QDC 会把这些明细丢成 NULL;
    2. 实测本地链与 QDC 链在重叠区间的累积乘积**逐位相等**
       (5,043 只中 p50=1.000000, p95 偏离 0.43%), 所以前缀拼上去衔接处没有台阶。
    前复权价公式 `raw × cum_d / total` 里, 前缀只进入 cum_d 与 total,
    重叠区间的比值完全不变 → 2016-11-24 之后的价格不受影响。

衔接校准:
    84 只标的的本地链与 QDC 在重叠区间偏离 >1%。若不处理, 会在拼接点留下同幅度的
    台阶。做法是把整块前缀的乘积对齐 (乘到**最后一条前缀事件**上), 让拼接点严丝合缝;
    代价是那一根 2017 年前后的除权日因子带上了这点偏差, 比留下可见台阶好。

用法:
    backend/.venv/bin/python tools/adj_factor_prepend_early.py --dry-run
    backend/.venv/bin/python tools/adj_factor_prepend_early.py
    backend/.venv/bin/python tools/adj_factor_prepend_early.py --rollback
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

BACKUP = "_adj_factor_prepend_backup"
# 本地链与 QDC 重叠区间乘积偏离超过此值 → 认定本地链不可信, 整链换 QDC
FULL_QDC_THRESHOLD = 0.02
COLS = ["symbol", "trade_date", "ex_factor", "dividend", "bonus",
        "allot", "allot_price", "prev_close"]


def run(data_dir: Path, *, dry_run: bool) -> None:
    target = data_dir / "adj_factor" / "all.parquet"
    local = pl.read_parquet(target)
    local = local.with_columns(pl.col("ex_factor").cast(pl.Float64))
    con = duckdb.connect()
    con.execute("SET threads=6")
    fpath = (qdc_store.root() / "复权因子" / "all.parquet").as_posix()

    qdc = con.sql(f"""
        SELECT {qdc_store._SYM_CASE_SQL} AS symbol,
               CAST(d AS DATE) AS trade_date,
               CAST(hfq_factor AS DOUBLE) AS hfq
        FROM read_parquet('{fpath}')
        ORDER BY symbol, trade_date
    """).pl()
    qdc = qdc.with_columns(
        pl.col("hfq").shift(1).over("symbol").alias("prev_hfq")
    ).with_columns(
        (pl.col("hfq") / pl.col("prev_hfq")).fill_null(1.0).alias("ex_factor")
    ).drop("prev_hfq")

    l0 = local.group_by("symbol").agg(pl.col("trade_date").min().alias("l0"))
    lprod = local.sort(["symbol", "trade_date"]).group_by("symbol").agg(
        pl.col("ex_factor").product().alias("lprod"))

    # QDC: 每只标的在 l0 之前最近一条事件的 hfq (衔接基准), 以及末条 hfq
    q = qdc.join(l0, on="symbol", how="left")
    before = q.filter(pl.col("l0").is_not_null() & (pl.col("trade_date") < pl.col("l0")))
    base = before.group_by("symbol").agg(
        pl.col("hfq").last().alias("h_base"),
        pl.col("trade_date").last().alias("t_base"),
        pl.len().alias("n_prepend"),
    )
    qprod = (q.filter(pl.col("l0").is_not_null())
             .join(base.select("symbol", "h_base"), on="symbol", how="left")
             .group_by("symbol").agg(
                 (pl.col("hfq").last() / pl.col("h_base").last()).alias("qprod")))

    prepend = before.drop(["l0"]).select(["symbol", "trade_date", "hfq", "ex_factor"])

    meta = (base.join(lprod, on="symbol", how="left").join(qprod, on="symbol", how="left")
            .with_columns((pl.col("lprod") / pl.col("qprod")).alias("calib")))
    # 本地链与 QDC 重叠区间偏差过大 → 本地链本身不可信, 整链换成 QDC, 不做前缀拼接
    bad = meta.filter((pl.col("calib") - 1).abs() > FULL_QDC_THRESHOLD)
    meta_ok = meta.filter((pl.col("calib") - 1).abs() <= FULL_QDC_THRESHOLD)
    prepend = prepend.filter(pl.col("symbol").is_in(meta_ok["symbol"].to_list())) if meta_ok.height else prepend.head(0)

    print(f"本地 {local.height:,} 行 / {local['symbol'].n_unique():,} 只")
    print(f"补前缀的标的 {meta_ok.height:,} 只, 前缀事件 {prepend.height:,} 条")
    print(f"本地链不可信、整链换 QDC 的标的 {bad.height:,} 只 (|偏差|>{FULL_QDC_THRESHOLD:.0%})")
    if meta_ok.height:
        c = meta_ok["calib"]
        print(f"衔接校准系数 p50={c.median():.6f} p95={c.quantile(0.95):.6f} "
              f"极值={c.min():.4f}~{c.max():.4f}")
        print(f"校准量 >1% 的标的: {(abs(c - 1) > 0.01).sum()} 只")

    # 把校准乘到最后一条前缀事件上, 保证拼接点连续
    last_pre = base.select("symbol", "t_base")
    prepend = (prepend.join(last_pre, on="symbol", how="inner")
               .join(meta_ok.select("symbol", "calib"), on="symbol", how="left")
               .with_columns(
                   pl.when(pl.col("trade_date") == pl.col("t_base"))
                   .then(pl.col("ex_factor") * pl.col("calib"))
                   .otherwise(pl.col("ex_factor")).alias("ex_factor")
               ).drop(["t_base", "calib"]))

    # 整链用 QDC: 本地一条记录都没有的 + 本地链不可信的
    replace_syms = sorted(set(qdc["symbol"].unique().to_list())
                          - set(local["symbol"].unique().to_list())
                          | set(bad["symbol"].to_list()))
    full = qdc.filter(pl.col("symbol").is_in(replace_syms)) if replace_syms else pl.DataFrame()
    print(f"整链用 QDC 的标的合计: {len(replace_syms)} 只 / {full.height:,} 行")
    local = local.filter(~pl.col("symbol").is_in(replace_syms))

    def _pad(df: pl.DataFrame) -> pl.DataFrame:
        if df.is_empty():
            return pl.DataFrame(schema={c: (pl.String if c == "symbol" else
                                            pl.Date if c == "trade_date" else
                                            pl.Float64) for c in COLS})
        return df.select(
            pl.col("symbol"), pl.col("trade_date"), pl.col("ex_factor"),
            pl.lit(None, dtype=pl.Float64).alias("dividend"),
            pl.lit(None, dtype=pl.Float64).alias("bonus"),
            pl.lit(None, dtype=pl.Float64).alias("allot"),
            pl.lit(None, dtype=pl.Float64).alias("allot_price"),
            pl.lit(None, dtype=pl.Float64).alias("prev_close"),
        ).select(COLS)

    add = pl.concat([_pad(prepend), _pad(full)], how="diagonal_relaxed")
    if dry_run:
        print(f"[dry-run] 将新增 {add.height:,} 行; 抽样 {meta['symbol'][0] if meta.height else '-'}")
        return

    backup = data_dir / BACKUP
    backup.mkdir(exist_ok=True)
    if not (backup / "all.parquet").exists():
        shutil.copy2(target, backup / "all.parquet")
        print(f"已备份 → {backup / 'all.parquet'}")

    merged = pl.concat([local.select(COLS), add], how="diagonal_relaxed")
    merged = (merged.sort(["symbol", "trade_date"])
              .unique(subset=["symbol", "trade_date"], keep="last")
              .sort(["symbol", "trade_date"]))
    tmp = target.with_suffix(".tmp")
    merged.write_parquet(tmp, compression="zstd")
    tmp.replace(target)
    print(f"完成: {local.height:,} → {merged.height:,} 行 / {merged['symbol'].n_unique():,} 只")


def rollback(data_dir: Path) -> None:
    src = data_dir / BACKUP / "all.parquet"
    if not src.exists():
        print("没有备份")
        return
    shutil.copy2(src, data_dir / "adj_factor" / "all.parquet")
    print("已还原 adj_factor/all.parquet")


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--data-dir", default=str(Path(__file__).resolve().parents[1] / "data"))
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
