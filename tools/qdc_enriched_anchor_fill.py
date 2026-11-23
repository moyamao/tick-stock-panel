#!/usr/bin/env python
"""补齐上一轮被判定为「复权口径混乱」而跳过的标的: 2011-01-04 ~ 2016-11-18。

背景:
    `tools/qdc_enriched_import.py` 用绝对差 `abs(actual - calc) < 0.0005` 判定既有
    enriched 的复权口径是否与 QDC 一致。这个阈值对**高复权倍数**的票过严: 300522.SZ
    本地 close/raw_close = 0.19105, QDC 推算 0.19244, 相对只差 0.7%, 绝对差 0.0014
    却超阈值 → 被判 skip, 于是 572 只票的 2011-2016 段整段没补。

    实际分布是: 499 只相对偏差 <1%(判定噪声), 52 只 1~10%, 21 只 15%~180%。

锚定法 (本脚本的核心):
    不照搬 QDC 的绝对因子 (那会在衔接点留下 0.7%~10% 的台阶), 而是只借 QDC 的
    **相对**变化, 把基准锚到本地:

        scale_d = hfq_d / hfq_anchor × actual_anchor
        close_d = raw_close_d × scale_d

    其中 anchor = 2016-11-21 之后该票的第一条 enriched, actual_anchor 是它在本地
    的 close/raw_close。d = anchor 时 scale 恒等于 actual_anchor, 所以 2016-11-18
    (补入段最后一天) 与 2016-11-21 (既有段第一天) 之间**数学上零跳空**; 段内各次
    除权的相对比例仍由 QDC 提供 (2011-2016 的除权事件本地压根没有记录)。

    代价: 若本地既有段本身复权错了(21 只), 这错误会向前延续。但反过来用 QDC 绝对
    因子会在衔接点制造 15%~180% 的跳空, 更糟。这 21 只单独打告警。

写回方式:
    只动这 572 只票的行, 同日的其他标的一律保持原样 —— 读已有 part-hist-0.parquet,
    剔除这几只, 再 concat 新行, 写 tmp 后 rename (原子替换)。原文件先整份备份到
    `data/_anchor_fill_backup/`, `--rollback` 可整批还原。

用法:
    backend/.venv/bin/python tools/qdc_enriched_anchor_fill.py --dry-run
    backend/.venv/bin/python tools/qdc_enriched_anchor_fill.py
    backend/.venv/bin/python tools/qdc_enriched_anchor_fill.py --rollback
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
END = "2016-11-18"
HIST_END = "2016-11-20"     # 缺口判定上界: 必须早于既有 enriched 起点 2016-11-21
ANCHOR_FROM = "2016-11-21"
BATCH = 120
BACKUP = "_anchor_fill_backup"
STAGING = "_anchor_fill_staging"
WARN_RATIO = 1.15          # |ratio-1| 超过此值视为本地既有复权可疑, 打告警

NULL_COLS = ("turnover_rate", "consecutive_limit_ups", "consecutive_limit_downs", "quote_ts")

CASTS = {
    "open": pl.Float64, "high": pl.Float64, "low": pl.Float64, "close": pl.Float64,
    "volume": pl.Float64, "amount": pl.Float64,
    "raw_close": pl.Float64, "raw_high": pl.Float64, "raw_low": pl.Float64,
    "turnover_rate": pl.Float64,
    "consecutive_limit_ups": pl.UInt32, "consecutive_limit_downs": pl.UInt32,
    "quote_ts": pl.Int64,
}


def _load_factors(con: duckdb.DuckDBPyConnection) -> pl.DataFrame:
    path = (qdc_store.root() / "复权因子" / "all.parquet").as_posix()
    return con.sql(f"""
        SELECT {qdc_store._SYM_CASE_SQL} AS symbol,
               CAST(d AS DATE) AS d,
               CAST(hfq_factor AS DOUBLE) AS hfq
        FROM read_parquet('{path}')
    """).pl().sort(["symbol", "d"])


def find_gaps(con: duckdb.DuckDBPyConnection, data_dir: Path) -> pl.DataFrame:
    """2011-2016 有日线、但 enriched 里整段缺失的标的, 连带它自己的衔接点信息。"""
    daily_glob = (data_dir / "kline_daily" / "**" / "*.parquet").as_posix()
    enr_glob = (data_dir / "kline_daily_enriched" / "**" / "*.parquet").as_posix()
    # 缺口窗口必须止于 2016-11-20: 既有 enriched 从 11-21 起, 若上界写成 11-21
    # 则 es 会包含全部标的, ANTI JOIN 直接空转。
    return con.sql(f"""
        WITH ds AS (SELECT DISTINCT symbol FROM read_parquet('{daily_glob}')
                    WHERE date BETWEEN DATE '{START}' AND DATE '{HIST_END}'),
             es AS (SELECT DISTINCT symbol FROM read_parquet('{enr_glob}')
                    WHERE date BETWEEN DATE '{START}' AND DATE '{HIST_END}'),
             miss AS (SELECT symbol FROM ds ANTI JOIN es USING(symbol)),
             anch AS (SELECT e.symbol, min(e.date) AS anchor
                      FROM read_parquet('{enr_glob}') e JOIN miss USING(symbol)
                      WHERE e.date >= DATE '{ANCHOR_FROM}' AND e.raw_close > 0
                      GROUP BY 1),
             v AS (SELECT a.symbol, a.anchor, e."close" / nullif(e.raw_close, 0) AS actual
                   FROM anch a JOIN read_parquet('{enr_glob}') e
                     ON e.symbol = a.symbol AND e.date = a.anchor AND e.raw_close > 0)
        SELECT symbol, anchor, actual FROM v ORDER BY symbol
    """).pl()


def build_scales(gaps: pl.DataFrame, factors: pl.DataFrame) -> pl.DataFrame:
    """symbol → (anchor, hfq_anchor, qdc_ratio)。qdc_ratio 用于事后给告警分级。"""
    anchors = gaps.select("symbol", "anchor").sort(["symbol", "anchor"])
    j = anchors.join_asof(
        factors.sort(["symbol", "d"]), left_on="anchor", right_on="d", by="symbol", strategy="backward"
    )
    last = factors.group_by("symbol").agg(pl.col("hfq").last().alias("hfq_last"))
    out = (
        j.rename({"hfq": "hfq_anchor"})
        .join(last, on="symbol", how="left")
        .join(gaps.select("symbol", "actual"), on="symbol", how="left")
        .with_columns((pl.col("hfq_anchor") / pl.col("hfq_last")).alias("qdc_ratio"))
        .with_columns((pl.col("actual") / pl.col("qdc_ratio")).alias("ratio"))
        .filter(pl.col("hfq_anchor").is_not_null() & pl.col("actual").is_not_null())
    )
    return out


def process_batch(
    raw: pl.DataFrame,
    scales: pl.DataFrame,
    factors: pl.DataFrame,
) -> pl.DataFrame:
    """对一批票: 算锚定 scale → 改 OHLC → 跑 compute_enriched → 还原 raw_* 列。"""
    # 每行取 <= 该日的 hfq (补入段早于 anchor, 所以取到的一定是历史值)
    r = raw.sort(["symbol", "date"])
    r = r.join_asof(
        factors.rename({"d": "trade_date"}).sort(["symbol", "trade_date"]),
        left_on="date", right_on="trade_date", by="symbol", strategy="backward",
    )
    r = r.join(
        scales.select("symbol", "hfq_anchor", "actual"),
        on="symbol", how="left",
    ).with_columns(
        (pl.col("hfq") / pl.col("hfq_anchor") * pl.col("actual")).alias("_scale")
    )
    # 缺因子 / 缺衔接点 → 宁可不出, 也不写错数据
    r = r.filter(pl.col("_scale").is_not_null() & (pl.col("_scale") > 0))
    if r.is_empty():
        return pl.DataFrame()

    adj = r.with_columns(
        (pl.col("open") * pl.col("_scale")).alias("open"),
        (pl.col("high") * pl.col("_scale")).alias("high"),
        (pl.col("low") * pl.col("_scale")).alias("low"),
        (pl.col("close") * pl.col("_scale")).alias("close"),
    ).select(["symbol", "date", "open", "high", "low", "close", "volume", "amount"])

    out = compute_enriched(adj, factors=None)
    if out.is_empty():
        return pl.DataFrame()

    # compute_enriched 会把传入价当原始价存进 raw_*, 这里换回真实原始价
    truth = r.select(
        pl.col("symbol"), pl.col("date"),
        pl.col("open").alias("_ro"), pl.col("high").alias("_rh"),
        pl.col("low").alias("_rl"), pl.col("close").alias("_rc"),
    )
    out = out.join(truth, on=["symbol", "date"], how="left").with_columns(
        pl.col("_rc").alias("raw_close"),
        pl.col("_rh").alias("raw_high"),
        pl.col("_rl").alias("raw_low"),
    ).drop(["_ro", "_rh", "_rl", "_rc"])

    for col in NULL_COLS:
        if col not in out.columns:
            out = out.with_columns(pl.lit(None).alias(col))
    out = out.select([c for c in ENRICHED_STORAGE_COLS if c in out.columns])
    out = out.with_columns([pl.col(k).cast(t, strict=False) for k, t in CASTS.items()])
    return out.unique(subset=["symbol", "date"], keep="last").sort(["symbol", "date"])


def run(data_dir: Path, *, dry_run: bool) -> dict:
    if qdc_store.root() is None:
        raise SystemExit("未接入 QDC 历史库")

    con = duckdb.connect()
    con.execute("SET threads=6")
    factors = _load_factors(con)
    gaps = find_gaps(con, data_dir)
    if gaps.is_empty():
        print("没有缺口标的")
        return {"symbols": 0, "rows": 0}

    scales = build_scales(gaps, factors)
    dropped = gaps.height - scales.height
    print(f"缺口标的 {gaps.height} 只, 可锚定 {scales.height} 只" + (f", 缺因子 {dropped} 只" if dropped else ""))

    warn = scales.filter((pl.col("ratio") - 1).abs() > (WARN_RATIO - 1)).sort("ratio")
    print(f"既有复权存疑 (|偏差|>{WARN_RATIO - 1:.0%}) 的 {warn.height} 只:")
    for row in warn.iter_rows(named=True):
        print(f"  {row['symbol']}  anchor={row['anchor']}  local={row['actual']:.5f}"
              f"  qdc={row['qdc_ratio']:.5f}  倍差={row['ratio']:.3f}")

    daily_glob = (data_dir / "kline_daily" / "**" / "*.parquet").as_posix()
    symbols = scales["symbol"].to_list()

    if dry_run:
        n = con.sql(f"""
            SELECT count(*) FROM read_parquet('{daily_glob}')
            WHERE symbol IN ({', '.join(repr(s) for s in symbols)})
              AND date BETWEEN DATE '{START}' AND DATE '{END}'
        """).fetchone()[0]
        print(f"[dry-run] 预计补 {n:,} 行 / {len(symbols)} 只")
        return {"symbols": len(symbols), "rows": int(n)}

    staging = data_dir / STAGING
    if staging.exists():
        shutil.rmtree(staging)

    t0 = time.time()
    produced: list[pl.DataFrame] = []
    for i in range(0, len(symbols), BATCH):
        batch = symbols[i : i + BATCH]
        raw = con.sql(f"""
            SELECT symbol, date, open, high, low, close, volume, amount
            FROM read_parquet('{daily_glob}')
            WHERE symbol IN ({', '.join(repr(s) for s in batch)})
              AND date BETWEEN DATE '{START}' AND DATE '{END}'
        """).pl()
        if raw.is_empty():
            continue
        piece = process_batch(raw, scales, factors)
        if not piece.is_empty():
            produced.append(piece)
        print(f"  锚定 {i + len(batch)}/{len(symbols)}  {piece.height:,} 行  {time.time() - t0:.1f}s", flush=True)

    if not produced:
        print("没有产出")
        return {"symbols": len(symbols), "rows": 0}

    new = pl.concat(produced, how="diagonal_relaxed")
    print(f"新算 {new.height:,} 行 / {new['symbol'].n_unique()} 只 / {new['date'].n_unique()} 天")

    # ---- 按日合并写回: 只替换这几只票的行, 其余原样 ----
    backup = data_dir / BACKUP
    if backup.exists():
        shutil.rmtree(backup)
    backup.mkdir(parents=True)

    sym_set = set(new["symbol"].unique().to_list())
    days = new["date"].unique().sort().to_list()
    by_day = {d: new.filter(pl.col("date") == d) for d in days}

    touched = 0
    for day in days:
        target = data_dir / "kline_daily_enriched" / f"date={day}" / "part-hist-0.parquet"
        if not target.exists():
            print(f"  ! {day} 无既有分区, 跳过 (需先跑 qdc_enriched_import)")
            continue
        old = pl.read_parquet(target)
        keep = old.filter(~pl.col("symbol").is_in(sym_set))
        merged = pl.concat([keep, by_day[day]], how="diagonal_relaxed")
        merged = merged.unique(subset=["symbol", "date"], keep="last").sort("symbol")
        merged = merged.with_columns(
            [pl.col(k).cast(t, strict=False) for k, t in CASTS.items() if k in merged.columns]
        )

        rel = target.relative_to(data_dir / "kline_daily_enriched")
        bak = backup / "kline_daily_enriched" / rel
        bak.parent.mkdir(parents=True, exist_ok=True)
        if not bak.exists():
            shutil.copy2(target, bak)

        tmp = target.with_suffix(".tmp")
        merged.select([c for c in ENRICHED_STORAGE_COLS if c in merged.columns]).write_parquet(
            tmp, compression="zstd"
        )
        tmp.replace(target)
        touched += 1

    print(f"写回 {touched} 个分区 / 备份 {len(list(backup.rglob('*.parquet')))} 个文件 → {backup}")
    return {"symbols": len(sym_set), "rows": int(new.height), "partitions": touched}


def rollback(data_dir: Path) -> None:
    backup = data_dir / BACKUP
    if not backup.exists():
        print("没有备份, 无法回滚")
        return
    base = backup / "kline_daily_enriched"
    n = 0
    for f in base.rglob("part-hist-0.parquet"):
        rel = f.relative_to(base)
        dst = data_dir / "kline_daily_enriched" / rel
        dst.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(f, dst)
        n += 1
    print(f"已还原 {n} 个分区")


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
