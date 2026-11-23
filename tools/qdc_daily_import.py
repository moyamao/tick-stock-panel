#!/usr/bin/env python
"""把 QDC 历史库中本地缺失的日线补进 data/kline_daily 的分区目录。

为什么是物理补齐而不是视图 union:
    `refresh_view()` 用固定的单-glob SQL 重建视图 (SELECT * FROM read_parquet(glob)),
    任何自定义 union 视图都会在下一次盘后管道/清库刷新时被覆盖回单 glob。
    把历史分区真正写进 data/kline_daily/**, 现有读取链路 (视图 / 图表 / 筛选 /
    回测 / enriched join) 一行不用改就拿到 15 年。

写入策略 (只增不改):
    目标文件固定为 date=YYYY-MM-DD/part-hist-*.parquet, 绝不触碰既有的
    part-merged-*.parquet; 同一天如果已存在 part-hist-*.parquet 则整批跳过 → 幂等可重跑。
    (一天可能有多个 part-hist 文件: DuckDB 分区写出会按线程拆文件)
    覆盖范围含两段:
      1. 本地完全缺失的早期日期 (2011-01-04 ~ 2016-11-18), 生成新分区;
      2. 已存在日期里本地缺的标的 (主要是已退市股, 本地 instruments 里没有),
         追加 sidecar 文件到既有分区。

用法:
    backend/.venv/bin/python tools/qdc_daily_import.py --dry-run
    backend/.venv/bin/python tools/qdc_daily_import.py
    backend/.venv/bin/python tools/qdc_daily_import.py --rollback   # 删除全部 part-hist-*.parquet

注意 (重要):
    补齐只覆盖 kline_daily, **enriched 仍是 2016-11-21 起**。前端日K 读的是 enriched
    (kline_daily_enriched), 所以图表看 2016-11 之前仍会走 daily_bootstrap 从网络源拉取,
    那条路径算出的前复权依赖当天能拿到的复权因子, 因子缺失时退化为不复权 (adj_ratio=1.0),
    与 2016 之后的 0.7374 口径不一致, 且会往同一分区再写一个 part.parquet 造成重复。

    查完历史后如果 kline_daily 出现 (symbol,date) 重复:
        python tools/qdc_daily_import.py --dedupe
    它只删除 date<2016-11-21 分区里"同时存在 part-hist-*"的 part.parquet (外部源重复行)。
"""
from __future__ import annotations

import argparse
import shutil
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "backend"))

import duckdb  # noqa: E402

from app import qdc_store  # noqa: E402

STAGING = "_hist_import"


def _local_glob() -> str:
    return (qdc_store._PROJECT_ROOT / "data" / "kline_daily" / "**" / "*.parquet").as_posix()


def _missing_sql() -> str:
    """QDC 中本地没有的 (symbol, date), 口径已对齐 (不复权 / 手)。"""
    return f"""
        WITH l AS (SELECT symbol, date FROM read_parquet('{_local_glob()}'))
        SELECT q.symbol, q.date, q.open, q.high, q.low, q.close, q.volume, q.amount
        FROM ({qdc_store.daily_select()}) q
        ANTI JOIN l USING (symbol, date)
    """


def dedupe(data_dir: Path, cutoff: str = "2016-11-21") -> int:
    """删掉历史分区里由 daily_bootstrap 从网络源写入的重复 part.parquet。"""
    from datetime import date as _date

    cut = _date.fromisoformat(cutoff)
    removed = 0
    for d in (data_dir / "kline_daily").iterdir():
        if not d.is_dir() or not d.name.startswith("date="):
            continue
        try:
            day = _date.fromisoformat(d.name[5:])
        except ValueError:
            continue
        if day >= cut:
            continue
        other = d / "part.parquet"
        if other.exists() and any(d.glob("part-hist-*.parquet")):
            other.unlink()
            removed += 1
    print(f"已删除 {removed} 个重复 part.parquet")
    return removed


def rollback(data_dir: Path) -> int:
    removed = 0
    for p in (data_dir / "kline_daily").rglob(f"part-hist-*.parquet"):
        p.unlink()
        removed += 1
    for d in (data_dir / "kline_daily").glob("date=*"):
        if d.is_dir() and not any(d.iterdir()):
            d.rmdir()
    print(f"已删除 {removed} 个 part-hist 文件")
    return removed


def run(data_dir: Path, *, dry_run: bool) -> dict:
    if qdc_store.root() is None:
        raise SystemExit("未接入 QDC 历史库 (QDC_DATA_ROOT 未配置或目录不存在)")

    con = duckdb.connect()
    con.execute("SET threads=6")
    con.execute("SET preserve_insertion_order=false")

    t0 = time.time()
    stat = con.sql(f"""
        SELECT count(*) n, count(DISTINCT symbol) syms, count(DISTINCT date) n_days,
               min(date) d_from, max(date) d_to
        FROM ({_missing_sql()})
    """).df().iloc[0]
    print(
        f"缺口: {stat.n:,} 行 / {stat.syms} 只 / {stat.n_days} 天 "
        f"({stat.d_from} ~ {stat.d_to})  统计耗时 {time.time() - t0:.1f}s"
    )

    # 已经写过的日期整批跳过, 保证幂等
    done = {
        p.parent.name.removeprefix("date=")
        for p in (data_dir / "kline_daily").rglob("part-hist-*.parquet")
    }
    if done:
        print(f"已有 {len(done)} 天带 part-hist 文件, 跳过这些日期")

    where = f"WHERE CAST(date AS VARCHAR) NOT IN ({', '.join(chr(39) + d + chr(39) for d in sorted(done))})" if done else ""
    todo = con.sql(f"SELECT count(*) FROM ({_missing_sql()}) {where}").fetchone()[0]
    print(f"待写入: {todo:,} 行")
    if dry_run or todo == 0:
        return {"missing": int(stat.n), "written": 0, "skipped": len(done)}

    staging = data_dir / STAGING
    if staging.exists():
        shutil.rmtree(staging)
    staging.mkdir(parents=True)

    t0 = time.time()
    con.execute(f"""
        COPY (
            SELECT * FROM ({_missing_sql()}) {where}
        ) TO '{staging.as_posix()}'
        (FORMAT PARQUET, PARTITION_BY (date), OVERWRITE_OR_IGNORE true,
         COMPRESSION ZSTD, ROW_GROUP_SIZE 122880)
    """)
    print(f"DuckDB 写出 {time.time() - t0:.1f}s")

    moved = 0
    for part in sorted(staging.glob("date=*")):
        day = part.name
        # DuckDB 并行写出会把同一天拆成多个文件, 必须全部搬走 —— 只取第一个会丢数据
        src_files = sorted(part.glob("*.parquet"))
        if not src_files:
            continue
        target_dir = data_dir / "kline_daily" / day
        if any(target_dir.glob("part-hist-*.parquet")):
            shutil.rmtree(part)
            continue
        target_dir.mkdir(parents=True, exist_ok=True)
        for idx, src in enumerate(src_files):
            shutil.move(str(src), str(target_dir / f"part-hist-{idx}.parquet"))
        shutil.rmtree(part)
        moved += 1
    shutil.rmtree(staging, ignore_errors=True)

    print(f"归位 {moved} 个分区, 总耗时 {time.time() - t0:.1f}s")
    return {"missing": int(stat.n), "written": int(todo), "partitions": moved, "skipped": len(done)}


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--data-dir", default=str(qdc_store._PROJECT_ROOT / "data"))
    ap.add_argument("--dry-run", action="store_true")
    ap.add_argument("--rollback", action="store_true")
    ap.add_argument("--dedupe", action="store_true", help="清理历史分区里外部源写入的重复 part.parquet")
    args = ap.parse_args()
    data_dir = Path(args.data_dir)
    if args.dedupe:
        dedupe(data_dir)
        return
    if args.rollback:
        rollback(data_dir)
        return
    run(data_dir, dry_run=args.dry_run)


if __name__ == "__main__":
    main()
