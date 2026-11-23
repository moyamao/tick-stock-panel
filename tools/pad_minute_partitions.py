#!/usr/bin/env python3
"""给已有的 1 分钟分区补齐 14:58 / 14:59 空 bar，使每天对齐 240 根。

用法：
    python tools/pad_minute_partitions.py --dry-run          # 只看哪些分区需要补
    python tools/pad_minute_partitions.py --date 2026-11-19  # 补指定日期
    python tools/pad_minute_partitions.py --all              # 扫全部历史分区

安全措施：写入前记录文件 size/mtime，写入后 3 秒回读校验；若发现文件在
期间被别的进程改写，则改用"读最新 + 合并 + 重写"，避免覆盖对方的数据。
"""
from __future__ import annotations

import argparse
import sys
import time
from pathlib import Path

import polars as pl

sys.path.insert(0, str(Path(__file__).resolve().parent))
import minute_pad  # noqa: E402

ROOT = Path(__file__).resolve().parent.parent
MINUTE_DIR = ROOT / "data" / "kline_minute"


def _stat_note(df: pl.DataFrame) -> str:
    n = df["symbol"].n_unique()
    full = (df.group_by("symbol").len()["len"] == minute_pad.EXPECT_BARS).sum()
    return f"{full}/{n} 只达标 240 根"


def process(part: Path, dry_run: bool) -> tuple[int, int, str]:
    before = part.stat()
    df = pl.read_parquet(part)
    n_before = df.height

    miss = minute_pad.count_missing(df)
    if not miss:
        return n_before, n_before, f"已完整（{_stat_note(df)}）"

    padded = minute_pad.pad(df)
    n_after = padded.height
    if dry_run:
        return n_before, n_after, f"{_stat_note(df)} -> {_stat_note(padded)}（dry-run 未写）"

    # 写入前再确认文件没被改过
    now = part.stat()
    if (now.st_size, now.st_mtime) != (before.st_size, before.st_mtime):
        fresh = pl.read_parquet(part)
        padded = minute_pad.pad(fresh)
        print(f"  [warn] 读取期间文件被改动，已基于最新内容重算")

    padded.write_parquet(part, compression="zstd", compression_level=3)
    time.sleep(3)

    try:
        check = pl.read_parquet(part)
        got_syms = check["symbol"].n_unique()
        want_syms = padded["symbol"].n_unique()
        if got_syms < want_syms * 0.9:
            print(f"  [warn] 回读只 {got_syms} 只 / 预期 {want_syms} 只，疑似被并发覆盖")
            merged = minute_pad.pad(
                pl.concat([padded, check], how="vertical_relaxed")
                .unique(subset=["symbol", "datetime"], keep="last")
            )
            merged.write_parquet(part, compression="zstd", compression_level=3)
            n_after = merged.height
    except Exception as exc:  # noqa: BLE001
        print(f"  [warn] 回读失败: {exc}")

    return n_before, n_after, f"{_stat_note(padded)}（原本 {_stat_note(df)}）"


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--date", help="单个日期 YYYY-MM-DD")
    ap.add_argument("--all", action="store_true", help="扫描全部历史分区")
    ap.add_argument("--since", help="只处理该日期之后的分区")
    ap.add_argument("--dry-run", action="store_true")
    args = ap.parse_args()

    if not (args.date or args.all or args.since):
        ap.error("需要 --date / --all / --since 之一")

    parts = sorted(MINUTE_DIR.glob("date=*/part.parquet"))
    if args.date:
        parts = [p for p in parts if p.parent.name == f"date={args.date}"]
    elif args.since:
        parts = [p for p in parts if p.parent.name.replace("date=", "") >= args.since]

    if not parts:
        print("没有匹配的分区")
        return 0

    changed = 0
    for p in parts:
        d = p.parent.name.replace("date=", "")
        try:
            nb, na, note = process(p, args.dry_run)
        except Exception as exc:  # noqa: BLE001
            print(f"{d}  [fail] {exc}")
            continue
        if na != nb:
            changed += 1
            print(f"{d}  {nb:,} -> {na:,} 行  {note}")
        elif args.all or args.dry_run:
            print(f"{d}  {nb:,} 行  {note}")

    print(f"\n完成：扫描 {len(parts)} 个分区，{changed} 个被补齐")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
