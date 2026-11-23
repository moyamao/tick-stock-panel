#!/usr/bin/env python
"""股本变动后, 只重算受影响标的的 `turnover_rate` 列。

为什么单独做一个:
    换手率 = volume(手) × 10000 / 流通股本(股), 是 `daily + shares` 的纯函数,
    **与复权因子无关**。股本变动(送转/定增/解禁/债转股)之后, 需要更新的只有
    这一列。走 `enriched_rebuild_symbols.py` 全量重算会顺带重算复权价和全部
    递推指标, 既慢(几千个分区 × 全指标)又把「因子链是否完整」这个风险重新引进来
    —— 2026-11 就因为这个把 2011-2016 的前复权价打坏过一次。
    所以这里只做最小动作: 读出分区 → 替换 turnover_rate → 写回, 其余列原样。

口径 (必须与 pipeline 一致):
    1. 用「变动日 <= 交易日」的最新一条股本记录; 只有该标的完全没有股本记录时
       才回退 instruments 的 float_shares。
    2. `float_shares <= 0` 时 turnover_rate 写 None (不是 0)。
    当天行也走同一条规则 —— 2026-11 已把 pipeline 的 `date == today` 特判去掉,
    因为 instruments 是早间快照, 而东财的股本变动常到盘后才有, 会导致「送转上市
    / 解禁 / 定增上市」当天的换手率按变更前股本算。若确实要保留当天不动,
    加 `--skip-today`。

受影响范围:
    从 `data/_shares_sync_state.json` 取 `changed_symbols` 与 `min_changed_date`,
    只重写「date >= min_changed_date 且 date != today」的分区。新增股本记录的
    变动日通常是当天, 于是实际上只动 1 个分区左右。

用法:
    # 从 state 读(默认, 供定时任务调用)
    backend/.venv/bin/python tools/turnover_refresh.py --dry-run
    backend/.venv/bin/python tools/turnover_refresh.py

    # 手动指定标的与起点
    backend/.venv/bin/python tools/turnover_refresh.py --symbols 000001.SZ --since 2020-01-01
    backend/.venv/bin/python tools/turnover_refresh.py --symbols-file syms.txt

    # 全市场强制刷新(股本表整体重建后用)
    backend/.venv/bin/python tools/turnover_refresh.py --all
"""
from __future__ import annotations

import argparse
import json
import sys
import time
from datetime import date
from pathlib import Path

import polars as pl

_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(_ROOT / "backend"))

from app.indicators.pipeline import ENRICHED_STORAGE_COLS  # noqa: E402
from app.share_capital import (  # noqa: E402
    apply_historical_float_shares,
    load_share_history,
)
from app.market_time import cn_today  # noqa: E402

STATE = "_shares_sync_state.json"
MAX_PARTITIONS_WARN = 800   # 超过这个分区数, 提示改用全量重建
DRY_SCAN_MAX = 40           # dry-run 逐分区预演的上限 (超过只报范围, 不做全量扫描)


def _read(con, paths: list[Path], columns: list[str] | None = None) -> pl.DataFrame:
    """DuckDB 读多个 parquet, 数值列统一 CAST 成 DOUBLE (跨分区 dtype 不一致)。"""
    arr = "[" + ", ".join("'" + p.as_posix() + "'" for p in paths) + "]"
    if columns:
        sel = ", ".join(
            c if c in ("symbol", "date") else f"CAST({c} AS DOUBLE) AS {c}"
            for c in columns
        )
    else:
        sel = "*"
    return con.sql(f"SELECT {sel} FROM read_parquet({arr})").pl()


def _load_state(data_dir: Path) -> dict:
    p = data_dir / STATE
    if not p.exists():
        return {}
    try:
        return json.loads(p.read_text())
    except Exception:  # noqa: BLE001
        return {}


def _mark_consumed(data_dir: Path) -> None:
    p = data_dir / STATE
    st = _load_state(data_dir)
    if not st:
        return
    st["consumed"] = True
    st["consumed_at"] = time.strftime("%Y-%m-%d %H:%M:%S")
    p.write_text(json.dumps(st, ensure_ascii=False, indent=2))


def resolve_scope(
    data_dir: Path, *, symbols: list[str], since: str | None, all_syms: bool
) -> tuple[list[str], str | None]:
    """确定「哪些标的 / 从哪天起」需要重算。"""
    if all_syms:
        import duckdb

        con = duckdb.connect()
        syms = con.sql(
            f"SELECT DISTINCT symbol FROM read_parquet("
            f"'{(data_dir / 'kline_daily_enriched').as_posix()}/**/*.parquet') ORDER BY symbol"
        ).pl()["symbol"].to_list()
        return syms, since or "1990-01-01"

    if symbols:
        return symbols, since

    st = _load_state(data_dir)
    syms = st.get("changed_symbols") or []
    if not syms:
        return [], None
    return syms, since or st.get("min_changed_date")


def run(
    data_dir: Path,
    symbols: list[str],
    since: str | None,
    *,
    dry_run: bool,
    all_syms: bool = False,
    skip_today: bool = False,
) -> None:
    import duckdb

    enr = data_dir / "kline_daily_enriched"
    if not enr.is_dir():
        raise SystemExit(f"找不到 {enr}")

    symbols, since = resolve_scope(data_dir, symbols=symbols, since=since, all_syms=all_syms)
    if not symbols:
        print("无待重算标的 (state 里没有未消费的差异), 退出")
        return
    today = cn_today()
    since = since or "1990-01-01"
    print(f"待重算 {len(symbols):,} 只, date >= {since}"
          + (f", 跳过当天 {today}" if skip_today else f" (含当天 {today})"))

    shares = load_share_history(data_dir)
    if shares.is_empty():
        raise SystemExit("股本表为空 —— 先跑 tools/shares_history_sync.py")
    print(f"股本表 {shares.height:,} 行 / {shares['symbol'].n_unique():,} 只")

    con = duckdb.connect()
    con.execute("SET threads=6")

    # 只需要知道哪些 (symbol, date) 落在范围内 → 定位要重写的分区
    sym_in = ", ".join("'" + s.replace("'", "''") + "'" for s in symbols)
    today_filter = f" AND date != DATE '{today}'" if skip_today else ""
    hits = con.sql(f"""
        SELECT DISTINCT symbol, date FROM read_parquet('{(enr).as_posix()}/**/*.parquet')
        WHERE symbol IN ({sym_in})
          AND date >= DATE '{since}'{today_filter}
    """).pl()
    if hits.is_empty():
        print("范围内没有任何行 (股本变动日都在今天之后), 无需重算")
        if not dry_run:
            _mark_consumed(data_dir)
        return

    by_date: dict[str, list[str]] = {}
    for sym, dt in zip(hits["symbol"].to_list(), hits["date"].to_list()):
        by_date.setdefault(str(dt), []).append(sym)
    target_dates = sorted(by_date)
    n_cells = hits.height
    print(f"覆盖 {n_cells:,} 个 (symbol,date) 单元格, 涉及 {len(target_dates)} 个日期分区")
    if len(target_dates) > MAX_PARTITIONS_WARN:
        print(f"  ! 超过 {MAX_PARTITIONS_WARN} 个分区, 重写本身就要 "
              f"{len(target_dates)*0.045:.0f}s; 若整体口径已变, 建议直接跑 "
              f"tools/enriched_rebuild_symbols.py")
    if dry_run:
        # 逐分区算出「值真正会变」的行数再报, 而不是把覆盖范围当成待改量:
        # 范围里的绝大多数行算出来的值和已落盘的完全相同 (股本没变), 只有
        # 股本在当天发生变动的少数标的才有差异。分区太多时退化为只报范围。
        if len(target_dates) > DRY_SCAN_MAX:
            print(f"[dry-run] 分区范围 {target_dates[0]} ~ {target_dates[-1]} "
                  f"({len(target_dates)} 个 > {DRY_SCAN_MAX}), 不做逐分区差异预演")
            return
        print(f"[dry-run] 预演 {len(target_dates)} 个分区 "
              f"({target_dates[0]} ~ {target_dates[-1]}), 不写盘")

    # 当前流通股本 (当天分支要用, 这里只为 join 提供兜底列)
    inst = con.sql(
        f"SELECT symbol, CAST(float_shares AS DOUBLE) AS float_shares "
        f"FROM read_parquet('{(data_dir / 'instruments').as_posix()}/*.parquet')"
    ).pl().unique(subset=["symbol"], keep="last")

    store_cols = list(ENRICHED_STORAGE_COLS)
    changed_rows = 0
    touched = 0
    t0 = time.time()
    for i, d in enumerate(target_dates, 1):
        part_dir = enr / f"date={d}"
        files = sorted(part_dir.glob("*.parquet"))
        if not files:
            print(f"  ! {d} 分区不存在, 跳过")
            continue
        df = _read(con, files)
        if df.is_empty():
            continue

        batch = sorted(set(by_date[d]))
        aff = (
            df.filter(pl.col("symbol").is_in(batch))
            .select(["symbol", "date", "volume"])
            .join(inst, on="symbol", how="left")
        )
        if aff.is_empty():
            continue
        aff = apply_historical_float_shares(aff, shares, today=today)
        aff = aff.with_columns(
            pl.when(pl.col("float_shares") > 0)
              .then(pl.col("volume") * 10000.0 / pl.col("float_shares"))
              .otherwise(None)
              .cast(pl.Float64)
              .alias("turnover_rate")
        ).select(["symbol", "date", "turnover_rate"]).with_columns(
            pl.lit(True).alias("_hit")
        )

        merged = df.join(aff, on=["symbol", "date"], how="left")
        merged = merged.with_columns(
            pl.when(pl.col("_hit").fill_null(False))
              .then(pl.col("turnover_rate_right"))
              .otherwise(pl.col("turnover_rate"))
              .cast(pl.Float64)
              .alias("turnover_rate")
        ).drop(["_hit", "turnover_rate_right"])

        diff = (
            merged.select(["symbol", "date", "turnover_rate"])
            .join(df.select(["symbol", "date", "turnover_rate"]),
                  on=["symbol", "date"], how="inner", suffix="_old")
            .filter(
                (pl.col("turnover_rate") - pl.col("turnover_rate_old")).abs()
                > pl.col("turnover_rate_old").abs().fill_null(0) * 1e-9 + 1e-12
            )
        )
        if diff.is_empty():
            continue

        changed_rows += diff.height
        touched += 1
        if dry_run:
            continue

        out = files[0]
        merged = merged.select([c for c in store_cols if c in merged.columns])
        tmp = out.with_suffix(".tmp")
        merged.write_parquet(tmp, compression="zstd")
        tmp.replace(out)
        if i % 100 == 0:
            print(f"  {i}/{len(target_dates)} 分区  {time.time()-t0:.0f}s", flush=True)

    print(f"{'[dry-run] 将' if dry_run else ''}重写 {touched} 个分区, "
          f"{'将' if dry_run else ''}更新 {changed_rows:,} 行, 耗时 {time.time()-t0:.1f}s")
    if not dry_run:
        _mark_consumed(data_dir)


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--data-dir", default=str(_ROOT / "data"))
    ap.add_argument("--symbols", nargs="*")
    ap.add_argument("--symbols-file")
    ap.add_argument("--since", default=None, help="只重算该日期之后 (含) 的行")
    ap.add_argument("--all", dest="all_syms", action="store_true", help="全市场")
    ap.add_argument("--skip-today", action="store_true", help="不碰当天分区")
    ap.add_argument("--dry-run", action="store_true")
    args = ap.parse_args()

    syms = list(args.symbols or [])
    if args.symbols_file:
        p = Path(args.symbols_file)
        syms += [x.strip() for x in p.read_text().split() if x.strip()]
    run(Path(args.data_dir), syms, args.since, dry_run=args.dry_run,
        all_syms=args.all_syms, skip_today=args.skip_today)


if __name__ == "__main__":
    main()
