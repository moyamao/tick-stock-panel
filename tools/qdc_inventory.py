#!/usr/bin/env python
"""QDC 全周期历史库盘点 + 与本地库对账。

用法:
    backend/.venv/bin/python tools/qdc_inventory.py             # 盘点各周期
    backend/.venv/bin/python tools/qdc_inventory.py --recon     # 加做与 data/kline_daily 的重叠期对账
    backend/.venv/bin/python tools/qdc_inventory.py --minute    # 加做分钟 vs 日线的量额自洽抽查

设计: 全部用 DuckDB 直读 parquet, 不落任何中间文件; 对账只比同一 (symbol, date)
的收盘价与成交量, 用来验证「上游 股/元 + 不复权」与「本地 手/元 + 不复权」是否同口径。
"""
from __future__ import annotations

import argparse
import sys
from pathlib import Path

import duckdb

PROJECT_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(PROJECT_ROOT / "backend"))

from app import qdc_store  # noqa: E402

LOCAL = PROJECT_ROOT / "data"


def human(n: float) -> str:
    for unit in ("", "K", "M", "B"):
        if abs(n) < 1000:
            return f"{n:,.1f}{unit}" if unit else f"{n:,.0f}"
        n /= 1000
    return f"{n:,.1f}T"


def gb(n: float) -> str:
    return f"{n / 1024 ** 3:.2f} GB"


def overview(con) -> None:
    print("=" * 78)
    print("一、规模")
    print("=" * 78)
    daily = con.execute(
        f"""SELECT count(*) n_rows, count(DISTINCT symbol) syms,
                   min(date) d_from, max(date) d_to
            FROM ({qdc_store.daily_select()})"""
    ).pl().row(0, named=True)
    print(f"日线      {human(daily['n_rows'])} 行   {daily['syms']} 只   {daily['d_from']} ~ {daily['d_to']}")

    total_rows, total_bytes = 0, 0
    for key, dirname in qdc_store.FREQ_DIRS.items():
        files = sorted((qdc_store.root() / dirname).glob("*.parquet"))
        size = sum(f.stat().st_size for f in files)
        rows = con.execute(
            f"SELECT count(*) FROM read_parquet('{(qdc_store.root() / dirname / '*.parquet').as_posix()}')"
        ).fetchone()[0] if files else 0
        total_rows += rows
        total_bytes += size
        print(f"{dirname:<6}{key:>4}  {human(rows):>10} 行   {len(files):>2} 个文件   {gb(size):>9}")
    adj = con.execute(f"SELECT count(*) n_rows, count(DISTINCT symbol) syms FROM ({qdc_store.adj_select()})").pl().row(0, named=True)
    print(f"复权因子      {human(adj['n_rows'])} 行   {adj['syms']} 只")
    print(f"合计      {human(total_rows)} 行   {gb(total_bytes)}")


def delisted(con) -> None:
    print()
    print("=" * 78)
    print("二、退市 / 新股 (回测无幸存者偏差的关键)")
    print("=" * 78)
    df = con.execute(
        f"""WITH d AS (SELECT symbol, max(date) mx, min(date) mn, count(*) n FROM ({qdc_store.daily_select()}) GROUP BY 1)
            SELECT CASE WHEN mx < DATE '2026-09-01' THEN '已退市/长期停牌' ELSE '仍在交易' END AS bucket,
                   count(*) syms, min(mn) earliest_listing
            FROM d GROUP BY 1 ORDER BY 2 DESC"""
    ).pl()
    for row in df.iter_rows(named=True):
        print(f"{row['bucket']:<16} {row['syms']:>5} 只   最早上市 {row['earliest_listing']}")


def recon(con) -> None:
    print()
    print("=" * 78)
    print("三、与本地 data/kline_daily 重叠期对账 (收盘价 / 成交量)")
    print("=" * 78)
    local_glob = (LOCAL / "kline_daily" / "**" / "*.parquet").as_posix()
    local = con.execute(
        f"""SELECT symbol, date, close AS l_close, CAST(volume AS DOUBLE) AS l_vol
            FROM read_parquet('{local_glob}', union_by_name=true)"""
    ).pl()
    if local.is_empty():
        print("本地无日线, 跳过")
        return
    print(f"本地日线 {human(local.height)} 行, {local['date'].min()} ~ {local['date'].max()}")
    con.register("local_daily", local)
    row = con.execute(
        f"""WITH q AS (SELECT symbol, date, close AS q_close, CAST(volume AS DOUBLE) AS q_vol FROM ({qdc_store.daily_select()}))
            SELECT count(*) AS both_rows,
                   sum(CASE WHEN abs(q_close - l_close) < 0.005 THEN 1 ELSE 0 END) AS close_equal,
                   quantile_cont(abs(q_close - l_close), 0.5) AS close_p50,
                   quantile_cont(abs(q_close - l_close), 0.95) AS close_p95,
                   sum(CASE WHEN abs(q_vol - l_vol) <= greatest(100, l_vol * 0.005) THEN 1 ELSE 0 END) AS vol_equal,
                   quantile_cont(abs(q_vol - l_vol) / nullif(l_vol, 0), 0.95) AS vol_p95_rel
            FROM q JOIN local_daily l USING (symbol, date)"""
    ).pl().row(0, named=True)
    n = row["both_rows"] or 1
    print(f"重叠行数   {human(row['both_rows'])}")
    print(f"收盘价一致 (<0.005 元)  {row['close_equal'] / n:6.2%}   |差| p50={row['close_p50']:.4f} p95={row['close_p95']:.4f}")
    print(f"成交量一致 (≤max(100手,0.5%))  {row['vol_equal'] / n:6.2%}   |相对差| p95={row['vol_p95_rel'] or 0:.2%}")
    if row["close_equal"] / n < 0.98:
        print("⚠ 收盘价一致率偏低, 检查是否混入复权价或不同交易场所")
    if row["vol_equal"] / n < 0.95:
        print("⚠ 成交量一致率偏低, 检查单位 (股/手) 与是否含大宗/竞价")


def minute_checks(con, samples: list[str] | None = None) -> None:
    print()
    print("=" * 78)
    print("四、分钟线自洽: 每日根数 + 分钟量额合计 vs 日线")
    print("=" * 78)
    samples = samples or ["000001.SZ", "600000.SH", "300750.SZ", "688981.SH", "920873.BJ"]
    for sym in samples:
        qsym = qdc_store.to_qdc_symbol(sym)
        bar = con.execute(
            f"""SELECT count(*) n_bars, count(DISTINCT CAST(epoch_ms(ts)+INTERVAL 8 HOUR AS DATE)) n_days
                FROM read_parquet('{(qdc_store.root() / '1分钟' / '2025.parquet').as_posix()}')
                WHERE symbol = ? AND epoch_ms(ts)+INTERVAL 8 HOUR >= TIMESTAMP '2025-01-01'""",
            [qsym],
        ).pl().row(0, named=True)
        d = con.execute(
            f"""SELECT sum(volume) vol, sum(amount) amt, count(*) n
                FROM read_parquet('{(qdc_store.root() / '日线' / '2025.parquet').as_posix()}') WHERE symbol = ?""",
            [qsym],
        ).pl().row(0, named=True)
        m = con.execute(
            f"""SELECT sum(volume) vol, sum(amount) amt
                FROM read_parquet('{(qdc_store.root() / '1分钟' / '2025.parquet').as_posix()}') WHERE symbol = ?""",
            [qsym],
        ).pl().row(0, named=True)
        if not d["n"]:
            print(f"{sym:<12} 无 2025 日线, 跳过")
            continue
        vol_gap = abs((m["vol"] or 0) - (d["vol"] or 0)) / max(d["vol"] or 1, 1)
        amt_gap = abs((m["amt"] or 0) - (d["amt"] or 0)) / max(d["amt"] or 1, 1)
        print(
            f"{sym:<12} 1分钟 {bar['n_bars']:>6} 根 / {bar['n_days']:>3} 天 = {bar['n_bars'] / max(bar['n_days'], 1):.1f} 根·天"
            f"   量差 {vol_gap:.4%}  额差 {amt_gap:.4%}"
        )


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--recon", action="store_true", help="与本地 kline_daily 对账")
    ap.add_argument("--minute", action="store_true", help="分钟线自洽抽查")
    args = ap.parse_args()

    if not qdc_store.available():
        print("未接入: 设置 QDC_DATA_ROOT 或 backend/.env 的 qdc_data_root")
        raise SystemExit(1)
    print(f"数据目录: {qdc_store.root()}")
    con = duckdb.connect()
    con.execute("SET threads=6")
    overview(con)
    delisted(con)
    if args.recon:
        recon(con)
    if args.minute:
        minute_checks(con)


if __name__ == "__main__":
    main()
