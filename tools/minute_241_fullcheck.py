#!/usr/bin/env python3
"""全量校验 kline_minute 是否已是 241 根/日且含独立 09:30 竞价根。

一次性巡检脚本（2026-11-20 241 根改造的验收用）:
  * 逐日聚合 count(*)/count(distinct symbol), 必须恰好 241.0
  * 09:30 根数必须等于当日标的数（不能有股票缺竞价根）
  * 首根 09:30、末根 15:00

用法: backend/.venv/bin/python tools/minute_241_fullcheck.py
"""
from __future__ import annotations

import json
from pathlib import Path

import duckdb

ROOT = Path(__file__).resolve().parents[1]
PARQUET = (ROOT / "data" / "kline_minute" / "date=*" / "*.parquet").as_posix()


def main() -> int:
    con = duckdb.connect()
    con.execute("SET threads TO 6")
    con.execute("SET memory_limit='8GB'")
    q = f"""
    WITH t AS (
      SELECT CAST(datetime AS DATE) AS d, symbol,
             strftime(datetime,'%H:%M') AS hm
      FROM read_parquet('{PARQUET}')
    )
    SELECT d, count(DISTINCT symbol) AS syms, count(*) AS bars,
           round(count(*)*1.0/count(DISTINCT symbol), 3) AS bps,
           count(*) FILTER (WHERE hm='09:30') AS n0930,
           min(hm) AS first_hm, max(hm) AS last_hm
    FROM t GROUP BY d ORDER BY d
    """
    rows = con.execute(q).fetchall()
    bad = [
        {"date": str(d), "syms": s, "bars": b, "bars_per_sym": p,
         "n_0930": n, "first": f, "last": l}
        for d, s, b, p, n, f, l in rows
        if p != 241.0 or n != s or f != "09:30" or l != "15:00"
    ]
    print(f"总天数 {len(rows)}")
    print(f"异常天数 {len(bad)}")
    for x in bad[:40]:
        print("  ", x)
    (ROOT / "data" / "logs" / "minute_241_fullcheck.json").write_text(
        json.dumps({"days": len(rows), "bad": bad}, ensure_ascii=False, indent=1),
        encoding="utf-8",
    )
    return 0 if not bad else 1


if __name__ == "__main__":
    raise SystemExit(main())
