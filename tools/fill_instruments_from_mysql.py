"""用 MySQL stock_master_cn 重建股票维表 data/instruments/instruments.parquet。

背景：instrument_sync 每天 9:10 全量拉 tickflow get_instruments(SH/SZ/BJ)，
任一交易所返回 503 时该所标的**整行丢失**，且当天结果会整表覆盖旧文件，
导致深市/北交所 3000+ 只标的从维表里消失、前端只显示代码没有名称。

本工具把 MySQL 的 stock_code/stock_name 作为权威名称源，与现有维表并集重建：
  - 名称/代码/交易所/上市日  ← MySQL
  - 总股本/流通股本/最小变动价位/涨跌停 ← 原维表（tickflow 拉的，MySQL 没有）
  - 已退市但原维表存在的标的保留原名，不丢历史

用法：
    cd backend && .venv/bin/python ../tools/fill_instruments_from_mysql.py [--dry-run]
"""
from __future__ import annotations

import argparse
import os
import subprocess
import sys
from datetime import date
from pathlib import Path

import polars as pl

ROOT = Path(__file__).resolve().parent.parent
DATA_DIR = ROOT / "data"
INST_PATH = DATA_DIR / "instruments" / "instruments.parquet"

_QUERY = """
SELECT stock_code, stock_name, exchange, list_date
FROM stock_master_cn
WHERE exchange IS NOT NULL
  AND stock_name IS NOT NULL AND stock_name <> ''
"""


def _read_env_mysql() -> dict[str, str]:
    """从项目根 .env 的 [mysql] 段读取连接信息。"""
    env_path = ROOT / ".env"
    cfg: dict[str, str] = {}
    in_section = False
    for raw in env_path.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if not line or line.startswith("#"):
            continue
        if line.startswith("[") and line.endswith("]"):
            in_section = line[1:-1].strip().lower() == "mysql"
            continue
        if in_section and "=" in line:
            k, v = line.split("=", 1)
            cfg[k.strip()] = v.strip()
    missing = {"host", "port", "user", "pass", "db"} - cfg.keys()
    if missing:
        raise SystemExit(f".env [mysql] 缺少字段: {sorted(missing)}")
    return cfg


def fetch_mysql_instruments(cfg: dict[str, str]) -> pl.DataFrame:
    env = dict(os.environ, MYSQL_PWD=cfg["pass"])
    proc = subprocess.run(
        [
            "mysql", "-h", cfg["host"], "-P", cfg["port"],
            "-u", cfg["user"], "-D", cfg["db"],
            "--batch", "--raw", "-e", _QUERY,
        ],
        env=env, capture_output=True, text=True, timeout=180,
    )
    if proc.returncode != 0:
        raise SystemExit(f"MySQL 查询失败: {proc.stderr.strip()[:400]}")
    lines = proc.stdout.strip().split("\n")
    if len(lines) < 2:
        raise SystemExit("MySQL 返回空结果，终止以免把维表清空")
    rows = [ln.split("\t") for ln in lines[1:]]

    def _s(v: str) -> str | None:
        v = v.strip()
        return None if v in ("", "NULL", "\\N") else v

    ex_map = {"SSE": "SH", "SZSE": "SZ", "BSE": "BJ"}
    recs = []
    for r in rows:
        code, name, ex, list_date = (r + [""] * 4)[:4]
        code, name, ex = _s(code), _s(name), _s(ex)
        if not code or not name or ex not in ex_map:
            continue
        # stock_master_cn 里存在 stock_code='nan' 的脏行，必须是 6 位数字才算标的
        if len(code) != 6 or not code.isdigit():
            continue
        recs.append({
            "symbol": f"{code}.{ex_map[ex]}",
            "name": name,
            "code": code,
            "exchange": ex_map[ex],
            "listing_date": _s(list_date),
        })
    if not recs:
        raise SystemExit("MySQL 无有效记录")
    return pl.DataFrame(recs)


def rebuild(mysql_df: pl.DataFrame, existing: pl.DataFrame) -> pl.DataFrame:
    """以 MySQL 为名称主干，并集原维表，保留股本等仅 tickflow 有的字段。"""
    keep_cols = [
        c for c in
        ("symbol", "name", "total_shares", "float_shares", "tick_size", "limit_up", "limit_down")
        if c in existing.columns
    ]
    old = existing.select(keep_cols).filter(
        pl.col("symbol").str.slice(0, 6).str.contains(r"^[0-9]{6}$")
    ).rename({"name": "name_old"})

    out = mysql_df.join(old, on="symbol", how="full", coalesce=True)

    # MySQL 没有的标的（已退市、新股）沿用原名，不让它变成无名称行
    out = out.with_columns(
        pl.coalesce(pl.col("name"), pl.col("name_old")).alias("name")
    ).drop("name_old")

    # 交易所与代码可由 symbol 后缀/前缀唯一确定，补齐 MySQL 未收录的标的
    out = out.with_columns(
        pl.coalesce(
            pl.col("exchange"),
            pl.col("symbol").str.split(".").list.last(),
        ).alias("exchange"),
        pl.coalesce(
            pl.col("code"),
            pl.col("symbol").str.split(".").list.first(),
        ).alias("code"),
    )

    out = out.with_columns(
        pl.lit("CN").alias("region"),
        pl.lit("stock").alias("type"),
    )
    if "listing_date" in out.columns:
        out = out.with_columns(
            pl.col("listing_date")
            .cast(pl.Utf8)
            .str.slice(0, 10)
            .str.strptime(pl.Date, "%Y-%m-%d", strict=False)
            .alias("listing_date")
        )
    return out.with_columns(pl.lit(date.today()).alias("as_of"))


def _latest_live_symbols() -> list[str]:
    """扫最新日线分区，拿到本地实际在跑的标的。"""
    parts = sorted((DATA_DIR / "kline_daily").glob("date=*"))
    if not parts:
        return []
    return (
        pl.read_parquet(parts[-1] / "*.parquet", columns=["symbol"])["symbol"]
        .unique().sort().to_list()
    )


def fetch_names_from_eastmoney(symbols: list[str], *, batch: int = 80) -> dict[str, str]:
    """东财批量查名称。MySQL 维表更新有滞后，新股只能靠行情接口补。"""
    import json
    import urllib.request

    out: dict[str, str] = {}
    for i in range(0, len(symbols), batch):
        chunk = symbols[i:i + batch]
        # 东财 secid: 上交所前缀 1，深市/北交所前缀 0
        secids = ",".join(
            ("1." if s.endswith(".SH") else "0.") + s.split(".")[0] for s in chunk
        )
        url = (
            "https://push2.eastmoney.com/api/qt/ulist.np/get"
            f"?secids={secids}&fields=f12,f14"
        )
        req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"})
        try:
            payload = json.loads(urllib.request.urlopen(req, timeout=30).read())
        except Exception as e:  # noqa: BLE001
            print(f"  [warn] 东财批次 {i} 失败: {e}")
            continue
        for item in (payload.get("data") or {}).get("diff") or []:
            code, name = str(item.get("f12") or ""), str(item.get("f14") or "")
            if code and name and name != "-":
                out[code] = name
    return out


def append_missing(
    df: pl.DataFrame, live: list[str], *, use_eastmoney: bool = True
) -> pl.DataFrame:
    """把本地有数据、但 MySQL 与旧维表都没有的标的追加进来。"""
    known = set(df["symbol"].to_list())
    missing = [s for s in live if s not in known]
    if not missing:
        print("  无缺失标的")
        return df

    print(f"  维表外标的: {len(missing)} 只")
    name_by_code: dict[str, str] = {}
    if use_eastmoney:
        name_by_code = fetch_names_from_eastmoney(missing)
        print(f"  东财补到名称: {len(name_by_code)} / {len(missing)}")

    recs = []
    for sym in missing:
        code, ex = sym.split(".")
        name = name_by_code.get(code)
        if not name:
            continue
        recs.append({
            "symbol": sym, "name": name, "code": code,
            "exchange": ex, "region": "CN", "type": "stock",
        })
    if not recs:
        return df

    add = pl.DataFrame(recs)
    out = pl.concat([df, add], how="diagonal_relaxed")
    print(f"  追加 {add.height} 只: {add['name'].head(5).to_list()}")
    return out


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--dry-run", action="store_true", help="只统计不写文件")
    ap.add_argument("--no-eastmoney", action="store_true", help="不调东财补新股")
    args = ap.parse_args()

    if not INST_PATH.exists():
        raise SystemExit(f"维表不存在: {INST_PATH}")

    existing = pl.read_parquet(INST_PATH)
    print(f"现有维表: {existing.height} 行, exchange={existing['exchange'].unique().to_list()}")

    mysql_df = fetch_mysql_instruments(_read_env_mysql())
    print(f"MySQL: {mysql_df.height} 行, exchange={mysql_df['exchange'].unique().sort().to_list()}")

    out = rebuild(mysql_df, existing)

    live = _latest_live_symbols()
    if live:
        print(f"本地在跑标的: {len(live)} 只")
        out = append_missing(out, live, use_eastmoney=not args.no_eastmoney)

    named = out.filter(pl.col("name").is_not_null() & (pl.col("name") != "")).height
    print(f"重建后: {out.height} 行, 有名称 {named} 行, 无名称 {out.height - named} 行")
    print(f"  exchange 分布: {out.group_by('exchange').len().sort('exchange').to_dicts()}")

    if live:
        covered = set(out["symbol"].to_list()) & set(live)
        print(f"  本地标的覆盖: {len(covered)} / {len(live)} = {len(covered)/len(live)*100:.2f}%")

    added = set(out["symbol"].to_list()) - set(existing["symbol"].to_list())
    print(f"  新增标的: {len(added)} 只 (样例 {sorted(added)[:5]})")

    if args.dry_run:
        print("\n[dry-run] 未写文件")
        return 0

    from app.services.fs_utils import atomic_write_parquet
    atomic_write_parquet(out, INST_PATH)
    print(f"\n已写入: {INST_PATH}")
    return 0


if __name__ == "__main__":
    sys.path.insert(0, str(ROOT / "backend"))
    raise SystemExit(main())
