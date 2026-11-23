#!/usr/bin/env python
"""抓取 A 股「股本变动」历史, 落成 `data/financials/shares/part.parquet`。

为什么需要:
    `data/financials/shares/` 一直是空目录 → `load_share_history()` 返回空 →
    `compute_all` 里 `apply_historical_float_shares` 无效 → `turnover_rate` 全历史
    都用 instruments 的**当前**流通股本回推。对做过送转的票, 早年换手率被系统性
    低估几十倍 (本库最大累积送转倍数 16.8x), 直接影响「换手率 > N%」类选股。

数据源:
    东方财富 F10 股本变动 (RPT_F10_EH_EQUITY)。选它是因为它是唯一同时给出
    **变动日期 + 总股本 + 流通股** 三项的免费源:
        LISTING_DATE      变动日 (股份实际生效日, 优先)
        END_DATE          变动截止报告期 (LISTING_DATE 缺失时兜底)
        TOTAL_SHARES      总股本
        UNLIMITED_SHARES  无限售条件流通股 (= 流通股本, 与 instruments.float_shares 同口径)
        LISTED_A_SHARES   流通 A 股 (UNLIMITED_SHARES 缺失时兜底)
        CHANGE_REASON     变动原因 (送转/定增/债转股/解禁/期权行权…, 仅供核对)

    扶摇(同花顺)侧已确认没有股本接口: financial 五表里 balance_sheet 只有 15 个
    字段、不含股本, indicators 只有增长/盈利/偿债比率。TickFlow SDK 有
    `financials.shares` 但当前 Key 无「公司财务数据查询权限」。

口径要点 (踩过就想不起来的坑):
    - **不写 `announce_date` 列**。`share_capital.apply_historical_float_shares`
      一旦发现该列, 会把可用日期改成公告日 —— 而股本是在**变动日**生效的,
      公告日通常更早/更晚, 用错会产生台阶。这里把变动日写进 `period_end`,
      该函数在无 announce_date 时正好拿 period_end 当可用日期。
    - 额外的 notice_date / total_shares / change_reason 只是留档, 不参与计算。

增量语义 (为每日定时任务服务):
    写盘前先与旧表做 diff。**无差异则不写盘** —— 否则 part.parquet 的 mtime
    每天都变, 下游无法判断要不要重算 turnover_rate。
    差异明细落到 `data/_shares_sync_state.json`:
        changed_symbols     新增/修改/删除涉及到的标的
        min_changed_date    这些记录里最早的变动日
    下游 `tools/turnover_refresh.py` 只重算 `date >= min_changed_date` 且
    `date != today` 的行 (当天行按 pipeline 口径取 instruments 当前股本)。

    `--force` 忽略差异强制写盘; `--diff-only` 只报告不写。

用法:
    backend/.venv/bin/python tools/shares_history_sync.py --dry-run
    backend/.venv/bin/python tools/shares_history_sync.py
    backend/.venv/bin/python tools/shares_history_sync.py --symbols 000001.SZ
    backend/.venv/bin/python tools/shares_history_sync.py --force
"""
from __future__ import annotations

import argparse
import json
import sys
import time
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import polars as pl

_ROOT = Path(__file__).resolve().parents[1]
BASE = "https://datacenter-web.eastmoney.com/api/data/v1/get"
REPORT = "RPT_F10_EH_EQUITY"
COLS = ",".join([
    "SECUCODE", "SECURITY_CODE", "LISTING_DATE", "END_DATE", "NOTICE_DATE",
    "TOTAL_SHARES", "UNLIMITED_SHARES", "LISTED_A_SHARES", "CHANGE_REASON",
])
BATCH = 40          # 每请求证券数
PAGE_SIZE = 2000    # 服务端单页上限实测可用
WORKERS = 5
RETRY = 3

OUT_SCHEMA = {
    "symbol": pl.String,
    "period_end": pl.Date,
    "float_shares": pl.Float64,
    "total_shares": pl.Float64,
    "notice_date": pl.Date,
    "change_reason": pl.String,
}


def _fetch(codes: list[str], page: int = 1) -> tuple[dict, float]:
    flt = "(SECURITY_CODE in (" + ",".join(f'"{c}"' for c in codes) + "))"
    params = {
        "reportName": REPORT, "columns": COLS, "filter": flt,
        "pageNumber": page, "pageSize": PAGE_SIZE,
        "sortColumns": "LISTING_DATE", "sortTypes": -1,
    }
    url = BASE + "?" + urllib.parse.urlencode(params)
    t0 = time.time()
    req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"})
    with urllib.request.urlopen(req, timeout=30) as resp:
        payload = json.loads(resp.read().decode())
    if not payload.get("success"):
        raise RuntimeError(f"接口返回失败: {payload.get('message')}")
    return (payload.get("result") or {}), time.time() - t0


def _pull_batch(codes: list[str]) -> list[dict]:
    """抓一批证券的全部变动记录, 自动翻页; 失败重试。"""
    rows: list[dict] = []
    page = 1
    pages = 1
    while page <= pages:
        for attempt in range(RETRY):
            try:
                res, _ = _fetch(codes, page)
                break
            except Exception:  # noqa: BLE001
                if attempt == RETRY - 1:
                    print(f"  ! 批次 {codes[0]}..{codes[-1]} 第 {page} 页放弃", flush=True)
                    return rows
                time.sleep(1.0 * (attempt + 1))
        pages = int(res.get("pages") or 1)
        data = res.get("data") or []
        rows.extend(data)
        if not data:
            break
        page += 1
    return rows


def _norm(rows: list[dict]) -> pl.DataFrame:
    if not rows:
        return pl.DataFrame(schema=OUT_SCHEMA)

    def d(v):
        return (v or "")[:10] or None

    clean: list[dict] = []
    for r in rows:
        sym = r.get("SECUCODE")
        if not sym:
            continue
        eff = d(r.get("LISTING_DATE")) or d(r.get("END_DATE"))
        if not eff:
            continue
        # 换手率分母必须是「流通 A 股」。A+H 公司的 UNLIMITED_SHARES 含 H 股
        # (建行 2500 亿 vs A 股流通 95.9 亿, 差 26 倍), 所以 LISTED_A_SHARES 优先;
        # B 股 / 纯 A 股无 LISTED_A_SHARES 时退回 UNLIMITED_SHARES。
        a_sh = r.get("LISTED_A_SHARES")
        flt = a_sh if a_sh and float(a_sh) > 0 else r.get("UNLIMITED_SHARES")
        try:
            flt = float(flt) if flt is not None else None
            tot = float(r["TOTAL_SHARES"]) if r.get("TOTAL_SHARES") is not None else None
        except (TypeError, ValueError):
            continue
        if not flt or flt <= 0:
            continue
        clean.append({
            "symbol": sym, "period_end": eff, "float_shares": flt,
            "total_shares": tot, "notice_date": d(r.get("NOTICE_DATE")),
            "change_reason": r.get("CHANGE_REASON"),
        })
    if not clean:
        return pl.DataFrame(schema=OUT_SCHEMA)
    df = pl.DataFrame(clean)
    return (
        df.with_columns(
            pl.col("period_end").str.to_date(strict=False),
            pl.col("notice_date").str.to_date(strict=False),
        )
        .filter(pl.col("period_end").is_not_null())
        .sort(["symbol", "period_end"])
        .unique(subset=["symbol", "period_end"], keep="last")
    )


def collect_symbols(data_dir: Path) -> list[str]:
    """本地所有出现过的标的 (含已退市): instruments ∪ kline_daily。"""
    import duckdb

    con = duckdb.connect()
    syms: set[str] = set()
    for sub, pattern in (
        ("instruments", "instruments/*.parquet"),
        ("kline_daily", "kline_daily/**/*.parquet"),
        ("kline_daily_enriched", "kline_daily_enriched/**/*.parquet"),
    ):
        if not (data_dir / sub).is_dir():
            continue
        p = data_dir / pattern
        try:
            got = con.sql(
                f"SELECT DISTINCT symbol FROM read_parquet('{p.as_posix()}')"
            ).pl()["symbol"].to_list()
            syms.update(got)
        except Exception as e:  # noqa: BLE001
            print(f"  ! 读取 {pattern} 失败: {e}")
    return sorted(syms)


def diff_snapshots(old: pl.DataFrame, new: pl.DataFrame) -> dict:
    """按 (symbol, period_end) 比对两次快照。

    返回 {added, changed, removed, changed_symbols, min_changed_date, rows}。
    `changed` 指同一天同一标的本但 float_shares 变了(东财事后修订过数据)。
    """
    empty = {
        "added": 0, "changed": 0, "removed": 0,
        "changed_symbols": [], "min_changed_date": None,
        "rows": {"old": 0, "new": new.height},
    }
    if new.is_empty():
        return empty
    if old.is_empty():
        return {
            **empty,
            "added": new.height,
            "changed_symbols": sorted(set(new["symbol"].unique().to_list())) if "symbol" in new.columns else [],
            "min_changed_date": str(new["period_end"].min()) if new.height else None,
            "rows": {"old": 0, "new": new.height},
        }

    key = ["symbol", "period_end"]
    cols = ["symbol", "period_end", "float_shares"]
    o = (old.select([c for c in cols if c in old.columns])
          .filter(pl.col("period_end").is_not_null())
          .unique(subset=key, keep="last"))
    n = (new.select([c for c in cols if c in new.columns])
          .filter(pl.col("period_end").is_not_null())
          .unique(subset=key, keep="last"))

    added = n.join(o, on=key, how="anti", nulls_equal=True)
    removed = o.join(n, on=key, how="anti", nulls_equal=True)
    both = n.join(o, on=key, how="inner", suffix="_old", nulls_equal=True)
    changed = both.filter(
        (pl.col("float_shares") - pl.col("float_shares_old")).abs()
        > pl.col("float_shares").abs() * 1e-6
    )

    dates = [d for d in (
        added["period_end"].min() if added.height else None,
        removed["period_end"].min() if removed.height else None,
        changed["period_end"].min() if changed.height else None,
    ) if d is not None]
    syms: set[str] = set()
    for part in (added, removed, changed):
        if part.height:
            syms.update(part["symbol"].to_list())

    return {
        "added": added.height,
        "changed": changed.height,
        "removed": removed.height,
        "changed_symbols": sorted(syms),
        "min_changed_date": str(min(dates)) if dates else None,
        "rows": {"old": old.height, "new": new.height},
        "changed_detail": changed.sort("period_end", descending=True).head(5).to_dicts() if changed.height else [],
    }


def run(
    data_dir: Path,
    symbols: list[str],
    *,
    dry_run: bool,
    force: bool = False,
    diff_only: bool = False,
) -> None:
    if not symbols:
        symbols = collect_symbols(data_dir)
    print(f"标的 {len(symbols):,} 只")

    code_to_sym = {s.split(".")[0]: s for s in symbols}
    codes = sorted(code_to_sym)
    batches = [codes[i:i + BATCH] for i in range(0, len(codes), BATCH)]
    print(f"分 {len(batches)} 批 (每批 {BATCH} 只), 并发 {WORKERS}")

    if dry_run:
        res, dt = _fetch(batches[0][:BATCH])
        print(f"[dry-run] 首批返回 {len(res.get('data') or [])} 行 / "
              f"共 {res.get('count')} 条 / {dt:.2f}s")
        return

    t0 = time.time()
    all_rows: list[dict] = []
    done = 0
    with ThreadPoolExecutor(max_workers=WORKERS) as pool:
        for rows in pool.map(_pull_batch, batches):
            all_rows.extend(rows)
            done += 1
            if done % 20 == 0 or done == len(batches):
                print(f"  {done}/{len(batches)} 批  累计 {len(all_rows):,} 行  "
                      f"{time.time()-t0:.0f}s", flush=True)

    df = _norm(all_rows)
    if df.is_empty():
        raise SystemExit("没有抓到任何记录")
    print(f"抓取 {len(all_rows):,} 行 → 清洗后 {df.height:,} 行 / "
          f"{df['symbol'].n_unique():,} 只 / "
          f"{df['period_end'].min()} ~ {df['period_end'].max()}")

    missing = [s for s in symbols if s not in set(df["symbol"].unique().to_list())]
    print(f"无股本记录的标的: {len(missing)} 只"
          + (f" (前 10: {missing[:10]})" if missing else ""))

    out_dir = data_dir / "financials" / "shares"
    out_dir.mkdir(parents=True, exist_ok=True)
    out = out_dir / "part.parquet"
    target = df.select(list(OUT_SCHEMA))

    old = pl.DataFrame()
    if out.exists():
        try:
            old = pl.read_parquet(out)
        except Exception as e:  # noqa: BLE001
            print(f"  ! 读取旧表失败, 按首次同步处理: {e}")

    d = diff_snapshots(old, target)
    print(f"\n=== 与旧快照比对 ===")
    print(f"  行数 {d['rows']['old']:,} → {d['rows']['new']:,}"
          f"  新增 {d['added']:,}  修改 {d['changed']:,}  消失 {d['removed']:,}")
    if d["changed_symbols"]:
        n = len(d["changed_symbols"])
        print(f"  涉及标的 {n:,} 只, 最早变动日 {d['min_changed_date']}")
        print(f"  前 10: {d['changed_symbols'][:10]}")
        if d.get("changed_detail"):
            print(f"  数值被修订的样例: {d['changed_detail']}")
    else:
        print("  无差异")

    total_changes = d["added"] + d["changed"] + d["removed"]
    if diff_only:
        print("\n[diff-only] 不写盘")
        return
    if total_changes == 0 and not force:
        print("\n无差异, 跳过写盘 (part.parquet mtime 保持不变, 下游无需重算)")
        _write_state(data_dir, d, target, wrote=False)
        return

    tmp = out.with_suffix(".tmp")
    target.write_parquet(tmp, compression="zstd")
    tmp.replace(out)
    print(f"\n写入 {out}  ({out.stat().st_size/1024/1024:.1f} MB)")
    _write_state(data_dir, d, target, wrote=True)


def _write_state(data_dir: Path, d: dict, df: pl.DataFrame, *, wrote: bool) -> None:
    """把本次差异落到 state 文件, 供 turnover_refresh 消费。

    注意「未消费的旧差异不能被本次的『无变化』冲掉」: 定时任务每天跑,
    若上一次的差异还没被重算消费, 这一次无差异也不能把 changed_symbols 清空,
    否则那批标的的 turnover_rate 会永远停在旧股本上。
    """
    p = data_dir / "_shares_sync_state.json"
    prev: dict = {}
    if p.exists():
        try:
            prev = json.loads(p.read_text())
        except Exception:  # noqa: BLE001
            prev = {}

    total = d["added"] + d["changed"] + d["removed"]
    if total == 0 and prev.get("changed_symbols") and not prev.get("consumed", False):
        print("  (保留上一次未消费的差异清单)")
        prev["synced_at"] = time.strftime("%Y-%m-%d %H:%M:%S")
        p.write_text(json.dumps(prev, ensure_ascii=False, indent=2))
        print(f"状态 → {p} (仍有 {len(prev['changed_symbols'])} 只待重算)")
        return

    state = {
        "synced_at": time.strftime("%Y-%m-%d %H:%M:%S"),
        "wrote_parquet": wrote,
        "consumed": total == 0,
        "rows": df.height,
        "symbols": df["symbol"].n_unique(),
        "period_range": [str(df["period_end"].min()), str(df["period_end"].max())],
        "added": d["added"],
        "changed": d["changed"],
        "removed": d["removed"],
        "changed_symbols": d["changed_symbols"],
        "min_changed_date": d["min_changed_date"],
    }
    p.write_text(json.dumps(state, ensure_ascii=False, indent=2))
    print(f"状态 → {p}")


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--data-dir", default=str(_ROOT / "data"))
    ap.add_argument("--symbols", nargs="*")
    ap.add_argument("--symbols-file")
    ap.add_argument("--dry-run", action="store_true")
    ap.add_argument("--force", action="store_true", help="无差异也强制写盘")
    ap.add_argument("--diff-only", action="store_true", help="只报告差异, 不写盘")
    args = ap.parse_args()

    symbols = list(args.symbols or [])
    if args.symbols_file:
        symbols += [x.strip() for x in Path(args.symbols_file).read_text().split() if x.strip()]
    run(
        Path(args.data_dir), symbols,
        dry_run=args.dry_run, force=args.force, diff_only=args.diff_only,
    )


if __name__ == "__main__":
    main()
